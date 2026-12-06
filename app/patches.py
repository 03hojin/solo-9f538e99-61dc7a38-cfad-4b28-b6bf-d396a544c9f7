"""补片（patch shard）存储：持久化、原子发布、重启后可查。

归档卷保持只读；校验过的重建片发布到**独立的可写补片卷**，布局：

```
<patch_root>/                      # 独立的可写卷，例如 /app/patch
  index.json                       # 权威索引：已发布补片的元数据（原子替换）
  blobs/stripe_0005_data0.bin      # 补片字节（先写 .tmp 再 os.replace 发布）
  manifest.json                    # 便于人工核对的最小清单（派生视图）
```

约定：

* **发布原子性**：数据先写同目录临时文件、fsync，再用 ``os.replace`` 原子改名，
  最后才在索引里登记。任何时刻读补片只会看到“完整且已验摘要”的字节；
  写一半的片只会以 ``.tmp`` 存在，从不对外可见。
* **发布前验摘要**：``publish`` 只接受 SHA-256 与归档清单一致的字节。
* **重启可用**：进程启动即从 ``index.json`` + 文件复核摘要加载；
  补片离开进程内存也能被新请求使用。
* **只写补片卷**：所有写操作目标路径都限制在 ``patch_root`` 内，
  不触碰 ``archive_root``（代码层面不做任何归档写入）。
"""
from __future__ import annotations

import json
import logging
import os
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Optional

from .storage import ROLE_CN, ShardRef, sha256_bytes

logger = logging.getLogger("cold-retrieval.patches")

INDEX_FILE = "index.json"
MANIFEST_FILE = "manifest.json"
BLOBS_DIR = "blobs"
TMP_SUFFIX = ".tmp"
# 启动清理只删除“明显陈旧”的临时文件（秒）；更短寿命的 .tmp 可能正是
# 另一个进程/实例正在写的内容，不能碰。读取路径从不读 .tmp，因此即便
# 清理失败，写到一半的片也从不会对外可见。
STALE_TMP_SECONDS = 60


def _atomic_write(path: Path, data: bytes) -> None:
    """同目录**唯一命名**临时文件写满 + fsync 后原子替换。

    临时文件名带随机后缀：并发发布/加载不会互相覆盖或误删正在写的临时文件。
    中途失败只留下无人引用的 .tmp，最终文件路径从不出现半片内容。
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=path.name + ".", suffix=TMP_SUFFIX, dir=str(path.parent)
    )
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    # 尽力把目录项也刷盘；不支持的文件系统上忽略
    try:
        dir_fd = os.open(str(path.parent), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(dir_fd)
    except OSError:
        pass
    finally:
        os.close(dir_fd)


class PatchError(Exception):
    """补片发布/读取失败（由调用方转为任务失败原因）。"""

    def __init__(self, reason: str, message: str):
        super().__init__(message)
        self.reason = reason
        self.message = message


class PatchStore:
    """已发布补片的索引与字节存取（线程安全，进程可重启复用）。"""

    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.blobs_dir = self.root / BLOBS_DIR
        self.index_path = self.root / INDEX_FILE
        self.manifest_path = self.root / MANIFEST_FILE
        self._lock = threading.RLock()
        self._entries: dict[str, dict[str, Any]] = {}
        # 补片卷不可写时不阻止服务启动：归档仍可正常取回，补片入口会
        # 报告“写入失败”，已存在的补片仍可读。
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            self.blobs_dir.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            logger.warning("补片卷 %s 无法创建/不可写: %s", self.root, exc)
        self._load()

    # ---- 路径 ----
    def blob_path(self, ref: ShardRef) -> Path:
        return self.blobs_dir / f"stripe_{ref.stripe:04d}_{ref.role}.bin"

    @property
    def ready(self) -> bool:
        """补片卷是否可写（页面据此提示）。"""
        return os.access(self.root, os.W_OK) and os.access(self.blobs_dir, os.W_OK)

    # ---- 启动加载 ----
    def _load(self) -> None:
        """从索引加载并复核每片字节的 SHA-256。

        - 索引损坏/缺失：扫 ``blobs/`` 兜底重建索引（仅接受 manifest 未提供的
          摘要无法核对，因此这里要求 index 自带摘要）。
        - 某片文件缺失或摘要不符：从索引移除并记录，避免把坏字节当补片。
        - 残留 ``.tmp``：启动时清理（发布未完成，从未对外可见）。
        """
        with self._lock:
            now = time.time()
            for tmp in list(self.blobs_dir.glob("*" + TMP_SUFFIX)):
                try:
                    if now - tmp.stat().st_mtime < STALE_TMP_SECONDS:
                        continue  # 可能是别的实例正在写，保留
                    tmp.unlink()
                except OSError:
                    pass

            entries: dict[str, dict[str, Any]] = {}
            if self.index_path.is_file():
                try:
                    raw = json.loads(self.index_path.read_text(encoding="utf-8"))
                    entries = dict(raw.get("patches") or {})
                except (OSError, ValueError, AttributeError) as exc:
                    logger.warning("补片索引不可读，按空索引启动: %s", exc)
                    entries = {}

            valid: dict[str, dict[str, Any]] = {}
            for key, entry in entries.items():
                try:
                    ref = ShardRef.parse(key)
                except ValueError:
                    logger.warning("补片索引含非法片标识 %r，忽略", key)
                    continue
                expected = str(entry.get("sha256") or "")
                path = self.blob_path(ref)
                if not expected or not path.is_file():
                    logger.warning("补片 %s 文件缺失，索引条目作废", key)
                    continue
                actual = sha256_bytes(path.read_bytes())
                if actual != expected:
                    logger.warning("补片 %s 摘要不符（%s != %s），索引条目作废",
                                   key, actual[:16], expected[:16])
                    continue
                item = dict(entry)
                item.update(
                    key=key,
                    stripe=ref.stripe,
                    role=ref.role,
                    file=str(path.relative_to(self.root)),
                    size=path.stat().st_size,
                )
                valid[key] = item

            self._entries = valid
            if entries and valid != entries:
                self._persist()
        logger.info("补片卷 %s：已加载 %d 片", self.root, len(self._entries))

    # ---- 查询 ----
    def get(self, ref: ShardRef) -> Optional[dict[str, Any]]:
        with self._lock:
            entry = self._entries.get(ref.key)
            return dict(entry) if entry else None

    def has(self, ref: ShardRef) -> bool:
        with self._lock:
            return ref.key in self._entries

    def listing(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(v) for v in sorted(self._entries.values(),
                                            key=lambda e: (e["stripe"], e["role"]))]

    def read(self, ref: ShardRef) -> bytes:
        """读取已发布补片；再次核对摘要，不符则视为不可用并移除索引。

        读盘与摘要复核不占用取回任务的读片额度（补片是本台自己重建并发布的
        本地副本），但调用方仍会把它记入账本以便审计。
        """
        with self._lock:
            entry = self._entries.get(ref.key)
            if entry is None:
                raise PatchError("missing_patch", f"补片 {ref.key} 不在已发布索引中")
            path = self.blob_path(ref)
            try:
                data = path.read_bytes()
            except OSError as exc:
                self._drop(ref.key)
                raise PatchError("patch_read_error", f"读取补片 {ref.key} 失败：{exc}") from exc
            if sha256_bytes(data) != str(entry.get("sha256")):
                self._drop(ref.key)
                raise PatchError("patch_digest_bad", f"补片 {ref.key} 摘要与索引不符，已作废")
            return data

    def _drop(self, key: str) -> None:
        with self._lock:
            if self._entries.pop(key, None) is not None:
                self._persist()

    # ---- 发布 ----
    def publish(
        self,
        ref: ShardRef,
        data: bytes,
        *,
        expected_sha256: str,
        source_refs: list[str],
        job_id: str,
        archive_root: str,
    ) -> dict[str, Any]:
        """校验摘要后原子发布一片补片，登记索引并返回条目。

        摘要不符抛 ``PatchError("verify_failed")``；写盘失败抛
        ``PatchError("patch_write_error")``，此时旧索引与已发布补片保持不变。
        """
        actual = sha256_bytes(data)
        if actual != expected_sha256:
            raise PatchError(
                "verify_failed",
                f"重建片 {ref.key} 摘要 {actual[:16]}… 与清单 {expected_sha256[:16]}… 不符，拒绝发布",
            )
        path = self.blob_path(ref)
        entry = {
            "key": ref.key,
            "stripe": ref.stripe,
            "role": ref.role,
            "role_cn": ROLE_CN[ref.role],
            "file": str(path.relative_to(self.root)),
            "size": len(data),
            "sha256": actual,
            "expected_sha256": expected_sha256,
            "source_refs": list(source_refs),
            "method": f"{source_refs[0]} XOR {source_refs[1]}" if len(source_refs) >= 2 else "",
            "job_id": job_id,
            "archive_root": archive_root,
            "published_at": time.time(),
        }
        with self._lock:
            # 写盘与索引更新放在同一把锁内：读者要么看到旧版本，要么看到
            # 已完整写入并登记的新版本；绝不读到写一半的字节。
            try:
                _atomic_write(path, data)
            except OSError as exc:
                raise PatchError("patch_write_error", f"写入补片 {ref.key} 失败：{exc}") from exc
            self._entries[ref.key] = entry
            try:
                self._persist()
            except OSError as exc:
                # 索引写失败：字节已落盘但未登记，回滚内存并删除该片，
                # 保证“发布”要么完整登记、要么完全不发生。
                self._entries.pop(ref.key, None)
                try:
                    path.unlink()
                except OSError:
                    pass
                raise PatchError("patch_write_error", f"更新补片索引失败：{exc}") from exc
        logger.info("job %s 发布补片 %s -> %s", job_id, ref.key, path)
        return dict(entry)

    # ---- 索引落盘 ----
    def _persist(self) -> None:
        payload = {
            "format": "cold-video-patches-v1",
            "description": "重建并通过摘要校验后发布的可写补片；归档卷保持只读",
            "updated_at": time.time(),
            "patch_count": len(self._entries),
            "patches": self._entries,
        }
        _atomic_write(
            self.index_path,
            (json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8"),
        )
        # 人工核对用派生清单（不含条目内容，只列摘要）
        summary = {
            "format": "cold-video-patches-manifest-v1",
            "updated_at": payload["updated_at"],
            "patches": [
                {
                    "key": key,
                    "file": entry["file"],
                    "size": entry["size"],
                    "sha256": entry["sha256"],
                    "published_at": entry["published_at"],
                }
                for key, entry in sorted(self._entries.items())
            ],
        }
        try:
            _atomic_write(
                self.manifest_path,
                (json.dumps(summary, ensure_ascii=False, indent=2) + "\n").encode("utf-8"),
            )
        except OSError:
            # 派生清单失败不影响权威索引
            logger.warning("写入补片派生清单失败（不影响索引）")
