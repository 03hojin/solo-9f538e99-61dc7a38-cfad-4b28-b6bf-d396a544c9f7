"""冷库样例归档生成器。

生成内容（全部确定性、可重复）：

* ``sample_video.bin`` —— 一段“录像”的原始字节：32 字节文件头 +
  若干 ``FRM1`` 帧头与确定性伪随机帧载荷，总大小恰好等于
  ``stripe_count * 2 * shard_size``，保证条带/分片无尾填充。
* ``shards/stripe_XXXX_data0.bin``、``_data1.bin`` —— 每条带两份数据片，
  各 ``shard_size`` 字节。
* ``shards/stripe_XXXX_parity.bin`` —— 一份 XOR 校验片
  （``parity = data0 XOR data1``）。
* ``shards/stripe_XXXX_<role>.bin.sha256`` —— 每片的标准 sha256sum 侧车摘要。
* ``manifest.json`` —— 每片的路径、偏移、长度与 SHA-256 摘要，
  以及整段录像的 SHA-256（页面与引擎以清单为权威摘要源）。

落盘后所有归档文件置为只读（0o444），模拟“样例录像只读、分条带落盘”。
运行期的延迟/损坏注入只发生在读路径，绝不改写这些文件。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import struct
import sys
from pathlib import Path
from typing import Any

DEFAULT_SHARD_SIZE = 64 * 1024  # 64 KiB
DEFAULT_STRIPE_COUNT = 12       # 12 条带 -> 录像 12 * 2 * 64KiB = 1.5 MiB
VIDEO_MAGIC = b"COLDVID1"
FRAME_MAGIC = b"FRM1"
_HEADER_STRUCT = struct.Struct("<8sIIQQ")  # magic, version, shard_size, stripe_count, total
_FRAME_STRUCT = struct.Struct("<4sII")     # magic, frame_index, payload_len


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def xor_bytes(a: bytes, b: bytes) -> bytes:
    """等长字节串逐字节 XOR。"""
    if len(a) != len(b):
        raise ValueError(f"XOR 输入长度不一致: {len(a)} != {len(b)}")
    return bytes(x ^ y for x, y in zip(a, b))


def _generate_video(total: int, shard_size: int, stripe_count: int, seed: int = 20261205) -> bytes:
    """生成带帧结构的确定性录像字节流，长度严格等于 total。"""
    header = _HEADER_STRUCT.pack(
        VIDEO_MAGIC, 1, shard_size, stripe_count, total
    )
    if len(header) != _HEADER_STRUCT.size:
        raise RuntimeError("文件头长度计算异常")

    rng = random.Random(seed)
    out = bytearray(header)
    frame_payload = 4096
    frame_index = 0

    while len(out) < total:
        remaining = total - len(out)
        frame_head_len = _FRAME_STRUCT.size + frame_payload
        if remaining >= frame_head_len:
            payload = rng.randbytes(frame_payload)
            out += _FRAME_STRUCT.pack(FRAME_MAGIC, frame_index, frame_payload)
            out += payload
            frame_index += 1
        else:
            # 末尾不足一帧：用确定性字节补齐到精确长度
            out += rng.randbytes(remaining)

    if len(out) != total:
        raise RuntimeError(f"录像长度不符: {len(out)} != {total}")
    return bytes(out)


def _make_readonly(path: Path) -> None:
    try:
        os.chmod(path, 0o444)
    except OSError:
        # 某些文件系统（如挂载卷）不支持权限位，忽略；应用以只读方式打开即可。
        pass


def build_archive(
    root: str | Path,
    shard_size: int = DEFAULT_SHARD_SIZE,
    stripe_count: int = DEFAULT_STRIPE_COUNT,
    force: bool = False,
) -> dict[str, Any]:
    """在 ``root`` 下构建（或复用）归档，返回 manifest 字典。"""
    root = Path(root)
    shards_dir = root / "shards"
    manifest_path = root / "manifest.json"

    if manifest_path.exists() and not force:
        return json.loads(manifest_path.read_text(encoding="utf-8"))

    if shard_size <= 0 or stripe_count <= 0:
        raise ValueError("shard_size 与 stripe_count 必须为正整数")

    root.mkdir(parents=True, exist_ok=True)
    shards_dir.mkdir(parents=True, exist_ok=True)

    stripe_size = 2 * shard_size
    video_size = stripe_size * stripe_count
    video_name = "sample_video.bin"
    video_path = root / video_name

    video = _generate_video(video_size, shard_size, stripe_count)

    # 若目标已存在且只读，先放开权限以便重建。
    if video_path.exists():
        try:
            os.chmod(video_path, 0o644)
        except OSError:
            pass
    video_path.write_bytes(video)
    _make_readonly(video_path)

    shards_meta: dict[str, dict[str, Any]] = {}

    for stripe in range(stripe_count):
        base = stripe * stripe_size
        data0 = video[base : base + shard_size]
        data1 = video[base + shard_size : base + stripe_size]
        parity = xor_bytes(data0, data1)
        pieces = (
            ("data0", data0, base),
            ("data1", data1, base + shard_size),
            ("parity", parity, base),
        )
        for role, payload, offset in pieces:
            filename = f"stripe_{stripe:04d}_{role}.bin"
            path = shards_dir / filename
            if path.exists():
                try:
                    os.chmod(path, 0o644)
                except OSError:
                    pass
            path.write_bytes(payload)
            _make_readonly(path)
            digest = sha256_bytes(payload)
            # 每片一份标准 sha256sum 侧车摘要（可 `sha256sum -c` 校验）
            digest_file = f"{filename}.sha256"
            digest_path = shards_dir / digest_file
            if digest_path.exists():
                try:
                    os.chmod(digest_path, 0o644)
                except OSError:
                    pass
            digest_path.write_text(f"{digest}  {filename}\n", encoding="utf-8")
            _make_readonly(digest_path)
            key = f"{stripe}:{role}"
            shards_meta[key] = {
                "key": key,
                "stripe": stripe,
                "role": role,
                "file": f"shards/{filename}",
                "digest_file": f"shards/{digest_file}",
                "offset_in_video": offset,
                "size": len(payload),
                "sha256": digest,
            }

    manifest: dict[str, Any] = {
        "format": "cold-video-stripes-v1",
        "description": "Cold-storage sample recording split into 2 data shards + 1 XOR parity shard per stripe",
        "video_file": video_name,
        "video_size": video_size,
        "video_sha256": sha256_bytes(video),
        "shard_size": shard_size,
        "data_shards_per_stripe": 2,
        "stripe_size": stripe_size,
        "stripe_count": stripe_count,
        "parity_rule": "parity = data0 XOR data1; any one shard of a stripe can be rebuilt from the other two",
        "shards": shards_meta,
    }

    if manifest_path.exists():
        try:
            os.chmod(manifest_path, 0o644)
        except OSError:
            pass
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )
    _make_readonly(manifest_path)
    return manifest


def ensure_archive(root: str | Path, **kwargs: Any) -> dict[str, Any]:
    """应用启动时调用：清单缺失才构建，已有归档直接复用。"""
    root = Path(root)
    if (root / "manifest.json").exists() and (root / "sample_video.bin").exists():
        return json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    return build_archive(root, **kwargs)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="生成冷库录像条带归档")
    parser.add_argument("--root", default="archive", help="归档目录（默认 ./archive）")
    parser.add_argument("--shard-size", type=int, default=DEFAULT_SHARD_SIZE, help="单片字节数")
    parser.add_argument("--stripes", type=int, default=DEFAULT_STRIPE_COUNT, help="条带数")
    parser.add_argument("--force", action="store_true", help="覆盖重建")
    args = parser.parse_args(argv)

    manifest = build_archive(
        args.root,
        shard_size=args.shard_size,
        stripe_count=args.stripes,
        force=args.force,
    )
    print(
        f"archive ready: root={args.root} video={manifest['video_size']}B "
        f"stripes={manifest['stripe_count']} shards={len(manifest['shards'])} "
        f"video_sha256={manifest['video_sha256'][:16]}..."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
