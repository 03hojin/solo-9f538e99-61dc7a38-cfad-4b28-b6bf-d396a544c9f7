"""构建期样例故障注入：在只读归档里放好两个坏片样例。

只由 ``Dockerfile`` 在生成归档后调用一次（``ARG SEED_FAULTS=1`` 时）：

* **可补样例**：条带 5 的 ``data0`` 落盘字节被翻转，摘要与清单不符
  （恰好一片异常）→ 归档页点“补片”可用另两片 XOR 重建并发布；
* **不可补样例**：条带 8 的 ``data0`` 与 ``data1`` 两片都被改坏
  （两片异常）→ 超出 2 数据 + 1 XOR 的纠错能力，补片入口报告原因、不发布。

注入**只在构建期**做：先放开写权限改坏文件，改完立刻恢复只读（0o444）。
运行期任何代码都不写归档卷。
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from .storage import Archive, ShardRef, sha256_bytes


def _make_writable(path: Path) -> None:
    try:
        os.chmod(path, 0o644)
    except OSError:
        pass


def _make_readonly(path: Path) -> None:
    try:
        os.chmod(path, 0o444)
    except OSError:
        pass


def corrupt_shard(root: str | Path, ref: ShardRef) -> dict[str, object]:
    """把一片的落盘字节破坏，摘要随即可与清单不符。

    刻意**避开片中点**，并翻转多个字节：引擎的“模拟损坏”注入是在片中点
    翻转 ``0xA5``；如果种子坏片正好是“原片中点翻转”，那么对种子坏片再注入
    一次损坏会把它翻回去（两次翻转抵消，摘要反而通过）。这里改成片首
    1/4 与 3/4 处各翻转一个字节，与读层注入的点位不重合，无论是否再注入
    损坏，摘要都不会退回清单值。
    """
    archive = Archive(root)
    path = archive.shard_path(ref)
    if not path.is_file():
        raise SystemExit(f"归档缺少片文件: {path}（请先运行 archive_builder）")
    expected = archive.expected_digest(ref)
    if sha256_bytes(path.read_bytes()) != expected:
        return {"ref": ref.key, "file": str(path.relative_to(archive.root)),
                "expected_sha256": expected, "corrupted": False, "already": True}
    _make_writable(path)
    data = bytearray(path.read_bytes())
    n = len(data)
    data[n // 4] ^= 0x5A
    data[3 * n // 4] ^= 0xC3
    path.write_bytes(bytes(data))
    _make_readonly(path)
    return {
        "ref": ref.key,
        "file": str(path.relative_to(archive.root)),
        "expected_sha256": archive.expected_digest(ref),
        "corrupted": True,
    }


def seed(root: str | Path) -> list[dict[str, object]]:
    archive = Archive(root)
    if archive.stripe_count < 9:
        raise SystemExit("样例归档条带数不足（需要至少 9 条带）")
    injected = [
        corrupt_shard(root, ShardRef(5, "data0")),   # 单片异常：可补
        corrupt_shard(root, ShardRef(8, "data0")),   # 两片异常：不可补
        corrupt_shard(root, ShardRef(8, "data1")),
    ]
    return injected


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="在只读归档中放置两个坏片样例")
    parser.add_argument("--root", default="archive", help="归档目录（默认 ./archive）")
    args = parser.parse_args(argv)
    injected = seed(args.root)
    for item in injected:
        state = "already corrupted" if item.get("already") else "digest now mismatches manifest"
        print(f"seeded fault: {item['ref']} -> {item['file']} ({state})")
    print("坏片样例已放置：条带 5 data0 = 可补（单片异常）；条带 8 data0+data1 = 不可补（两片异常）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
