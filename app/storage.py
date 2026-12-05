"""冷库归档的只读访问层：片定位、读取（含故障注入）与摘要校验。"""
from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROLES = ("data0", "data1", "parity")
ROLE_CN = {
    "data0": "数据片0",
    "data1": "数据片1",
    "parity": "XOR校验片",
}


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True, order=True)
class ShardRef:
    """定位一个条带内的某一片。"""

    stripe: int
    role: str

    def __post_init__(self) -> None:
        if self.role not in ROLES:
            raise ValueError(f"未知片角色: {self.role!r}（应为 {ROLES}）")
        if self.stripe < 0:
            raise ValueError("条带号不能为负")

    @property
    def key(self) -> str:
        return f"{self.stripe}:{self.role}"

    @property
    def label(self) -> str:
        return f"条带{self.stripe:02d}/{ROLE_CN[self.role]}"

    @classmethod
    def parse(cls, text: str) -> "ShardRef":
        try:
            stripe_text, role = str(text).strip().split(":", 1)
            return cls(int(stripe_text), role.strip())
        except (ValueError, AttributeError) as exc:
            raise ValueError(f"非法片标识 {text!r}，应为 '条带号:角色'，如 '3:data0'") from exc


class Archive:
    """对落盘归档的只读封装。"""

    def __init__(self, root: str | Path):
        self.root = Path(root)
        manifest_path = self.root / "manifest.json"
        if not manifest_path.is_file():
            raise FileNotFoundError(f"归档清单不存在: {manifest_path}（请先运行 archive_builder）")
        self.manifest: dict[str, Any] = json.loads(manifest_path.read_text(encoding="utf-8"))
        self.shard_size = int(self.manifest["shard_size"])
        self.stripe_size = int(self.manifest["stripe_size"])
        self.stripe_count = int(self.manifest["stripe_count"])
        self.video_size = int(self.manifest["video_size"])
        self.shards: dict[str, dict[str, Any]] = self.manifest["shards"]
        self.video_path = self.root / self.manifest["video_file"]

    # ---- 定位与摘要 ----
    def meta(self, ref: ShardRef) -> dict[str, Any]:
        try:
            return self.shards[ref.key]
        except KeyError as exc:
            raise KeyError(f"清单中没有片 {ref.key}") from exc

    def expected_digest(self, ref: ShardRef) -> str:
        return str(self.meta(ref)["sha256"])

    def shard_path(self, ref: ShardRef) -> Path:
        return self.root / str(self.meta(ref)["file"])

    def all_refs(self) -> list[ShardRef]:
        return [ShardRef(i, role) for i in range(self.stripe_count) for role in ROLES]

    def verify_digest(self, ref: ShardRef, data: bytes) -> bool:
        return sha256_bytes(data) == self.expected_digest(ref)

    # ---- 读取 ----
    def read_shard(
        self,
        ref: ShardRef,
        *,
        delay_seconds: float = 0.0,
        corrupt: bool = False,
    ) -> bytes:
        """读取一片。

        ``delay_seconds`` 在真正读盘前睡眠，模拟冷库存取延迟；
        ``corrupt=True`` 时在读出的字节中部翻转一个比特，模拟坏片
        （只影响本次读返回值，不落盘、不改归档）。
        """
        if delay_seconds and delay_seconds > 0:
            time.sleep(delay_seconds)
        data = self.shard_path(ref).read_bytes()
        if corrupt:
            buf = bytearray(data)
            pos = len(buf) // 2
            buf[pos] ^= 0xA5
            data = bytes(buf)
        return data

    def read_source_slice(self, start: int, end: int) -> bytes:
        """直接读取只读原片的指定区间（用于组装结果的终验，不计读片次数）。"""
        with self.video_path.open("rb") as fh:
            fh.seek(start)
            return fh.read(end - start)

    def source_slice_digest(self, start: int, end: int) -> str:
        return sha256_bytes(self.read_source_slice(start, end))
