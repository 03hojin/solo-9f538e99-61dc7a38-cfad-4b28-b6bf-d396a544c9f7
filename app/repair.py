"""条带补片：按清单摘要核对盘上三片，单故障时 XOR 重建并发布。

与取回引擎的区别：这里是**归档页上的管理入口**，直接检查落盘归档里某条带的
三个片文件是否与 ``manifest.json`` 的摘要一致：

* 0 片异常 → 无需补片（``already_ok``）；
* 恰好 1 片缺失或摘要不符 → 用同条带另两片 XOR 重建，重建摘要必须等于清单，
  然后原子发布到独立可写补片卷（``patched``）；
* 2 片及以上异常 → 超出 2 数据 + 1 XOR 的纠错能力，报告原因且不发布
  （``unrepairable``）；
* 重建片验证通过但写入补片卷失败 → 报告原因；已发布补片原样保留
  （``publish_failed``）。

本模块绝不写归档卷；所有写操作都经 ``PatchStore`` 落到补片卷。
"""
from __future__ import annotations

from typing import Any

from .archive_builder import xor_bytes
from .patches import PatchError, PatchStore
from .storage import ROLES, ROLE_CN, Archive, ShardRef, sha256_bytes

SHARD_OK = "ok"
SHARD_MISSING = "missing"
SHARD_DIGEST_BAD = "digest_mismatch"
SHARD_LABELS = {
    SHARD_OK: "摘要通过",
    SHARD_MISSING: "文件缺失",
    SHARD_DIGEST_BAD: "摘要不符",
}


def inspect_shard(archive: Archive, ref: ShardRef, patches: PatchStore | None = None) -> dict[str, Any]:
    """核对一片落盘文件的实际 SHA-256 与清单。"""
    meta = archive.meta(ref)
    path = archive.shard_path(ref)
    expected = str(meta["sha256"])
    item: dict[str, Any] = {
        "key": ref.key,
        "stripe": ref.stripe,
        "role": ref.role,
        "role_cn": ROLE_CN[ref.role],
        "file": str(meta["file"]),
        "expected_sha256": expected,
        "size": int(meta["size"]),
        "actual_sha256": None,
        "status": SHARD_OK,
        "status_label": SHARD_LABELS[SHARD_OK],
        "effective_sha256": expected,
        "effective_source": "archive",
        "patch": None,
    }
    if not path.is_file():
        item["status"] = SHARD_MISSING
        item["status_label"] = SHARD_LABELS[SHARD_MISSING]
        item["note"] = "归档卷中不存在该片文件"
    else:
        try:
            digest = sha256_bytes(path.read_bytes())
        except OSError as exc:
            item["status"] = SHARD_MISSING
            item["status_label"] = SHARD_LABELS[SHARD_MISSING]
            item["note"] = f"读取失败：{exc}"
        else:
            item["actual_sha256"] = digest
            if digest != expected:
                item["status"] = SHARD_DIGEST_BAD
                item["status_label"] = SHARD_LABELS[SHARD_DIGEST_BAD]
                item["note"] = "盘上字节与清单摘要不符"
    if patches is not None:
        entry = patches.get(ref)
        if entry:
            item["patch"] = {
                "key": entry["key"],
                "sha256": entry["sha256"],
                "published_at": entry["published_at"],
                "file": entry["file"],
            }
            # 有已发布补片时，取回会优先读补片；按盘上文件异常的那一片
            # 在逻辑上已被补片覆盖，标为“由补片覆盖”而非“异常”。
            if item["status"] != SHARD_OK:
                item["status"] = "patched_over"
                item["status_label"] = "由补片覆盖"
                item["effective_sha256"] = entry["sha256"]
                item["effective_source"] = "patch"
            if item["status"] == SHARD_OK and entry["sha256"] != expected:
                item["note"] = "补片摘要与清单不符（补片读取会被拒绝）"
    return item


def inspect_stripe(
    archive: Archive, stripe: int, patches: PatchStore | None = None
) -> dict[str, Any]:
    if stripe < 0 or stripe >= archive.stripe_count:
        raise ValueError(f"条带号 {stripe} 超出范围 0–{archive.stripe_count - 1}")
    shards = [inspect_shard(archive, ShardRef(stripe, role), patches) for role in ROLES]
    # “异常”只统计仍会阻断取回的片：盘上坏且没有可用补片覆盖。
    anomalies = [
        s for s in shards
        if s["status"] in (SHARD_MISSING, SHARD_DIGEST_BAD)
    ]
    published = [s for s in shards if s["patch"]]
    return {
        "stripe": stripe,
        "shards": shards,
        "anomalies": [s["key"] for s in anomalies],
        "anomaly_count": len(anomalies),
        "published_patches": [s["key"] for s in published],
        "repairable": len(anomalies) == 1,
    }


def list_stripes(archive: Archive, patches: PatchStore | None = None) -> list[dict[str, Any]]:
    return [inspect_stripe(archive, i, patches) for i in range(archive.stripe_count)]


def patch_stripe(archive: Archive, patches: PatchStore, stripe: int) -> dict[str, Any]:
    """核对并（在恰好一片异常时）重建发布该条带的一片补片。"""
    state = inspect_stripe(archive, stripe, patches)
    result: dict[str, Any] = {
        "stripe": stripe,
        "status": None,
        "reason": "",
        "inspection": state,
        "rebuilt": None,
        "published": None,
    }
    anomalies = [
        s for s in state["shards"]
        if s["status"] in (SHARD_MISSING, SHARD_DIGEST_BAD)
    ]

    if not anomalies:
        result["status"] = "already_ok"
        result["reason"] = "三片与清单摘要一致，无需补片"
        return result

    if len(anomalies) > 1:
        result["status"] = "unrepairable"
        result["reason"] = (
            f"条带 {stripe:02d} 有 {len(anomalies)} 片异常（"
            + "、".join(f"{s['key']}({s['status_label']})" for s in anomalies)
            + "）；2 数据 + 1 XOR 只能容忍单片故障，拒绝重建"
        )
        return result

    target = anomalies[0]
    target_ref = ShardRef(stripe, target["role"])
    if not patches.ready:
        # 预检查：补片卷不可写时不白做重建
        result["status"] = "publish_failed"
        result["reason"] = (
            f"补片卷 {patches.root} 当前不可写，无法发布 {target_ref.key}；已发布的补片保持原样"
        )
        return result
    others = [ShardRef(stripe, role) for role in ROLES if role != target["role"]]
    ingredients: dict[str, bytes] = {}
    for ref in others:
        item = inspect_shard(archive, ref)
        if item["status"] != SHARD_OK:
            # 理论上不会发生（只有一片异常），保留兜底说明
            result["status"] = "unrepairable"
            result["reason"] = f"重建 {target['key']} 所需的 {ref.key} 也异常，拒绝重建"
            return result
        ingredients[ref.key] = archive.shard_path(ref).read_bytes()

    if target["role"] == "parity":
        rebuilt = xor_bytes(ingredients[f"{stripe}:data0"], ingredients[f"{stripe}:data1"])
        method = f"{stripe}:data0 XOR {stripe}:data1"
    else:
        other_role = "data1" if target["role"] == "data0" else "data0"
        rebuilt = xor_bytes(ingredients[f"{stripe}:{other_role}"], ingredients[f"{stripe}:parity"])
        method = f"{stripe}:{other_role} XOR {stripe}:parity"

    expected = archive.expected_digest(target_ref)
    digest = sha256_bytes(rebuilt)
    result["rebuilt"] = {
        "ref": target_ref.key,
        "method": method,
        "sha256": digest,
        "expected_sha256": expected,
        "digest_ok": digest == expected,
    }
    if digest != expected:
        result["status"] = "verify_failed"
        result["reason"] = (
            f"XOR 重建片 {target_ref.key} 摘要 {digest[:16]}… 与清单 {expected[:16]}… 不符，未发布"
        )
        return result

    try:
        entry = patches.publish(
            target_ref,
            rebuilt,
            expected_sha256=expected,
            source_refs=[r.key for r in others],
            job_id="archive-page",
            archive_root=str(archive.root),
        )
    except PatchError as exc:
        result["status"] = "publish_failed"
        result["reason"] = (
            f"重建片 {target_ref.key} 验证通过，但发布到补片卷失败：{exc.message}；"
            "已发布的补片保持原样"
        )
        return result

    result["status"] = "patched"
    result["published"] = entry
    result["reason"] = (
        f"条带 {stripe:02d} 的 {target_ref.key} 已 XOR 重建、摘要通过并发布到补片卷"
    )
    return result
