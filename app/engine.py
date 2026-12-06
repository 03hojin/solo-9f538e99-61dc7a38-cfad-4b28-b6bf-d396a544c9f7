"""取回编排引擎。

语义约定（与页面/自测一一对应）：

1. 每次真正发出一片读取，``reads_issued`` 立即 +1（“发出读取就占次数”），
   无论该片随后成功、摘要不符还是超时未归。
2. 所有原片读取结果都做 SHA-256 摘要校验；摘要不符的片不参与组装，
   转而在额度内用同条带另外两片 XOR 重建；重建片同样必须通过摘要校验。
3. 全局取回时限为硬截止：编排线程在每次发读前和等待每个 Future 时都检查
   截止时刻；超时即把任务置为 ``failed/timeout`` 并终态化。
4. 读取在共享线程池中执行，超时后不再等待该 Future；工作线程完成时若发现
   任务已终态，会把该次读取标记为 ``late_ignored``（迟到片），
   但任何迟到结果都不能把 failed 任务翻回 ready——下载接口只认 ready。
5. 只有请求区间内所有必需数据片都拿到“校验通过的原片或重建片”，
   且组装结果与只读原片区间逐字节一致，任务才进入 ready。
"""
from __future__ import annotations

import logging
import threading
import time
import uuid
from concurrent.futures import Future, ThreadPoolExecutor, TimeoutError as FuturesTimeout
from dataclasses import asdict, dataclass, field
from typing import Any, Optional

from .storage import ROLE_CN, Archive, ShardRef, sha256_bytes
from .archive_builder import xor_bytes
from .patches import PatchError, PatchStore

logger = logging.getLogger("cold-retrieval.engine")

# 跨任务共享的读盘线程池：被超时放弃的读取仍可在后台跑完，
# 其完成回调只负责把物理结果记为“迟到”。
_READ_POOL = ThreadPoolExecutor(max_workers=32, thread_name_prefix="cold-shard-read")

STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_READY = "ready"
STATUS_FAILED = "failed"

REASON_LABELS = {
    "invalid_range": "字节区间不合法",
    "timeout": "超过取回时限",
    "quota": "读片次数上限已用尽",
    "verify_failed": "摘要校验失败",
    "unrecoverable": "损坏范围超出 XOR 重建能力",
    "read_error": "读片发生 I/O 错误",
    "missing_patch": "补片不存在",
    "patch_read_error": "补片读取失败",
    "patch_digest_bad": "补片摘要不符",
    "patch_write_error": "补片写入失败",
    "internal": "引擎内部错误",
}

SOURCE_ARCHIVE = "archive"
SOURCE_PATCH = "patch"
SOURCE_LABELS = {
    SOURCE_ARCHIVE: "归档原片",
    SOURCE_PATCH: "已发布补片",
}


@dataclass
class RetrievalParams:
    start: int
    end: int
    time_limit: float          # 秒
    max_reads: int
    delay_ref: Optional[str]   # 要加延迟的片 key，如 "3:data0"
    delay_ms: int
    corrupt_ref: Optional[str] # 要模拟损坏的片 key
    shard_sources: dict[str, str] = field(default_factory=dict)
    """任务开始时对每个片选定的来源：``{片key: "archive"|"patch"}``。"""

    @property
    def length(self) -> int:
        return self.end - self.start

    def source_for(self, ref: ShardRef) -> str:
        return self.shard_sources.get(ref.key, SOURCE_ARCHIVE)

    def delay_seconds_for(self, ref: ShardRef) -> float:
        if self.delay_ref and ref.key == self.delay_ref and self.delay_ms > 0:
            return self.delay_ms / 1000.0
        return 0.0

    def is_corrupt_target(self, ref: ShardRef) -> bool:
        return bool(self.corrupt_ref and self.corrupt_ref == ref.key)

    def is_patch_source(self, ref: ShardRef) -> bool:
        return self.source_for(ref) == SOURCE_PATCH

    @classmethod
    def from_mapping(
        cls, mapping: Any, archive: Archive, patches: Optional[PatchStore] = None
    ) -> "RetrievalParams":
        def raw(name: str, default: str = "") -> str:
            value = mapping.get(name, default)
            if value is None:
                return default
            return str(value).strip()

        try:
            start = int(raw("start", ""))
            end = int(raw("end", ""))
        except ValueError as exc:
            raise ValueError("字节区间必须填写整数起止偏移（字节，左闭右开）") from exc

        if start < 0:
            raise ValueError("起始字节不能为负")
        if end <= start:
            raise ValueError("字节区间需满足 起始 < 结束（区间为左闭右开）")
        if end > archive.video_size:
            raise ValueError(
                f"结束偏移 {end} 超出样例录像大小 {archive.video_size} 字节"
            )

        try:
            time_limit = float(raw("time_limit", "5"))
        except ValueError as exc:
            raise ValueError("取回时限必须是数字秒数") from exc
        if not (0.05 <= time_limit <= 300.0):
            raise ValueError("取回时限需在 0.05–300 秒之间")

        try:
            max_reads = int(raw("max_reads", "8"))
        except ValueError as exc:
            raise ValueError("读片次数上限必须是整数") from exc
        if not (1 <= max_reads <= 64):
            raise ValueError("读片次数上限需在 1–64 之间")

        try:
            delay_ms = int(raw("delay_ms", "0") or "0")
        except ValueError as exc:
            raise ValueError("延迟毫秒数必须是整数") from exc
        if not (0 <= delay_ms <= 30000):
            raise ValueError("单片延迟需在 0–30000 毫秒之间")

        delay_ref = raw("delay_ref") or None
        corrupt_ref = raw("corrupt_ref") or None

        if delay_ref is not None:
            try:
                ShardRef.parse(delay_ref)
            except ValueError as exc:
                raise ValueError(f"延迟片无效：{exc}") from exc
            if delay_ref not in archive.shards:
                raise ValueError(f"延迟片不在归档清单中：{delay_ref}")
        elif delay_ms:
            # 选了毫秒但没选片：延迟不生效
            delay_ms = 0

        if corrupt_ref is not None:
            try:
                ShardRef.parse(corrupt_ref)
            except ValueError as exc:
                raise ValueError(f"损坏片无效：{exc}") from exc
            if corrupt_ref not in archive.shards:
                raise ValueError(f"损坏片不在归档清单中：{corrupt_ref}")

        # 任务开始时定下来源：覆盖到区间的数据片若已有已发布补片，就用补片；
        # 其余用归档原片。取回全程（含 XOR 重建配料）沿用这份选择。
        shard_sources: dict[str, str] = {}
        if patches is not None:
            for plan in build_plan(archive, start, end):
                for need in plan.needs:
                    if patches.has(need.ref):
                        shard_sources[need.ref.key] = SOURCE_PATCH
        return cls(
            start=start,
            end=end,
            time_limit=time_limit,
            max_reads=max_reads,
            delay_ref=delay_ref,
            delay_ms=delay_ms,
            corrupt_ref=corrupt_ref,
            shard_sources=shard_sources,
        )


@dataclass
class ShardNeed:
    ref: ShardRef
    req_lo: int  # 请求区间在该片内的起始偏移
    req_hi: int  # 请求区间在该片内的结束偏移（不含）


@dataclass
class StripePlan:
    stripe: int
    needs: list[ShardNeed] = field(default_factory=list)

    @property
    def required_roles(self) -> list[int]:
        roles = []
        for need in self.needs:
            k = 0 if need.ref.role == "data0" else 1
            roles.append(k)
        return roles


def build_plan(archive: Archive, start: int, end: int) -> list[StripePlan]:
    """把字节区间映射为“条带 -> 必需数据片及片内偏移”的取回计划。"""
    k_size = archive.shard_size
    s_size = archive.stripe_size
    first_stripe = start // s_size
    last_stripe = (end - 1) // s_size
    plans: list[StripePlan] = []

    for stripe in range(first_stripe, last_stripe + 1):
        stripe_global_lo = stripe * s_size
        stripe_global_hi = min((stripe + 1) * s_size, archive.video_size)
        intersect_lo = max(start, stripe_global_lo)
        intersect_hi = min(end, stripe_global_hi)

        plan = StripePlan(stripe=stripe)
        for k, role in enumerate(("data0", "data1")):
            shard_lo = stripe_global_lo + k * k_size
            shard_hi = min(shard_lo + k_size, stripe_global_hi)
            lo = max(intersect_lo, shard_lo)
            hi = min(intersect_hi, shard_hi)
            if lo < hi:
                plan.needs.append(
                    ShardNeed(
                        ref=ShardRef(stripe, role),
                        req_lo=lo - shard_lo,
                        req_hi=hi - shard_lo,
                    )
                )
        plans.append(plan)
    return plans


class Job:
    """一次取回请求的状态与账本（线程安全）。"""

    def __init__(self, params: RetrievalParams, patches: Optional[PatchStore] = None):
        self.id: str = uuid.uuid4().hex[:12]
        self.params = params
        self.patches = patches  # 可写补片卷；None 表示本次运行不启用补片
        self.status: str = STATUS_PENDING
        self.reason: Optional[str] = None
        self.message: str = ""
        self.created_at: float = time.time()
        self.started_at: Optional[float] = None
        self.finished_at: Optional[float] = None
        self.result_bytes: Optional[bytes] = None
        self.result: Optional[dict[str, Any]] = None

        self._lock = threading.RLock()
        self._seq = 0
        self.reads_issued: int = 0
        self.records: list[dict[str, Any]] = []
        self.rebuilds: list[dict[str, Any]] = []
        self.patch_publishes: list[dict[str, Any]] = []
        self.patch_events: list[dict[str, Any]] = []

    # ---- 状态迁移 ----
    def mark_running(self) -> None:
        with self._lock:
            if self.status == STATUS_PENDING:
                self.status = STATUS_RUNNING
                self.started_at = time.time()

    def fail(self, reason: str, message: str) -> bool:
        """终态化失败；已终态则返回 False（迟到结果不能翻案）。"""
        with self._lock:
            if self.status in (STATUS_READY, STATUS_FAILED):
                return False
            self.status = STATUS_FAILED
            self.reason = reason
            self.message = message
            self.finished_at = time.time()
            return True

    def succeed(self, result_bytes: bytes, sha256_hex: str, source_sha256_hex: str) -> None:
        with self._lock:
            if self.status == STATUS_FAILED:
                return  # 已失败的请求绝不因后续结果变可下载
            self.result_bytes = result_bytes
            self.result = {
                "length": len(result_bytes),
                "sha256": sha256_hex,
                "source_slice_sha256": source_sha256_hex,
                "match_source": sha256_hex == source_sha256_hex,
                "download_url": f"/jobs/{self.id}/download",
            }
            self.status = STATUS_READY
            self.finished_at = time.time()

    # ---- 读片账本 ----
    def begin_read(
        self, ref: ShardRef, purpose: str, delay_ms: int, source: str
    ) -> Optional[dict[str, Any]]:
        """登记一次即将发出的读取并占用一个次数额度。

        返回记录；若任务已终态或额度用尽返回 None（调用方据此失败）。
        """
        with self._lock:
            if self.status != STATUS_RUNNING:
                return None
            if self.reads_issued >= self.params.max_reads:
                return None
            self._seq += 1
            self.reads_issued += 1
            record = {
                "seq": self._seq,
                "ref": ref.key,
                "stripe": ref.stripe,
                "role": ref.role,
                "role_cn": ROLE_CN.get(ref.role, ref.role),
                "purpose": purpose,  # primary | repair
                "source": source,    # archive | patch
                "source_label": SOURCE_LABELS.get(source, source),
                "delay_ms": delay_ms,
                "status": "in_flight",
                "duration_ms": None,
                "sha256": None,
                "digest_ok": None,
                "late_ignored": False,
                "note": "",
                "dispatched_at": time.time(),
                "finished_at": None,
            }
            self.records.append(record)
            return dict(record)

    def finish_read(
        self,
        seq: int,
        *,
        status: str,
        duration_ms: float,
        digest: Optional[str],
        digest_ok: Optional[bool],
        note: str = "",
    ) -> None:
        """读工作线程回填物理结果；若任务已终态则标记为迟到丢弃。"""
        with self._lock:
            for rec in self.records:
                if rec["seq"] != seq:
                    continue
                rec["duration_ms"] = round(duration_ms, 2)
                rec["sha256"] = digest
                rec["digest_ok"] = digest_ok
                rec["finished_at"] = time.time()
                if self.status != STATUS_RUNNING:
                    rec["late_ignored"] = True
                    rec["physical_status"] = status
                    rec["status"] = "late_ignored"
                    rec["note"] = note or "请求已终态，该片迟到，结果已丢弃"
                else:
                    rec["status"] = status
                    rec["note"] = note
                return

    def add_rebuild(self, entry: dict[str, Any]) -> None:
        with self._lock:
            self.rebuilds.append(entry)

    def add_patch_event(self, kind: str, ref: str, message: str, **extra: Any) -> None:
        """记录补片发布失败/补片退回等事件（供任务页显示）。"""
        with self._lock:
            self.patch_events.append(
                {
                    "kind": kind,  # publish_failed | patch_missing | patch_read_error | patch_digest_bad
                    "ref": ref,
                    "message": message,
                    "at": time.time(),
                    **extra,
                }
            )

    def add_patch_publish(self, entry: dict[str, Any]) -> None:
        with self._lock:
            self.patch_publishes.append(dict(entry))

    def elapsed_ms(self) -> float:
        if self.started_at is None:
            return 0.0
        end = self.finished_at or time.time()
        return max(0.0, (end - self.started_at) * 1000.0)

    def to_dict(self) -> dict[str, Any]:
        with self._lock:
            records = [dict(r) for r in self.records]
            rebuilds = [dict(r) for r in self.rebuilds]
            issued = self.reads_issued
            ok_count = sum(1 for r in records if r["status"] == "ok")
            bad_count = sum(
                1 for r in records
                if r["status"] in ("digest_mismatch", "error")
            )
            late_count = sum(1 for r in records if r["late_ignored"])
            return {
                "id": self.id,
                "status": self.status,
                "reason": self.reason,
                "reason_label": REASON_LABELS.get(self.reason or "", "") if self.reason else None,
                "message": self.message,
                "params": asdict(self.params),
                "created_at": self.created_at,
                "started_at": self.started_at,
                "finished_at": self.finished_at,
                "elapsed_ms": round(self.elapsed_ms(), 1),
                "reads_issued": issued,
                "reads_ok": ok_count,
                "reads_digest_bad": bad_count,
                "reads_late_ignored": late_count,
                "reconstruction_count": len(rebuilds),
                "patch_root": str(self.patches.root) if self.patches else None,
                "patch_enabled": bool(self.patches),
                "patch_publishes": [dict(p) for p in self.patch_publishes],
                "patch_events": [dict(e) for e in self.patch_events],
                "records": records,
                "rebuilds": rebuilds,
                "result": dict(self.result) if self.result else None,
            }


class JobStore:
    def __init__(self) -> None:
        self._jobs: dict[str, Job] = {}
        self._lock = threading.Lock()

    def create(self, params: RetrievalParams, patches: Optional[PatchStore] = None) -> Job:
        job = Job(params, patches)
        with self._lock:
            self._jobs[job.id] = job
        return job

    def get(self, job_id: str) -> Optional[Job]:
        with self._lock:
            return self._jobs.get(job_id)

    def recent(self, limit: int = 10) -> list[Job]:
        with self._lock:
            jobs = list(self._jobs.values())
        jobs.sort(key=lambda j: j.created_at, reverse=True)
        return jobs[:limit]


@dataclass
class ReadOutcome:
    seq: int
    key: str
    data: Optional[bytes]
    ok: bool
    digest: Optional[str]
    error: Optional[str] = None
    error_kind: Optional[str] = None


def _read_worker(
    job: Job,
    archive: Archive,
    patches: Optional[PatchStore],
    source: str,
    seq: int,
    ref: ShardRef,
    delay_seconds: float,
    corrupt: bool,
) -> ReadOutcome:
    """在线程池中执行的单次物理读 + 摘要校验。

    ``source`` 为 ``archive`` 时读只读原片；为 ``patch`` 时读已发布补片。
    两条路径都会把读回字节对清单做 SHA-256 校验；补片额外在 PatchStore 内
    先核对一次索引摘要（防止卷内文件被篡改）。模拟损坏对两种来源都生效。
    """
    started = time.monotonic()
    try:
        if source == SOURCE_PATCH:
            if patches is None:
                raise PatchError("missing_patch", f"补片卷未启用，无法读取 {ref.key}")
            if delay_seconds and delay_seconds > 0:
                time.sleep(delay_seconds)
            data = patches.read(ref)
            if corrupt:
                buf = bytearray(data)
                buf[len(buf) // 2] ^= 0xA5
                data = bytes(buf)
        else:
            data = archive.read_shard(
                ref, delay_seconds=delay_seconds, corrupt=corrupt
            )
        duration_ms = (time.monotonic() - started) * 1000.0
        digest = sha256_bytes(data)
        ok = archive.verify_digest(ref, data)
        job.finish_read(
            seq,
            status="ok" if ok else "digest_mismatch",
            duration_ms=duration_ms,
            digest=digest,
            digest_ok=ok,
            note="" if ok else "片摘要与清单不符，判定为坏片",
        )
        return ReadOutcome(seq=seq, key=ref.key, data=data, ok=ok, digest=digest)
    except PatchError as exc:
        duration_ms = (time.monotonic() - started) * 1000.0
        job.finish_read(
            seq,
            status="error",
            duration_ms=duration_ms,
            digest=None,
            digest_ok=False,
            note=exc.message,
        )
        return ReadOutcome(
            seq=seq, key=ref.key, data=None, ok=False, digest=None,
            error=exc.message, error_kind=exc.reason,
        )
    except Exception as exc:  # noqa: BLE001 - 任何读异常都要回传为任务失败
        duration_ms = (time.monotonic() - started) * 1000.0
        logger.exception("shard read failed: %s", ref.key)
        job.finish_read(
            seq,
            status="error",
            duration_ms=duration_ms,
            digest=None,
            digest_ok=False,
            note=f"{type(exc).__name__}: {exc}",
        )
        return ReadOutcome(
            seq=seq, key=ref.key, data=None, ok=False, digest=None, error=str(exc)
        )


_PATCH_ERROR_KINDS = {"missing_patch", "patch_read_error", "patch_digest_bad"}


def _pick_source(job: Job, ref: ShardRef) -> str:
    """发读时确定片来源。

    优先沿用任务开始时记录的来源；若当时没有记录（例如修复配料片），
    则在发读时选“此刻已发布”的补片。任务开始时记为 ``archive`` 的片
    即使中途出现补片也仍读归档（“在途取回沿用任务开始时的片来源”）。
    """
    pinned = job.params.shard_sources.get(ref.key)
    if pinned is not None:
        return pinned
    if job.patches is not None and job.patches.has(ref):
        return SOURCE_PATCH
    return SOURCE_ARCHIVE


def _issue_and_wait(
    job: Job,
    archive: Archive,
    ref: ShardRef,
    purpose: str,
    deadline_mono: float,
    *,
    force_source: Optional[str] = None,
    allow_patch_fallback: bool = True,
) -> Optional[ReadOutcome]:
    """发出一次读（占额度）并在时限内等待结果。

    返回 None 表示任务已被置为失败（超时/额度/终态），调用方应立即停止。
    补片读取失败（缺片/读取错误/摘要不符）时记录补片事件，并在额度与时限
    允许时退回归档原片重读一次（这次重读同样计数）。
    """
    source = force_source or _pick_source(job, ref)
    if source == SOURCE_PATCH and (job.patches is None or not job.patches.has(ref)):
        job.add_patch_event(
            "patch_missing",
            ref.key,
            f"任务选定的补片 {ref.key} 已不存在（可能已被移除），改用归档原片",
        )
        source = SOURCE_ARCHIVE

    delay_ms = job.params.delay_ms if job.params.delay_ref == ref.key else 0
    record = job.begin_read(ref, purpose, delay_ms, source)
    if record is None:
        if job.status == STATUS_RUNNING:
            job.fail(
                "quota",
                f"读片次数上限 {job.params.max_reads} 已用尽，无法发出读取 {ref.key}"
                f"（已实发 {job.reads_issued} 片）",
            )
        return None

    remaining = deadline_mono - time.monotonic()
    if remaining <= 0:
        job.fail(
            "timeout",
            f"已超过取回时限 {job.params.time_limit:g} 秒，{ref.key} 的读取未能在时限内发出/返回",
        )
        return None

    future: Future[ReadOutcome] = _READ_POOL.submit(
        _read_worker,
        job,
        archive,
        job.patches,
        source,
        record["seq"],
        ref,
        delay_ms / 1000.0,
        job.params.is_corrupt_target(ref),
    )

    try:
        outcome = future.result(timeout=remaining)
    except FuturesTimeout:
        # 不取消底层读：让它跑完，finish_read 会把它记为 late_ignored。
        job.fail(
            "timeout",
            f"等待 {ref.key} 返回超过取回时限；该读取已发出并计入次数，"
            "迟到结果将被丢弃，请求不可下载",
        )
        return None

    if outcome.error is not None:
        if source == SOURCE_PATCH and outcome.error_kind in _PATCH_ERROR_KINDS:
            job.add_patch_event(
                outcome.error_kind or "patch_read_error",
                ref.key,
                f"补片 {ref.key} 不可用（{outcome.error}），退回归档原片重读",
                seq=record["seq"],
            )
            if allow_patch_fallback and job.status == STATUS_RUNNING:
                return _issue_and_wait(
                    job, archive, ref, purpose, deadline_mono,
                    force_source=SOURCE_ARCHIVE, allow_patch_fallback=False,
                )
            return None
        job.fail("read_error", f"读取 {ref.key} 失败：{outcome.error}")
        return None
    return outcome


def _repair_stripe(
    job: Job,
    archive: Archive,
    plan: StripePlan,
    missing_k: int,
    verified: dict[str, bytes],
    deadline_mono: float,
) -> Optional[bytes]:
    """用同条带另外两片 XOR 重建缺失的数据片，并校验重建摘要。"""
    missing_ref = ShardRef(plan.stripe, f"data{missing_k}")
    other_k = 1 - missing_k
    other_ref = ShardRef(plan.stripe, f"data{other_k}")
    parity_ref = ShardRef(plan.stripe, "parity")

    ingredients: dict[str, bytes] = {}
    for ref in (other_ref, parity_ref):
        if ref.key in verified:
            ingredients[ref.key] = verified[ref.key]
            continue
        outcome = _issue_and_wait(job, archive, ref, "repair", deadline_mono)
        if outcome is None:
            return None
        if not outcome.ok or outcome.data is None:
            job.fail(
                "unrecoverable",
                f"重建 {missing_ref.key} 还需 {ref.key}，但该片摘要校验失败，"
                "2 数据 + 1 XOR 体制下无法重建",
            )
            return None
        ingredients[ref.key] = outcome.data
        verified[ref.key] = outcome.data

    other_data = ingredients[other_ref.key]
    parity = ingredients[parity_ref.key]
    rebuilt = xor_bytes(other_data, parity)

    digest = sha256_bytes(rebuilt)
    expected = archive.expected_digest(missing_ref)
    digest_ok = digest == expected
    job.add_rebuild(
        {
            "seq": len(job.rebuilds) + 1,
            "ref": missing_ref.key,
            "stripe": plan.stripe,
            "role": missing_ref.role,
            "role_cn": ROLE_CN[missing_ref.role],
            "inputs": [other_ref.key, parity_ref.key],
            "method": f"{other_ref.key} XOR {parity_ref.key}",
            "sha256": digest,
            "expected_sha256": expected,
            "digest_ok": digest_ok,
            "at": time.time(),
        }
    )
    if not digest_ok:
        job.add_patch_event(
            "verify_failed",
            missing_ref.key,
            f"XOR 重建片 {missing_ref.key} 的摘要 {digest[:16]}… 与清单不符，未发布",
            seq=len(job.rebuilds),
        )
        job.fail(
            "verify_failed",
            f"XOR 重建片 {missing_ref.key} 的摘要 {digest[:16]}… 与清单不符",
        )
        return None

    # 重建片验过摘要后，原子发布到独立可写补片卷；发布失败不使本任务失败，
    # 但必须记录原因，并保留此前已发布的补片。
    if job.patches is not None:
        try:
            entry = job.patches.publish(
                missing_ref,
                rebuilt,
                expected_sha256=expected,
                source_refs=[other_ref.key, parity_ref.key],
                job_id=job.id,
                archive_root=str(archive.root),
            )
            job.add_patch_publish(entry)
        except PatchError as exc:
            job.add_patch_event(
                "publish_failed",
                missing_ref.key,
                f"重建片 {missing_ref.key} 验证通过但发布失败：{exc.message}；"
                "此前已发布的补片保留，本次结果仍可交付",
                seq=len(job.rebuilds),
            )
            logger.warning("job %s 发布补片 %s 失败: %s", job.id, missing_ref.key, exc.message)
        except Exception as exc:  # noqa: BLE001 - 发布任何异常都只记录，不影响取回
            job.add_patch_event(
                "publish_failed",
                missing_ref.key,
                f"重建片 {missing_ref.key} 发布异常：{type(exc).__name__}: {exc}；"
                "此前已发布的补片保留",
                seq=len(job.rebuilds),
            )
            logger.exception("job %s 发布补片异常", job.id)

    logger.info("job %s rebuilt %s successfully", job.id, missing_ref.key)
    return rebuilt


def _execute(job: Job, archive: Archive) -> None:
    job.mark_running()
    started_mono = time.monotonic()
    deadline_mono = started_mono + job.params.time_limit

    try:
        plans = build_plan(archive, job.params.start, job.params.end)
        verified: dict[str, bytes] = {}

        # 按条带、按数据片顺序取回必需原片；坏片立即在额度内重建。
        for plan in plans:
            if job.status != STATUS_RUNNING:
                return
            for need in plan.needs:
                ref = need.ref
                key = ref.key
                if key in verified:
                    continue

                outcome = _issue_and_wait(job, archive, ref, "primary", deadline_mono)
                if outcome is None:
                    return  # 失败原因已写入 job
                if outcome.ok and outcome.data is not None:
                    verified[key] = outcome.data
                    continue

                # 原片摘要不符（模拟损坏）：走 XOR 重建。
                missing_k = 0 if ref.role == "data0" else 1
                rebuilt = _repair_stripe(job, archive, plan, missing_k, verified, deadline_mono)
                if rebuilt is None:
                    return
                verified[key] = rebuilt

        if job.status != STATUS_RUNNING:
            return

        # 组装请求区间的完整字节（按片内偏移拷贝）。
        result = bytearray(job.params.length)
        for plan in plans:
            for need in plan.needs:
                shard_data = verified[need.ref.key]
                k_offset = 0 if need.ref.role == "data0" else archive.shard_size
                shard_global_start = plan.stripe * archive.stripe_size + k_offset
                dst = shard_global_start + need.req_lo - job.params.start
                src_lo = need.req_lo
                src_hi = need.req_hi
                result[dst : dst + (src_hi - src_lo)] = shard_data[src_lo:src_hi]

        result_bytes = bytes(result)
        result_sha = sha256_bytes(result_bytes)
        source_sha = archive.source_slice_digest(job.params.start, job.params.end)

        if result_sha != source_sha:
            job.fail(
                "verify_failed",
                "组装结果与只读原片对应区间的 SHA-256 不一致，拒绝交付",
            )
            return

        job.succeed(result_bytes, result_sha, source_sha)
        logger.info(
            "job %s ready: range=[%d,%d) reads=%d elapsed=%.0fms",
            job.id,
            job.params.start,
            job.params.end,
            job.reads_issued,
            job.elapsed_ms(),
        )
    except Exception as exc:  # noqa: BLE001 - 兜底，保证任务一定进入终态
        logger.exception("job %s crashed", job.id)
        job.fail("internal", f"引擎异常：{type(exc).__name__}: {exc}")


def run_job(job: Job, archive: Archive) -> None:
    """后台线程入口。"""
    _execute(job, archive)
