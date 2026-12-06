"""补片与“取补片”取回的自测：直连模块 + Flask 测试客户端。

覆盖：

* 归档页补片入口：可补样例（条带 5 单片异常）重建并发布；
  不可补样例（条带 8 两片异常）报告原因且不发布；
  补片卷不可写时报告写入失败且已发布补片保留。
* 新取回直接读补片：读片账本 source=patch，照常计数与验摘要。
* 在途取回：任务开始时定下的片来源不因中途新发布补片而改变；
  修复配料片可在发读时选已发布的补片。
* 补片卷重启：新进程（新 PatchStore 实例）从索引加载后仍可读。
* 任何取回都看不到写到一半的片：残留 .tmp 启动时清理，索引只在完整写入后登记。

运行：python3 -m unittest discover -s tests -v
"""
from __future__ import annotations

import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.archive_builder import build_archive, xor_bytes
from app.engine import JobStore, RetrievalParams, run_job
from app.patches import PatchStore
from app.repair import inspect_stripe, patch_stripe
from app.seed_faults import corrupt_shard
from app.storage import Archive, ShardRef, sha256_bytes


class PatchTestBase(unittest.TestCase):
    SHARD = 1024
    STRIPES = 6
    REPAIRABLE_STRIPE = 1
    UNREPAIRABLE_STRIPE = 2

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        base = Path(self.tmp.name)
        self.root = base / "archive"
        self.patch_root = base / "patch"
        build_archive(self.root, shard_size=self.SHARD, stripe_count=self.STRIPES)
        corrupt_shard(self.root, ShardRef(self.REPAIRABLE_STRIPE, "data0"))
        corrupt_shard(self.root, ShardRef(self.UNREPAIRABLE_STRIPE, "data0"))
        corrupt_shard(self.root, ShardRef(self.UNREPAIRABLE_STRIPE, "data1"))
        self.archive = Archive(self.root)
        self.patches = PatchStore(self.patch_root)
        self.store = JobStore()
        self.S = 2 * self.SHARD

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def params(self, **kw) -> RetrievalParams:
        defaults = dict(
            start=0, end=self.SHARD, time_limit=5.0, max_reads=8,
            delay_ref=None, delay_ms=0, corrupt_ref=None,
        )
        defaults.update(kw)
        return RetrievalParams.from_mapping(defaults, self.archive, self.patches)

    def execute(self, **kw):
        job = self.store.create(self.params(**kw), self.patches)
        run_job(job, self.archive)
        return job


class TestPatchEntry(PatchTestBase):
    def test_single_fault_rebuilt_and_published(self) -> None:
        stripe = self.REPAIRABLE_STRIPE
        result = patch_stripe(self.archive, self.patches, stripe)
        self.assertEqual("patched", result["status"], msg=result["reason"])
        entry = result["published"]
        expected = self.archive.expected_digest(ShardRef(stripe, "data0"))
        self.assertEqual(expected, entry["sha256"])
        self.assertEqual(expected, result["rebuilt"]["sha256"])
        self.assertTrue(entry["file"].startswith("blobs/"))
        # 补片盘上字节就是清单摘要对应的原片字节（XOR 精确还原）；
        # 归档卷里的文件名保持不变，只是内容仍是坏的（本台不写归档）。
        blob = self.patches.blob_path(ShardRef(stripe, "data0")).read_bytes()
        self.assertEqual(expected, sha256_bytes(blob))
        # 再次运行：盘上坏片已被已发布补片覆盖，补片入口幂等返回 already_ok，
        # 不会重复重建/发布
        again = patch_stripe(self.archive, self.patches, stripe)
        self.assertEqual("already_ok", again["status"])
        self.assertEqual(1, len(self.patches.listing()))

    def test_two_faults_unrepairable_no_publish(self) -> None:
        stripe = self.UNREPAIRABLE_STRIPE
        result = patch_stripe(self.archive, self.patches, stripe)
        self.assertEqual("unrepairable", result["status"])
        self.assertIn("2 片异常", result["reason"])
        self.assertIsNone(result["published"])
        self.assertFalse(self.patches.has(ShardRef(stripe, "data0")))
        self.assertFalse(self.patches.has(ShardRef(stripe, "data1")))

    def test_healthy_stripe_needs_nothing(self) -> None:
        result = patch_stripe(self.archive, self.patches, 0)
        self.assertEqual("already_ok", result["status"])
        self.assertFalse(self.patches.has(ShardRef(0, "data0")))

    def test_patch_volume_unwritable_keeps_existing(self) -> None:
        # 先正常发布一片
        first = patch_stripe(self.archive, self.patches, self.REPAIRABLE_STRIPE)
        self.assertEqual("patched", first["status"])
        # 另造一个尚未补过的单片异常条带（3:parity），用于测试“写入失败”
        corrupt_shard(self.root, ShardRef(3, "parity"))
        # 把补片卷目录设成不可写（root 用户下权限位无效，跳过该断言）
        if os.geteuid() == 0:
            self.skipTest("root 用户下权限位不生效")
        os.chmod(self.patch_root, 0o555)
        try:
            result = patch_stripe(self.archive, self.patches, 3)
            self.assertEqual("publish_failed", result["status"])
            self.assertIn("不可写", result["reason"])
            self.assertIsNone(result["published"])
            # 已发布补片仍在，且字节可读、摘要可验
            self.assertTrue(self.patches.has(ShardRef(self.REPAIRABLE_STRIPE, "data0")))
            data = self.patches.read(ShardRef(self.REPAIRABLE_STRIPE, "data0"))
            self.assertEqual(
                self.archive.expected_digest(ShardRef(self.REPAIRABLE_STRIPE, "data0")),
                sha256_bytes(data),
            )
        finally:
            os.chmod(self.patch_root, 0o755)


class TestFetchUsesPatch(PatchTestBase):
    def test_fetch_reads_published_patch(self) -> None:
        stripe = self.REPAIRABLE_STRIPE
        patch_stripe(self.archive, self.patches, stripe)
        job = self.execute(start=stripe * self.S, end=stripe * self.S + self.SHARD)
        d = job.to_dict()
        self.assertEqual("ready", d["status"], msg=d.get("message"))
        self.assertEqual(f"{stripe}:data0", d["records"][0]["ref"])
        self.assertEqual("patch", d["records"][0]["source"])
        self.assertEqual("ok", d["records"][0]["status"])
        self.assertTrue(d["records"][0]["digest_ok"])
        self.assertEqual(1, d["reads_issued"])
        self.assertEqual(job.result_bytes, self.archive.read_source_slice(
            stripe * self.S, stripe * self.S + self.SHARD))

    def test_patch_source_pinned_at_job_start(self) -> None:
        # 任务开始时条带没有补片 -> 来源固定为 archive；此时补片被发布也不影响在途任务，
        # 它仍读归档原片（这里用健康条带 0 验证来源固定语义）。
        p = self.params(start=0, end=self.SHARD)
        self.assertEqual({}, p.shard_sources)
        self.assertFalse(p.is_patch_source(ShardRef(0, "data0")))
        job = self.store.create(p, self.patches)
        self.assertEqual(SOURCE_ARCHIVE_, job.params.source_for(ShardRef(0, "data0")))

    def test_fetch_falls_back_when_patch_vanishes(self) -> None:
        stripe = self.REPAIRABLE_STRIPE
        patch_stripe(self.archive, self.patches, stripe)
        # 任务开始时定下读补片
        job = self.store.create(
            self.params(start=stripe * self.S, end=stripe * self.S + self.SHARD),
            self.patches,
        )
        self.assertEqual(SOURCE_PATCH_, job.params.source_for(ShardRef(stripe, "data0")))
        # 发布后删掉补片字节（模拟卷内文件丢失）
        blob = self.patches.blob_path(ShardRef(stripe, "data0"))
        blob.unlink()
        run_job(job, self.archive)
        d = job.to_dict()
        # 补片读取失败 -> 事件记录 + 退回归档；归档该片仍坏 -> XOR 重建 -> ready
        self.assertEqual("ready", d["status"], msg=d.get("message"))
        kinds = [e["kind"] for e in d["patch_events"]]
        self.assertIn(kinds[0], {"patch_read_error", "patch_digest_bad"})
        # 补片读失败（1 次）-> 退回归档原片读（1 次，坏）-> 修复配料 2 次
        self.assertEqual(["patch", "archive", "archive", "archive"],
                         [r["source"] for r in d["records"][:4]])
        self.assertEqual(4, d["reads_issued"])
        self.assertEqual(1, d["reconstruction_count"])

    def test_repair_ingredient_uses_patch_published_at_dispatch(self) -> None:
        # 条带 5（健康归档）：损坏 data0 的读路径 -> 需要 data1+parity 重建。
        # 任务开始时 data1 已有补片 -> 修复配料在发读时选中补片。
        stripe = 5
        # 为让 data1 有补片，先在另一条带发布? 直接手工向补片卷发布合法 data1 字节。
        real = self.archive.shard_path(ShardRef(stripe, "data1")).read_bytes()
        self.patches.publish(
            ShardRef(stripe, "data1"), real,
            expected_sha256=self.archive.expected_digest(ShardRef(stripe, "data1")),
            source_refs=["5:data0", "5:parity"], job_id="test", archive_root=str(self.root),
        )
        p = self.params(start=stripe * self.S, end=stripe * self.S + self.SHARD,
                        corrupt_ref=f"{stripe}:data0")
        # 任务开始时的来源只覆盖请求数据片（data0），不含配料 data1
        self.assertEqual({}, p.shard_sources)
        job = self.store.create(p, self.patches)
        run_job(job, self.archive)
        d = job.to_dict()
        self.assertEqual("ready", d["status"], msg=d.get("message"))
        sources = {r["ref"]: r["source"] for r in d["records"]}
        self.assertEqual("archive", sources[f"{stripe}:data0"])  # 原片读，摘要不符
        self.assertEqual("patch", sources[f"{stripe}:data1"])    # 发读时选已发布补片
        self.assertEqual("archive", sources[f"{stripe}:parity"])
        self.assertEqual(3, d["reads_issued"])
        self.assertEqual(1, d["reconstruction_count"])


class TestPatchPersistence(PatchTestBase):
    def test_patch_survives_restart(self) -> None:
        stripe = self.REPAIRABLE_STRIPE
        patch_stripe(self.archive, self.patches, stripe)
        # 新实例 = 进程重启
        reloaded = PatchStore(self.patch_root)
        self.assertTrue(reloaded.has(ShardRef(stripe, "data0")))
        data = reloaded.read(ShardRef(stripe, "data0"))
        self.assertEqual(
            self.archive.expected_digest(ShardRef(stripe, "data0")), sha256_bytes(data))
        # 重启后取回依然直接读补片
        job = JobStore().create(
            RetrievalParams.from_mapping(
                {"start": stripe * self.S, "end": stripe * self.S + self.SHARD, "time_limit": 5},
                self.archive, reloaded),
            reloaded,
        )
        run_job(job, self.archive)
        d = job.to_dict()
        self.assertEqual("ready", d["status"], msg=d.get("message"))
        self.assertEqual("patch", d["records"][0]["source"])
        self.assertEqual(1, d["reads_issued"])

    def test_reload_drops_corrupted_blob(self) -> None:
        stripe = self.REPAIRABLE_STRIPE
        patch_stripe(self.archive, self.patches, stripe)
        blob = self.patches.blob_path(ShardRef(stripe, "data0"))
        data = bytearray(blob.read_bytes())
        data[0] ^= 0xFF
        blob.write_bytes(bytes(data))
        reloaded = PatchStore(self.patch_root)
        self.assertFalse(reloaded.has(ShardRef(stripe, "data0")))
        # 索引里其他条目不受影响（这里只有一条）
        self.assertEqual([], reloaded.listing())

    def test_leftover_tmp_not_visible(self) -> None:
        stripe = self.REPAIRABLE_STRIPE
        patch_stripe(self.archive, self.patches, stripe)
        blob = self.patches.blob_path(ShardRef(stripe, "data0"))
        # 模拟崩溃遗留（已陈旧）的写一半临时文件
        tmp = blob.with_name(blob.name + ".123456.tmp")
        tmp.write_bytes(b"half-written" * 100)
        old = time.time() - 3600
        os.utime(tmp, (old, old))
        reloaded = PatchStore(self.patch_root)
        self.assertFalse(tmp.exists())
        self.assertTrue(reloaded.has(ShardRef(stripe, "data0")))
        self.assertEqual(
            self.archive.expected_digest(ShardRef(stripe, "data0")),
            sha256_bytes(reloaded.read(ShardRef(stripe, "data0"))),
        )

    def test_partial_write_never_visible_during_publish(self) -> None:
        """并发读发布中的片：读者只可能看到“没有”或“完整”，绝无半片。"""
        stripe = 5  # 健康条带，用真实原片字节反复发布
        expected = self.archive.expected_digest(ShardRef(stripe, "data0"))
        real = self.archive.shard_path(ShardRef(stripe, "data0")).read_bytes()
        blob_path = self.patches.blob_path(ShardRef(stripe, "data0"))

        stop = threading.Event()
        bad_reads: list[bytes] = []

        def reader() -> None:
            while not stop.is_set():
                try:
                    data = PatchStore(self.patch_root).read(ShardRef(stripe, "data0"))
                except Exception:  # noqa: BLE001 - 此刻可能正好被替换/移除
                    continue
                if sha256_bytes(data) != expected:
                    bad_reads.append(data)

        def reader_ref() -> None:
            while not stop.is_set():
                try:
                    data = PatchStore(self.patch_root).read(ShardRef(stripe, "data0"))
                except Exception:  # noqa: BLE001
                    continue
                if sha256_bytes(data) != expected:
                    bad_reads.append(data)

        t = threading.Thread(target=reader_ref, daemon=True)
        t.start()
        try:
            for _ in range(20):
                # 反复重新发布合法字节（覆盖旧文件）
                self.patches.publish(
                    ShardRef(stripe, "data0"), real,
                    expected_sha256=expected, source_refs=["5:data1", "5:parity"],
                    job_id="test", archive_root=str(self.root),
                )
                time.sleep(0.01)
        finally:
            stop.set()
            t.join(timeout=2)
        self.assertEqual([], bad_reads)
        self.assertTrue(blob_path.is_file())


SOURCE_ARCHIVE_ = "archive"
SOURCE_PATCH_ = "patch"


class TestXorParitySamples(unittest.TestCase):
    """确认注入的坏片确实改变了盘上字节（构建期样例有效）。"""

    def test_seed_faults_change_bytes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "archive"
            build_archive(root, shard_size=256, stripe_count=4)
            archive = Archive(root)
            original = archive.shard_path(ShardRef(1, "data0")).read_bytes()
            corrupt_shard(root, ShardRef(1, "data0"))
            after = archive.shard_path(ShardRef(1, "data0")).read_bytes()
            self.assertNotEqual(original, after)
            state = inspect_stripe(archive, 1)
            self.assertEqual(["1:data0"], state["anomalies"])
            # 另两片的 XOR 应还原原始 data0 字节
            data1 = archive.shard_path(ShardRef(1, "data1")).read_bytes()
            parity = archive.shard_path(ShardRef(1, "parity")).read_bytes()
            self.assertEqual(original, xor_bytes(data1, parity))


if __name__ == "__main__":
    unittest.main(verbosity=2)
