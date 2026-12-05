"""引擎直连自测：用小型临时归档验证跨条带、重建、限额、迟到语义。

运行：python3 -m unittest discover -s tests -v
"""
from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from app.archive_builder import build_archive
from app.engine import Job, JobStore, RetrievalParams, run_job
from app.storage import Archive, ShardRef, sha256_bytes


class EngineTestBase(unittest.TestCase):
    SHARD = 1024
    STRIPES = 4

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "archive"
        build_archive(self.root, shard_size=self.SHARD, stripe_count=self.STRIPES)
        self.archive = Archive(self.root)
        self.store = JobStore()
        self.S = 2 * self.SHARD
        self.V = self.STRIPES * self.S

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def execute_job(self, params: RetrievalParams) -> Job:
        job = self.store.create(params)
        run_job(job, self.archive)
        return job

    def params(self, **kw) -> RetrievalParams:
        defaults = dict(
            start=0, end=self.SHARD, time_limit=5.0, max_reads=12,
            delay_ref=None, delay_ms=0, corrupt_ref=None,
        )
        defaults.update(kw)
        return RetrievalParams(**defaults)

    def source_slice(self, start: int, end: int) -> bytes:
        return self.archive.read_source_slice(start, end)


class TestCrossStrip(EngineTestBase):
    def test_cross_strip_six_shards(self) -> None:
        # start = 片边界（条带0 data1 起点），end = 条带3 data0 末尾
        start, end = self.SHARD, 3 * self.S + self.SHARD
        job = self.execute_job(self.params(start=start, end=end))
        d = job.to_dict()
        self.assertEqual("ready", d["status"], msg=d.get("message"))
        self.assertEqual(6, d["reads_issued"])
        self.assertEqual(
            ["0:data1", "1:data0", "1:data1", "2:data0", "2:data1", "3:data0"],
            [r["ref"] for r in d["records"]],
        )
        self.assertEqual(0, d["reconstruction_count"])
        self.assertTrue(all(r["digest_ok"] for r in d["records"]))
        self.assertEqual(job.result_bytes, self.source_slice(start, end))
        self.assertEqual(sha256_bytes(job.result_bytes), d["result"]["sha256"])


class TestRebuild(EngineTestBase):
    def test_corrupt_data_shard_rebuilt(self) -> None:
        stripe = 2
        start, end = stripe * self.S, stripe * self.S + self.SHARD
        job = self.execute_job(self.params(start=start, end=end, max_reads=4,
                                   corrupt_ref=f"{stripe}:data0"))
        d = job.to_dict()
        self.assertEqual("ready", d["status"], msg=d.get("message"))
        self.assertEqual(3, d["reads_issued"])
        self.assertEqual(
            [f"{stripe}:data0", f"{stripe}:data1", f"{stripe}:parity"],
            [r["ref"] for r in d["records"]],
        )
        self.assertEqual("digest_mismatch", d["records"][0]["status"])
        self.assertEqual(1, d["reconstruction_count"])
        rb = d["rebuilds"][0]
        self.assertTrue(rb["digest_ok"])
        self.assertEqual(rb["sha256"], self.archive.expected_digest(ShardRef(stripe, "data0")))
        self.assertEqual(job.result_bytes, self.source_slice(start, end))
        # 下载闸门
        self.assertIsNotNone(job.result_bytes)


class TestQuota(EngineTestBase):
    def test_quota_blocks_repair(self) -> None:
        stripe = 2
        start, end = stripe * self.S, stripe * self.S + self.SHARD
        job = self.execute_job(self.params(start=start, end=end, max_reads=2,
                                   corrupt_ref=f"{stripe}:data0"))
        d = job.to_dict()
        self.assertEqual("failed", d["status"])
        self.assertEqual("quota", d["reason"])
        self.assertEqual(2, d["reads_issued"])
        self.assertIsNone(job.result_bytes)

    def test_quota_below_primary_count(self) -> None:
        # 跨 3 个条带满覆盖需要 6 个原片，上限 3：发出 3 片后无法取齐
        start, end = 0, 3 * self.S
        job = self.execute_job(self.params(start=start, end=end, max_reads=3))
        d = job.to_dict()
        self.assertEqual("failed", d["status"])
        self.assertEqual("quota", d["reason"])
        self.assertEqual(3, d["reads_issued"])


class TestDeadlineLate(EngineTestBase):
    def test_timeout_then_late_shard_ignored(self) -> None:
        stripe = 3
        ref = f"{stripe}:data0"
        start, end = stripe * self.S, stripe * self.S + self.SHARD
        job = self.execute_job(self.params(start=start, end=end, time_limit=0.1,
                                   max_reads=4, delay_ref=ref, delay_ms=400))
        d = job.to_dict()
        self.assertEqual("failed", d["status"])
        self.assertEqual("timeout", d["reason"])
        self.assertEqual(1, d["reads_issued"])

        # 等待被放弃的延迟读在后台跑完并回填迟到标记
        deadline = time.monotonic() + 5
        late = False
        while time.monotonic() < deadline:
            d = job.to_dict()
            if any(r["late_ignored"] for r in d["records"]):
                late = True
                break
            time.sleep(0.05)
        self.assertTrue(late, "迟到读未被标记 late_ignored")
        d = job.to_dict()
        self.assertEqual("failed", d["status"])
        self.assertEqual("timeout", d["reason"])
        self.assertEqual(1, d["reads_issued"])
        self.assertIsNone(job.result_bytes)


class TestParamValidation(unittest.TestCase):
    def test_from_mapping_rejects_bad(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "archive"
            build_archive(root, shard_size=512, stripe_count=2)
            archive = Archive(root)
            with self.assertRaises(ValueError):
                RetrievalParams.from_mapping(
                    {"start": "10", "end": "5", "time_limit": "1"}, archive)
            with self.assertRaises(ValueError):
                RetrievalParams.from_mapping(
                    {"start": "0", "end": "999999", "time_limit": "1"}, archive)
            with self.assertRaises(ValueError):
                RetrievalParams.from_mapping(
                    {"start": "0", "end": "10", "time_limit": "1", "max_reads": "0"},
                    archive)
            with self.assertRaises(ValueError):
                RetrievalParams.from_mapping(
                    {"start": "0", "end": "10", "time_limit": "1", "corrupt_ref": "x:data0"},
                    archive)

    def test_defaults_ok(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "archive"
            build_archive(root, shard_size=512, stripe_count=2)
            archive = Archive(root)
            p = RetrievalParams.from_mapping({"start": "0", "end": "512"}, archive)
            self.assertEqual(5.0, p.time_limit)
            self.assertEqual(8, p.max_reads)


if __name__ == "__main__":
    unittest.main(verbosity=2)
