#!/usr/bin/env python3
"""冷库取回台端到端自测（仅用 Python 标准库）。

覆盖交付要求的三类核心场景 + 迟到片语义：

  A. 跨条带读取：区间跨越 4 个条带、恰好 6 个数据片，全部原片摘要通过，
     下载字节与任务结果摘要一致（引擎同时与只读原片区间比对）。
  B. 坏片重建：仅取条带 5 的 data0，注入损坏 -> 原片摘要不符 ->
     补读 data1 + parity，XOR 重建并通过摘要；总实发 3 读。
  C. 限额失败：同场景把上限设为 2 -> 发出原片 + 1 片修复读后额度耗尽，
     任务 failed/quota，下载接口 409。
  D. 时限 + 迟到片：条带 7 data0 延迟 2s、时限 1s -> failed/timeout；
     等迟到读回填后，任务仍 failed、下载仍 409、读片数不再增加。
  E. 参数校验：非法区间 POST /api/jobs 返回 400。
  F. 补片入口：条带 5（单片异常）重建并发布；条带 8（两片异常）报告原因不发布；
     新取回直接读已发布补片、照常计次与验摘要；不可补条带取回明确失败。

注意：F 场景依赖镜像构建期放置的坏片样例（``app.seed_faults``）；本地裸跑请先执行
``python3 -m app.seed_faults --root archive``。重复运行 F3 会幂等返回 already_ok。

用法：
    python3 scripts/selftest.py [BASE_URL]
    BASE_URL 也可用环境变量；默认 http://localhost:8080（docker compose 映射口）。
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Optional

BASE = os.environ.get("BASE_URL", sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8080").rstrip("/")

PASS = 0
FAIL = 0
FAILURES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        FAILURES.append(f"{name} :: {detail}")
        print(f"  [FAIL] {name} -- {detail}")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, hdrs, newurl):  # noqa: ANN001
        return None


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirect)


def http_request(method: str, path: str, body: Optional[dict[str, Any]] = None,
                 timeout: float = 15.0, follow: bool = True,
                 form: bool = False) -> tuple[int, dict[str, str], bytes]:
    url = BASE + path
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        if form:
            data = urllib.parse.urlencode(body).encode("utf-8")
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        else:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    opener = urllib.request.urlopen if follow else _NO_REDIRECT_OPENER.open
    try:
        with opener(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers or {}), exc.read()


def json_request(method: str, path: str, body: Optional[dict[str, Any]] = None,
                 timeout: float = 15.0) -> tuple[int, Any]:
    status, _headers, raw = http_request(method, path, body, timeout=timeout)
    try:
        return status, json.loads(raw.decode("utf-8")) if raw else None
    except json.JSONDecodeError:
        return status, {"_raw": raw[:300].decode("utf-8", "replace")}


def create_job(params: dict[str, Any]) -> str:
    status, payload = json_request("POST", "/api/jobs", params)
    if status != 201 or not payload.get("job_id"):
        raise RuntimeError(f"创建任务失败 HTTP {status}: {payload}")
    return payload["job_id"]


def wait_job(job_id: str, timeout_s: float = 30.0,
             terminal: tuple[str, ...] = ("ready", "failed")) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        status, job = json_request("GET", f"/api/jobs/{job_id}")
        if status != 200:
            raise RuntimeError(f"轮询任务失败 HTTP {status}: {job}")
        last = job
        if job.get("status") in terminal:
            return job
        time.sleep(0.2)
    raise AssertionError(f"任务 {job_id} 在 {timeout_s}s 内未终态，最后状态: {json.dumps(last, ensure_ascii=False)[:800]}")


def patch_stripe(stripe: int) -> tuple[int, Any]:
    return json_request("POST", f"/api/stripes/{stripe}/patch")


def download(job_id: str) -> tuple[int, bytes, dict[str, str]]:
    status, headers, raw = http_request("GET", f"/jobs/{job_id}/download", timeout=20)
    return status, raw, headers


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def main() -> int:
    print(f"=== 冷库取回台自测  BASE={BASE}  时间={time.strftime('%Y-%m-%d %H:%M:%S')} ===")

    # ---- 0. 健康检查 / 归档信息 / 首页 ----
    print("\n[0] 基础端点")
    status, health = json_request("GET", "/api/health")
    check("GET /api/health -> 200", status == 200 and health.get("ok") is True, f"status={status} body={health}")

    status, arch = json_request("GET", "/api/archive")
    check("GET /api/archive -> 200", status == 200, f"status={status}")
    if status != 200:
        print("归档信息不可用，终止自测")
        return 2

    K = int(arch["shard_size"])
    S = int(arch["stripe_size"])
    N = int(arch["stripe_count"])
    V = int(arch["video_size"])
    shard_list = arch["shards"]
    shards = {s["key"]: s for s in shard_list}
    check("归档几何: 片长 64KiB / 条带=2片 / 录像=N*2*K",
          K == 65536 and S == 2 * K and V == N * 2 * K,
          f"K={K} S={S} N={N} V={V}")
    check("片清单数量 = 3*N 且每片有 sha256",
          len(shard_list) == 3 * N and all(len(s.get("sha256", "")) == 64 for s in shard_list),
          f"shards={len(shard_list)}")

    status, _h, index_html = http_request("GET", "/")
    check("GET / 取回页 -> 200 且含表单", status == 200 and "字节区间" in index_html.decode("utf-8", "replace"),
          f"status={status}")
    status, _h, arch_html = http_request("GET", "/archive")
    check("GET /archive 摘要页 -> 200 且含 manifest 摘要",
          status == 200 and b"SHA-256" in arch_html, f"status={status}")

    # ---- F. 补片入口 + 从补片取回（依赖镜像构建期两个坏片样例） ----
    print("\n[F] 条带补片入口与“读补片”取回（依赖构建期坏片样例）")
    status, patches_info = json_request("GET", "/api/patches")
    check("F0 GET /api/patches -> 200 且含条带核对状态",
          status == 200 and patches_info.get("ok") is True
          and len(patches_info.get("stripes", [])) == N,
          f"status={status} body={str(patches_info)[:300]}")
    stripe_state = {s["stripe"]: s for s in patches_info.get("stripes", [])}
    if "5:data0" not in {p["key"] for p in patches_info.get("patches", [])}:
        check("F1 可补样例：条带 5 恰好 1 片异常",
              stripe_state[5]["anomalies"] == ["5:data0"],
              f"stripe5={stripe_state.get(5)}")
    else:
        check("F1 可补样例已由补片覆盖（重复运行自测）",
              stripe_state[5]["anomalies"] == []
              and stripe_state[5]["published_patches"] == ["5:data0"],
              f"stripe5={stripe_state.get(5)}")
    check("F2 不可补样例：条带 8 有 2 片异常",
          len(stripe_state[8]["anomalies"]) == 2,
          f"stripe8={stripe_state.get(8)}")

    # 重复运行自测时补片卷可能已有 5:data0：记录已发布状态，补片入口仍应幂等。
    before = {p["key"] for p in patches_info.get("patches", [])}
    pub_status, pub = patch_stripe(5)
    if "5:data0" not in before:
        check("F3 对条带 5 补片 -> 200 patched",
              pub_status == 200 and pub.get("status") == "patched",
              f"status={pub_status} body={str(pub)[:400]}")
        published = pub.get("published") or {}
        check("F4 重建片摘要 == 清单摘要且已发布",
              published.get("sha256") == shards["5:data0"]["sha256"]
              and pub.get("rebuilt", {}).get("digest_ok") is True
              and str(published.get("file", "")).startswith("blobs/"),
              f"published={published} rebuilt={pub.get('rebuilt')}")
    else:
        check("F3 重复运行：条带 5 已由补片覆盖，补片入口幂等返回 already_ok",
              pub_status == 200 and pub.get("status") == "already_ok",
              f"status={pub_status} body={str(pub)[:300]}")
        entry = next(p for p in patches_info["patches"] if p["key"] == "5:data0")
        check("F4 既有补片摘要 == 清单摘要",
              entry["sha256"] == shards["5:data0"]["sha256"], f"entry={entry}")
    # 归档卷上 5:data0 仍是坏片（本台不写归档），补片只在独立卷中
    status, _h, archive_html = http_request("GET", "/archive")
    check("F5 归档页 200 且含补片卷区块",
          status == 200 and "补片卷" in archive_html.decode("utf-8", "replace"),
          f"status={status}")
    bad_status, bad = patch_stripe(8)
    check("F6 对两片异常的条带 8 补片 -> 409 unrepairable 且不发布",
          bad_status == 409 and bad.get("status") == "unrepairable"
          and "2 片异常" in (bad.get("reason") or ""),
          f"status={bad_status} body={str(bad)[:400]}")

    # 从已发布补片发起新取回（条带 5 data0 区间）
    f_start, f_end = 5 * S, 5 * S + K
    jid_f = create_job({"start": f_start, "end": f_end, "time_limit": 5, "max_reads": 4})
    job_f = wait_job(jid_f, timeout_s=20)
    check("F7 新取回 ready（直接读已发布补片）",
          job_f["status"] == "ready",
          f"status={job_f['status']} msg={job_f.get('message')}")
    recs_f = job_f.get("records") or []
    check("F8 首读来源为补片、照常计次并验摘要",
          len(recs_f) == 1 and recs_f[0]["ref"] == "5:data0"
          and recs_f[0].get("source") == "patch"
          and recs_f[0]["status"] == "ok" and recs_f[0]["digest_ok"] is True
          and job_f["reads_issued"] == 1,
          f"records={json.dumps(recs_f, ensure_ascii=False)[:500]}")
    status, pinfo_after = json_request("GET", "/api/patches")
    check("F9 补片卷索引含 5:data0，条带 5 已无异常",
          "5:data0" in {p["key"] for p in pinfo_after.get("patches", [])}
          and {s["stripe"]: s for s in pinfo_after["stripes"]}[5]["anomalies"] == [],
          f"patches={pinfo_after.get('patches')}")
    dl_status_f, dl_f, _ = download(jid_f)
    check("F10 下载 200；字节 SHA-256 == 清单中 5:data0 摘要",
          dl_status_f == 200 and sha256_hex(dl_f) == shards["5:data0"]["sha256"],
          f"status={dl_status_f} sha={sha256_hex(dl_f)[:16]}")

    # 不可补样例直接取回：归档两片都坏、无补片 -> 明确失败原因
    g_start, g_end = 8 * S, 8 * S + K
    jid_g = create_job({"start": g_start, "end": g_end, "time_limit": 5, "max_reads": 6})
    job_g = wait_job(jid_g, timeout_s=20)
    check("F11 两片异常的条带取回 -> failed/unrecoverable",
          job_g["status"] == "failed" and job_g["reason"] == "unrecoverable"
          and "8:data1" in (job_g.get("message") or ""),
          f"status={job_g['status']} reason={job_g.get('reason')} msg={job_g.get('message')}")
    dl_status_g, _b, _h = download(jid_g)
    check("F12 不可补任务下载 -> 409", dl_status_g == 409, f"status={dl_status_g}")

    # 归档页补片表单入口（POST /stripes/<n>/patch -> 303）
    status, headers, _body = http_request(
        "POST", "/api/stripes/0/patch", body={})
    check("F13 健康条带补片 -> 200 already_ok（不发布）",
          status == 200 and json.loads(_body.decode("utf-8")).get("status") == "already_ok",
          f"status={status} body={_body[:200]!r}")
    status, headers, body = http_request(
        "POST", "/stripes/8/patch", body={}, follow=False, form=True)
    check("F14 归档页表单补片不可补条带 -> 303 跳回并带原因",
          status in (303, 302) and "patch_status=unrepairable" in headers.get("Location", ""),
          f"status={status} loc={headers.get('Location')}")

    # ---- A. 跨条带读取 ----
    print("\n[A] 跨条带读取（默认预设区间，期望 6 个原片读取）")
    a_start, a_end = K, 3 * S + K  # 6 个连续数据片
    expected_refs = [
        "0:data1",
        "1:data0", "1:data1",
        "2:data0", "2:data1",
        "3:data0",
    ]
    jid_a = create_job({
        "start": a_start, "end": a_end,
        "time_limit": 10, "max_reads": 12,
    })
    job_a = wait_job(jid_a, timeout_s=25)
    check("A1 任务 ready", job_a["status"] == "ready",
          f"status={job_a['status']} reason={job_a.get('reason')} msg={job_a.get('message')}")
    check("A2 实发读片数 == 6", job_a["reads_issued"] == 6,
          f"reads_issued={job_a['reads_issued']} records={[r['ref'] for r in job_a['records']]}")
    check("A3 读取片序列与计划一致",
          [r["ref"] for r in job_a["records"]] == expected_refs,
          f"actual={[r['ref'] for r in job_a['records']]}")
    check("A4 全部原片摘要通过、无重建",
          job_a["reads_ok"] == 6 and job_a["reconstruction_count"] == 0
          and all(r["status"] == "ok" and r["digest_ok"] for r in job_a["records"]),
          json.dumps(job_a["records"], ensure_ascii=False)[:600])
    res_a = job_a.get("result") or {}
    check("A5 结果长度 == 区间长度", res_a.get("length") == a_end - a_start == 6 * K,
          f"result={res_a}")
    check("A6 组装摘要 == 引擎计算的原片区间摘要",
          res_a.get("sha256") == res_a.get("source_slice_sha256") and res_a.get("match_source") is True,
          f"result={res_a}")
    dl_status, dl_bytes, dl_headers = download(jid_a)
    check("A7 下载 -> 200 且字节 SHA-256 与任务结果一致",
          dl_status == 200 and sha256_hex(dl_bytes) == res_a.get("sha256")
          and len(dl_bytes) == a_end - a_start,
          f"status={dl_status} len={len(dl_bytes)} sha={sha256_hex(dl_bytes)[:16]}")
    check("A8 下载头带文件名与结果摘要",
          "attachment" in dl_headers.get("Content-Disposition", "")
          and dl_headers.get("X-Result-Sha256") == res_a.get("sha256"),
          str({k: v for k, v in dl_headers.items() if k.lower().startswith(('content-disposition', 'x-result'))}))
    print(f"      用时 {job_a['elapsed_ms']} ms，下载 {len(dl_bytes)} B")

    # ---- B. 坏片重建 ----
    print("\n[B] 坏片 XOR 重建（条带5 data0 损坏，期望 3 读 + 1 重建）")
    b_stripe = 5
    b_start, b_end = b_stripe * S, b_stripe * S + K
    corrupt_ref = f"{b_stripe}:data0"
    jid_b = create_job({
        "start": b_start, "end": b_end,
        "time_limit": 10, "max_reads": 4,
        "corrupt_ref": corrupt_ref,
    })
    job_b = wait_job(jid_b, timeout_s=25)
    check("B1 任务 ready（额度内重建成功）", job_b["status"] == "ready",
          f"status={job_b['status']} reason={job_b.get('reason')} msg={job_b.get('message')}")
    check("B2 实发读片数 == 3（坏原片 + data1 + parity）", job_b["reads_issued"] == 3,
          f"reads={job_b['reads_issued']} refs={[r['ref'] for r in job_b['records']]}")
    recs_b = job_b["records"]
    check("B3 首片为损坏目标且摘要不符",
          recs_b[0]["ref"] == corrupt_ref and recs_b[0]["status"] == "digest_mismatch"
          and recs_b[0]["digest_ok"] is False,
          json.dumps(recs_b[0], ensure_ascii=False)[:400])
    check("B4 修复读为 5:data1 与 5:parity 且摘要通过",
          [r["ref"] for r in recs_b[1:]] == [f"{b_stripe}:data1", f"{b_stripe}:parity"]
          and all(r["status"] == "ok" and r["digest_ok"] for r in recs_b[1:]),
          json.dumps(recs_b[1:], ensure_ascii=False)[:400])
    check("B5 存在 1 条重建记录且重建摘要通过",
          job_b["reconstruction_count"] == 1
          and job_b["rebuilds"][0]["ref"] == corrupt_ref
          and job_b["rebuilds"][0]["digest_ok"] is True
          and job_b["rebuilds"][0]["sha256"] == job_b["rebuilds"][0]["expected_sha256"],
          json.dumps(job_b["rebuilds"], ensure_ascii=False)[:500])
    res_b = job_b.get("result") or {}
    check("B6 重建后组装结果与原片区间一致",
          res_b.get("match_source") is True and res_b.get("length") == K, f"result={res_b}")
    dl_status_b, dl_bytes_b, _ = download(jid_b)
    b_download_sha = sha256_hex(dl_bytes_b)
    b_manifest_sha = shards[corrupt_ref]["sha256"]
    check("B7 下载 200；下载字节 = 任务结果 = 清单中被损坏原片的摘要（重建还原）",
          dl_status_b == 200 and b_download_sha == res_b.get("sha256") == b_manifest_sha,
          f"dl={dl_status_b} sha={b_download_sha[:16]} "
          f"result={str(res_b.get('sha256'))[:16]} manifest={b_manifest_sha[:16]}")
    print(f"      用时 {job_b['elapsed_ms']} ms")

    # ---- C. 限额失败 ----
    print("\n[C] 读片次数上限失败（同坏片，max_reads=2）")
    jid_c = create_job({
        "start": b_start, "end": b_end,
        "time_limit": 10, "max_reads": 2,
        "corrupt_ref": corrupt_ref,
    })
    job_c = wait_job(jid_c, timeout_s=25)
    check("C1 任务 failed 且原因 quota",
          job_c["status"] == "failed" and job_c["reason"] == "quota",
          f"status={job_c['status']} reason={job_c.get('reason')} msg={job_c.get('message')}")
    check("C2 实发读片数 == 2（坏原片 + 1 片修复读）", job_c["reads_issued"] == 2,
          f"reads={job_c['reads_issued']} refs={[r['ref'] for r in job_c['records']]}")
    check("C3 无重建成功记录", job_c["reconstruction_count"] == 0,
          f"rebuilds={job_c['rebuilds']}")
    check("C4 失败信息提及上限", "上限" in (job_c.get("message") or ""), f"msg={job_c.get('message')}")
    dl_status_c, dl_bytes_c, _ = download(jid_c)
    check("C5 下载闸门拒绝 -> HTTP 409", dl_status_c == 409,
          f"status={dl_status_c} body={dl_bytes_c[:200]!r}")
    status, err_c = json_request("GET", f"/api/jobs/{jid_c}")
    check("C6 事后查询仍为 failed（不可翻案）",
          status == 200 and err_c.get("status") == "failed" and err_c.get("reason") == "quota",
          f"status={status} job={err_c}")

    # ---- D. 时限 + 迟到片 ----
    print("\n[D] 取回时限与迟到片（条带7 data0 延迟 2000ms，时限 1s）")
    d_stripe = 7
    d_ref = f"{d_stripe}:data0"
    d_start, d_end = d_stripe * S, d_stripe * S + K
    t_d0 = time.monotonic()
    jid_d = create_job({
        "start": d_start, "end": d_end,
        "time_limit": 1, "max_reads": 4,
        "delay_ref": d_ref, "delay_ms": 2000,
    })
    job_d = wait_job(jid_d, timeout_s=10)
    wall_fail = time.monotonic() - t_d0
    check("D1 任务 failed 且原因 timeout",
          job_d["status"] == "failed" and job_d["reason"] == "timeout",
          f"status={job_d['status']} reason={job_d.get('reason')} msg={job_d.get('message')}")
    check("D2 失败在时限附近（< 2.5s，没有等满 2s 延迟）", wall_fail < 2.5,
          f"wall_to_terminal={wall_fail:.2f}s elapsed_ms={job_d['elapsed_ms']}")
    check("D3 已发出的 1 次读取计入次数", job_d["reads_issued"] == 1,
          f"reads={job_d['reads_issued']}")
    dl_status_d1, _b, _h = download(jid_d)
    check("D4 失败当下下载 -> 409", dl_status_d1 == 409, f"status={dl_status_d1}")

    # 等待后台迟到读（约 2s）回填，然后验证终态不被改变
    late_seen = False
    job_d_late = job_d
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        status, job_d_late = json_request("GET", f"/api/jobs/{jid_d}")
        recs = job_d_late.get("records", [])
        if any(r.get("late_ignored") for r in recs):
            late_seen = True
            break
        time.sleep(0.25)
    check("D5 迟到读完成并被标记 late_ignored", late_seen,
          f"records={json.dumps(job_d_late.get('records'), ensure_ascii=False)[:600]}")
    check("D6 迟到后任务仍是 failed/timeout",
          job_d_late["status"] == "failed" and job_d_late["reason"] == "timeout",
          f"status={job_d_late['status']} reason={job_d_late['reason']}")
    check("D7 迟到没有增加读片计数（仍为 1）", job_d_late["reads_issued"] == 1,
          f"reads={job_d_late['reads_issued']}")
    dl_status_d2, dl_bytes_d2, _ = download(jid_d)
    check("D8 迟到片到达后下载仍为 409（不能翻案）", dl_status_d2 == 409,
          f"status={dl_status_d2} body={dl_bytes_d2[:200]!r}")

    # ---- E. 参数校验 ----
    print("\n[E] 参数校验")
    status, bad = json_request("POST", "/api/jobs", {"start": 100, "end": 50, "time_limit": 1})
    check("E1 start>=end -> 400", status == 400 and "区间" in json.dumps(bad, ensure_ascii=False),
          f"status={status} body={bad}")
    status, bad = json_request("POST", "/api/jobs", {"start": 0, "end": V + 1, "time_limit": 1})
    check("E2 超出录像大小 -> 400", status == 400, f"status={status} body={bad}")
    status, bad = json_request("POST", "/api/jobs", {"start": 0, "end": 10, "time_limit": 1, "max_reads": 0})
    check("E3 max_reads=0 -> 400", status == 400, f"status={status} body={bad}")
    status, bad = json_request("POST", "/api/jobs", {"start": 0, "end": 10, "time_limit": 1, "corrupt_ref": "99:data0"})
    check("E4 非法片标识 -> 400", status == 400, f"status={status} body={bad}")
    status, _h, _b = http_request("GET", "/api/jobs/does-not-exist")
    check("E5 未知任务 -> 404", status == 404, f"status={status}")

    # ---- 汇总 ----
    print(f"\n=== 结果：{PASS} 通过 / {FAIL} 失败 ===")
    if FAIL:
        print("失败项：")
        for item in FAILURES:
            print("  - " + item)
        return 1
    print("全部自测通过 ✅")
    return 0


if __name__ == "__main__":
    sys.exit(main())
