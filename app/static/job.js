// 任务页：轮询 /api/jobs/<id> 并渲染状态、指标、读片账本与重建记录。
(function () {
  "use strict";

  var root = document.getElementById("job-root");
  var jobId = root.getAttribute("data-job-id");
  var apiUrl = "/api/jobs/" + encodeURIComponent(jobId);
  var pollTimer = null;
  var lastStatus = null;

  function esc(s) {
    if (s === null || s === undefined) return "";
    return String(s)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  }

  function fmtMs(ms) {
    if (ms === null || ms === undefined) return "—";
    if (ms < 1000) return ms.toFixed(0) + " ms";
    return (ms / 1000).toFixed(3) + " s";
  }

  function fmtHexShort(h) {
    if (!h) return '<span class="muted">—</span>';
    return '<span title="' + esc(h) + '">' + esc(h.slice(0, 20)) + "…</span>";
  }

  function statusBadge(job) {
    if (job.status === "ready") {
      return '<span class="badge badge-ready">✓ 取齐成功 · 可下载</span>';
    }
    if (job.status === "failed") {
      return '<span class="badge badge-failed">✕ ' + esc(job.reason_label || job.reason || "失败") + "</span>";
    }
    if (job.status === "running") {
      return '<span class="badge badge-running"><span class="spin"></span> 取回中</span>';
    }
    return '<span class="badge badge-pending">待开始</span>';
  }

  function recordStatusTag(rec) {
    if (rec.late_ignored || rec.status === "late_ignored") {
      return '<span class="tag tag-late">迟到·已丢弃</span>';
    }
    switch (rec.status) {
      case "ok":
        return rec.digest_ok ? '<span class="tag tag-ok">摘要通过</span>'
                             : '<span class="tag tag-bad">摘要不符</span>';
      case "digest_mismatch":
        return '<span class="tag tag-bad">摘要不符（坏片）</span>';
      case "error":
        return '<span class="tag tag-bad">读取错误</span>';
      case "in_flight":
        return '<span class="tag tag-info"><span class="spin"></span> 读取中</span>';
      default:
        return '<span class="tag">' + esc(rec.status) + "</span>";
    }
  }

  function renderMetrics(job) {
    var p = job.params || {};
    var elapsed = job.elapsed_ms;
    var running = job.status === "running" || job.status === "pending";
    return (
      '<div class="metrics">' +
        metric("任务状态", statusBadge(job)) +
        metric("实发读片数", '<span class="m-value">' + job.reads_issued + "</span>",
               "上限 " + p.max_reads + " 次 · 发出即计数") +
        metric("原片摘要通过", '<span class="m-value" style="color:var(--ok)">' + job.reads_ok + "</span>",
               "摘要不符 " + job.reads_digest_bad + " 片") +
        metric("XOR 重建片", '<span class="m-value" style="color:var(--info)">' + job.reconstruction_count + "</span>",
               "重建片均验摘要") +
        metric("总用时", '<span class="m-value">' + fmtMs(elapsed) + "</span>",
               running ? "计时中…" : "已终态") +
        metric("迟到片", '<span class="m-value" style="color:' + (job.reads_late_ignored ? "var(--warn)" : "inherit") + '">' +
               job.reads_late_ignored + "</span>", "终态后到达，已忽略") +
      "</div>"
    );
  }

  function metric(label, valueHtml, sub) {
    return '<div class="metric"><div class="m-label">' + esc(label) + "</div>" +
      '<div class="m-value">' + valueHtml + "</div>" +
      (sub ? '<div class="m-sub">' + esc(sub) + "</div>" : "") + "</div>";
  }

  function renderAlert(job) {
    if (job.status === "failed") {
      return '<div class="alert alert-error"><b>' + esc(job.reason_label || job.reason) +
        "：</b>" + esc(job.message) + "</div>" + renderPatchEvents(job);
    }
    if (job.status === "ready" && job.result && job.result.match_source) {
      return '<div class="alert alert-ok"><b>取回完成：</b>区间 ' +
        job.params.start + "–" + job.params.end + " 字节（" + job.result.length +
        " B）已在时限内取齐；所读片（原片或补片）与 XOR 重建片摘要全部通过，" +
        "组装结果与只读原片 SHA-256 一致。</div>" + renderPatchEvents(job);
    }
    if (job.status === "running") {
      return '<div class="alert alert-warn">任务运行中：每发出一片读取立即占用次数；' +
        "请等待原片返回或额度内重建。超时/失败后迟到的片不会改变结果。</div>";
    }
    return "";
  }

  function renderDownload(job) {
    if (job.status === "ready" && job.result) {
      return (
        '<div class="card"><h2>下载整段</h2>' +
        '<div class="download-box">' +
          '<a class="btn btn-primary btn-lg" href="' + esc(job.result.download_url) + '">⬇ 下载 ' +
            job.result.length + " 字节原始字节</a>" +
          '<div class="download-meta">SHA-256：<code>' + esc(job.result.sha256) + "</code><br>" +
          "与原片区间摘要" + (job.result.match_source ? "一致 ✓" : "不一致 ✕") + "</div>" +
        "</div></div>"
      );
    }
    var reason = job.status === "failed"
      ? "任务已失败（" + esc(job.reason_label || job.reason) + "），下载闸门关闭；迟到结果不会恢复本任务。"
      : "取齐并通过全部摘要校验后，这里会出现下载按钮。";
    return (
      '<div class="card"><h2>下载整段</h2>' +
      '<div class="download-box">' +
        '<button class="btn btn-primary btn-lg" disabled>⬇ 暂不可下载</button>' +
        '<div class="download-meta">' + reason + "</div>" +
      "</div></div>"
    );
  }

  function renderParams(job) {
    var p = job.params || {};
    var chips = [
      "区间 <b>" + p.start + " – " + p.end + "</b>（" + p.length + " B）",
      "时限 <b>" + p.time_limit + "s</b>",
      "读片上限 <b>" + p.max_reads + "</b>",
      p.delay_ref ? "延迟片 <b>" + esc(p.delay_ref) + "</b> +" + p.delay_ms + "ms" : null,
      p.corrupt_ref ? "损坏片 <b>" + esc(p.corrupt_ref) + "</b>" : null,
      (p.shard_sources && Object.keys(p.shard_sources).length)
        ? "片来源 <b>" + Object.keys(p.shard_sources).length + " 片取自补片</b>（任务开始时固定）" : null,
      (job.patch_publishes && job.patch_publishes.length)
        ? "本次新发布补片 <b>" + job.patch_publishes.length + "</b>" : null
    ].filter(Boolean).map(function (c) { return '<span class="chip">' + c + "</span>"; }).join("");
    return '<div class="card"><h2>请求参数</h2><div class="param-chips">' + chips + "</div></div>";
  }

  function renderRecords(job) {
    var rows = (job.records || []).map(function (r) {
      var purpose = r.purpose === "repair" ? "修复读取" : "原片读取";
      return (
        "<tr>" +
          '<td class="num">' + r.seq + "</td>" +
          "<td><code>" + esc(r.ref) + "</code><br><span class='muted small'>" + esc(r.role_cn) + "</span></td>" +
          "<td>" + esc(purpose) + "</td>" +
          "<td>" + (r.source === "patch" ? '<span class="tag tag-info">补片</span>'
                                          : '<span class="tag tag-data">归档原片</span>') + "</td>" +
          "<td>" + recordStatusTag(r) + "</td>" +
          '<td class="num">' + fmtMs(r.duration_ms) + "</td>" +
          "<td>" + (r.digest_ok === null ? '<span class="muted">—</span>'
                     : r.digest_ok ? '<span style="color:var(--ok)">✓</span>'
                                   : '<span style="color:var(--bad)">✕</span>') + "</td>" +
          '<td class="mono small">' + fmtHexShort(r.sha256) + "</td>" +
          '<td class="small muted">' + esc(r.note || "") + "</td>" +
        "</tr>"
      );
    }).join("");
    if (!rows) {
      rows = '<tr><td colspan="9" class="muted">尚无读取发出。</td></tr>';
    }
    return (
      '<div class="section-title"><span class="live-dot ' + (isTerminal(job) ? "off" : "") + '"></span>' +
      "<h3>实发读片账本（" + job.reads_issued + " 次）</h3></div>" +
      '<div class="card"><div class="table-wrap"><table class="table">' +
      "<thead><tr><th>#</th><th>片</th><th>用途</th><th>来源</th><th>状态</th><th>耗时</th>" +
      "<th>摘要</th><th>SHA-256</th><th>备注</th></tr></thead>" +
      "<tbody>" + rows + "</tbody></table></div></div>"
    );
  }

  function renderRebuilds(job) {
    var items = job.rebuilds || [];
    if (!items.length) return "";
    var rows = items.map(function (rb) {
      return (
        "<tr>" +
          '<td class="num">' + rb.seq + "</td>" +
          "<td><code>" + esc(rb.ref) + "</code></td>" +
          "<td class='mono small'>" + esc(rb.method) + "</td>" +
          "<td>" + (rb.digest_ok ? '<span class="tag tag-ok">重建摘要通过</span>'
                                 : '<span class="tag tag-bad">重建摘要不符</span>') + "</td>" +
          '<td class="mono small">' + fmtHexShort(rb.sha256) + "</td>" +
        "</tr>"
      );
    }).join("");
    return (
      '<div class="section-title"><h3>XOR 重建记录（' + items.length + "）</h3></div>" +
      '<div class="card"><div class="table-wrap"><table class="table">' +
      "<thead><tr><th>#</th><th>重建片</th><th>重建公式</th><th>校验</th><th>重建摘要</th></tr></thead>" +
      "<tbody>" + rows + "</tbody></table></div></div>"
    );
  }

  function renderPatchEvents(job) {
    var items = job.patch_events || [];
    if (!items.length) return "";
    var lines = items.map(function (e) {
      return '<div class="small">' + esc(e.ref) + " · " + esc(e.message) + "</div>";
    }).join("");
    return '<div class="alert alert-warn"><b>补片相关事件（已发布的补片保留）：</b>' + lines + "</div>";
  }

  function renderPatchPublishes(job) {
    var items = job.patch_publishes || [];
    if (!items.length) return "";
    var rows = items.map(function (p) {
      return (
        "<tr>" +
          "<td><code>" + esc(p.key) + "</code></td>" +
          "<td class='mono small'>" + esc(p.method) + "</td>" +
          '<td class="mono small">' + fmtHexShort(p.sha256) + "</td>" +
          "<td class='mono small break'>" + esc(p.file) + "</td>" +
          '<td class="small muted">' + esc(fmtTime(p.published_at)) + "</td>" +
        "</tr>"
      );
    }).join("");
    return (
      '<div class="section-title"><h3>已发布补片（' + items.length + "）</h3></div>" +
      '<div class="card"><div class="table-wrap"><table class="table">' +
      "<thead><tr><th>片</th><th>重建公式</th><th>SHA-256</th><th>发布到</th><th>发布时间</th></tr></thead>" +
      "<tbody>" + rows + "</tbody></table></div></div>"
    );
  }

  function fmtTime(ts) {
    if (!ts) return "—";
    var d = new Date(ts * 1000);
    function pad(n) { return n < 10 ? "0" + n : "" + n; }
    return d.getFullYear() + "-" + pad(d.getMonth() + 1) + "-" + pad(d.getDate()) + " " +
      pad(d.getHours()) + ":" + pad(d.getMinutes()) + ":" + pad(d.getSeconds());
  }

  function isTerminal(job) {
    return job.status === "ready" || job.status === "failed";
  }

  function render(job) {
    root.innerHTML =
      renderAlert(job) +
      renderParams(job) +
      renderMetrics(job) +
      renderDownload(job) +
      renderRecords(job) +
      renderPatchPublishes(job) +
      renderRebuilds(job);

    if (isTerminal(job) && lastStatus !== job.status) {
      lastStatus = job.status;
      stopPolling();
    }
    lastStatus = job.status;
  }

  function stopPolling() {
    if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
  }

  function tick() {
    fetch(apiUrl, { headers: { "Accept": "application/json" }, cache: "no-store" })
      .then(function (resp) {
        if (!resp.ok) throw new Error("HTTP " + resp.status);
        return resp.json();
      })
      .then(render)
      .catch(function (err) {
        root.innerHTML = '<div class="alert alert-error">状态拉取失败：' + esc(err.message) +
          '，将继续重试…</div>';
      });
  }

  tick();
  pollTimer = setInterval(tick, 600);
  // 页面隐藏时不必轮询；可见性恢复立即刷新一次
  document.addEventListener("visibilitychange", function () {
    if (!document.hidden) tick();
  });
})();
