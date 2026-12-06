// 首页：一键填充自测场景参数
(function () {
  "use strict";

  var PRESETS = {
    // 跨条带：start=64KiB（条带0 data1 起点），end=3*128KiB+64KiB
    // 覆盖 条带0/data1、条带1 两片、条带2 两片、条带3/data0，共 6 个数据片
    cross: {
      start: "65536", end: "458752", time_limit: "5", max_reads: "12",
      delay_ref: "", delay_ms: "0", corrupt_ref: ""
    },
    // 坏片重建：仅取条带5 的 data0（64KiB），损坏该片 -> 需补读 data1+parity
    rebuild: {
      start: "655360", end: "720896", time_limit: "10", max_reads: "4",
      delay_ref: "", delay_ms: "0", corrupt_ref: "5:data0"
    },
    // 限额失败：同样坏片，但上限只有 2（原片1 + 修复读1 后额度耗尽）
    quota: {
      start: "655360", end: "720896", time_limit: "10", max_reads: "2",
      delay_ref: "", delay_ms: "0", corrupt_ref: "5:data0"
    },
    // 超时 + 迟到片：条带7 data0 延迟 2s，时限 1s
    late: {
      start: "917504", end: "983040", time_limit: "1", max_reads: "4",
      delay_ref: "7:data0", delay_ms: "2000", corrupt_ref: ""
    },
    // 补片来源：取条带 5 data0。归档里该片是坏片样例；若已在归档页补片，
    // 取回直接读已发布补片（1 读）；若未补片，读坏原片后 XOR 重建并自动发布。
    patch: {
      start: "655360", end: "720896", time_limit: "5", max_reads: "4",
      delay_ref: "", delay_ms: "0", corrupt_ref: ""
    }
  };

  function setValue(id, value) {
    var el = document.getElementById(id);
    if (el && value !== undefined && value !== null) el.value = value;
  }

  document.addEventListener("click", function (ev) {
    var btn = ev.target.closest("[data-preset]");
    if (!btn) return;
    var preset = PRESETS[btn.getAttribute("data-preset")];
    if (!preset) return;
    Object.keys(preset).forEach(function (key) { setValue(key, preset[key]); });
    var form = document.getElementById("retrieve-form");
    if (form) {
      form.scrollIntoView({ behavior: "smooth", block: "start" });
    }
  });
})();
