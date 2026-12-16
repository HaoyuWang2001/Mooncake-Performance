#!/usr/bin/env node
/* 回归：性能测试页刷新后「配置选择」必须保留。
   根因（2026-12）：keep-alive 首次挂载时 onMounted 与 onActivated 同轮各调
   loadConfigs()，两次并发各自在 await 前捕获空的勾选集合；先返回的一次回填
   存档勾选，后返回的一次用空集合覆盖 → 刷新后配置选择被清空。
   loadConfigs 现在复用进行中的请求（单次加载），本脚本用真实 Vue 运行时
   复现「双载」并校验：请求只有 1 次、勾选按存档恢复。 */
"use strict";

const fs = require("fs");
const path = require("path");
const vm = require("vm");

const ROOT = path.resolve(__dirname, "..", "..");
const failures = [];
function check(name, cond, detail) {
  if (cond) return;
  failures.push(name + (detail ? ": " + detail : ""));
}

const lsData = {};
const localStorage = {
  getItem: k => (k in lsData ? lsData[k] : null),
  setItem: (k, v) => { lsData[k] = String(v); },
  removeItem: k => { delete lsData[k]; },
};
// 上次刷新前的存档：勾选一个目录 + 一个根级文件
lsData["mcweb-perf-form"] = JSON.stringify({
  v: 1, mode: "ssh", launchMode: "single",
  flags: { cluster: "configs/cluster.json",
           global: "configs/global.json",
           profile: "configs/profile.json" },
  sel: { dirs: ["configs/basic/"], files: ["configs/extra.json"] },
});

const sandbox = {
  console, setTimeout, clearTimeout, setInterval, clearInterval, Promise,
  localStorage,
  window: { addEventListener() {}, removeEventListener() {},
            matchMedia: () => ({ matches: false }) },
};
sandbox.globalThis = sandbox;
sandbox.self = sandbox;
const ctx = vm.createContext(sandbox);

// 先加载真实 Vue：此时不注入 document，避免编译器探测 DOM；
// 再给性能测试脚本提供最小 document 桩（表单存档监听需要）。
vm.runInContext(
  fs.readFileSync(path.join(ROOT, "webui", "web", "vendor",
                             "vue.global.prod.js"), "utf8"),
  ctx, { filename: "vue.global.prod.js" });
sandbox.Vue = vm.runInContext("Vue", ctx);
sandbox.document = {
  visibilityState: "visible",
  addEventListener() {}, removeEventListener() {},
  documentElement: { classList: { toggle() {} } },
};

const payload = {
  cluster_candidates: [], global_candidates: [], profile_candidates: [],
  categories: {
    basic: { tree: { name: "basic", path: "configs/basic/", dirs: [],
                     files: ["configs/basic/put.json"] } },
    root: { tree: { name: "root", path: "configs/", dirs: [],
                    files: ["configs/extra.json"] } },
  },
};
let configCalls = 0;
sandbox.api = async (method, url) => {
  if (String(url).indexOf("/api/configs") === 0) {
    configCalls += 1;
    // 模拟网络延迟：让两次并发 load 都能进入 await
    await new Promise(res => setTimeout(res, 25));
    return payload;
  }
  return { content: {} };
};
sandbox.ElementPlus = new Proxy({}, { get: () => () => {} });
sandbox.store = { instances: [], runs: [], status: {} };
sandbox.confirmDanger = async () => {};
sandbox.fmtTimeRel = () => "";
sandbox.fmtTimeAbs = () => "";
sandbox.statusType = () => "";
sandbox.statusText = () => "";
sandbox.refreshInstances = async () => {};
sandbox.refreshRuns = async () => {};

vm.runInContext(
  fs.readFileSync(path.join(ROOT, "webui", "web", "js", "status.js"),
                 "utf8"),
  ctx, { filename: "status.js" });
vm.runInContext(
  fs.readFileSync(path.join(ROOT, "webui", "web", "js", "views",
                             "perf-view.js"), "utf8"),
  ctx, { filename: "perf-view.js" });
const perf = vm.runInContext("PerfView.setup()", ctx);

(async () => {
  // 复现刷新首轮：onMounted + onActivated 同轮双载
  await Promise.all([perf.loadConfigs(), perf.loadConfigs()]);
  check("configs request deduped", configCalls === 1,
        "requests=" + configCalls);
  const sel = JSON.parse(JSON.stringify(perf.selected.value));
  check("dir selection restored", sel.dirs.includes("configs/basic/"),
        JSON.stringify(sel));
  check("file selection restored", sel.files.includes("configs/extra.json"),
        JSON.stringify(sel));
  check("cluster restored", perf.flags.cluster === "configs/cluster.json",
        perf.flags.cluster);

  // 页签切回（onActivated 第二次）再加载：已选不能被重置
  await perf.loadConfigs();
  const sel2 = JSON.parse(JSON.stringify(perf.selected.value));
  check("selection survives tab reactivation",
        sel2.dirs.includes("configs/basic/") &&
        sel2.files.includes("configs/extra.json"), JSON.stringify(sel2));

  if (failures.length) {
    console.error("[FAIL] perf form restore: " + failures.join("; "));
    process.exit(1);
  }
  console.log("PERF_FORM_RESTORE_OK (1 configs request, selection kept)");
})();
