#!/usr/bin/env node
/* 回归：配置维护弹窗 v6 状态机（真实 Vue 运行时 + 桩 API）。
   覆盖：通用配置 ssh/k8s 分层 + env 项 + 继承碎片并入树；
   打开即选中本文件；切换层级逐文件保留草稿；取消只还原当前文件；
   生效查看只读且三键禁用；保存不关窗且刷新链；关闭仅 askClose（X）。 */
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

const sandbox = {
  console, setTimeout, clearTimeout, setInterval, clearInterval, Promise,
  localStorage,
  window: { addEventListener() {}, removeEventListener() {},
            matchMedia: () => ({ matches: false }) },
};
sandbox.globalThis = sandbox;
sandbox.self = sandbox;
const ctx = vm.createContext(sandbox);

// 真实 Vue：先不注入 document（避免编译器探测 DOM），再给脚本最小 DOM 桩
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

const GENERAL = {
  general: ["configs/_ssh/cluster.json", "configs/_k8s/cluster.json"],
  general_items: [
    { path: "configs/_ssh/cluster.json", owner: "_ssh" },
    { path: "configs/_k8s/cluster.json", owner: "_k8s" },
  ],
  general_dirs: { _ssh: "configs/_ssh/", _k8s: "configs/_k8s/" },
  env: { path: "scripts/env.mooncake.sh", exists: true },
  global_fragments: ["configs/_configs.json"],
  categories: {
    python: {
      tree: {
        name: "python", path: "configs/python/", dirs: [{
          name: "basic", path: "configs/python/basic/", dirs: [],
          files: ["configs/python/basic/demo.json"],
        }], files: [],
      },
      config_count: 1,
      fragments: ["configs/python/_configs.json",
                  "configs/python/basic/_configs.json"],
    },
  },
  cluster_candidates: [], global_candidates: [], profile_candidates: [],
  view: { user: "local", writable: true },
};

const L1 = "configs/python/_configs.json";
const L2 = "configs/python/basic/_configs.json";
const SELF = "configs/python/basic/demo.json";
const CHAINS = {
  [SELF]: {
    path: SELF, inherits: true, category: "configs",
    levels: [
      { kind: "defaults", path: L1, exists: true,
        content: '{"a": 1}', bytes: 8 },
      { kind: "defaults", path: L2, exists: true,
        content: '{"b": 2}', bytes: 8 },
      { kind: "self", path: SELF, exists: true,
        content: '{"scenario": "basic"}', bytes: 22 },
    ],
    effective: '{"a": 1, "b": 2, "scenario": "basic"}', error: "",
  },
  "scripts/env.mooncake.sh": {
    path: "scripts/env.mooncake.sh", inherits: false, category: "",
    levels: [{ kind: "self", path: "scripts/env.mooncake.sh", exists: true,
               content: "export A=1\n", bytes: 11 }],
    effective: "", error: "",
  },
};
const puts = [];
const validations = [];
let chainLoads = 0;
const USER_GENERAL = JSON.parse(JSON.stringify(GENERAL));
USER_GENERAL.general = ["workspace/hub/users/u1/_ssh/cluster.json"];
USER_GENERAL.general_items = [
  { path: "workspace/hub/users/u1/_ssh/cluster.json", owner: "_ssh" },
  { path: "workspace/hub/users/u1/_k8s/cluster.json", owner: "_k8s" },
];
USER_GENERAL.general_dirs = {
  _ssh: "workspace/hub/users/u1/_ssh/",
  _k8s: "workspace/hub/users/u1/_k8s/",
};
USER_GENERAL.env = { path: "workspace/hub/users/u1/env.mooncake.sh",
                    exists: true };
USER_GENERAL.view = { user: "u1", writable: true };
USER_GENERAL.categories = {};
sandbox.api = async (method, url, body) => {
  if (method === "GET" && String(url).indexOf("/api/configs") === 0) {
    return JSON.parse(JSON.stringify(
      String(url).indexOf("user=u1") >= 0 ? USER_GENERAL : GENERAL));
  }
  if (method === "GET" && String(url).indexOf("/api/config/chain?path=") === 0) {
    chainLoads++;
    const p = decodeURIComponent(String(url).split("path=")[1]);
    if (CHAINS[p]) return JSON.parse(JSON.stringify(CHAINS[p]));
    return { path: p, inherits: false, category: "",
             levels: [{ kind: "self", path: p, exists: true,
                        content: "{}", bytes: 2 }],
             effective: "", error: "" };
  }
  if (method === "GET" && String(url).indexOf("/api/config?path=") === 0) {
    return { path: "", content: "{}" };
  }
  if (method === "PUT" && String(url).indexOf("/api/config") === 0) {
    puts.push(body);
    return { ok: true, path: body.path };
  }
  if (method === "POST" && String(url).indexOf("/api/config/validate") === 0) {
    validations.push(body);
    return { ok_path: true, errors: [] };
  }
  return {};
};
sandbox.ElementPlus = {
  ElMessage: { error() {}, success() {}, warning() {} },
  ElMessageBox: { confirm: async () => "confirm" },
};
sandbox.confirmDanger = async () => {};
sandbox.store = { wsUser: "local", cfgTree: null };
sandbox.Vue = sandbox.Vue;

vm.runInContext(
  fs.readFileSync(path.join(ROOT, "webui", "web", "js", "views",
                             "config-view.js"), "utf8"),
  ctx, { filename: "config-view.js" });
const c = vm.runInContext("ConfigView.setup()", ctx);

function findNode(nodes, pred) {
  for (const n of nodes || []) {
    if (pred(n)) return n;
    const hit = findNode(n.children, pred);
    if (hit) return hit;
  }
  return null;
}

(async () => {
  await c.loadAll();
  // 1) 通用配置按部署分层；env 项固定存在
  check("ssh general shown",
        c.generalShown.value.includes("configs/_ssh/cluster.json") &&
        !c.generalShown.value.includes("configs/_k8s/cluster.json"),
        JSON.stringify(c.generalShown.value));
  c.generalScope.value = "k8s";
  await new Promise(res => setTimeout(res, 0));
  check("k8s general shown",
        c.generalShown.value.includes("configs/_k8s/cluster.json") &&
        !c.generalShown.value.includes("configs/_ssh/cluster.json"),
        JSON.stringify(c.generalShown.value));
  check("env item present", !!c.envItem.value &&
        c.envItem.value.path === "scripts/env.mooncake.sh",
        JSON.stringify(c.envItem.value));
  // 2) 继承碎片并入运行配置树（且 _configs.json 不在 tree.files）
  const frag = findNode(c.treeRoots.value, n => n.path === L2);
  check("fragment merged into tree", !!frag && frag.isFragment === true);
  check("global fragment listed",
        c.globalFragments.value.includes("configs/_configs.json"));

  // 3) 打开运行配置：自动选中本文件并加载链
  await c.openFile(SELF);
  check("dialog opened on self",
        c.dlgOpen.value === true && c.targetKind.value === "file" &&
        c.targetPath.value === SELF, c.targetPath.value);
  check("chain loaded", c.chain.levels.length === 3 && c.chain.inherits);
  check("draft for self created",
        !!c.drafts[SELF] && c.drafts[SELF].content === '{"scenario": "basic"}');
  check("no dirty initially", c.dirty.value === false && !c.canCancel.value);

  // 4) 编辑本文件 → dirty
  c.editContent.value = '{"scenario": "basic", "x": 1}';
  check("self dirty", c.dirty.value === true && c.canSave.value &&
        c.canCancel.value === true);

  // 5) 切到 L1 编辑（逐文件草稿：本文件草稿保留）
  const levels = c.chain.levels;
  const lvL1 = levels.find(l => l.path === L1);
  const lvSelf = levels.find(l => l.kind === "self");
  c.selectLevel(lvL1);
  check("switched to L1", c.targetPath.value === L1);
  check("L1 clean draft", c.dirty.value === false);
  c.editContent.value = '{"a": 100}';
  check("L1 dirty", c.dirty.value === true);

  // 6) 回本文件：草稿仍在
  c.selectLevel(lvSelf);
  check("self draft kept across switch",
        c.targetPath.value === SELF && c.dirty.value === true &&
        c.editContent.value === '{"scenario": "basic", "x": 1}',
        c.editContent.value);

  // 7) 取消：只还原当前文件（本文件），L1 草稿仍 dirty
  await c.cancelCurrent();
  check("cancel reverts only current file",
        c.editContent.value === '{"scenario": "basic"}' &&
        c.dirty.value === false &&
        c.isDirty(L1) === true,
        JSON.stringify({ cur: c.editContent.value, l1: c.drafts[L1].content }));
  check("dialog still open after cancel", c.dlgOpen.value === true);

  // 8) 生效查看：只读，三键全部禁用
  c.viewEffective();
  check("effective read-only", c.editingEffective.value === true);
  check("buttons disabled in effective view",
        c.canCancel.value === false && c.canValidate.value === false &&
        c.canSave.value === false);

  // 9) 回 L1 保存：不关窗、停留原地、刷新链、草稿转干净
  c.selectLevel(lvL1);
  check("L1 draft still dirty", c.dirty.value === true);
  const loadsBefore = chainLoads;
  await c.save();
  check("save PUT content", puts.length === 1 &&
        puts[0].path === L1 && puts[0].content === '{"a": 100}',
        JSON.stringify(puts));
  check("save keeps dialog open", c.dlgOpen.value === true);
  check("save stays on L1", c.targetPath.value === L1 &&
        c.targetKind.value === "file");
  check("save clears dirty", c.dirty.value === false);
  check("save refreshes chain", chainLoads === loadsBefore + 1);

  // 10) 校验走当前文件
  c.selectLevel(lvSelf);
  c.editContent.value = '{"scenario": "basic", "y": 2}';
  await c.validate();
  check("validate current file", validations.length === 1 &&
        validations[0].path === SELF, JSON.stringify(validations));

  // 11) 关闭：有未保存草稿时走确认；确认后清空会话
  await c.askClose();
  check("close resets dialog", c.dlgOpen.value === false &&
        Object.keys(c.drafts).length === 0 &&
        c.targetPath.value === "", JSON.stringify(Object.keys(c.drafts)));

  // 12) 通用配置新建落点跟随配置用户：local -> configs/，工号 -> hub 家目录
  sandbox.store.wsUser = "local";
  await c.loadAll();
  c.generalScope.value = "ssh";
  await new Promise(res => setTimeout(res, 0));
  check("local newCfgDir ssh", c.newCfgDir.value === "configs/_ssh/",
        c.newCfgDir.value);
  c.generalScope.value = "k8s";
  await new Promise(res => setTimeout(res, 0));
  check("local newCfgDir k8s", c.newCfgDir.value === "configs/_k8s/",
        c.newCfgDir.value);
  sandbox.store.wsUser = "u1";
  await c.loadAll();
  c.generalScope.value = "ssh";
  await new Promise(res => setTimeout(res, 0));
  check("user newCfgDir ssh",
        c.newCfgDir.value === "workspace/hub/users/u1/_ssh/",
        c.newCfgDir.value);
  c.generalScope.value = "k8s";
  await new Promise(res => setTimeout(res, 0));
  check("user newCfgDir k8s",
        c.newCfgDir.value === "workspace/hub/users/u1/_k8s/",
        c.newCfgDir.value);
  // 用户视图新建 → 保存路径落在该用户家目录
  c.generalScope.value = "ssh";
  await new Promise(res => setTimeout(res, 0));
  c.newCfgName.value = "cluster.u1.json";
  c.newCfgSource.value = "configs/_ssh/cluster.example.json";
  await c.newConfig();
  check("user newConfig target path",
        c.dlgOpen.value === true &&
        c.targetPath.value ===
          "workspace/hub/users/u1/_ssh/cluster.u1.json",
        c.targetPath.value);
  const putsBefore = puts.length;
  c.editContent.value = '{"nodes": []}';
  await c.save();
  check("user newConfig PUT path",
        puts.length === putsBefore + 1 &&
        puts[puts.length - 1].path ===
          "workspace/hub/users/u1/_ssh/cluster.u1.json",
        JSON.stringify(puts[puts.length - 1] || {}));

  if (failures.length) {
    console.error("[FAIL] config dialog: " + failures.join("; "));
    process.exit(1);
  }
  console.log("CONFIG_DIALOG_OK");
})();
