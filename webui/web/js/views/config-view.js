"use strict";
/* 配置维护视图（v6）：
   - 左：通用配置（ssh / k8s 分层 + env.mooncake.sh）｜右：运行配置树（含 _configs.json 继承碎片）
   - 点击文件 -> 弹窗：左继承链（展开/收起 + 编辑/新建），右编辑器 / 生效只读视图
   - 逐文件草稿；取消只还原当前文件；保存不关窗；仅右上角 X 关闭（有未保存草稿需确认）
   运行框已移至“性能测试”页；本页只负责配置浏览与编辑。 */

const CfgNode = {
  name: "CfgNode",
  props: { node: { type: Object, required: true },
           depth: { type: Number, default: 0 } },
  template: `
  <div>
    <div class="cfg-row" :style="{ paddingLeft: (depth * 14 + 4) + 'px' }">
      <span v-if="node.isDir" class="tgl" @click="open = !open">{{ open ? "▾" : "▸" }}</span>
      <span v-else class="tgl tgl-dot"></span>
      <span class="cfg-name" :class="{ dir: node.isDir, frag: node.isFragment }"
            :title="node.path" @click="onName">{{ node.name }}</span>
      <span v-if="node.isFragment" class="cfg-frag-tag">继承</span>
      <span v-if="node.isDir" class="cfg-count">({{ node.count }})</span>
    </div>
    <div v-if="node.isDir" v-show="open">
      <cfg-node v-for="c in node.children" :key="c.path" :node="c"
                :depth="depth + 1"></cfg-node>
    </div>
  </div>`,
  setup(props) {
    // 默认全部折叠：目录需要逐层展开（文件多时不至于满屏刷出）
    const open = Vue.ref(false);
    const openFile = Vue.inject("openConfigFile", () => {});
    const onName = () => {
      if (props.node.isDir) open.value = !open.value;
      else openFile(props.node.path);
    };
    return { open, onName };
  },
};

/* 继承碎片（_configs.json）按父目录并入配置树节点（排在同级文件之前，
   不改变节点 count：count 只统计可运行配置）。 */
function _cfgWithFragments(root, fragments) {
  const dirs = {};
  (function walk(n) {
    if (n.isDir) {
      dirs[n.path] = n;
      (n.children || []).forEach(walk);
    }
  })(root);
  for (const f of fragments || []) {
    const cut = f.lastIndexOf("/");
    const dirPath = cut >= 0 ? f.slice(0, cut + 1) : "";
    const dir = dirs[dirPath];
    if (!dir) continue;
    if ((dir.children || []).some(c => c.path === f)) continue;
    dir.children.push({
      name: f.split("/").pop(), path: f, isDir: false,
      isFragment: true, children: [],
    });
  }
  (function sort(n) {
    if (!n.isDir) return;
    n.children.sort((a, b) => {
      const ka = a.isDir ? 0 : (a.isFragment ? 1 : 2);
      const kb = b.isDir ? 0 : (b.isFragment ? 1 : 2);
      return ka !== kb ? ka - kb : a.name.localeCompare(b.name);
    });
    n.children.forEach(sort);
  })(root);
  return root;
}

const ConfigView = {
  template: `
  <div class="page">
    <div class="mc-page-head">
      <div>
        <h1 class="title">配置维护
          <el-tag v-if="readOnly" size="small" type="warning" class="ml-2">只读</el-tag>
        </h1>
        <p class="desc">按 ssh / k8s 编辑通用配置与环境脚本（env.mooncake.sh）；打开运行配置弹窗后可查看各级 _configs.json 继承链、编辑任一层并查看合并后的生效配置（只读）。<template v-if="readOnly">当前查看的是其他用户的配置，仅可浏览。</template></p>
      </div>
    </div>
    <el-row :gutter="14">
      <el-col :span="10">
        <el-card shadow="never">
          <template #header>
            <div class="mc-toolbar">
              <b>通用配置</b>
              <span class="spacer"></span>
              <el-radio-group v-model="generalScope" size="small">
                <el-radio-button value="ssh">ssh</el-radio-button>
                <el-radio-button value="k8s">k8s</el-radio-button>
              </el-radio-group>
            </div>
          </template>
          <div v-if="!readOnly" class="newcfg-row">
            <el-input v-model="newCfgName" placeholder="新文件名，如 cluster.3nodes.json"
                      size="small" style="width: 220px"></el-input>
            <el-select v-model="newCfgSource" size="small" style="width: 230px" filterable
                       title="新文件的初始内容来源">
              <el-option v-for="t in newCfgSources" :key="t" :label="t" :value="t"></el-option>
            </el-select>
            <el-button size="small" type="primary" plain @click="newConfig">新建</el-button>
          </div>
          <div v-if="!readOnly" class="newcfg-hint">
            新建到 {{ newCfgDir }}；命名前缀约定：<code>cluster*</code> 进运行框 cluster 下拉，<code>global*</code>/<code>profile*</code> 同理
          </div>
          <div v-if="envItem" class="leaf general-item env-item"
               :title="envItem.path" @click="openFile(envItem.path)">
            <span class="cfg-env-tag">环境</span>
            <span class="general-path">{{ envItem.path }}</span>
            <span v-if="!envItem.exists" class="cfg-chain-none">（未创建）</span>
          </div>
          <div v-for="p in generalShown" :key="p" class="leaf general-item"
               :title="p" @click="openFile(p)">
            {{ p }}
          </div>
          <el-empty v-if="!envItem && !generalShown.length" description="无通用配置" :image-size="50"></el-empty>
        </el-card>
      </el-col>
      <el-col :span="14">
        <el-card shadow="never">
          <template #header>
            <div class="mc-toolbar">
              <b>运行配置</b>
              <span class="card-hint">目录默认折叠，点击文件名编辑（_configs.json 为继承碎片）</span>
            </div>
          </template>
          <div class="cfg-tree">
            <div v-for="f in globalFragments" :key="f" class="cfg-row cfg-global-frag">
              <span class="tgl tgl-dot"></span>
              <span class="cfg-name frag" :title="f" @click="openFile(f)">{{ f }}</span>
              <span class="cfg-frag-tag">继承</span>
            </div>
            <cfg-node v-for="root in treeRoots" :key="root.path" :node="root" :depth="0"></cfg-node>
          </div>
        </el-card>
      </el-col>
    </el-row>

    <el-dialog v-model="dlgOpen" width="96%" top="24px" class="cfg-dlg"
               :close-on-click-modal="false" :close-on-press-escape="false"
               :before-close="askClose">
      <template #header>
        <div class="cfg-dlg-head">
          <b>配置</b>
          <span v-if="headPath" class="cfg-dlg-path">{{ headPath }}</span>
          <el-tag v-if="editingEffective" size="small" type="success" effect="plain">生效（只读）</el-tag>
          <el-tag v-else-if="editingFragment" size="small" type="warning">编辑 _configs.json</el-tag>
          <el-tag v-if="!editingEffective && isNew" size="small" type="warning">新文件（未保存）</el-tag>
          <el-tag v-if="readOnly" size="small" type="warning" effect="plain">只读</el-tag>
        </div>
      </template>
      <div class="cfg-dlg-body" :class="{ 'has-chain': chain.inherits }">
        <div v-if="chain.inherits" class="cfg-chain" v-loading="chain.loading">
          <div class="cfg-chain-title">
            配置继承链（自上而下共 {{ chain.levels.length }} 层；各级 _configs.json 依次合并到本文件）
          </div>
          <div v-for="(lv, i) in chain.levels" :key="lv.kind + ':' + lv.path"
               class="cfg-chain-item"
               :class="{ self: lv.kind === 'self', active: targetKind === 'file' && targetPath === lv.path }">
            <div class="cfg-chain-head">
              <el-tag size="small" :type="lv.kind === 'self' ? 'primary' : 'info'">
                {{ lv.kind === 'self' ? '本文件' : ('L' + (i + 1)) }}
              </el-tag>
              <span class="cfg-chain-path" :title="lv.path">{{ lv.path }}</span>
              <el-tag v-if="lv.kind !== 'self' && !lv.exists" size="small"
                      type="warning" effect="plain">无</el-tag>
              <el-tag v-if="isDirty(lv.path)" size="small" type="danger"
                      effect="plain">未保存</el-tag>
              <span class="spacer"></span>
              <el-button size="small" text @click="toggleLevel(lv)">
                {{ openLevels[lv.path] ? '收起' : '展开' }}
              </el-button>
              <el-button size="small" link type="primary"
                         :disabled="readOnly"
                         :title="readOnly ? '只读：当前查看的是其他用户的配置' : ''"
                         @click="selectLevel(lv)">
                {{ (lv.kind === 'self' || lv.exists) ? '编辑' : '新建' }}
              </el-button>
            </div>
            <div v-if="openLevels[lv.path]">
              <pre v-if="levelPreview(lv) !== null" class="cfg-chain-pre">{{ levelPreview(lv) }}</pre>
              <div v-else-if="lv.kind !== 'self' && !lv.exists"
                   class="cfg-chain-none">该级没有 _configs.json</div>
              <el-alert v-if="lv.error && lv.kind !== 'self'" :title="lv.error" type="error"
                        :closable="false" show-icon class="mt-2"></el-alert>
            </div>
          </div>
          <div class="cfg-chain-item" :class="{ active: editingEffective }">
            <div class="cfg-chain-head">
              <el-tag size="small" type="success" effect="plain">生效</el-tag>
              <span class="cfg-chain-path">合并后（各级 _configs.json → 本文件）</span>
              <span class="spacer"></span>
              <el-button size="small" text @click="viewEffective">查看</el-button>
            </div>
          </div>
        </div>
        <div class="cfg-editor-pane">
          <template v-if="editingEffective">
            <el-alert v-if="chain.error" :title="chain.error" type="error"
                      :closable="false" show-icon class="mb-2"></el-alert>
            <pre class="cfg-effective-view">{{ chain.effective || '（无可合并内容）' }}</pre>
          </template>
          <template v-else>
            <el-input type="textarea" :rows="22" v-model="editContent" class="editor"
                      ref="editInput" :readonly="readOnly"></el-input>
            <el-alert v-if="editMsg.text" :type="editMsg.ok ? 'success' : 'error'"
                      :title="editMsg.text" :closable="false" show-icon class="mt-2" />
          </template>
        </div>
      </div>
      <template #footer>
        <el-button size="small" :disabled="!canCancel" :title="cancelHint"
                   @click="cancelCurrent">取消</el-button>
        <el-button size="small" :disabled="!canValidate" :title="validateHint"
                   @click="validate">校验</el-button>
        <el-button size="small" type="primary" :disabled="!canSave" :loading="saving"
                   :title="saveHint" @click="save">保存</el-button>
      </template>
    </el-dialog>
  </div>
`,
  setup() {
    const treeRoots = Vue.ref([]);
    const general = Vue.ref([]);
    const generalItems = Vue.ref([]);
    const generalDirs = Vue.ref({});
    const envItem = Vue.ref(null);
    const globalFragments = Vue.ref([]);
    const readOnly = Vue.ref(false);

    // 通用配置部署分层（ssh / k8s），选择持久化
    const SCOPE_KEY = "mcweb-cfg-scope";
    function _loadScope() {
      try {
        return localStorage.getItem(SCOPE_KEY) === "k8s" ? "k8s" : "ssh";
      } catch (e) { return "ssh"; }
    }
    const generalScope = Vue.ref(_loadScope());
    Vue.watch(generalScope, v => {
      try { localStorage.setItem(SCOPE_KEY, v); } catch (e) { /* ignore */ }
    });
    const generalShown = Vue.computed(() =>
      (generalItems.value || [])
        .filter(it => it.owner === (generalScope.value === "k8s" ? "_k8s" : "_ssh"))
        .map(it => it.path));
    // 后端 general_dirs 的键是 _ssh/_k8s；UI radio 值是 ssh/k8s（不能直接互查）。
    // local 视图落 configs/_ssh|_k8s/，工号视图落 workspace/hub/users/<工号>/_ssh|_k8s/。
    const newCfgDir = Vue.computed(() => {
      const key = generalScope.value === "k8s" ? "_k8s" : "_ssh";
      return generalDirs.value[key] || ("configs/" + key + "/");
    });

    // 新建配置：模板随部署分层；候选 = 同组模板 + 该组现有配置
    const newCfgName = Vue.ref("");
    const newCfgSource = Vue.ref("");
    const newCfgSources = Vue.computed(() => {
      const tplDir = "configs/" +
        (generalScope.value === "k8s" ? "_k8s" : "_ssh") + "/";
      return [tplDir + "cluster.example.json", tplDir + "global.example.json",
              tplDir + "profile.example.json", ...generalShown.value];
    });
    Vue.watch(newCfgSources, list => {
      if (!list.includes(newCfgSource.value)) newCfgSource.value = list[0] || "";
    }, { immediate: true });

    // ---- 弹窗状态：target（右侧文件/生效只读）+ 逐文件草稿 ----
    const dlgOpen = Vue.ref(false);
    const editInput = Vue.ref(null);
    const targetKind = Vue.ref("file");     // "file" | "effective"
    const targetPath = Vue.ref("");
    const drafts = Vue.reactive({});        // path -> {content, snapshot, isNew, msg}
    const saving = Vue.ref(false);
    const chain = Vue.reactive({ inherits: false, levels: [], effective: "",
                                 error: "", loading: false });
    const chainRoot = Vue.ref("");          // 本文件（链与生效的计算目标）
    const openLevels = Vue.reactive({});    // path -> 预览是否展开

    function shortName(p) { return (p || "").split("/").pop(); }

    const curDraft = Vue.computed(() =>
      targetKind.value === "file" ? (drafts[targetPath.value] || null) : null);
    const editPath = Vue.computed(() =>
      targetKind.value === "file" ? targetPath.value : "");
    const headPath = Vue.computed(() =>
      targetKind.value === "effective" ? (chainRoot.value || "") : targetPath.value);
    const editContent = Vue.computed({
      get: () => { const d = curDraft.value; return d ? d.content : ""; },
      set: v => { const d = curDraft.value; if (d) d.content = v; },
    });
    const editMsg = Vue.computed(() => {
      const d = curDraft.value;
      return d ? d.msg : { text: "", ok: true };
    });
    const dirty = Vue.computed(() => {
      const d = curDraft.value;
      return !!d && d.content !== d.snapshot;
    });
    const isNew = Vue.computed(() => !!(curDraft.value && curDraft.value.isNew));
    const editingEffective = Vue.computed(() => targetKind.value === "effective");
    const editingFragment = Vue.computed(() =>
      targetKind.value === "file" && /(^|\/)_configs\.json$/.test(targetPath.value));
    function isDirty(path) {
      const d = drafts[path];
      return !!d && d.content !== d.snapshot;
    }
    const dirtyPaths = Vue.computed(() =>
      Object.keys(drafts).filter(p => isDirty(p)));

    const canCancel = Vue.computed(() =>
      !readOnly.value && !editingEffective.value && dirty.value);
    const canValidate = Vue.computed(() =>
      !readOnly.value && !editingEffective.value && !!editPath.value);
    const canSave = Vue.computed(() =>
      !readOnly.value && !editingEffective.value && dirty.value && !saving.value);
    const cancelHint = Vue.computed(() => {
      if (editingEffective.value) return "只读视图：生效配置不可编辑";
      if (readOnly.value) return "只读：当前查看的是其他用户的配置";
      if (!dirty.value) return "当前文件没有未保存的修改";
      return "还原当前文件的未保存修改（不关闭弹窗）";
    });
    const validateHint = Vue.computed(() => {
      if (editingEffective.value) return "只读视图：生效配置不可编辑";
      if (readOnly.value) return "只读：当前查看的是其他用户的配置";
      return "校验当前文件内容（不落盘）";
    });
    const saveHint = Vue.computed(() => {
      if (editingEffective.value) return "只读视图：生效配置不可编辑";
      if (readOnly.value) return "只读：当前查看的是其他用户的配置";
      if (!dirty.value) return "没有需要保存的修改";
      return "保存当前文件（不关闭弹窗）";
    });

    function _focusEditor() {
      Vue.nextTick(() => { if (editInput.value) editInput.value.focus(); });
    }

    function _ensureDraft(path, content, opts) {
      if (!drafts[path]) {
        drafts[path] = {
          content: content, snapshot: content,
          isNew: !!(opts && opts.isNew),
          msg: { text: (opts && opts.msg) || "", ok: true },
        };
      }
      return drafts[path];
    }

    function _resetDlgSession() {
      Object.keys(drafts).forEach(k => { delete drafts[k]; });
      Object.keys(openLevels).forEach(k => { delete openLevels[k]; });
      chain.inherits = false;
      chain.levels = [];
      chain.effective = "";
      chain.error = "";
      chain.loading = false;
      chainRoot.value = "";
      targetKind.value = "file";
      targetPath.value = "";
    }

    function toggleLevel(lv) { openLevels[lv.path] = !openLevels[lv.path]; }

    function levelPreview(lv) {
      const d = drafts[lv.path];
      if (d) return d.content || "（空）";
      if (lv.exists && !lv.error) return lv.content;
      return null;
    }

    async function _loadChain(path) {
      chain.loading = true;
      try {
        const r = await api("GET", "/api/config/chain?path=" +
                            encodeURIComponent(path));
        chain.inherits = !!r.inherits;
        chain.levels = r.levels || [];
        chain.effective = r.effective || "";
        chain.error = r.error || "";
        for (const lv of chain.levels) {
          if (!(lv.path in openLevels)) openLevels[lv.path] = true;
        }
        return r;
      } finally {
        chain.loading = false;
      }
    }

    // 链刷新后同步「无修改草稿」的基线（有未保存修改的草稿保留）
    function _syncDrafts() {
      for (const lv of chain.levels) {
        const d = drafts[lv.path];
        if (!d || !lv.exists || lv.content === undefined) continue;
        if (d.content === d.snapshot && d.content !== lv.content) {
          d.content = lv.content;
          d.snapshot = lv.content;
        }
      }
    }

    // 显式入口：点任一层（含本文件）的「编辑/新建」切换到该文件（逐文件保留草稿）
    function selectLevel(lv) {
      if (readOnly.value || !lv || !lv.path) return;
      const path = lv.path;
      if (!drafts[path]) {
        const exists = lv.kind === "self" || lv.exists;
        _ensureDraft(path, exists ? (lv.content || "") : "{\n\n}",
                     { isNew: !exists });
        if (!exists) drafts[path].msg.text = "该级没有 _configs.json，保存后创建";
      }
      targetKind.value = "file";
      targetPath.value = path;
      _focusEditor();
    }

    function viewEffective() {
      targetKind.value = "effective";
      targetPath.value = "";
    }

    function _cfgWsQuery() {
      return "?user=" + encodeURIComponent(store.wsUser || "local");
    }

    function toNode(treeNode) {
      const children = [
        ...treeNode.dirs.map(toNode),
        ...treeNode.files.map(f => ({ name: f.split("/").pop(), path: f,
                                      isDir: false, isFragment: false, children: [] })),
      ];
      return { name: treeNode.name, path: treeNode.path, isDir: true,
               isFragment: false, count: _cfgTreeCount(treeNode), children };
    }
    function _cfgTreeCount(n) {
      return n.files.length + n.dirs.reduce((a, d) => a + _cfgTreeCount(d), 0);
    }

    async function loadAll() {
      try {
        const cfg = await api("GET", "/api/configs" + _cfgWsQuery());
        store.cfgTree = cfg;
        readOnly.value = cfg.view ? !cfg.view.writable : false;
        general.value = cfg.general || [];
        generalItems.value = cfg.general_items || [];
        generalDirs.value = cfg.general_dirs || {
          _ssh: "configs/_ssh/", _k8s: "configs/_k8s/",
        };
        envItem.value = (cfg.env && cfg.env.path) ? cfg.env : null;
        globalFragments.value = cfg.global_fragments || [];
        treeRoots.value = Object.values(cfg.categories || {})
          .sort((a, b) => a.tree.path.localeCompare(b.tree.path))
          .map(c => _cfgWithFragments(toNode(c.tree), c.fragments || []));
      } catch (e) {
        ElementPlus.ElMessage.error("加载配置失败: " + e.message);
      }
    }

    async function openFile(path) {
      if (dlgOpen.value) return;
      _resetDlgSession();
      let r;
      try {
        r = await _loadChain(path);
      } catch (e) {
        ElementPlus.ElMessage.error(e.message);
        return;
      }
      const self = (r.levels || []).find(lv => lv.kind === "self") ||
                   { content: "", exists: true };
      chainRoot.value = r.inherits ? path : "";
      _ensureDraft(path, self.content || "", { isNew: self.exists === false });
      if (self.exists === false) {
        drafts[path].msg.text = "文件尚不存在，保存后创建";
      }
      targetKind.value = "file";
      targetPath.value = path;
      dlgOpen.value = true;
      _focusEditor();
    }

    // 关闭弹窗的唯一通道 = 右上角 X（ESC 已禁用）；任一草稿未保存时确认
    function askClose(done) {
      const close = () => {
        _resetDlgSession();
        dlgOpen.value = false;
        if (typeof done === "function") done();
      };
      const dirtyList = dirtyPaths.value.slice();
      if (!dirtyList.length) { close(); return; }
      const shown = dirtyList.slice(0, 5).join("、") +
        (dirtyList.length > 5 ? " 等 " + dirtyList.length + " 个文件" : "");
      ElementPlus.ElMessageBox.confirm(
        "以下文件有未保存的修改，丢弃并关闭？\n" + shown, "未保存的修改",
        { confirmButtonText: "丢弃修改", cancelButtonText: "继续编辑",
          type: "warning", confirmButtonClass: "el-button--danger" })
        .then(() => close())
        .catch(() => { /* 继续编辑 */ });
    }

    // 新建通用配置：落到当前部署分层目录
    async function newConfig() {
      if (readOnly.value) return;
      const name = newCfgName.value.trim();
      if (!name.endsWith(".json")) {
        ElementPlus.ElMessage.warning("新文件名必须以 .json 结尾");
        return;
      }
      if (!newCfgSource.value) {
        ElementPlus.ElMessage.warning("请选择初始内容来源");
        return;
      }
      const path = newCfgDir.value + name;
      if (general.value.includes(path)) {
        ElementPlus.ElMessage.warning("文件已存在：" + path);
        return;
      }
      try {
        const r = await api("GET", "/api/config?path=" +
                            encodeURIComponent(newCfgSource.value));
        if (dlgOpen.value) return;
        _resetDlgSession();
        _ensureDraft(path, r.content, {
          isNew: true,
          msg: "新文件（基于 " + newCfgSource.value + "，保存后创建）",
        });
        targetKind.value = "file";
        targetPath.value = path;
        dlgOpen.value = true;
        _focusEditor();
      } catch (e) {
        ElementPlus.ElMessage.error("读取复制源失败: " + e.message);
      }
    }

    // 取消：只还原当前文件的未保存修改（不关闭弹窗）
    async function cancelCurrent() {
      if (!canCancel.value) return;
      const path = targetPath.value;
      try {
        await confirmDanger(
          "丢弃当前文件「" + path + "」的未保存修改？", "取消修改");
      } catch (e) { return; }
      const d = drafts[path];
      if (!d) return;
      d.content = d.snapshot;
      d.msg.text = "";
      d.msg.ok = true;
    }

    async function validate() {
      if (!canValidate.value) return;
      const d = curDraft.value;
      if (!d) return;
      const path = targetPath.value;
      try {
        const r = await api("POST", "/api/config/validate",
                            { path: path, content: d.content });
        d.msg.ok = (r.errors || []).length === 0;
        d.msg.text = d.msg.ok ? "校验通过" : (r.errors || []).join("；");
      } catch (e) { d.msg.ok = false; d.msg.text = e.message; }
    }

    // 保存：不关闭弹窗；原地刷新继承链与生效配置
    async function save() {
      if (!canSave.value) return;
      const d = curDraft.value;
      if (!d) return;
      const path = targetPath.value;
      saving.value = true;
      try {
        await api("PUT", "/api/config", { path: path, content: d.content });
        ElementPlus.ElMessage.success("已保存");
        d.snapshot = d.content;
        d.isNew = false;
        d.msg.text = "";
        d.msg.ok = true;
        await loadAll();
        if (chain.inherits || chainRoot.value) {
          const root = chainRoot.value || path;
          try {
            await _loadChain(root);
            _syncDrafts();
          } catch (e) { /* 链刷新失败：保留当前编辑视图 */ }
        }
      } catch (e) {
        d.msg.ok = false;
        d.msg.text = e.message;
      } finally {
        saving.value = false;
      }
    }

    function onEditorKey(e) {
      if (!dlgOpen.value) return;
      if (!(e.ctrlKey || e.metaKey)) return;
      if (e.key === "s" || e.key === "S") {
        e.preventDefault();
        if (canSave.value) save();
      } else if (e.key === "Enter") {
        e.preventDefault();
        if (canValidate.value) validate();
      }
    }
    Vue.provide("openConfigFile", openFile);
    Vue.watch(() => store.wsUser, () => {
      _resetDlgSession();
      dlgOpen.value = false;
      loadAll();
    });
    Vue.onMounted(() => { loadAll(); window.addEventListener("keydown", onEditorKey); });
    // 每次切入页签都重新拉取：手动创建/修改的配置文件切回即自动可见
    Vue.onActivated(loadAll);
    Vue.onUnmounted(() => window.removeEventListener("keydown", onEditorKey));

    return { treeRoots, general, generalItems, generalShown, generalScope,
             newCfgDir, envItem, globalFragments, readOnly, openFile,
             newCfgName, newCfgSource, newCfgSources, newConfig,
             dlgOpen, editInput, editPath, headPath, editContent, editMsg,
             saving, dirty, isNew, askClose, validate, save, loadAll,
             chain, chainRoot, openLevels, effOpen: editingEffective,
             editingFragment, editingEffective, targetKind, targetPath,
             selectLevel, viewEffective, cancelCurrent,
             canCancel, canValidate, canSave,
             cancelHint, validateHint, saveHint,
             isDirty, levelPreview, toggleLevel, shortName, drafts };
  },
};
