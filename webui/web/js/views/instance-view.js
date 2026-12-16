"use strict";
/* 实例详情视图：浏览器式页签（可同时打开多个实例）+ 实例信息 + 操作 +
   日志查看。组合实例（Rank+Recall 并行）日志按 rank/recall 上下分屏展示。 */

function _instResultsTarget(tsDir) {
  const rel = String(tsDir || "").replace(/^outputs[\\/]/, "");
  return rel.split("/")[0];
}

/* 报表定位：run 产物目录拆分（root = outputs 下的一级目录；base = ts_dir 的
   子路径，可为空或已含 rank/recall）。 */
function _reportLoc(tsDir) {
  const rel = String(tsDir || "").replace(/^outputs[\\/]/, "");
  const parts = rel.split("/").filter(Boolean);
  return { root: parts[0] || "", base: parts.slice(1).join("/") };
}

/* 在 outputs/<root>/tree 的 files 里挑报表：优先本前缀的 overview.html，
   其次 report.html；strict=true 时不在前缀外兜底（双任务按角色隔离）。 */
function _pickReport(files, pref, strict) {
  pref = pref || "";
  const list = files || [];
  const inPref = f => !pref || f.startsWith(pref);
  const hit =
    list.find(f => f === pref + "report/overview.html") ||
    list.find(f => inPref(f) && /(^|\/)report\/overview\.html$/.test(f)) ||
    list.find(f => inPref(f) && /(^|\/)report\/report\.html$/.test(f)) ||
    list.find(f => inPref(f) && /(^|\/)report\/[^/]+\/report\.html$/.test(f));
  if (hit) return hit;
  if (strict) return "";
  return list.find(f => /(^|\/)report\/overview\.html$/.test(f)) ||
         list.find(f => /(^|\/)report\/report\.html$/.test(f)) || "";
}

/* 单个日志流面板（rank / recall / all 各一份），自带分页、搜索、换行。
   两种形态（同一组件，fs prop 切换，参考结果页 res-pane 先例）：
   - 行内：300px 高、紧凑工具栏（复制 / 换行 / 搜索 ↑↓）
   - 全屏弹窗（fs=true）：SD 日志终端布局——操作行（复制/下载/清屏/
     自动滚动/换行）+ 搜索行（计数/首个/上一个/下一个/最后一个/仅显示匹配行）
     + 铺满剩余高度的终端区。行内形态的「全屏」按钮打开独立弹窗实例。 */
const InstanceLogPane = {
  name: "InstanceLogPane",
  props: { rid: { type: String, default: "" },
           stream: { type: String, default: "all" },
           title: { type: String, default: "" },
           live: { type: Boolean, default: false },
           ticket: { type: Number, default: 0 },
           resync: { type: Number, default: 0 },
           fs: { type: Boolean, default: false } },
  template: `
  <div class="ilog-pane" :class="{ 'ilog-fs': fs }">
    <div class="ilog-head" v-if="title">{{ title }}</div>

    <!-- 行内紧凑工具栏 -->
    <div v-if="!fs" class="log-toolbar">
      <el-button size="small" @click="copyLog">复制</el-button>
      <el-tooltip placement="top" content="续接日志（webui 重启 / 断网后从当前进度续接）">
        <el-button size="small" :disabled="!rid" @click="reconnect">续接日志</el-button>
      </el-tooltip>
      <el-tag v-if="connLost" size="small" type="danger" effect="plain"
              class="ilog-conn" title="日志连接中断：可点「续接日志」继续">连接断开</el-tag>
      <span class="log-wrap-toggle">
        <el-switch v-model="logWrap" size="small" />
        <span class="log-wrap-label" @click="logWrap = !logWrap">自动换行</span>
      </span>
      <span class="hint ilog-progress" v-if="offset">已加载 {{ fmtBytes(offset) }} / {{ fmtBytes(size) }}</span>
      <span class="spacer"></span>
      <el-input v-model="searchQ" size="small" placeholder="搜索日志（高亮+跳转）"
                clearable style="width: 210px" @keyup.enter="nextMatch" />
      <el-button size="small" :disabled="!matchCount" @click="prevMatch">↑</el-button>
      <el-button size="small" :disabled="!matchCount" @click="nextMatch">↓</el-button>
      <span v-if="searchQ" class="log-match-count mc-num">{{ matchCount ? (matchIdx + 1) + "/" + matchCount : "0/0" }}</span>
      <el-tooltip placement="top"
                  :content="rid ? '全屏查看日志' : '该实例尚未运行，无日志可全屏查看'">
        <span>
          <el-button size="small" circle :disabled="!rid" aria-label="全屏查看日志"
                     @click="fsOpen = true">
            <el-icon><component is="FullScreen"/></el-icon>
          </el-button>
        </span>
      </el-tooltip>
    </div>

    <!-- 全屏形态：操作行 + 搜索行（SD 日志终端那一套） -->
    <template v-else>
      <div class="log-toolbar">
        <el-button size="small" @click="copyLog">复制</el-button>
        <el-button size="small" @click="downloadLog">下载</el-button>
        <el-tooltip placement="top" content="续接日志（webui 重启 / 断网后从当前进度续接）">
          <el-button size="small" :disabled="!rid" @click="reconnect">续接日志</el-button>
        </el-tooltip>
        <el-tag v-if="connLost" size="small" type="danger" effect="plain"
                class="ilog-conn" title="日志连接中断：可点「续接日志」继续">连接断开</el-tag>
        <el-button size="small" @click="clearLog">清屏</el-button>
        <span class="log-wrap-toggle">
          <el-switch v-model="autoScroll" size="small" />
          <span class="log-wrap-label" @click="autoScroll = !autoScroll">自动滚动</span>
        </span>
        <span class="log-wrap-toggle">
          <el-switch v-model="logWrap" size="small" />
          <span class="log-wrap-label" @click="logWrap = !logWrap">自动换行</span>
        </span>
        <span class="hint ilog-progress" v-if="offset">已加载 {{ fmtBytes(offset) }} / {{ fmtBytes(size) }}</span>
        <span class="spacer"></span>
      </div>
      <div class="log-toolbar">
        <el-input v-model="searchQ" size="small" placeholder="搜索日志（忽略大小写，Enter 下一个）"
                  clearable style="width: 260px" @keyup.enter="nextMatch" />
        <span class="log-match-count mc-num">{{ matchCount ? (matchIdx + 1) + "/" + matchCount : "0/0" }}</span>
        <el-button size="small" :disabled="!matchCount"
                   :title="matchCount ? '' : '无匹配行：先输入搜索词'" @click="firstMatch">首个</el-button>
        <el-button size="small" :disabled="!matchCount"
                   :title="matchCount ? '' : '无匹配行：先输入搜索词'" @click="prevMatch">上一个</el-button>
        <el-button size="small" :disabled="!matchCount"
                   :title="matchCount ? '' : '无匹配行：先输入搜索词'" @click="nextMatch">下一个</el-button>
        <el-button size="small" :disabled="!matchCount"
                   :title="matchCount ? '' : '无匹配行：先输入搜索词'" @click="lastMatch">最后一个</el-button>
        <span class="log-wrap-toggle" :title="searchQ ? '' : '先输入搜索词再过滤'">
          <el-switch v-model="filterOnly" size="small" :disabled="!searchQ" />
          <span class="log-wrap-label" @click="searchQ && (filterOnly = !filterOnly)">仅显示匹配行</span>
        </span>
        <span class="spacer"></span>
      </div>
    </template>

    <div class="logview ilog-view" ref="logEl" :class="{ 'log-nowrap': !logWrap }">
      <div v-for="item in displayLines" :key="item.idx"
           :class="[item.ln.cls, { 'ln-cur-match': item.idx === curMatchLine }]">
        <template v-if="searchQ && hasHit(item.ln.text)">
          <span v-for="(seg, j) in lineSegs(item.ln.text)" :key="j"
                :class="{ 'ln-mark': seg.hit }">{{ seg.t }}</span>
        </template>
        <template v-else>{{ item.ln.text }}</template>
      </div>
      <div v-if="!displayLines.length" class="hint hint-pad">
        {{ rid ? (loading ? "加载中…" : (filterOnly && searchQ ? "（无匹配行）" : "（本流暂无日志）")) : "该实例尚未运行" }}
      </div>
    </div>

    <!-- 全屏弹窗：独立实例（关闭即销毁轮询），仅行内形态有入口 -->
    <el-dialog v-if="!fs" v-model="fsOpen" fullscreen destroy-on-close append-to-body
               :close-on-click-modal="false" class="ilog-fs-dialog" :title="fsTitle">
      <instance-log-pane v-if="fsOpen" fs :rid="rid" :stream="stream"
                         :live="live" :ticket="ticket" :resync="resync"></instance-log-pane>
    </el-dialog>
  </div>`,
  setup(props) {
    const lines = Vue.ref([]);
    const offset = Vue.ref(0);
    const size = Vue.ref(0);
    const rem = Vue.ref("");
    const eof = Vue.ref(true);
    const loading = Vue.ref(false);
    const connLost = Vue.ref(false);    // 轮询失败/断线（可点「重连」续接）
    const logEl = Vue.ref(null);
    let wrap = true;
    try { wrap = localStorage.getItem("mcweb-wrap") !== "0"; } catch (e) { /* ignore */ }
    const logWrap = Vue.ref(wrap);
    const searchQ = Vue.ref("");
    const matchIdx = Vue.ref(0);
    const autoScroll = Vue.ref(true);     // 全屏形态：新内容始终跟随到底部
    const filterOnly = Vue.ref(false);    // 全屏形态：仅显示匹配行
    const fsOpen = Vue.ref(false);
    let timer = null;

    const fsTitle = Vue.computed(() => {
      const left = props.title || "日志";
      return props.rid ? left + " ｜ " + props.rid : left;
    });

    function classify(ln) {
      if (/\bFAIL\b|\bERROR\b/.test(ln)) return "ln-err";
      if (/\bWARN\b/.test(ln)) return "ln-warn";
      if (/SUMMARY: all .* OK|queue finished/.test(ln)) return "ln-ok";
      return "";
    }
    function fmtBytes(n) {
      n = Number(n) || 0;
      if (n < 1024) return n + " B";
      if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KB";
      if (n < 1024 * 1024 * 1024) return (n / (1024 * 1024)).toFixed(1) + " MB";
      return (n / (1024 * 1024 * 1024)).toFixed(2) + " GB";
    }
    function append(text) {
      if (!text) return;
      const el = logEl.value;
      const nearBottom = !el || (el.scrollHeight - el.scrollTop - el.clientHeight < 60);
      // 行内：接近底部才跟随；全屏：由「自动滚动」开关显式决定
      const follow = props.fs ? autoScroll.value : nearBottom;
      const parts = (rem.value + text).split("\n");
      rem.value = parts.pop();
      for (const ln of parts) lines.value.push({ text: ln, cls: classify(ln) });
      if (lines.value.length > 20000)
        lines.value.splice(0, lines.value.length - 20000);
      if (follow) Vue.nextTick(() => {
        if (logEl.value) logEl.value.scrollTop = logEl.value.scrollHeight;
      });
    }
    function reset() {
      lines.value = []; offset.value = 0; size.value = 0; rem.value = "";
      eof.value = true; matchIdx.value = 0;
    }
    async function pullOnce() {
      if (!props.rid) return false;
      const r = await api("GET", "/api/runs/" + encodeURIComponent(props.rid) +
        "/log?offset=" + offset.value + "&stream=" + encodeURIComponent(props.stream));
      // 日志文件被重建/回绕（size 变小）：重置后从头续接
      if (Number(r.size || 0) < offset.value) {
        reset();
        return true;
      }
      if (r.content) append(r.content);
      offset.value = r.offset;
      size.value = r.size;
      eof.value = r.eof;
      return !r.eof;
    }
    async function poll() {
      if (loading.value || !props.rid) return;
      loading.value = true;
      try {
        // drain several pages per tick so a finished run's log fills fast
        for (let i = 0; i < 8; i++) {
          const more = await pullOnce();
          if (!more) break;
        }
        connLost.value = false;
      } catch (e) {
        connLost.value = true;      // 断线/服务重启：显示状态，允许手动重连
      } finally { loading.value = false; }
    }

    // 「重连」：从当前 offset 续接（不重置已读位置），并恢复轮询
    function reconnect() {
      connLost.value = false;
      eof.value = false;
      poll();
    }

    const matchLines = Vue.computed(() => {
      const q = searchQ.value.trim().toLowerCase();
      if (!q) return [];
      const hits = [];
      lines.value.forEach((ln, i) => {
        if (ln.text.toLowerCase().includes(q)) hits.push(i);
      });
      return hits;
    });
    const matchCount = Vue.computed(() => matchLines.value.length);
    const curMatchLine = Vue.computed(() =>
      matchCount.value ? matchLines.value[matchIdx.value % matchCount.value] : -1);
    const displayLines = Vue.computed(() => {
      const filter = props.fs && filterOnly.value && !!searchQ.value.trim();
      const out = [];
      for (let i = 0; i < lines.value.length; i++) {
        const ln = lines.value[i];
        if (filter && !hasHit(ln.text)) continue;
        out.push({ ln, idx: i });
      }
      return out;
    });
    const curDisplayIdx = Vue.computed(() => {
      const cur = curMatchLine.value;
      if (cur < 0) return -1;
      const list = displayLines.value;
      for (let i = 0; i < list.length; i++) if (list[i].idx === cur) return i;
      return -1;
    });
    function hasHit(text) {
      const q = searchQ.value.trim().toLowerCase();
      return !!q && text.toLowerCase().includes(q);
    }
    function lineSegs(text) {
      const q = searchQ.value.trim();
      if (!q) return [{ t: text, hit: false }];
      const lower = text.toLowerCase(), lq = q.toLowerCase();
      const out = [];
      let pos = 0;
      for (;;) {
        const at = lower.indexOf(lq, pos);
        if (at < 0) {
          if (pos < text.length) out.push({ t: text.slice(pos), hit: false });
          break;
        }
        if (at > pos) out.push({ t: text.slice(pos, at), hit: false });
        out.push({ t: text.slice(at, at + q.length), hit: true });
        pos = at + q.length;
      }
      return out.length ? out : [{ t: text, hit: false }];
    }
    function scrollToCurMatch() {
      Vue.nextTick(() => {
        const el = logEl.value, idx = curDisplayIdx.value;
        if (!el || idx < 0 || !el.children[idx]) return;
        el.children[idx].scrollIntoView({ block: "center" });
      });
    }
    function nextMatch() {
      if (!matchCount.value) return;
      matchIdx.value = (matchIdx.value + 1) % matchCount.value;
      scrollToCurMatch();
    }
    function prevMatch() {
      if (!matchCount.value) return;
      matchIdx.value = (matchIdx.value - 1 + matchCount.value) % matchCount.value;
      scrollToCurMatch();
    }
    function firstMatch() {
      if (!matchCount.value) return;
      matchIdx.value = 0;
      scrollToCurMatch();
    }
    function lastMatch() {
      if (!matchCount.value) return;
      matchIdx.value = matchCount.value - 1;
      scrollToCurMatch();
    }
    function clearLog() {
      lines.value = [];
      matchIdx.value = 0;
    }
    function downloadLog() {
      const text = lines.value.map(l => l.text).join("\n");
      if (!text) { ElementPlus.ElMessage.warning("暂无已加载日志可下载"); return; }
      const suffix = props.stream && props.stream !== "all" ? "." + props.stream : "";
      try {
        const blob = new Blob([text], { type: "text/plain;charset=utf-8" });
        const url = URL.createObjectURL(blob);
        const a = document.createElement("a");
        a.href = url;
        a.download = (props.rid || "log") + suffix + ".log";
        document.body.appendChild(a);
        a.click();
        document.body.removeChild(a);
        URL.revokeObjectURL(url);
      } catch (e) {
        ElementPlus.ElMessage.error("下载失败: " + e.message);
      }
    }
    Vue.watch(searchQ, () => { matchIdx.value = 0; scrollToCurMatch(); });
    Vue.watch(() => props.rid, () => { reset(); poll(); });
    Vue.watch(() => props.stream, () => { reset(); poll(); });
    Vue.watch(() => props.ticket, () => { reset(); poll(); });
    // 实例详情「重连」/自动重连：只续接，不重置已读进度
    Vue.watch(() => props.resync, () => { reconnect(); });
    // 状态从终态回到 running（被 reattach 修复）时自动恢复轮询
    Vue.watch(() => props.live, (now) => { if (now) { eof.value = false; poll(); } });
    Vue.watch(logWrap, v => {
      try { localStorage.setItem("mcweb-wrap", v ? "1" : "0"); } catch (e) { /* ignore */ }
    });
    Vue.watch(autoScroll, v => {
      if (v && logEl.value) logEl.value.scrollTop = logEl.value.scrollHeight;
    });
    Vue.watch(filterOnly, () => { matchIdx.value = 0; scrollToCurMatch(); });
    async function copyLog() {
      const text = lines.value.map(l => l.text).join("\n");
      try {
        await navigator.clipboard.writeText(text);
        ElementPlus.ElMessage.success("日志已复制");
      } catch (e) {
        try {
          const ta = document.createElement("textarea");
          ta.value = text;
          document.body.appendChild(ta);
          ta.select();
          document.execCommand("copy");
          document.body.removeChild(ta);
          ElementPlus.ElMessage.success("日志已复制");
        } catch (e2) {
          ElementPlus.ElMessage.error("复制失败: " + e2.message);
        }
      }
    }
    Vue.onMounted(() => {
      poll();
      timer = setInterval(() => {
        if (props.live || !eof.value) poll();
      }, 1500);
    });
    Vue.onUnmounted(() => clearInterval(timer));

    return { lines, offset, size, loading, logEl, logWrap, searchQ, matchIdx,
             matchCount, curMatchLine, displayLines, hasHit, lineSegs,
             nextMatch, prevMatch, firstMatch, lastMatch,
             autoScroll, filterOnly, fsOpen, fsTitle, clearLog, downloadLog,
             connLost, reconnect, copyLog, fmtBytes };
  },
};

const InstanceView = {
  name: "InstanceView",
  template: `
  <div class="page">
    <el-tabs v-if="tabs.length" :model-value="active" type="card" closable
             class="inst-tabs" @tab-click="(p) => activate(p.paneName)"
             @tab-remove="closeTab">
      <el-tab-pane v-for="iid in tabs" :key="iid" :name="iid" :label="nameOf(iid)" lazy>
        <template #label>
          <span class="it-label">
            <span class="badge-dot" :class="tabDot(iid)" aria-hidden="true"></span>
            <span class="it-name">{{ nameOf(iid) }}</span>
          </span>
        </template>
      </el-tab-pane>
    </el-tabs>

    <el-card v-if="!tabs.length" shadow="never">
      <el-empty description="还没有打开实例详情" :image-size="80">
        <el-button type="primary" size="small" @click="goPerf">去性能测试页选择实例</el-button>
      </el-empty>
    </el-card>

    <template v-else-if="detail">
      <el-card shadow="never" class="inst-detail-head" v-loading="loading">
        <div class="inst-head">
          <span class="inst-name" :title="detail.instance.name">{{ detail.instance.name }}</span>
          <el-tag size="small" :type="detail.instance.launch_mode === 'rank_recall' ? 'warning' : 'info'">
            {{ detail.instance.launch_mode === 'rank_recall' ? 'Rank+Recall' : '单任务' }}
          </el-tag>
          <el-tooltip v-if="detail.instance.snapshot" placement="top"
                      :content="'配置快照：创建于 ' + fmtTimeAbs(detail.instance.snapshot.created) + '；之后修改配置文件不影响该实例'">
            <el-tag size="small" type="success" effect="plain">配置快照 {{ detail.instance.snapshot.files }}</el-tag>
          </el-tooltip>
          <el-popover v-if="detail.instance.status === 'running' && detail.instance.stopping"
                      placement="top" :width="300" trigger="hover" :show-after="150"
                      content="正在优雅停止：先通知客户端清理并回收远端进程，宽限期内完成；超时后才会强制结束。">
            <template #reference><el-tag size="small" type="warning">停止中</el-tag></template>
          </el-popover>
          <el-tag v-else size="small" :type="statusType(detail.instance.status)">
            {{ statusText(detail.instance.status) }}
          </el-tag>
          <el-tooltip v-if="detail.instance.status === 'running' && detail.instance.tracked === false"
                      placement="top"
                      content="运行中但 MP 重启后尚未接管：点「重连」确认进程是否仍存活">
            <el-tag size="small" type="warning" effect="plain">未接管</el-tag>
          </el-tooltip>
          <el-tag v-if="detail.instance.status === 'running' && detail.instance.tracked && detail.instance.reattached_at"
                  size="small" type="success" effect="plain">已重连</el-tag>
          <span class="spacer"></span>
          <span class="inst-id mc-mono">{{ detail.instance.id }}</span>
        </div>
        <el-descriptions :column="2" size="small" border class="inst-desc">
          <el-descriptions-item label="模式">{{ detail.instance.deploy === 'k8s' ? 'k8s' : '真机' }}</el-descriptions-item>
          <el-descriptions-item label="配置">
            目录 {{ detail.instance.selection.dirs.length }} / 文件 {{ detail.instance.selection.files.length }}
          </el-descriptions-item>
          <el-descriptions-item label="cluster" :span="2">
            <span class="mc-mono">{{ pairCluster }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="global" :span="2">
            <span class="mc-mono">{{ pairGlobal }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="profile" :span="2">
            <span class="mc-mono">{{ detail.instance.flags.profile || "-" }}</span>
          </el-descriptions-item>
          <template v-if="latestRun">
            <el-descriptions-item label="最近运行"><span class="mc-mono">{{ latestRun.id }}</span></el-descriptions-item>
            <el-descriptions-item label="状态">
              <el-tag size="small" :type="statusType(latestRun.status)">{{ statusText(latestRun.status) }}</el-tag>
            </el-descriptions-item>
            <el-descriptions-item label="耗时"><span class="mc-num">{{ Math.round(latestRun.elapsed || 0) }}s</span></el-descriptions-item>
            <el-descriptions-item label="返回码"><span class="mc-num">{{ (latestRun.rc === null || latestRun.rc === undefined) ? "-" : latestRun.rc }}</span></el-descriptions-item>
            <el-descriptions-item v-if="endReasonText(latestRun || {})" label="结束原因" :span="2">
              {{ endReasonText(latestRun || {}) }}
            </el-descriptions-item>
            <el-descriptions-item label="产物" :span="2">
              <span class="mc-mono">{{ latestRun.ts_dir || "-" }}</span>
            </el-descriptions-item>
          </template>
        </el-descriptions>
        <div class="inst-actions">
          <el-tooltip :disabled="!runHint" :content="runHint" placement="top">
            <span>
              <el-button size="small" type="primary" :loading="busyRun"
                         :disabled="detail.instance.status === 'running' || schedulerBusy"
                         @click="run">运行</el-button>
            </span>
          </el-tooltip>
          <el-button size="small" type="warning" plain v-if="detail.instance.status === 'running'"
                     :loading="busyStop || detail.instance.stopping"
                     :disabled="busyStop || detail.instance.stopping"
                     @click="stop">{{ detail.instance.stopping ? '停止中' : '停止' }}</el-button>
          <el-button size="small" type="danger" plain
                     :disabled="detail.instance.status === 'running'" @click="remove">删除</el-button>
          <el-button size="small" @click="rename">改名</el-button>
          <el-tooltip placement="top"
                      content="重新接管仍在运行的实例（webui 重启或网络中断后：确认进程存活并恢复状态；进程已不在则判定终态）">
            <span>
              <el-button size="small" :loading="reconnecting" :disabled="!latestRun"
                         @click="reconnectRun">重连</el-button>
            </span>
          </el-tooltip>
          <span class="spacer"></span>
          <el-checkbox v-if="isCombined" v-model="merged" class="mc-ml-3">
            合并日志
          </el-checkbox>
          <el-button size="small" plain
                     :disabled="!latestRun || !latestRun.ts_dir"
                     @click="gotoResults">跳转至结果详情</el-button>
          <el-tooltip placement="top"
                      :content="detail.instance.snapshot
                        ? '查看创建时冻结的配置快照（部署配置 / 场景配置 / 继承碎片 / k8s 模板）'
                        : '该实例没有配置快照（快照功能上线前创建的旧实例）'">
            <span>
              <el-button size="small" plain :disabled="!detail.instance.snapshot"
                         @click="openSnapshotById(detail.instance.id)">查看快照</el-button>
            </span>
          </el-tooltip>
          <el-button v-if="isCombined" size="small" plain
                     :disabled="!latestRun || !latestRun.ts_dir"
                     :title="latestRun && latestRun.ts_dir ? '' : '该运行还没有产物（未运行或已清理）'"
                     @click="openCombinedReport">查看报表</el-button>
          <el-button v-else size="small" plain
                     :disabled="!latestRun || !latestRun.ts_dir"
                     :title="latestRun && latestRun.ts_dir ? '' : '该运行还没有产物（未运行或已清理）'"
                     @click="openReport">查看报表</el-button>
        </div>
      </el-card>

      <el-card shadow="never" v-if="latestRun">
        <div v-if="isCombined && !merged" class="ilog-split">
          <instance-log-pane :rid="latestRun.id" stream="rank" title="rank"
                             :live="detail.instance.status === 'running'"
                             :ticket="ticket" :resync="syncTick"></instance-log-pane>
          <instance-log-pane :rid="latestRun.id" stream="recall" title="recall"
                             :live="detail.instance.status === 'running'"
                             :ticket="ticket" :resync="syncTick"></instance-log-pane>
        </div>
        <instance-log-pane v-else :rid="latestRun.id" stream="all"
                           :live="detail.instance.status === 'running'"
                           :ticket="ticket" :resync="syncTick"></instance-log-pane>
      </el-card>
      <el-card v-else shadow="never">
        <el-empty description="该实例尚未运行" :image-size="72">
          <el-button type="primary" size="small" :disabled="schedulerBusy" @click="run">运行</el-button>
        </el-empty>
      </el-card>
    </template>

    <el-card v-else-if="missing" shadow="never">
      <el-empty description="实例不存在或已被删除（可能是 API 操作）" :image-size="72">
        <el-button size="small" type="primary" @click="closeMissingTab">关闭页签</el-button>
        <el-button size="small" @click="goPerf">回性能测试页查看实例列表</el-button>
      </el-empty>
    </el-card>

    <!-- 配置快照查看（创建瞬间冻结；左清单 + 右原文） -->
    <el-dialog v-model="snapOpen" width="96%" top="24px" class="cfg-dlg snap-dlg"
               :close-on-click-modal="false">
      <template #header>
        <div class="cfg-dlg-head">
          <b>配置快照</b>
          <span v-if="snapInstance" class="cfg-dlg-path">{{ snapInstance.name }}</span>
          <el-tag v-if="snapInstance && snapInstance.snapshot" size="small"
                  type="success" effect="plain">{{ snapInstance.snapshot.files }} 个文件</el-tag>
          <span v-if="snapInstance && snapInstance.snapshot" class="mc-muted">
            创建于 {{ fmtTimeAbs(snapInstance.snapshot.created) }}
          </span>
        </div>
      </template>
      <div class="cfg-dlg-body has-chain">
        <div class="cfg-chain snap-list" v-loading="snapLoading">
          <div class="cfg-chain-title">
            快照文件（创建瞬间冻结；「已变化 / 实时已删除」= 与当前磁盘配置对比）
          </div>
          <div v-for="g in snapGroups" :key="g.label" class="snap-group">
            <div class="snap-group-title">{{ g.label }}（{{ g.files.length }}）</div>
            <div v-for="f in g.files" :key="f.path" class="snap-item"
                 :class="{ active: f.path === snapSel }" role="button" tabindex="0"
                 @click="selectSnapFile(f.path)"
                 @keydown.enter.prevent="selectSnapFile(f.path)"
                 @keydown.space.prevent="selectSnapFile(f.path)">
              <span class="snap-path mc-mono" :title="f.path">{{ f.path }}</span>
              <span class="mc-num mc-muted">{{ fmtBytes(f.bytes) }}</span>
              <el-tag v-if="f.live === 'changed'" size="small" type="warning"
                      effect="plain" title="创建后该实时配置被修改">已变化</el-tag>
              <el-tag v-else-if="f.live === 'missing'" size="small" type="danger"
                      effect="plain" title="该文件已从实时配置中删除">实时已删除</el-tag>
            </div>
          </div>
          <el-empty v-if="!snapLoading && !snapFiles.length"
                    description="没有可查看的快照文件" :image-size="60" />
        </div>
        <div class="cfg-editor-pane">
          <div class="snap-view-head">
            <span class="mc-mono snap-sel" :title="snapSel">{{ snapSel || '-' }}</span>
            <span class="spacer"></span>
            <span class="log-wrap-toggle">
              <el-switch v-model="snapWrap" size="small" />
              <span class="log-wrap-label" @click="snapWrap = !snapWrap">自动换行</span>
            </span>
            <el-button size="small" :disabled="!snapContent" @click="copySnapshot">复制</el-button>
          </div>
          <pre v-if="snapContent" class="snap-pre"
               :class="{ 'snap-nowrap': !snapWrap }">{{ snapContent }}</pre>
          <el-empty v-else-if="!snapLoading && !snapMsg"
                    description="选择左侧文件查看内容" :image-size="60" />
          <el-alert v-if="snapMsg" :title="snapMsg" type="error"
                    :closable="false" show-icon class="mt-2"></el-alert>
        </div>
      </div>
    </el-dialog>
  </div>`,
  setup() {
    const loading = Vue.ref(false);
    const detail = Vue.ref(null);
    const busyRun = Vue.ref(false);
    const busyStop = Vue.ref(false);
    const merged = Vue.ref(false);
    const ticket = Vue.ref(0);
    const resync = Vue.ref(0);         // 「重连」/自动重连：日志续接信号
    const reconnecting = Vue.ref(false);
    const missing = Vue.ref(false);   // 实例已被删除（API 操作后仍开着页签）
    // ---- 配置快照查看器 ----
    const snapOpen = Vue.ref(false);
    const snapLoading = Vue.ref(false);
    const snapFiles = Vue.ref([]);
    const snapSel = Vue.ref("");
    const snapContent = Vue.ref("");
    const snapMsg = Vue.ref("");
    const snapWrap = Vue.ref(true);
    const snapIid = Vue.ref("");
    const snapInstance = Vue.ref(null);
    let timer = null;

    const tabs = Vue.computed(() => store.instancesOpen || []);
    const active = Vue.computed(() => store.instancesTarget || tabs.value[0] || "");

    function persist() {
      try {
        sessionStorage.setItem("mcweb-instance-tabs",
                               JSON.stringify(store.instancesOpen || []));
      } catch (e) { /* ignore */ }
    }
    function _instOf(iid) {
      return (store.instances || []).find(x => x.id === iid) || null;
    }
    function nameOf(iid) {
      if (detail.value && detail.value.instance.id === iid)
        return detail.value.instance.name;
      const it = _instOf(iid);
      return (it && it.name) || iid;
    }
    function tabDot(iid) {
      const it = _instOf(iid);
      const st = it && it.status;
      if (st === "running") return "on";
      if (st === "stopping") return "exec";
      if (st === "done") return "ok";
      if (st === "failed" || st === "failed_spawn") return "err";
      return "";
    }
    function goPerf() { store.view = "perf"; }
    function closeMissingTab() {
      if (active.value) closeTab(active.value);
    }

    const runHint = Vue.computed(() => {
      if (!detail.value) return "";
      if (detail.value.instance.status === "running") {
        if (detail.value.instance.tracked === false)
          return "运行中但未被接管（MP 可能重启过）：先点「重连」确认进程是否仍存活";
        return "该实例正在运行，先停止再运行";
      }
      if (schedulerBusy.value) return "定时任务执行中，暂不能启动实例";
      return "";
    });
    const pairCluster = Vue.computed(() => {
      const f = (detail.value && detail.value.instance.flags) || {};
      return detail.value && detail.value.instance.launch_mode === "rank_recall"
        ? "rank " + (f.rank_cluster || "-") + " ｜ recall " + (f.recall_cluster || "-")
        : (f.cluster || "-");
    });
    const pairGlobal = Vue.computed(() => {
      const f = (detail.value && detail.value.instance.flags) || {};
      return detail.value && detail.value.instance.launch_mode === "rank_recall"
        ? "rank " + (f.rank_global || "-") + " ｜ recall " + (f.recall_global || "-")
        : (f.global || "-");
    });
    async function load() {
      const iid = active.value;
      if (!iid) { detail.value = null; return; }
      loading.value = true;
      try {
        const r = await api("GET", "/api/instances/" + encodeURIComponent(iid));
        if (active.value !== iid) return;
        const prevRun = latestRun.value && latestRun.value.id;
        detail.value = r;
        missing.value = false;
        const nowRun = r.runs && r.runs.length ? r.runs[0] : null;
        if (nowRun && nowRun.id !== prevRun) ticket.value++;
      } catch (e) {
        if (/no such instance/i.test(e.message)) {
          // 实例被 agent 经 API 删除：停止展示旧详情，给出明确状态
          detail.value = null;
          missing.value = true;
        } else {
          ElementPlus.ElMessage.error(e.message);
        }
      } finally { loading.value = false; }
    }
    function activate(iid) {
      store.instancesTarget = iid;
      detail.value = null;
      missing.value = false;
      autoReattach(iid);
      load();
    }

    // 「重连」：webui 重启/断网后重新吸附仍在跑的 run（修复被误判的状态）；
    // 找不到存活进程时后端立即收敛终态并给出原因
    async function reconnectRun() {
      const iid = active.value; if (!iid) return;
      reconnecting.value = true;
      try {
        const r = await api("POST", "/api/instances/" + encodeURIComponent(iid) +
                            "/reattach");
        if (r.reattached) {
          ElementPlus.ElMessage.success("已重连运行中的实例，日志继续续接");
        } else {
          const why = endReasonText(r.run || {});
          ElementPlus.ElMessage.warning(
            "未找到存活进程，已判定为「" +
            statusText(r.status || "aborted") + "」" +
            (why ? "（" + why + "）" : ""));
        }
        await load();
        resync.value++;
      } catch (e) {
        ElementPlus.ElMessage.error("重连失败: " + e.message);
      } finally {
        reconnecting.value = false;
      }
    }

    // 打开/切回实例页时静默尝试一次（后端仅在确实找到存活进程时才改状态）
    async function autoReattach(iid) {
      if (!iid) return;
      try {
        const r = await api("POST", "/api/instances/" + encodeURIComponent(iid) +
                            "/reattach");
        if (r.reattached) {
          await load();
          resync.value++;
        }
      } catch (e) { /* 静默：正常无运行记录/服务不可用时不打扰 */ }
    }
    function closeTab(iid) {
      const open = (store.instancesOpen || []).filter(x => x !== iid);
      store.instancesOpen = open;
      persist();
      if (store.instancesTarget === iid) {
        store.instancesTarget = open.length ? open[open.length - 1] : null;
        detail.value = null;
        if (store.instancesTarget) load();
      }
    }
    async function run() {
      const iid = active.value; if (!iid) return;
      busyRun.value = true;
      try {
        const r = await api("POST", "/api/instances/" + iid + "/run");
        if (r.warnings && r.warnings.length)
          ElementPlus.ElMessage.warning(r.warnings.join("；"));
        ElementPlus.ElMessage.success("实例已启动");
        await load();
      } catch (e) { ElementPlus.ElMessage.error("启动失败: " + e.message); }
      finally { busyRun.value = false; }
    }
    async function stop() {
      const iid = active.value; if (!iid) return;
      busyStop.value = true;
      try {
        await api("POST", "/api/instances/" + iid + "/stop?by=" +
                          encodeURIComponent(store.wsUser || "local"));
        ElementPlus.ElMessage.success("已请求停止");
        await load();
      } catch (e) { ElementPlus.ElMessage.error("停止失败: " + e.message); }
      finally { busyStop.value = false; }
    }
    async function remove() {
      const iid = active.value; if (!iid) return;
      try {
        await confirmDanger("删除实例？实例定义将被直接删除；运行记录、日志与 outputs 保留。",
                            "删除实例");
      } catch (e) { return; }
      try {
        await api("DELETE", "/api/instances/" + iid);
        ElementPlus.ElMessage.success("实例已删除");
        closeTab(iid);
      } catch (e) { ElementPlus.ElMessage.error("删除失败: " + e.message); }
    }
    async function rename() {
      const iid = active.value; if (!iid) return;
      let name;
      try {
        const r = await ElementPlus.ElMessageBox.prompt(
          "实例名称", "改名",
          { inputValue: detail.value.instance.name, confirmButtonText: "保存",
            cancelButtonText: "取消" });
        name = (r.value || "").trim();
      } catch (e) { return; }
      try {
        await api("POST", "/api/instances/" + iid + "/rename", { name });
        ElementPlus.ElMessage.success("已改名");
        await load();
      } catch (e) { ElementPlus.ElMessage.error("改名失败: " + e.message); }
    }
    const SNAP_GROUP_ORDER = ["部署配置", "场景配置", "继承碎片", "k8s 模板", "元数据"];
    const snapGroups = Vue.computed(() => {
      const map = {};
      for (const f of snapFiles.value) {
        (map[f.group] = map[f.group] || []).push(f);
      }
      return SNAP_GROUP_ORDER.filter(g => map[g])
        .map(g => ({ label: g, files: map[g] }));
    });
    function fmtBytes(n) {
      n = Number(n) || 0;
      if (n < 1024) return n + " B";
      if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KB";
      if (n < 1024 * 1024 * 1024) return (n / 1024 / 1024).toFixed(1) + " MB";
      return (n / 1024 / 1024 / 1024).toFixed(2) + " GB";
    }
    async function _loadSnapshot(iid) {
      snapLoading.value = true;
      snapMsg.value = "";
      snapFiles.value = [];
      snapSel.value = "";
      snapContent.value = "";
      try {
        const r = await api("GET", "/api/instances/" + encodeURIComponent(iid) +
                            "/snapshot");
        snapFiles.value = r.files || [];
        const first = snapFiles.value[0];
        if (first) await selectSnapFile(first.path);
      } catch (e) {
        snapMsg.value = e.message;
      } finally {
        snapLoading.value = false;
      }
    }
    async function selectSnapFile(path) {
      snapSel.value = path;
      snapContent.value = "";
      snapMsg.value = "";
      try {
        const r = await api("GET", "/api/instances/" + encodeURIComponent(snapIid.value) +
                            "/snapshot/file?path=" + encodeURIComponent(path));
        let text = r.content || "";
        if (/\.json$/.test(path)) {
          try { text = JSON.stringify(JSON.parse(text), null, 2); } catch (e) { /* keep raw */ }
        }
        snapContent.value = text;
      } catch (e) {
        snapMsg.value = e.message;
      }
    }
    function openSnapshotById(iid) {
      if (!iid) return;
      const it = (store.instances || []).find(x => x.id === iid) ||
                 (detail.value && detail.value.instance.id === iid
                  ? detail.value.instance : null);
      if (!it || !it.snapshot) {
        ElementPlus.ElMessage.warning("该实例没有配置快照（旧实例）");
        return;
      }
      snapIid.value = iid;
      snapInstance.value = it;
      snapOpen.value = true;
      _loadSnapshot(iid);
    }
    async function copySnapshot() {
      try {
        await navigator.clipboard.writeText(snapContent.value);
        ElementPlus.ElMessage.success("已复制");
      } catch (e) {
        ElementPlus.ElMessage.error("复制失败: " + e.message);
      }
    }

    function gotoResults() {
      const r = latestRun.value;
      if (!r || !r.ts_dir) return;
      store.resultsTarget = _instResultsTarget(r.ts_dir);
      store.view = "results";
    }
    function _openRawReport(root, pick) {
      window.open("/api/file?path=" + encodeURIComponent(
        "outputs/" + root + "/" + pick) + "&mode=raw", "_blank");
    }
    async function _treeOf(root) {
      try {
        return (await api("GET", "/api/outputs/" +
          encodeURIComponent(root) + "/tree")).files || [];
      } catch (e) { return []; }
    }
    /* 单任务：直接打开 report/overview.html（旧产物兜底 report.html） */
    async function openReport() {
      const r = latestRun.value;
      if (!r || !r.ts_dir) return;
      const loc = _reportLoc(r.ts_dir);
      const files = await _treeOf(loc.root);
      const pick = _pickReport(files, loc.base ? loc.base + "/" : "", false);
      if (!pick) {
        ElementPlus.ElMessage.warning("该 run 还没有报表（未生成或已清理）");
        return;
      }
      _openRawReport(loc.root, pick);
    }
    /* 双任务（rank + recall）：直接打开父级总览 report/overview.html
       （总览内每配置一卡并链接到两侧全部单元报表）；旧 run 没有父级
       总览时回退到 rank 侧，保证仍能看报表。 */
    async function openCombinedReport() {
      const r = latestRun.value;
      if (!r || !r.ts_dir) return;
      const loc = _reportLoc(r.ts_dir);
      const base = loc.base;
      // ts_dir 可能已是 outputs/<parent>/rank（子目录）：父目录是它的上级
      const parent = (base === "rank" || base === "recall")
        ? base.split("/").slice(0, -1).join("/") : base;
      const pref = parent ? parent + "/" : "";
      const files = await _treeOf(loc.root);
      let pick = files.find(f => f === pref + "report/overview.html");
      if (!pick) pick = _pickReport(files, pref + "rank/", true);
      if (!pick) {
        ElementPlus.ElMessage.warning("该 run 还没有报表（未生成或已清理）");
        return;
      }
      _openRawReport(loc.root, pick);
    }

    const latestRun = Vue.computed(() => {
      const d = detail.value;
      if (!d) return null;
      return (d.runs && d.runs.length) ? d.runs[0] : null;
    });
    const isCombined = Vue.computed(() =>
      !!(detail.value && detail.value.instance.launch_mode === "rank_recall"));
    const schedulerBusy = Vue.computed(() => {
      const sch = store.status.scheduler;
      return !!(sch && ["executing", "stopping"].includes(sch.state));
    });

    Vue.watch(active, () => { merged.value = false; });
    Vue.onActivated(() => {
      autoReattach(active.value);
      load();
      timer = setInterval(load, 2000);
      if (store.snapshotTarget) {
        const iid = store.snapshotTarget;
        store.snapshotTarget = null;
        const open = store.instancesOpen || [];
        if (!open.includes(iid)) {
          store.instancesOpen = open.concat([iid]);
          persist();
        }
        store.instancesTarget = iid;
        detail.value = null;
        load();
        openSnapshotById(iid);
      }
    });
    Vue.onDeactivated(() => { clearInterval(timer); });

    return { tabs, active, detail, loading, busyRun, busyStop, merged, ticket,
             resync, reconnecting, missing,
             latestRun, isCombined, schedulerBusy, runHint, pairCluster,
             pairGlobal, nameOf, tabDot, goPerf, closeMissingTab, activate, closeTab,
             statusType, statusText, fmtTimeAbs, endReasonText, run, stop, remove, rename,
             reconnectRun, gotoResults, openReport, openCombinedReport,
             snapOpen, snapLoading, snapFiles, snapSel, snapContent, snapMsg,
             snapWrap, snapInstance, snapGroups, selectSnapFile,
             openSnapshotById, copySnapshot, fmtBytes };
  },
};
