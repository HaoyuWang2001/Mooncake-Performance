# Mooncake-Performance WebUI — HTTP API

服务启动：`python -m webui.backend.main [--port 8080] [--bind 127.0.0.1]`（`--bind 0.0.0.0` 开放局域网）。
前端为 vendored **Vue3 + Element Plus**（`webui/web/vendor/`，约 1.8MB，无构建步骤、离线可用；URL 前缀 /static/）。后端结构：`backend/{main,paths,common,runmgr}.py + routers/`（按域拆分），测试 `python -m pytest webui/tests`。
页面与 API 使用同一套后端。
所有 API 返回 JSON（`Content-Type: application/json`）；错误形如 `{"error": "..."}` 并带恰当 HTTP 状态码
（400 参数错 / 403 路径越界 / 404 不存在 / 409 槽位占用 / 422 校验失败）。

约定：
- `path` 参数一律是**相对仓库根**的 POSIX 风格路径（如 `configs/basic/put.json`）
- 文件读取白名单：`outputs/`、`webui/data/runs/`；配置读写白名单：`configs/`、`schedule/`
- benchmark 与 scheduler 任务共用单一执行槽：benchmark 运行中（或 scheduler 任务执行中）新 run 请求 → 409
- scheduler 等待期间发起 benchmark → 允许，响应携带 `warnings`

---

## 系统

### GET /api/status
```json
{"version":"1.0","platform":"posix","python":"3.12.3","root":"/path/Mooncake-Performance",
 "paths":{"outputs":"outputs","runs":"webui/data/runs"},
 "active_run":{"id":"r20261029-223001-001","status":"running",...} | null,
 "active_runs":[{"id":"r...","status":"running",...}, ...],   // 所有活跃 run（多实例并发）
 "scheduler":{"id":"s20261029-223005-002","state":"waiting",...} | null}
```

### GET /api/help
返回本文档：`{"markdown":"# Mooncake-Performance WebUI ..."}`

---

## 配置浏览 / 编辑

### GET /api/configs
配置清单：`general` = configs 根下全部 `*.json`（过滤 `*.example.json` 模板，含
cluster/global/profile 及任意其他通用文件）；`categories` = configs 下**每个非 `_`
开头子目录**的配置树 `{name, path, dirs[], files[]}`（恒含 demo/，`_` 前缀碎片排除）
与 `config_count`；`cluster_candidates` / `global_candidates` / `profile_candidates`
由 general 按文件名前缀推导（运行框下拉数据源）。

配置维护页附加字段：
- `general_items`: `[{"path": ..., "owner": "_ssh" | "_k8s" | "root"}]`（通用配置按部署分层）
- `general_dirs`: `{"_ssh": "configs/_ssh/", "_k8s": "configs/_k8s/"}`（当前视图的「新建」落点目录）
- `env`: `{"path": "scripts/env.mooncake.sh", "exists": bool}`（当前视图的 env 面板：框架视图用仓库
  `scripts/env.mooncake.sh`；`?user=<工号>` 视图用 `workspace/hub/users/<工号>/env.mooncake.sh`）
- `categories[*].fragments`: 该分类树内全部 `_configs.json` 相对路径（继承碎片；**不放进
  `tree.files`**，运行框选择树仍只看到可运行配置）
- `global_fragments`: 分类外的根级碎片（`configs/_configs.json` 等，存在才列出）

可选 `?user=local|<工号>` 排他视图：`local` 只列框架 `configs/`；工号只列
`workspace/hub/users/<工号>/` 的部署三件套与场景配置，并返回
`view: {"user": "...", "writable": bool}`（是否属于当前绑定工号）。不带参数时
保持旧行为（框架 + 当前绑定用户）。

### GET /api/config?path=configs/basic/put.json
→ `{"path":"...","content":"<原文>"}`

### GET /api/config/chain?path=configs/pipeline/rank/rank_smoke.json
返回该配置的**完整继承链**（供配置维护弹窗一次性展示）：
```json
{"path":"configs/pipeline/rank/rank_smoke.json","inherits":true,
 "category":"pipeline",
 "levels":[{"kind":"defaults","path":"configs/pipeline/_configs.json",
            "exists":true,"content":"{...}","bytes":123},
           {"kind":"defaults","path":"configs/pipeline/rank/_configs.json",
            "exists":true,"content":"{...}","bytes":456},
           {"kind":"self","path":"configs/pipeline/rank/rank_smoke.json",
            "exists":true,"content":"{...}","bytes":789}],
 "effective":"<各级 _configs.json → 本文件 依次深度合并后的 JSON 文本>"}
```
- 仅 `configs/{basic,pipeline,kvtest}` 参与继承；其它配置（cluster/global/profile、`_ssh`/`_k8s` 等）
  `inherits=false`、`levels` 只含 `self`、`effective` 为空串
- 缺失的级别也会列出（`exists:false`），便于在 UI 里「新建」该级 `_configs.json`

### PUT /api/config
请求体：`{"path":"configs/basic/put.json","content":"{...}"}`
- 先校验：JSON 语法 + 场景配置语义（复用编排器自身的 `data_size_list`/`pipeline_plan`/`_configs.json` 继承合并）
- 校验通过后**原子写回**（不保留旧文件备份——WebUI 不做隐藏副本）
- → `{"ok":true,"path":"..."}`
- 校验失败 → 422 `{"error":"data_size must be ..."}`
- 写权限从路径推导：`workspace/hub/users/<别人>/` → 403 只读；`users/<自己>/`
  与框架 `configs/` 可写
- 例外：`scripts/env.mooncake.sh`（及 hub 用户家目录副本 `workspace/hub/users/<工号>/env.mooncake.sh`）
  允许读写，校验 = 非空 + `bash -n` 语法检查（无 bash 平台跳过），保存保留原文件权限位；
  `scripts/` 下其它文件仍拒绝

### POST /api/config/validate
`{"path":"...","content":"..."}` → `{"ok_path":true,"errors":[]}`（只校验不落盘；
用户命名空间同样做写权限检查，越界 403）

## 用户管理（workspace / CodeHub）

### GET /api/workspace/status
→ `{"bound":"w00921547"|null, "users":["w00921547",...], "local":true,
     "hub":{"path":...,"is_repo":true,"origin":...,"branch":"main",
            "upstream":"origin/main","ahead":0,"behind":0,"dirty":false}}`

### POST /api/workspace/init
`{"user":"w00921547","remote":"<CodeHub URL>|null"}` → 复用 `mc-config init`
（绑定工号、clone/初始化 hub、生成骨架并推送）→ `{"ok":true,"user":...,"output":[...]}`。
`remote` 留空 = 本地 `git init`。

### POST /api/workspace/sync
→ 复用 `mc-config sync`（结构化同步：别人目录取远端版本并覆盖本地改动，自己目录保留
本地状态；远端与本地双向改自己目录 / 无上游 → 400）。

### POST /api/workspace/push
→ 复用 `mc-config push`（只提交 `users/<当前工号>/`，缺省提交信息；落后或待推送历史越界
时自动瘦身为「远端 + 仅自己目录净改动」再推；未提交的越界已跟踪改动 → 400）。
可选 `{"message":"..."}` 覆盖提交信息。

---

## 运行 benchmark

### POST /api/run
请求体：
```json
{
  "selector": {
    "dirs": ["configs/basic"],          // 可选；目录数组（恒递归，含 demo/，_ 碎片排除）
    "files": ["configs/basic/get.json"] // 可选；文件数组
  },
  "flags": {
    "mode": "ssh",                         // ssh | k8s
    "launch_mode": "single",               // single | rank_recall（WebUI 仅 k8s）
    "dry_run": false, "no_warmup": false,
    "no_plot": false,                     // 只跳过 PNG 绘图（plot_latency）
    "no_report": false,                   // 只跳过 HTML 报表（report.html + overview.html）
    "verbose": false,                     // 详细日志（上传路径/逐文件拉取/kubectl 命令/pod 详情）
    "protocol": null,                     // null | "tcp"|"rdma"|"ub"
    "cluster": "configs/_ssh/cluster.json",
    "global": "configs/_ssh/global.json",
    "profile": "configs/_ssh/profile.json"  // 空/缺省 = <mode-dir>/profile.json；三者都必须存在
  }
}
```
selector 语义：`dirs` + `files` 至少一项非空；**dirs 先执行、files 后执行**（CLI 映射为
`--config-dir a,b` + `-f x,y` 多值形式）。旧 `{type, path}` 格式已移除（400）。

`launch_mode=rank_recall` 时不用单任务的 `cluster/global`，改传以下四项：
```json
{
  "rank_cluster": "configs/_k8s/cluster.16node-rank.json",
  "rank_global": "configs/_k8s/global.rank.json",
  "recall_cluster": "configs/_k8s/cluster.16node-recall.json",
  "recall_global": "configs/_k8s/global.recall.json"
}
```
所选目录/文件会先展开并解析 `_configs.json` 继承，再按有效 `work_mode` 分组；rank 或 recall
任一为空、或包含其他 work_mode，父任务即失败。两个 benchmark 并发执行，日志带角色前缀，
结果写入同一 `outputs/<run>/rank` 与 `outputs/<run>/recall`；共享 `profile` 与通用运行选项。
→ `201` 意义上返回 `{"run":{"id":"r...","status":"running","cmd":"..."},"warnings":[]}`
共享资源冲突 → `409 {"error":"shared resource in use by instance ..."}`（见「实例管理」并发规则）。

> WebUI 性能测试页不再直接调用 /api/run：它先「创建实例」（`POST /api/instances`，
> 只存表单快照不运行），再由实例卡片/详情页触发运行。`/api/run` 保留给脚本/CLI 式调用。

### 并发规则（多实例）
多个实例可同时运行，但共享资源的组合会被拒绝（409，错误信息标明占用实例与资源）：
- k8s：`(controller.ip, kubecontext, namespace)` 相同 → 冲突（同一批 pod/Deployment）
- SSH：节点 IP 集合相交 → 冲突（端口段 9101/9201/9301+ 与共享 value.bin）
- global：etcd 端点相交、`master_addr` 相同、`master_metrics_url` host 相同 → 冲突
  （rendezvous `mcbench/` 前缀会被互清；同 store 容量会被双方同时按 0.9× 预算打爆）
- 同一实例已有活跃 run → 409；scheduler 任务执行中 → 409
- 不同集群 + 不同栈（etcd/master）→ 可真正并行；每个 run 使用独立
  `webui/data/runs/<id>.state` 台账（Rank+Recall 子任务为 `<id>.state.rank|recall`）

### POST /api/runs/rebuild-report
用**本地**已有产物重建某次 run 的 HTML 报表与 CSV（等价 `benchmark.py --rebuild-report <ts>`），
用于「run 正常结束但报表/CSV 阶段失败」或报表被 `--no-report` / `no_plot` 跳过后补出：
```json
{"ts": "20261112-1804"}   // outputs/ 下的时间戳目录名，不带 outputs/ 前缀
```
- 只读本地 `logs/<cfg>/` 下的 `*.stats.json` / `*.log` / kvtest `partial.json.gz`+`reduced.json`，
  不访问集群；
- 产出 `report/<size>/report.html`(+`data.js`/`meta.json`)、run 级 `report/overview.html`，
  并按 `report/cfg.json` → 实例快照 → 仓库配置的优先级发现生效配置，重算各
  `<cfg>.csv` 与 run 级 `benchmark_detail.csv`（重算不出行的配置读回既有 CSV）；
- rank+recall 组合 run 传**父**时间戳目录（其 `logs/` 在子 run 目录里）：逐子 run
  重建后重渲染父总览；
- 以普通 run 形式执行，日志/rc 进「历史运行」；
- 404 无该 run；400 该 run（及组合 run 的所有子目录）无 `logs/`；409 该 run 仍由
  活跃 run 写入或 scheduler 执行中；
- → `{"run":{"id":"r...","status":"running",...}}`。

### POST /api/cleanup
standalone clean-up（不跑场景；不需要 profile）：
```json
{"flags": {"mode": "ssh|k8s", "cluster": "configs/_k8s/cluster.json",
           "global": "configs/_k8s/global.json"}}
```
- k8s：删除该 cluster 配置的 namespace（级联 pods/configmaps）与 controller workspace；
- SSH：`rm -rf remote_dir`（cluster.json 所有节点）；
- 本地 `outputs/` 与 run 日志保留；不可恢复；
- 受并发守卫约束：与活跃 run 共享集群/等栈时 409；scheduler 任务执行中 → 409；
- → `{"run":{"id":"r...","status":"running",...},"warnings":[]}`，清理过程写入该 run 的日志。

### GET /api/runs
历史运行列表（最多 60 条，新→旧）：`{"runs":[<run meta>...]}`。
run meta 字段：`id/kind/cmd/argv/log/status/stopping/stopping_by/stopping_at/rc/t0/t1/elapsed/ts_dir/meta`，以及结束原因 `end_reason`（`completed` 正常完成 / `failed` 运行失败 / `user` 用户停止 / `signal` 被信号终止 / `lost_after_restart` 重启后进程已不在（非经 WebUI 停止）/ `unknown`）、`end_by`（停止操作人，仅 user）、`end_at`、`reattached_at`；`ts_dir` 如 `outputs/20261029-2230`（dry-run 无）。

### POST /api/cleanup
standalone clean-up（不跑场景；不需要 profile）：
```json
{"flags": {"mode": "ssh|k8s", "cluster": "configs/_k8s/cluster.json",
           "global": "configs/_k8s/global.json"}}
```
- k8s：删除该 cluster 配置的 namespace（级联 pods/configmaps）与 controller workspace；
- SSH：`rm -rf remote_dir`（cluster.json 所有节点）；
- 本地 `outputs/` 与 run 日志保留；不可恢复；
- 受并发守卫约束：与活跃 run 共享集群/等栈时 409；scheduler 任务执行中 → 409；
- → `{"run":{"id":"r...","status":"running",...},"warnings":[]}`，清理过程写入该 run 的日志。

### GET /api/runs/{id}
单条 run meta。404 若不存在。

### POST /api/cleanup
standalone clean-up（不跑场景；不需要 profile）：
```json
{"flags": {"mode": "ssh|k8s", "cluster": "configs/_k8s/cluster.json",
           "global": "configs/_k8s/global.json"}}
```
- k8s：删除该 cluster 配置的 namespace（级联 pods/configmaps）与 controller workspace；
- SSH：`rm -rf remote_dir`（cluster.json 所有节点）；
- 本地 `outputs/` 与 run 日志保留；不可恢复；
- 受并发守卫约束：与活跃 run 共享集群/等栈时 409；scheduler 任务执行中 → 409；
- → `{"run":{"id":"r...","status":"running",...},"warnings":[]}`，清理过程写入该 run 的日志。

### GET /api/runs/{id}/log?offset=0&stream=all|rank|recall
增量日志：`{"offset":<新字节偏移>,"size":<总字节>,"content":"<新增文本>","eof":bool}`
单次最多 512KB；`offset` 为字节偏移（首次传 0，之后传上次返回值）。
`stream=rank|recall` 只返回组合实例（Rank+Recall 并行）对应子任务的行并剥离
`[rank] `/`[recall] ` 前缀；分页始终停在行边界（跨块残行留到下一页），默认 `all` 为原始日志。

### POST /api/runs/{id}/reattach
与实例级重连同语义（幂等）：确认进程仍存活后修复状态并重新纳入 active；**找不到进程则立即收敛终态**（按停止意图/日志证据判定并落盘 `end_reason`）并触发远端残留清理。
→ `{"ok":true,"reattached":true|false,"status":"running|done|failed|stopped|aborted","run":{...}}`

### POST /api/runs/{id}/stop
**优雅停止**：写 `webui/data/runs/<id>.stop` 并向进程组发送 SIGINT/CTRL_BREAK，
benchmark 先进入清理阶段（k8s 删除 namespace/pods；SSH 按 `.state` 台账 kill
client/stage/profiling 进程，reader 先 HTTP /shutdown）。默认 grace 60s
（环境变量 `MCWEB_STOP_GRACE` 可调），超时后强制 kill；后台线程再做一次兜底清理。
停止期间 `status` 仍为 `running` 且 `stopping=true`，完成后变 `stopped`。
→ `{"ok":true,"run":{...stopping:true}}`（已结束的 run 调用也返回 ok）

---

## 实例管理（instances）

实例 = 一份表单快照（`selector` + `flags`，与 POST /api/run 同构）构成的可复用测试定义；
创建本身**不运行**。每次运行产生一个 run（`meta.instance` 指回实例），日志/停止/守卫沿用 run 机制。

### POST /api/instances
```json
{"name": "rank-8mb（可空=自动命名）", "selector": {...}, "flags": {...},
 "user": "local|w00921547（可空=当前绑定工号）"}
```
校验与 POST /api/run 相同（配置存在性、launch_mode 规则），但不占用运行槽。
`user` 决定缺省部署三件套目录：`local` = 框架 `configs/_ssh|_k8s`；工号 =
`workspace/hub/users/<工号>/_ssh|_k8s`（目录不存在 → 400）。
**创建瞬间冻结配置快照**：本次运行会读取的全部文件被复制到
`webui/data/instances/<iid>/`（部署配置、selector 展开后的场景配置、各级
`_configs.json`、以及 k8s 的三个部署模板且快照版 cluster.json 内模板路径已改写）；
之后修改实时配置**不影响**该实例的任何后续运行。
→ `{"instance":{"id":"i...","name":...,"status":"created","tracked":false,"launch_mode":"single","mode":"k8s",
   "flags":{...},"selection":{"dirs":[],"files":[]},"last_run":null,
   "snapshot":{"files":12,"created":1760000000.0}}}`
（无 snapshot 的旧实例按实时配置运行）

### GET /api/instances
`{"instances":[<instance summary>, ...]}`（新→旧）。`status` 派生自活跃 run 或最近持久化 run
（`created|running|stopping|done|failed|stopped|aborted`），另带 `tracked`（是否被当前进程接管；running 且 tracked=false 即「未接管」，可点「重连」确认）、`end_reason/end_by/end_at/reattached_at/stopping_by`；`last_run` 含 `id/status/rc/elapsed/ts_dir/cmd` 及同上原因字段；
`snapshot` 为 `{"files":N,"created":ts}`（旧实例为 `null`）。

### GET /api/instances/{iid}
`{"instance":<summary>,"runs":[<run meta>, ...]}`（该实例全部运行记录）。

### GET /api/instances/{iid}/snapshot
实例创建时冻结的配置快照清单：
```json
{"iid":"i...","name":"...","created":1760000000.0,
 "files":[{"path":"configs/_k8s/cluster.json","group":"部署配置",
           "bytes":1234,"sha256":"...","live":"same"},
          {"path":"configs/_k8s/templates/benchmark-pod.yaml.tpl",
           "group":"k8s 模板","bytes":456,"sha256":"...","live":"changed"},
          {"path":"configs/basic/_configs.json","group":"继承碎片",...},
          {"path":"configs/basic/put.json","group":"场景配置",...},
          {"path":"snapshot.json","group":"元数据",...}]}
```
- `group`：部署配置 / 场景配置 / 继承碎片 / k8s 模板 / 元数据
- `live`：`same`（与当前磁盘一致）/ `changed`（创建后被修改）/
  `missing`（实时文件已删除）/ `null`（元数据）
- 旧实例（无快照）→ 404

### GET /api/instances/{iid}/snapshot/file?path=configs/_k8s/cluster.json
读取快照内单个文件原文（`path` 为快照清单中的相对路径；也支持
`snapshot.json` / `instance.json`）→ `{"path":"...","content":"...","bytes":N}`。
路径必须落在该实例快照内（防穿越，403）；不存在 → 404。

### POST /api/instances/{iid}/run
启动该实例的一次运行：**使用创建时冻结的配置快照**（snapshot.request → benchmark argv，
继承根指向快照 `files/configs`）。守卫/冲突语义同 `POST /api/run`。
每次运行会把整份实例快照复制到产物目录 **`outputs/<ts>/snapshot/`** 供审计/复现
（rank+recall 为 `outputs/<parent>/snapshot/`；dry-run 不产生）。
→ `{"run":{...},"warnings":[]}`；同实例已在运行或共享资源冲突 → 409。

### POST /api/instances/{iid}/stop?by=<配置用户>
停止该实例当前的活跃 run（优雅停止语义同 `POST /api/runs/{id}/stop`）；未在运行 → 409。
`by` = 停止操作人（前端传当前配置用户；缺省/`local` 回退绑定工号），写入 run 的 `stopping_by`（终止后为 `end_by`，`end_reason=user`）。

### POST /api/instances/{iid}/reattach
重新连接仍在运行的实例（webui 重启 / 网络中断后的「重连」）。后端按落盘 pid
（校验存活）或 `--stop-file` 扫描确认进程仍在后，把被误判为终态的 run 修回
`running`、重新纳入 active（恢复并发守卫）并记 `reattached_at`；**找不到进程则立即收敛终态**
（按停止意图/日志证据判定 done/failed/stopped/aborted 并落盘 `end_reason`），同时清理远端残留。
→ `{"ok":true,"reattached":true|false,"status":"running|done|failed|stopped|aborted","end_reason":...,"run":{...}}`

### POST /api/instances/{iid}/rename
```json
{"name": "新名称"}
```
→ `{"instance":<summary>}`。

### DELETE /api/instances/{iid}
删除实例记录（**直接删除定义文件**，不进任何回收站）；运行记录/日志/outputs **保留**。
运行中 → 409。

---

## 集群节点（nodes）

探测端点共用参数：`cluster`（默认 `configs/cluster.json`）、`global`（默认 `configs/global.json`，
仅用于角色/端口推导）。SSH 传输复用编排器 `utils.py`（paramiko，连接缓存），只执行只读命令
（uname / ss / ps）；`{name}` 必须是所选 cluster 配置中的节点名，否则 404。

### GET /api/nodes?cluster=configs/cluster.json&global=configs/global.json
```json
{"cluster":"configs/cluster.json","global":"configs/global.json","mode":"ssh",
 "venv":"/home/haoyu/venvs/mooncake-benchmark/bin/python",
 "nodes":[{"name":"store1","ip":"192.168.137.11","fabric_ip":"...","ssh_user":"haoyu",
           "ssh_port":22,"ssh_key":"","roles":["store"],
           "expected_ports":[{"purpose":"master RPC","port":50051}]}]}
```
- `roles`：`store`（global `mooncake_store_nodes`）、`master`（`master_addr` 的 host 匹配 ip/fabric_ip）、
  `metadata`（`metadata_server` host）、`etcd`（`etcd_endpoints` host）；都没有则 `client`
- `mode`：有 nodes → `ssh`；k8s 型 cluster（`controller`/`k8s`）→ `k8s` 且 nodes 为空
- `expected_ports`：该节点按 global.json 应有暴露的端口（master RPC / 元数据 HTTP / etcd）

### GET /api/nodes/{name}/test?cluster=...&global=...
一次 SSH 探测：连通性、环境、mooncake 进程、应有端口监听核对。
```json
{"ok":true,"detail":"","kernel":"Linux 6.8.0","arch":"x86_64",
 "processes":[{"pid":1234,"cmd":".../mooncake_master ...","kind":"master"}],
 "ports":[{"purpose":"master RPC","port":50051,"listening":true}]}
```
`kind`：`master | store | benchmark | other`；SSH 失败 → `{"ok":false,"detail":"...","processes":[],"ports":[]}`（200）；
paramiko 不可用 → 503。

### GET /api/nodes/{name}/ports?cluster=...
节点监听端口（`sudo -n ss -tlnp` → `ss -tlnp` → `ss -tln` 降级链，netstat 兜底）：
```json
{"ok":true,"ports":[{"proto":"tcp","state":"LISTEN","local_addr":"0.0.0.0","port":22,
                     "processes":[{"pid":1234,"process":"sshd","user":"root"}]}],
 "warning":null}
```
无权限读进程信息时 `warning` 给出说明；SSH 失败 → `{"ok":false,"detail":"...","ports":[]}`（200）。

---

## 结果浏览

### GET /api/outputs
`{"outputs":[{"ts":"20261029-2230","mtime":"...","has_detail":true,"csv_count":3},...]}`（新→旧）

### GET /api/outputs/{ts}/tree
`{"ts":"...","files":["benchmark_detail.csv","logs/put/put.benchmark_c1_t2_64KB.log",...]}`

### POST /api/outputs/{ts}/rename
请求体：`{"name":"put-3nodes"}`
- 新名需匹配 `[0-9A-Za-z._-]+`，不得以 `.` 开头、不得与已有结果重名（409）
- 直接重命名 `outputs/<旧名>` → `outputs/<新名>`，并同步更新 run 历史里的 `ts_dir`
- → `{"ok":true,"ts":"新名","from":"旧名","renamed":true}`（同名时 `renamed:false`）

### DELETE /api/outputs/{ts}
按运行平台删除结果目录：**Windows 原生** → 送入系统回收站（资源管理器可恢复）；
**WSL / Linux** → 永久删除（不可恢复），WebUI 不留隐藏副本。
并把指向它的 run 历史 `ts_dir` 置空。
→ `{"ok":true,"ts":"..."}`

### POST /api/outputs/delete
请求体：`{"names":["20261029-2230","..."]}`（批量删除，语义同单个删除）
→ `{"deleted":["..."],"failed":[{"ts":"...","error":"..."}]}`

### GET /api/file?path=outputs/.../xxx.log&mode=text&offset=0
- `mode=text`（默认）：`{"content":"...","offset":N,"size":M,"eof":bool}`；可用 `tail=65536` 直接取尾部 N 字节
- `mode=raw`：原始字节流（PNG 等），`Content-Type` 按扩展名

### GET /api/csv?path=outputs/.../benchmark_detail.csv&max_rows=5000
→ `{"headers":[...],"rows":[[...],...],"truncated":false}`

---

## 调度（schedule）

计划文件格式与 `schedule/run_schedule.py` 完全一致（`wait_seconds`/`on_fail`/`tasks[].date|time|command|output`）。

### GET /api/schedule/plans
`{"plans":[{"name":"plan.json","example":false,"valid":true,"tasks":2,"first_task":"2026-10-30 23:30:00"}]}`

### GET /api/schedule/plan/{name} / PUT /api/schedule/plan/{name}
- GET → `{"name":"...","content":"..."}`
- PUT 请求体 `{"content":"..."}`：用 run_schedule 自身的 `load_plan`/`parse_trigger` 校验（首任务必须有 date+time）→ 原子写入（不备份）
- `plan.example.json` 只读（400）

### POST /api/schedule/start
`{"plan":"plan.json"}` → 启动 scheduler 线程：
- 等待触发时刻（状态 `waiting`）；触发时若 benchmark 正在运行 → **等待其结束**（`waiting_slot`）再执行
- 任务执行期间占用执行槽（此时 POST /api/run → 409）
- 任务的 stdout/stderr 以与 run_schedule 相同的起止分隔头追加写入计划指定的 output 文件
- scheduler 自身事件（等待/开始/完成）写入 `webui/data/runs/s<id>.log`，经 status 轮询可见
→ `{"scheduler":{"id":"s...","state":"waiting",...}}`；已有活跃 scheduler → 409

### POST /api/schedule/stop
停止 scheduler。等待期直接停；执行期先写 stop 文件 + 发优雅信号，任务（benchmark）
自行清理，grace 超时后再强制 kill；`state` 先 `stopping`，最终 `stopped`。
→ `{"ok":true,"scheduler":{...}}`

### GET /api/schedule/status
→ `{"scheduler":{"state":"waiting|waiting_slot|executing|stopping|done|stopped|aborted",
                  "plan":"schedule/plan.json","next_trigger":"...","current_task":1,
                  "tasks":2,"events":["[22:30:01] task 1 START: ..."]} | null}`

---

## 典型调用序列（curl）

```bash
BASE=http://127.0.0.1:8080

# 1. 看有哪些可跑的配置
curl -s $BASE/api/configs | python -m json.tool

# 2. 发起运行（单文件）
curl -s -X POST $BASE/api/run -H 'Content-Type: application/json' -d '{
  "selector": {"type":"file","path":"configs/basic/put.json"},
  "flags": {"cluster":"configs/cluster.json"}}'
# → {"run":{"id":"r20261029-223001-001",...},"warnings":[]}

# 3. 轮询日志（offset 增量推进）
curl -s "$BASE/api/runs/r20261029-223001-001/log?offset=0"
curl -s "$BASE/api/runs/r20261029-223001-001/log?offset=15321"

# 4. 状态/结果
curl -s $BASE/api/runs/r20261029-223001-001        # status=done, ts_dir=outputs/...
curl -s $BASE/api/outputs
curl -s "$BASE/api/csv?path=outputs/20261029-2230/benchmark_detail.csv&max_rows=100"

# 5. 停止
curl -s -X POST $BASE/api/runs/r20261029-223001-001/stop

# 6. 编辑配置（校验失败会 422 并说明原因）
curl -s -X PUT $BASE/api/config -H 'Content-Type: application/json' \
  -d '{"path":"configs/basic/put.json","content":"{...}"}'

# 7. 夜间计划
curl -s -X PUT $BASE/api/schedule/plan/night.json -H 'Content-Type: application/json' \
  -d '{"content":"{\"wait_seconds\":60,\"on_fail\":\"continue\",\"tasks\":[{\"date\":\"2026-10-30\",\"time\":\"23:30\",\"command\":\"python benchmark.py -f configs/basic/put.json\",\"output\":\"logs/night/put.log\"}]}"}'
curl -s -X POST $BASE/api/schedule/start -H 'Content-Type: application/json' -d '{"plan":"night.json"}'
curl -s $BASE/api/schedule/status
```

## 行为备注

- **停止残留**：强制停止后远端进程可能残留，`.state` 台账会在下次 run 启动时自动 reap（既有机制）
- **dry-run**：无 `ts_dir`、不产生 outputs
- **并发规则**：单 benchmark 槽 + 单 scheduler；scheduler 等待期手动 run 允许（带 warning），任务执行期互斥
- **无隐藏备份/回收站**：配置与计划保存不备份；实例定义直接删除；结果删除按平台进 Windows 回收站或永久删除
