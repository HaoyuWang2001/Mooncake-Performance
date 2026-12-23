# Mooncake-Performance

Mooncake Store 的性能基准测试套件：本地编排脚本从配置出发，在真机（ssh）或 Kubernetes
集群上拉起测试进程，驱动清库 / 数据准备 / 预热 / 测量，收集结果并生成报表。
适用于接口级吞吐/时延扫描（basic）与精排/召排生产-消费流水（pipeline），支持
Python client 与 C++ `mooncake_kvtest` 两种引擎。

- 架构与实现说明见 [DESIGN.md](DESIGN.md)（《Mooncake-Performance 系统架构设计说明书》）。
- 被测接口清单见 [Mooncake-api.md](Mooncake-api.md)。

## 1. 系统定位

本套件是**测试编排与结果分析工具**，不是被压测服务的部署工具：

- 负责：读配置 → 在远端拉起/管理测试进程 → 驱动测试阶段 → 拉回统计产物 → 生成 CSV/HTML
  报表；提供 WebUI 控制台（选配置、建实例、运行、停止、看日志/结果）。
- 不负责：`mooncake_master` / `mooncake_store` 的部署与生命周期管理（需由运维/集群提前
  启动，本套件只连接与测量）。

## 2. 背景与动机

原 `yuanrong-datasystem` 将测试区分为 `set_local` / `set_remote` / `get_local` /
`get_cross_node` / `get_remote_direct` / `get_remote_cross` 等十余种 test_mode。迁移到
Mooncake 后，`mooncake_master` 统一负责元数据与数据放置，客户端（real client）固定先
访问 Master 获取元数据，再从目标 store segment 拉取/写入数据，因此**原多套拓扑语义可
收敛为两种**：测试进程与 store 同节点（local_node）或不同节点（remote_node）。

## 3. 系统约束与边界

### 3.1 职责边界

- `mooncake_master` 与 `mooncake_store` 由外部启动，本套件不管理其生命周期；
- 拓扑判定基于 `global.json` 的 `mooncake_store_nodes`（仅用于指标行 local/remote 标注），
  实际通信经 master 发现 store；
- 编排机需为 Linux/WSL 或 Windows 原生 Python（Windows 下用 `python ...` 调用）；
- 集群/节点变更、配置合规性由使用者负责；系统对缺失/冲突配置**显式报错**而非静默回退。

### 3.2 测试维度

**操作类型（5 种）**

- `put`：单 key 写入
- `get`：单 key 读取（校验返回值前 64 字节与预期一致）
- `put_batch`：批量写入（一次 `put_batch` 写 `batch_size` 个 key，记录为一次 batch 时延）
- `get_batch`：批量读取（同上）
- `mixed`：读写混合，`put_ratio` 比例执行 put，其余执行 get

**拓扑（2 种）**

- `local_node`：测试进程（client）与 mooncake store 部署在同一节点
- `remote_node`：测试进程（client）与 mooncake store 部署在不同节点

**传输协议（3 种）**

- `tcp`：TCP 传输
- `ub`：URMA/UB 传输（设备名在 `global.json` 的 `protocol.ub.device` 配置）
- `rdma`：RDMA 传输（设备名不配置时自动发现）

CLI `--protocol` 可选 `tcp / rdma / ub`，优先级最高、覆盖配置文件值（测试重点为 ub 与
原生 tcp 的性能差异）。

### 3.3 引擎 × 场景 × 部署

测试矩阵按三个正交维度描述：

- **引擎 engine**：`python`（Python client）｜`kvtest`（C++ `mooncake_kvtest`）——谁发请求；
- **场景 scenario**：`basic`（接口级逐接口扫描）｜`pipeline`（writer→reader 生产消费）——
  负载形态与报表版式；
- **部署 deploy**：`ssh`（真机节点）｜`k8s`（controller + Pod/Deployment）。

`engine × scenario × deploy` 共 8 格，全部支持。配置目录按引擎与场景组织：

```
configs/
├── _ssh/                 # 真机三件套模板（cluster/global/profile，example → 本地 json）
├── _k8s/                 # k8s 三件套 + templates/benchmark-pod.yaml.tpl
├── python/{basic,pipeline}/   # Python 引擎配置
├── kvtest/{basic,pipeline}/   # kvtest 引擎配置
└── _spdiag_trees/ _trace_trees/   # 诊断/追踪树定义
```

配置里沿用历史字段 `scenario: "basic"|"pipeline"|"kvtest"`：`"kvtest"` 表示引擎 kvtest +
形态默认 pipeline，报表读取时统一归一化为 `scenario=pipeline|basic` + `engine=kvtest|python`。

**用例矩阵**

- basic：10 种操作各一个场景（写：put/put_batch/put_from/upsert_from；读：
  get/get_batch/get_into/get_buffer；混合：mixed、mixed_batch），位于
  `configs/python/basic/`；`demo/` 为冒烟用例。
- pipeline：精排/召排配置位于 `configs/python/pipeline/`（rank 42 个 + recall 6 个 +
  smoke 2 个 + demo 2 个）与 `configs/kvtest/pipeline/`（kvtest smoke/demo）；
  档位与字段见 [DESIGN.md](DESIGN.md) §3.7。

### 3.4 数据集与可复现性

- 数据按场景持久化在 `remote_data_dir/<scenario>/`：`value.bin`（`data_size` 字节、固定
  种子 `data_seed=42`）与 `keys.txt`；全部 key 共享同一 value，get 校验前 64 字节。
- 固定种子保证删除后重算内容一致；`generate-data` 先检查文件大小匹配则跳过。
- 预热使用独立前缀 `mc_warmup*{scenario}*{pid}_*`，测试结束即删，不污染正式数据
  （`mc_bench*{scenario}*{index:08d}`）。
- 数据生成与 key 空间细节见 [DESIGN.md](DESIGN.md) §3.7。

## 4. 快速开始与初始配置

### 4.1 前置条件

- 集群中 `mooncake_master`、`mooncake_store` 已手动启动；
- 编排机安装 Python 依赖：`pip install -r requirements.txt`（**paramiko**——SSH 纯 Python
  实现，密码/密钥登录，无需外部 ssh/scp/sshpass，Windows 原生可用；**datasketches**——
  尾部 p99/p999/p9999 的 REQ sketch，pod 镜像也需安装）；
- 节点缺省走密钥登录（`ssh_key` 空 = 默认密钥 + ssh-agent），`cluster.json` 配 `passwd`
  可走密码登录（每节点独立，明文、已 gitignore）；
- 服务器已安装 mooncake Python 包；
- k8s 通道额外要求：controller 有 `kubectl` + kubeconfig 与 namespace/pod/configmap 权限；
  镜像含 mooncake SDK + `python3` + `bash` + `tar`（`kubectl cp`），ub 协议还需
  `urma_admin`。

### 4.2 部署三件套（必须同时存在）

首次使用前按部署形态复制模板并修改（`*.example.json` 入库，`*.json` 本地工作副本不入库）：

```bash
# 真机三件套
cp configs/_ssh/cluster.example.json configs/_ssh/cluster.json
cp configs/_ssh/global.example.json  configs/_ssh/global.json
cp configs/_ssh/profile.example.json configs/_ssh/profile.json
# k8s 三件套
cp configs/_k8s/cluster.example.json configs/_k8s/cluster.json
cp configs/_k8s/global.example.json  configs/_k8s/global.json
cp configs/_k8s/profile.example.json configs/_k8s/profile.json
```

最少必填项（完整字段见 §7 与 [DESIGN.md](DESIGN.md) §2.3 / §3.1）：

| 文件 | 上手必填 |
| --- | --- |
| `cluster.json`（ssh） | `nodes`（每节点 `ip`、`fabric_ip` 必填——缺省会导致 transport 绑定错误地址而挂死；`ssh_user`/`ssh_port`/`ssh_key` 或 `passwd`）、`venvs` |
| `cluster.json`（k8s） | `controller`（`ip`、`kubectl`、`kubeconfig`）、`k8s`（`namespace` 须启动前不存在、`image`、两个 workspace、模板） |
| `global.json` | `master_type`（必填：`etcd` 走 `etcd_endpoints`；`http` 走 `master_addr` + `metadata_server`）、`mooncake_store_nodes`、`protocol.ub.device`；pipeline 场景必填 `etcd_endpoints`（兼作 rendezvous） |
| `profile.json` | 诊断工具开关；本机暂不诊断也可保持默认（enable=false） |

> `--config` 按给定路径**原样**解析（相对当前目录或绝对路径），不默认拼接 `configs/` 前缀。
> `cluster/global/profile` 三者必须同时存在，缺失时报错并提示从 example 复制。

### 4.3 多用户配置中心（workspace + CodeHub）

团队使用时，个人部署三件套、手调面板与场景配置放在 CodeHub 配置仓的
`users/<工号>/` 下，本地 clone 到 `workspace/hub/`；框架模板/校验仍在 `configs/`：

```bash
./mc-config init --user <工号> --remote <CodeHub URL>   # 无 URL 也可本地 git init
./mc-config sync                                        # 别人目录跟随远端、自己目录保留本地
./mc-config push                                        # 只提交 users/<我的工号>/（越界自动瘦身）
./mc-config whoami
```

Windows 原生环境用 `python mc-config ...`（`py mc-config ...` 等价）；`./mc-config` 依赖
shebang，仅 Linux/WSL（及 PATH 里有 `python3` 的 Git Bash）可用。

- 目录：`workspace/.user`（工号；不存在 = 旧布局，存在 = 严格 workspace 模式）；
  `workspace/hub/users/<工号>/` 下 `_ssh|_k8s/{cluster,global,profile}.json`、
  `env.mooncake.sh`、`<engine>/<scenario>/*.json`。
- workspace 严格模式只读用户家目录：场景继承只叠用户自己的 `_configs.json` 链，
  k8s 模板取用户 `_k8s/templates/`，**不读取仓库 `configs/` 下任何文件**；`configs/`
  仅用于 local 兼容与示例（`mc-config init` 从中拷贝骨架，老用户重跑一次补齐）。
- 用户链 `extends` 支持 `./base.json` 与 `@工号/<路径>`，禁止引用仓库 `configs/`。
- 实例快照只冻结用户链/用户模板，运行期不读活 hub。
- WebUI 侧边栏「配置用户」可在 `local`（框架配置）与各工号间切换；用户管理对话框支持
  网页内初始化与一键同步/推送；选其他用户时配置维护只读。

完整说明（三层职责、状态机、建仓步骤、报错语义）见
[docs/multi-user-config.md](docs/multi-user-config.md)。

### 4.4 首个冒烟运行

```bash
# 确认三件套就绪后，先跑 demo 冒烟用例
python benchmark.py --config-dir configs/python/basic/demo
# k8s 通道加 --k8s
python benchmark.py --k8s --config-dir configs/python/basic/demo
```

## 5. 使用

### 5.1 CLI 运行方式

```bash
# 运行 basic 类别下全部场景（恒递归，含 demo/；仅排除 _ 前缀碎片）
python benchmark.py --config-dir configs/python/basic
# 只运行指定场景
python benchmark.py --config configs/python/basic/put.json
# k8s 通道（basic：每配置一个 pod；pipeline：每角色一个 Deployment，pod=进程）
python benchmark.py --k8s --config configs/python/basic/put.json
# 多值：逗号分隔多个目录/文件，两者可并存（--config-dir 展开在前，--config 文件在后）
python benchmark.py --config-dir configs/python/basic/demo,configs/python/pipeline/demo \
    --config configs/python/basic/get.json
# 指定集群/全局配置文件
python benchmark.py --cluster configs/_ssh/cluster.json --global configs/_ssh/global.json \
    --config configs/python/basic/put.json
# 关闭预热；仅打印命令不执行
python benchmark.py --config configs/python/basic/put.json --no-warmup --dry-run
# 覆盖传输协议
python benchmark.py --config configs/python/basic/put.json --protocol tcp
# 独立清理：删除 cluster.json 全部节点的远程测试目录
python benchmark.py --clean-up
# 运行并追加清理阶段（与 --config/--config-dir 共现时）
python benchmark.py --config configs/python/basic/get.json --clean-up
```

常用开关：`--no-report`（跳过 HTML 报表）、`--png`（旧 PNG 图，须与 `--pull-raw-logs` 同开）、
`--pull-raw-logs`（回拉原始客户端日志）、`--keep-intermediates`（保留中间产物）、
`--rebuild-report <ts>`（从本地产物重建报表与 CSV）、`--monitor-mem/--monitor-urma`。

### 5.2 测试阶段与关键语义

- `generate-data`：按固定种子生成数据文件并持久化；
- `remove-keys`：清库（`full` 清全库 / `key-prefix` 只清本场景 key）；
- `prepare-store`：检查并补写缺失 key（读场景用）；
- `benchmark`：接口级测量（可预热）；
- `pipeline`：生产-消费流水（writer/reader 分角色）。

各操作类型流程：put/put_batch → generate-data → remove-keys → warmup → benchmark；
get/get_batch → generate-data → prepare-store → warmup → benchmark；
mixed → generate-data → remove-keys → prepare-store → warmup → benchmark。

**要点**（深细节见 [DESIGN.md](DESIGN.md) §3.5 / §3.7）：

- `duration`（可选）：缺省跑一遍结束；设置后循环访问到时长（全部 basic 操作支持）。
  支持时长字符串 `30s`/`30sec`/`10m`/`10min`/`1.5h`（单位 s/sec、m/min、h），
  无单位数字仍为秒；`warmup.duration` 同规则。复合写法（`1h30m`）、`ms`、
  负数、非法字符串显式报错。
- `target_qps`：整个场景总 QPS，跨 client×thread 均分，可配 `duration` 组合。
- 并发由场景配置 `params` 数组指定（`{num_clients, num_threads}`），basic 运行矩阵 =
  `params × data_size` 笛卡尔积。
- 默认扫描 22 组组合（`1×1 … 16×8`）；demo 冒烟仅 `1×1`。
- remove-keys 阶段带预检（store 已空则跳过）与释放等待（oplog 回放），全站点统一入口，
  触发时机与闸门参数见 [DESIGN.md](DESIGN.md) §3.5。

### 5.3 停止与清理

WebUI 点击「停止」或命令行 Ctrl+C 时，benchmark **不会立即被杀**，而是先进入清理阶段：

- k8s：删除本次运行的 namespace（级联删除 pods/configmaps）；
- SSH：按 `.state` 台账终止远端 client/stage/profiling 进程（reader 先 HTTP `/shutdown`）；
- 默认等待 60s（`MCWEB_STOP_GRACE` 可调），超时才强制 kill；后台再做兜底清理；
- 第二次 Ctrl+C 立即强制退出（跳过剩余清理）；
- **停止也会出报表**：清理前回拉日志本地重算，产出带 `early_stop` 标注（「提前停止/
  数据不完整」）的报表；`MC_STOP_REPORT=0` 可关闭；
- 普通停止**保留**远端日志/数据与 controller workspace；只有 `--clean-up` 才删除；
- 本地 `webui/data/runs/<id>.log` / `outputs/` 保留；run 状态先 `stopping`，最终 `stopped`；
- scheduler 执行中任务同样走优雅停止（stop 文件 + 信号 + grace）。

WebUI 运行框还提供红色 **clean-up** 按钮：二次确认后启动 standalone clean-up（k8s 删
namespace/pods/configmaps 与 controller workspace；SSH 删全部节点 `remote_dir`；本地
outputs/日志保留），无需 profile，不可恢复。

### 5.4 WebUI

后端纯标准库、双平台（Windows/Linux），启动后通过网页或 HTTP API 完成「选配置 → 运行 →
看日志/结果 → 改配置 → 管计划」全流程：

```bash
python -m webui.backend.main                       # http://127.0.0.1:8080
python -m webui.backend.main --port 8080 --bind 0.0.0.0   # 开放局域网（无鉴权，内网用）
python -m pytest webui/tests -q                    # 测试
```

能力概览（详见 `webui/API.md` 与 `GET /api/help`）：

- **配置维护**：运行框（配置树勾选、cluster/global/profile 下拉、选项、运行按钮）+ 左右
  分栏在线编辑（复用编排器校验，通过后原子写回）；
- **性能测试（实例管理）**：创建实例（不运行）→ 纵向实例卡片（运行/停止/删除/详情）；
  实例可反复运行，每次生成独立 run；支持 Rank+Recall 组合并行（k8s）；
- **实例详情**：多页签、日志查看（搜索/分页/续接）、Rank+Recall 分屏日志、跳转结果；
- **运行结果**：runs 列表、单窗格/对比模式、CSV 表格/图片/JSON/文本预览、HTML 报表新
  标签页打开；
- **Schedule**：计划增删改 + 启停 scheduler；触发时刻若 benchmark 在跑会等它结束再执行；
- **并发规则**：多实例可并行，但共享资源（namespace、SSH 节点 IP、etcd 端点、master/
  metrics 同 store）命中即 409；同一实例不可并发；scheduler 执行中拒绝新 run；
- **用户管理**：侧边栏切换配置用户、网页内初始化/同步/推送、选他人只读；
- 界面规范 token 化、亮暗双主题、日志恒深底；`webui/web/` 为 vendored 成品，**无构建步骤**。

### 5.5 夜间定时执行

`schedule/` 下纯标准库调度器：

```bash
cd schedule && cp plan.example.json plan.json   # 编辑计划（plan.json 已 gitignore）
python run_schedule.py --plan plan.json
python run_schedule.py --plan plan.json --dry-run   # 白天核对执行计划
```

支持混合触发模型：显式 `date`+`time` 睡到该时刻，或省略时刻链式（上一条完成 +
`wait_seconds`）；失败按 `on_fail`（continue/abort）。计划格式见 `schedule/README.md`。

### 5.6 配置继承与维护

场景配置支持目录层级公共默认：每个目录可放 `_configs.json`，加载用例时沿目录链逐层
读取并合并（dict 递归深合并、其余整体替换），用例文件最后合并、永远最优先；
`_configs.json` 本身不作为场景运行（`_` 前缀跳过）。

- 框架层（仅 local/示例）：`configs/<engine>/_configs.json`（钉 `engine`）、
  `configs/<engine>/<scenario>/_configs.json`（钉 `scenario` + 团队默认）、
  子目录级 `_configs.json`（如 rank/recall 层）。
- 用户层（workspace 唯一）：`workspace/hub/users/<工号>/` 下的配置只叠用户自己的
  同层链（不再读取 `configs/`）；可用 `extends` 引用基线（`./base.json` / `@工号/<路径>`）。
- 身份由路径 `<engine>/<scenario>` 两段钉死，配置内声明冲突直接报错。
- 继承链顺序、继承根与快照冻结细节见 [DESIGN.md](DESIGN.md) §3.2；配置树与通道隔离见
  `configs/README.md`。

### 5.7 日志

- 所有 `[benchmark]` 日志行带 `[HH:MM:SS]` 前缀；阶段分隔线（`──── 阶段 ────`）不带
  时间戳、前置空行，便于定位阶段；默认打印摘要与进度，细节（逐文件清单、kubectl 命令等）
  只进 `benchmark.log`。
- `--verbose` / `-v` / `MC_BENCH_VERBOSE=1` / WebUI 勾选 verbose 输出细节。
- 日志编码统一 UTF-8（Windows 不再乱码）。
- 客户端日志按来源三流分离（Python 输出 / SDK glog / ylt easylog），
  `<配置名>.log`、`<配置名>.glog`、`<配置名>.log.ylt.log` 分文件；详见
  [DESIGN.md](DESIGN.md) §3.4。
- 挂死排查：最后一行进度即挂点（如 `connecting to mooncake master (...)`、`remove-keys
  start` 后无 done）；glog 侧 `grep -E "ConnectToCvmSubmasters|connected to submaster|
  Loaded partition routing|Version mismatch"`。

## 6. 输出与产物

### 6.1 结果目录结构

```
outputs/<时间戳，如 20261010-1308>/
├── <配置名>.csv                # 各用例性能明细（basic 30 列 / pipeline 42 列）
├── benchmark_detail.csv        # 全部用例汇总（pipeline 仅 writer/reader TOTAL 行）
├── report/
│   └── overview.html           # run 总览：摘要卡 + 链接
├── profiling/                  # run 级异常值台账（outliers.json / slices.txt）
└── logs/
    ├── final.remove-keys.log   # 场景结束兜底 remove-all 日志
    └── <配置名>/
        ├── report/{report.html, data.js}
        ├── <配置名>.<阶段>.log
        ├── <配置名>.<run>.log.stats.json
        ├── profiling/<节点 IP>/{spdiag.show.txt, spdiag_tree.<接口>.txt, perf.data…}
        └── (pipeline/kvtest) 原始 .log/.glog（按需回拉或失败路径保留）
```

- 默认只回传紧凑统计 `*.stats.json`，原始日志留远端；成功配置的中间产物默认在校验后清理
  （`--keep-intermediates` 保留）。
- k8s 宿主机日志持久化在 `<k8s.host_log_root>/<run_id>/<pod>/`（默认
  `/var/lib/mooncake-bench`）；namespace 删除后仍在节点盘，CLEAN-UP 不自动删。

### 6.2 指标一览

每条结果记录吞吐、QPS、总数/成功/失败、时延分布（min/avg/p50/p90/p95/p99/p999/p9999/
max）、>2000us…>20000us 阈值计数，pipeline reader 另含 queue_wait/max_depth；
`total_bytes` 与吞吐只统计成功操作；basic 与 pipeline CSV 列不同；pipeline 每个 writer /
reader 各一行 + 各 TOTAL 行。

完整指标定义、吞吐公式与 CSV Schema 见 [DESIGN.md](DESIGN.md) §2.5。

### 6.3 HTML 报表

默认产物为**可独立打开的 HTML 报表**（与 WebUI 解耦）：远端节点/pod 内就地 map
（`scripts/logstats.py`）→ 编排机本地 reduce（`scripts/report.py`），产出
`report/report.html`（自包含，可单文件分享）+ 同目录 `data.js`（全量深查数据）+
run 级 `overview.html`。

- 展示主时间线（默认 1s 桶）、客户端/节点对比、QPS 柱 + 分位线 + 失败柱、悬停统计；
- 内置 SDK 全链路 trace 统计（按接口阶段树形分解与残差）；
- 三路径（done / failed / stopped）都出报表，stopped 标注 `early_stop`；
- 重建：`python benchmark.py --rebuild-report <ts>`（传时间戳目录名，不带 `outputs/` 前缀），
  同时重算 CSV；
- 视觉 token 来自 Lieflat Charts（`webui/web/vendor/lieflat/`，PolyForm Noncommercial
  1.0.0）；ECharts 已 vendor，无第三方依赖。

报表结构、kvtest 两阶段数据面（pod map → controller partial → 编排机 finalize）、
中间产物清理与 `--rebuild-report` 语义见 [DESIGN.md](DESIGN.md) §2.4 / §2.5 / §3.7。

### 6.4 性能诊断（profiling）与 spdiag 树

运行期间自动激活诊断工具（spdiag / perf / bpftrace 调度与 off-CPU），结束后收集采样并
生成异常值追踪；`profile.json` 控制各工具开关；`--profile` 可显式指定；诊断故障仅
`[WARN]` 不影响测试结果。产出位于 `logs/<配置名>/profiling/<节点 IP>/` 与 run 级
`profiling/outliers.json`。

手动追踪：`python profiling/profiling.py --trace outputs/<ts> --at HH:MM:SS.micro`；
spdiag 文本打点树由 `profiling/spdiag_tree.py` 生成（定义在 `configs/_spdiag_trees/*.json`，
带残差对账）。详见 [profiling/README.md](profiling/README.md)。

### 6.5 旧 PNG 图（`--png` 兼容模式）

显式 `--png` 时才由 `scripts/plot_latency.py` 绘制点线图（须与 `--pull-raw-logs` 同开）。
离群双图与门控规则见 [DESIGN.md](DESIGN.md) §2.5；单日志/目录用法见该脚本 `--help`。

## 7. 配置参考

### 7.1 cluster.json

- **ssh 通道**（`configs/_ssh/cluster.json`）：`venvs`（名称→解释器路径字典）、
  `exclude_cpus`（保留核，如 `"0-7,64-71"`，节点级 `nodes.<name>.exclude_cpus` 覆盖）、
  `nodes`（每节点 `ip` 管理网、`fabric_ip` 必填、`ssh_user`、`ssh_port`、`ssh_key`、
  可选 `passwd`）。节点命名约定：`store1`（store 节点，basic local）、`node1`/`node2`…
  （非 store client）；节点名即配置里引用的名字。
- **k8s 通道**（`configs/_k8s/cluster.json`）：`controller`（`ip`；`127.0.0.1` 本地直跑
  kubectl，否则 SSH 到 controller；`ssh_*`、`kubectl`、`kubeconfig`）与 `k8s`
  （`namespace` 须启动前不存在、`kubecontext`、`image`、`template`、
  `controller_workspace`、`pod_workspace`）。
- 字段逐项说明、k8s 模板占位符与失败处理见 [DESIGN.md](DESIGN.md) §3.1。

### 7.2 global.json

与业务无关的全局超参与服务器端路径（`--global` 指定，默认该路径）：

- 连接：`master_type`（必填 `"etcd"`/`"http"`）、`etcd_endpoints`（pipeline 必填，兼作
  rendezvous）、`master_addr`、`metadata_server`、`tenant_id`、`data_seed`；
- 拓扑与硬件：`mooncake_store_nodes`、`protocol.ub.device`（`"auto"` 或显式设备名）、
  `local_buffer_size`（建议 ≥ num_threads × data_size）、`store_total_size`、
  `master_metrics_url`（可选；完整 URL 且必须带端口，不内置默认值）；
- 路径（仅 ssh）：`remote_dir`、`remote_data_dir`、`remote_results_dir`、`venv`；
- 其它：`rendezvous_timeout_s`（默认 120）、`heartbeat_interval_s`（默认 60，0 关闭）。

字段逐项说明、`master_metrics_url` 探测链、容量解析（effective = min(配置, 探测)）与
remove-keys 闸门（`pipeline` 块的 `remove_skip_when_clean` /
`remove_release_timeout_s` / `require_clean_store` 等）见 [DESIGN.md](DESIGN.md) §3.1 / §3.5。

### 7.3 env.sh 与 env.mooncake.sh

- `env.sh` 由编排器按三件套 + 场景配置**生成**并分发，按消费者分前缀（`MC_` 供 Mooncake
  C++ 进程直读、`MOONCAKE_` legacy 身份、`SETUP_` wrapper→setup 传参、`BENCH_` 仓库基准
  逻辑、`ORCH_` 编排传输）；前缀分组表与 k8s 差异见 [DESIGN.md](DESIGN.md) §3.1。
- `env.mooncake.sh` 是**手工调优面板**（`scripts/env.mooncake.sh` 为模板，多用户下实际
  读 `workspace/hub/users/<工号>/env.mooncake.sh`）：SDK 调优变量（传输、日志、
  连接池等）放这里，每次运行时实时读取、不会被编排器覆盖；加载顺序
  `env.sh → env.mooncake.sh → 命令行 inline 注入`。详细变量清单见 `configs/README.md`
  与脚本内注释。

### 7.4 场景配置

- 目录：`configs/<engine>/<scenario>/`；多用户下个人场景放
  `workspace/hub/users/<工号>/<engine>/<scenario>/`（必须镜像布局）。
- basic 常用字段：`operation`、`protocol`、`client_node`、`key_prefix`、`key_count`、
  `data_size`（数组，逐个循环）、`batch_size`、`put_ratio`、`duration`、`target_qps`、
  `params`（并发组合数组）、`warmup`、`numa_bind`/`cpu_shard`；`duration`/`warmup.duration`
  接受秒数或 `30s`/`10min`/`1.5h` 时长字符串；
- pipeline 常用字段：`work_mode`、`traffic_mode`、`base_qps`、`qps_multiple`、
  `notify_count`、`writer`/`reader`、`store_count_per_node`、`data_size`、`warmup`、
  `duration`、`batch_size`；`key_count` 已移除（由 store 容量推导 key 空间）；
- 字段完整语义、档位矩阵、继承与校验规则见
  [DESIGN.md](DESIGN.md) §2.1 / §3.2 / §3.7，场景目录另有
  `configs/python/basic/README.md`、`configs/python/pipeline/README.md`、
  `configs/kvtest/pipeline/README.md`。

### 7.5 配置目录结构

```
configs/
├── _ssh/     # 真机三件套（cluster/global/profile，example 为模板）
├── _k8s/     # k8s 三件套 + templates/benchmark-pod.yaml.tpl
├── python/   # 引擎配置：_configs.json（engine 钉死）+ basic/ + pipeline/
├── kvtest/   # 引擎配置：_configs.json + basic/ + pipeline/
├── _spdiag_trees/ _trace_trees/
└── README.md # 通道隔离硬约束、profile 工具配置
```

## 8. 注意事项

- API 语义以 `mooncake_api.md` 为准：`put` 为 create-only（key 存在时 no-op 不覆盖），
  put 类场景必须保证先 remove-keys 再 put（编排流程已保证，remove-keys 失败终止场景）；
- `get` 缺失时返回空 bytes，本套件 value 恒非空，以空结果判定 MISS；
- 数据路径错误码为 int 负值（如 OBJECT_NOT_FOUND），`remove-keys` 通过 `batch_is_exist`
  前置判定区分「key 不存在」与「删除失败」；
- 构造使用 `MooncakeDistributedStore()` + `setup(...)`，`setup` 返回非 0 报错退出；
- `local_buffer_size` 需满足 `num_threads × data_size` 的并发占用；
- `generate-data` 自动检测 `value.bin` 大小，匹配则跳过；种子/尺寸变更自动重生成；
- `--clean-up` 删除 cluster.json 全部节点远程测试目录；独立使用仅清理即退出，与运行参数
  共现时在跑完全部配置后追加清理；
- k8s 失败默认保留现场并 hold 等 STOP/`--clean-up`（`--clean-up` 时不 hold），下次运行自动
  回收遗留 namespace；
- JSON 配置中不要写跨通道专属键（程序 WARN 并忽略），详见 `configs/README.md`。

## 9. 延伸文档

| 文档 | 内容 |
| --- | --- |
| [DESIGN.md](DESIGN.md) | 系统架构设计说明书：分层、横切机制、测试与验证体系 |
| [webui/API.md](webui/API.md) | WebUI HTTP API |
| [docs/multi-user-config.md](docs/multi-user-config.md) | 多用户配置中心（workspace + CodeHub） |
| [configs/README.md](configs/README.md) | 配置树、通道隔离、profile 工具 |
| [profiling/README.md](profiling/README.md) | 性能诊断工具、spdiag 树、异常值追踪 |
| [Mooncake-api.md](Mooncake-api.md) | 被测接口清单、签名与梯队分类 |
| [schedule/README.md](schedule/README.md) | 夜间调度计划格式 |
