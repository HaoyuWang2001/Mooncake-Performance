# Mooncake-Performance 系统架构设计说明书

本文件面向维护者：说明系统如何分层、各层的组织与实现约束、以及测试与验证体系如何
保证可测性与正确性。面向使用者的「是什么 / 怎么用 / 初始配置」见 [README.md](README.md)。

> 文档口径以 `moonperf/` 代码、`webui/tests/registry.json` 与各层 docstring 为准；
> 文中凡涉及具体行为，均标出对应模块路径，随代码演进可溯源。

---

## 1. 设计目标与总体架构

### 1.1 问题域与不变量

Mooncake-Performance 编排一次跨机器的性能实验：读配置 → 在远端（ssh 节点或 k8s pod）
拉起测试进程 → 驱动阶段（清库 / 生成数据 / 预热 / 测量）→ 回拉紧凑产物 → 本地生成报表。
系统围绕以下**不变量**构建：

- **一次运行 = 配置快照的确定性执行**：运行期不读活的用户配置；配置先解析为冻结的
  `RunSpec`（A 层），实例运行读实例快照（F 层）。
- **失败与停止不伪装成成功/失败**：结构化失败（`ScenarioFailed`）与停止
  （`StopRequested`，是 `BaseException`）是两个互不混淆的类别；编程 bug 穿透不吞。
- **显式必填、无静默回退**：引擎/场景/部署身份、master 连接方式、通道专属键都显式；
  缺失或冲突直接报错（`ConfigError` / `DeploymentError` / 场景 FAIL）。
- **细节可回放**：控制台日志与 `benchmark.log` 双层分离；产物先写紧凑统计，原始日志
  默认留节点现场，可经 `--rebuild-report` 重建。

### 1.2 设计原则

| 原则 | 含义 | 落点 |
| --- | --- | --- |
| 单向分层依赖 | A 配置 → B 编排 → C 运行 → D 收集 → E 报表；上层不反向 import 下层实现 | `moonperf/{config,orchestration,execution,collection,report}` |
| 端口化 / 轴化 | 变化维度收敛为「轴对象」与「端口」，调用方不判断具体类型（无 `is_*` 分支） | `Deployment` 端口、Engine/Scenario 轴（`execution/cells.py`） |
| 命名契约 | 层间只交换少数具名类型：`RunSpec` / `RunOutcome` / `ScenarioFailed` / `Collector` / `Reporter` | `execution/outcome.py`、`collection/interface.py`、`report/interface.py` |
| 8 格显式注册 | engine × scenario × deploy = 8 格全部声明，不支持格显式拒绝，不静默退化 | `moonperf/registry.py` |
| legacy 渐进退役 | 旧单体 `benchmark.py` 仍是 B/C 的宿主（新主链分批接线），迁移按层推进，适配层锁定物理位置 | `webui/tests/layers/test_surface_map.py` |
| 可测性内建 | 层接口可注入假实现；架构约束用测试棘轮固化（变体名只减不增） | `webui/tests/test_architecture.py` |

### 1.3 分层总图

```
┌──────────────────────────────────────────────────────────────────────────────┐
│ 入口                                                                          │
│   main.py（新主链 A→B）   benchmark.py（legacy 单体宿主 + --rebuild-report）   │
│   mc-config（多用户配置 CLI）   webui/backend（HTTP 控制台 + runmgr）          │
└───────────────┬──────────────────────────────────────────────────────────────┘
                │
┌───────────────▼───────────────┐   A 层 · 配置  moonperf/config
│ argv → 冻结 RunSpec           │   load_run_specs / ConfigError（唯一公共面）
│ 继承体系：框架根 + 用户根     │   _cli / _spec / _workload / _identity
└───────────────┬───────────────┘
                │
┌───────────────▼───────────────┐   B 层 · 编排  moonperf/orchestration
│ run(run_specs)：逐 workload   │   prerun → mainloop → finalize
│ 四路径：成功/失败/停止/bug    │   lifecycle（停止）· background（后台）· postprocess
└───────────────┬───────────────┘
                │
┌───────────────▼───────────────┐   C 层 · 运行  moonperf/execution + deployments
│ Runner 模板四段               │   轴：Engine(Python/Kvtest) · Scenario(Basic/Pipeline)
│ 计划→资源→场景执行→收尾       │        · Deploy(Ssh/K8s)；8 个绑定类 cells.py
│ 失败契约 / 停止穿透           │   能力：deploy · capacity · remove_keys · cleanup
│                               │         · map/pull · numa · rendezvous · longrun
└───────────────┬───────────────┘
                │ 产物（已在本机）
┌───────────────▼───────────────┐   D 层 · 收集  moonperf/collection
│ Collector：map→reduce         │   local 原语 + scripts/{logstats,report} 工具层
└───────────────┬───────────────┘
                │
┌───────────────▼───────────────┐   E 层 · 报表  moonperf/report
│ Reporter：CSV / HTML / 总览  │   _impl（纯函数）· rebuild（--rebuild-report）
└───────────────┬───────────────┘
                │
┌───────────────▼───────────────┐   F 层 · WebUI  webui/backend + web/
│ runmgr / routers / 快照 / 实例│   inst_snapshot · conflicts · workspace CLI 协同
└───────────────────────────────┘

共享基座：utils.py（日志/停止单一来源/传输原语）· scripts/（report/logstats/tracestats…）
          · configs/（配置树与模板）· moonperf/artifacts（产物契约）
```

### 1.4 legacy 与新主链的共存

- `benchmark.py` 是历史单体，仍承载：B 的旧入口（`run_basic_scenario` 等）、C 的部分
  现役实现（k8s controller、远端命令、日志拉取）、`--rebuild-report` 入口。
- 新主链从 `main.py` 进入：`load_run_specs`（A）→ `moonperf.orchestration.run`（B）。
  逐批迁移：B 主循环已落新链；C 的引擎/场景/部署轴在 `moonperf/execution/` 与
  `moonperf/deployments/` 推进，legacy 函数通过适配器被调用。
- **物理位置锁定**：`webui/tests/layers/test_surface_map.py` 是迁移清单——每次物理
  重构只改该文件断言的目标路径，其余层测试不动。

---

## 2. 分层设计

每层统一按「职责 → 模块组织 → 公共契约 → 实现要点」描述。

### 2.1 A 层 · 配置（`moonperf/config/`）

**职责**：`argv` → 冻结的 `RunSpec`（flags + 每 workload 的解析后配置），不产生副作用。

**模块组织**

| 模块 | 职责 |
| --- | --- |
| `_spec.py` | 唯一公共入口 `load_run_specs(argv=None)`，组装 `RunSpec` |
| `_cli.py` | CLI 解析（与 `benchmark.py` 旗标对齐：`-f/--config`、`--config-dir`、`--k8s`、`--dry-run`…） |
| `_workload.py` | 配置发现、继承合并、`extends` 解析、身份校验、引擎块合并、`_namespace` 命名空间 |
| `_identity.py` | `ConfigError` 与用户身份/工号校验（`normalize_user`） |

**公共契约**：仅 `load_run_specs` 与 `ConfigError`（`__init__.py` 的 `__all__`）。

**实现要点**

- **身份钉死**：配置路径的 `<engine>/<scenario>` 两段决定 `engine`/`scenario` 身份
  （`configs/<engine>/<scenario>/…`）；`configs/<engine>/_configs.json` 钉 `engine`，
  场景级钉 `scenario`。配置内声明的 `engine` 与路径/CLI 不一致即 `ConfigError`，缺失
  也拒绝运行（无默认引擎）。历史字段 `scenario: "kvtest"` 归一化为
  `engine=kvtest + scenario=pipeline`。
- **继承链**（`_resolve`/`_apply_chain`）：对文件自身，先沿同层目录链应用配置（dict 递归
  深合并、非 dict 整体替换、后者覆盖前者）：
  1. 框架命名空间（`<framework_root>`，仅 local/示例与快照）：同层 `_configs.json`；
  2. 用户命名空间（`<users_root>/<工号>`，workspace 唯一）：只叠用户同层链，
     **不读取仓库 `configs/`**；
  3. `extends` 基线（相对路径 `./base.json` 或 `@工号/<路径>`，递归、环检测、深度上限 16；
     用户命名空间引用仓库 `configs/` 显式报错）；
  4. 文件自身（永远最后、优先级最高）。
  `_configs.json` 本身不可作为场景运行（`_` 前缀拒绝）。
- **继承根**：`MC_CONFIGS_INHERIT_ROOT`（框架根，仅 local/示例，快照 override 优先，否则仓库 `configs/`）
  与 `MC_CONFIGS_USERS_ROOT`（用户根，快照冻结）。只设框架 override 时用户链禁用（
  `users_root()` 返回 `None`）。
- **引擎块**：`engines.<engine>` 只在选中该引擎时合并，其它引擎块不生效（通道隔离）；
  键身份校验覆盖 `protocol` 等枚举值。
- **收集规则**：`--config-dir` 恒递归收集 `*.json`，跳过 `_` 前缀碎片与 `*.example.json`。

### 2.2 B 层 · 编排（`moonperf/orchestration/`）

**职责**：一次 run 的主链控制流——开跑前准备、逐 workload 循环、失败/停止收场。

**模块组织**

| 模块 | 职责 |
| --- | --- |
| `mainloop.py` | 唯一循环 `run(run_specs)`：逐 workload 调 C 的 `Runner`，四路径分派 |
| `prerun.py` | `prerun.pre_run`：停止设施、集群/全局活化、并行旋钮、会合树清理、容量探测、诊断矩阵、残留回收、结果目录、日志设施、部署 run 级准备 → `ctx` |
| `finalize.py` | 收尾：汇合后台 → run 报表 → sweep-end 清库 → 部署拆除 → 中间产物清理 → 整集群清理 → keep-debug hold |
| `lifecycle.py` | 停机生命周期：信号注册、`check_stop`、cleanup 门控、`cleanup_on_stop` / `hold_for_debug` |
| `background.py` | 单串行工作线程的后台任务队列（后处理与收尾并行） |
| `postprocess.py` | 单 workload 后处理：`Collector.reduce` → `Reporter.write_workload_report` → 离群点台账 |

**四路径（`mainloop.py`）**

```
成功  → runner.destroy → 提交后台报表（冻结视图） → 刷新 last_success
失败  → ScenarioFailed → 一行 [FAIL] + 早报表 + reap/keep-debug → failed 记账
停止  → StopRequested 穿透循环 → _settle_on_stop（后台汇合 + cleanup_on_stop）→ 冒出
bug   → 其他异常穿透（不吞、不伪装成失败）
```

**公共契约**

- `ctx` 键集由 `prerun` 装配并被 C/D/E 消费（`ts/ts_dir`、`deploy/dry_run`、`flags`、
  `cluster/globals`、`collector/reporter`、`check_stop`、`stop_exception` 等）。
- `run` 返回 `{"mode": "run"|"dry-run", "ts", "ts_dir", "ok": [...], "failed": [...]}`。
- 停止异常 `ctx["stop_exception"]`（`lifecycle.StopRequested`）在 C 内原样穿透。

**实现要点**

- **冻结视图**：后台后处理拿 `_frozen_view(ctx)`（浅拷贝 `flags`/`cluster_snapshot`/
  `store_nodes` 等），避免主线程继续往活 `cluster["nodes"]` 追加造成迭代竞态。
- **停机收场**（`_settle_on_stop`）：「停止收尾」阶段线 → `[STOP] requested` → 汇合后台 →
  `cleanup_on_stop` → `[STOP] cleanup done` 终局行 → `unregister_cleanup`（自带终局日志，
  因 stop 文件触发的停止没有信号处理器那行 `[STOP] signal`）。
- **cleanup 门控**：`set_cleanup_mode(True)` 期间 `stop_requested()` 恒 False，保证远端
  teardown 能跑完；`cleanup_on_stop` 用 `_during_cleanup` 包裹并在 finally 恢复。
- **失败现场保留**：k8s 失败置 `ctx["k8s_keep_debug"]=True`；`finalize` 见 `keep_debug and
  not clean_up` 时打「异常处理」阶段线并 `hold_for_debug`（每 5 分钟提示），不拆工作单元。

### 2.3 C 层 · 运行（`moonperf/execution/` + `moonperf/deployments/`）

**职责**：单个 workload 的执行——从逻辑计划到物理进程、驱动阶段顺序、回收与产物回拉。

**Runner 模板四段**（`execution/runner.py`）

```
计划  scenario 给逻辑拓扑 → engine 给物理实现（plan）
资源  工作单元物化 + 文件分发 + 实例载荷/启动前缀/NUMA 准备
场景  场景轴内次序：清库 / 数据准备 / 起跑 / 窗口 / 停止
收尾  config-end 清库 → 条件原始日志回拉 → workload 收尾钩子
```

失败契约：任何非停机异常 → 先对已登记窗口日志做抢救收集（`map_and_pull`，单条目
失败 WARN 降级、不重试 remove-all，抢救失败不顶替原始异常）→ 进程级幂等
`destroy` 后包装为 `ScenarioFailed`（携带 `name` / `cause` / `stage` /
`log_dir` / `plan`），已跑完窗口的产物随早报表渲染；`stop_exception` 原样穿透
不做抢救。

**三轴 + 8 格**

| 轴 | 实现 | 内容 |
| --- | --- | --- |
| scenario | `execution/scenario.py`：`Basic` / `Pipeline` | 阶段次序、清库时机、预热/测量窗口 |
| engine | `execution/engine.py`：`Python` / `Kvtest` | 物理进程拓扑、节点侧文件、控制协议（HTTP /start /notify /stop） |
| deploy | `execution/deploy.py` + `deployments/`：`SshDeploy` / `K8sDeploy` | 生命周周期、分发/执行/回拉/清理，委托 `Deployment` 端口 |

8 个绑定类（`execution/cells.py`）：`Python|Kvtest × Ssh|K8s × Basic|Pipeline`，每类只
声明三条轴、零逻辑；`runner_for(workload)` 按格取类。轴对象无状态、8 格共享同一批实例。
`moonperf/registry.py` 是 8 格能力唯一注册表（当前 8 格全支持）。

**能力模块**

| 模块 | 职责 |
| --- | --- |
| `execution/deploy.py` | `Deploy` 接口；包装 `deploy_for(name)` 的轴对象；挂 run 级机械动作（`cleanup_on_stop` 等） |
| `deployments/base.py` | `Deployment` 端口：`activate`/`prepare_run`/`teardown`/`create_workers`/`upload_files`/`run_stage`/`http`/`cleanup_on_stop`… 约束：适配器不 import engines/scenarios，端口方法不出现引擎/场景概念 |
| `deployments/ssh/` | ssh 适配器：节点直连、`remote_dir`/`remote_data_dir`/`remote_results_dir` |
| `deployments/k8s/` | k8s 适配器：controller/kubectl、namespace 生命周期、Pod/Deployment 模板渲染、ConfigMap 挂载、hostPath 日志 |
| `deployments/state.py` | `.state` 进程/命名空间台账读写 |
| `deployments/envgen.py` | `env.sh` 生成（按消费者前缀分组） |
| `execution/remove_keys.py` | 清库唯一入口 `_remove_keys_stage` 的 C 侧执行：precheck → `run_stage` → 释放等待 |
| `execution/capacity.py` | store 容量探测与有效容量解析（A=配置, B=master metrics, effective=min） |
| `execution/cleanup.py` / `map.py` | 残留 reap、run 级工作单元删除 / 远端 map/pull 传输（节点内就地生成 stats，编排机只收紧凑产物） |
| `execution/longrun.py` / `rendezvous.py` | 长阻塞命令（进度/心跳/停止/pids 台账；ssh 轮询、kubectl 流）/ etcd 会合屏障（reader 注册、writer 发现、start 触发） |
| `execution/numa.py` / `outcome.py` | 每进程 (NUMA 节点, CPU 列表) 与 `numactl` 前缀 / `RunOutcome`、`ScenarioFailed` 命名契约 |

### 2.4 D 层 · 收集（`moonperf/collection/`）

**职责**：把「已回到本机」的产物规约为报表可用形态。

**约束**（`interface.py` docstring）：全部输入来自参数（不读 env / 时钟 / 模块全局）；
相同参数 → 相同返回；副作用只落在参数指定的路径。远端 map 的传输编排归 C 收尾段，
D 只处理本地已有产物。

**组织**：`interface.py` 的 `Collector`（公共面）委托 `local.py`：
- raw-only 日志补算 stats/trace；
- 两阶段 reduce 的 finalize：`partial.json.gz` → `reduced.json`（合并 digest 回填尾部
  分位值，注入 monitors/sites）。
- 脚本实现（`scripts/logstats.py`、`tracestats.py`、`report.py`）是工具层，从 `scripts/`
  加载，D 不重写它们。

### 2.5 E 层 · 报表（`moonperf/report/`）

**职责**：本地 CSV/HTML 投影与渲染、续建。

**组织**

| 模块 | 职责 |
| --- | --- |
| `interface.py` | 公共面 `Reporter`：`write_workload_report` / `write_run_report` / `rebuild`，委托 `_impl` 纯函数 |
| `_impl.py` | 自 `benchmark.py` 机械下沉的纯函数集合：CSV 投影、HTML/overview 渲染、detail 汇总、中间产物清理、PNG 兼容绘图、effective cfg 归档 |
| `rebuild.py` | `--rebuild-report`：只读本地重建（combined parent 递归；借用 A 的 `_workload._load` 做单配置继承合并） |

**约束**：同 `collection`（纯参数输入、副作用只在输出路径）。依赖方向 E → `scripts/`
（报表模板/直方图/工具）→ D（本地补算）。

**产物契约**（`moonperf/artifacts/`）：`stats` / `csvstats` / `trace` / `partial` /
`reduced` / `meta` / CSV。版本标记：`stats.json` 带 `meta.bucket_unit` 与
`meta.hist_version`（v2=0.001ms 起 ratio 1.2、108 档）；`trace.json` 带
`meta.bins="us-v1"`。`reduced.json` 是 CSV 唯一输入源（与报表同口径）。

**输出指标口径**

| 指标 | 含义 | 单位 |
| --- | --- | --- |
| throughput_mb_s / throughput_gb_s | 吞吐量（1024 进制，1 MB/s = 1024² B/s） | MB/s、GB/s |
| qps | 实测成功 QPS（success/ok / wall_s）；TOTAL 行汇总并发实例成功 QPS | ops/s |
| total | 总操作数；pipeline 场景按 key 数计（writer 写 key 数、reader 读 key 数） | ops |
| success / ok、fail、fail_rate | 成功数 / 失败数 / 失败率（fail / total） | ops、% |
| min/avg/p50/p90/p95/p99/p999/p9999/max_ms | 成功请求时延分布 | ms |
| >2000us … >20000us | 成功请求时延严格超过对应阈值的样本数 | ops |
| queue_wait_avg_ms / queue_wait_max_ms / max_depth | reader 队列积压诊断：notify 到达→出队等待与最大队列深度 | ms、ops |

- 时延基于全部 client 上报的成功操作样本精确统计（失败计 fail/fail_rate，不入时延）；
  `total_bytes` 与吞吐量仅统计**成功操作**的字节。吞吐公式（1024 进制）：basic =
  `成功操作字节数 / 全局墙钟时间`；pipeline 单实例行 = `成功接口调用字节数 / 成功接口调用
  耗时之和`（剔除脉冲定速空闲等待）；pipeline TOTAL 行 = `各实例忙时吞吐之和`。
- 每条 CSV 行同时打印本次配置核心参数（`data_size`/`key_count`/`batch_size`/`put_ratio`/
  `duration` 等）。
- **basic 与 pipeline CSV Schema 不同**：basic 30 列（`node`=client 管理网 IP，含
  `num_clients/key_count/put_ratio/target_qps/duration/warmup_duration/ok` 等）；pipeline
  42 列（`node` 同为管理网 IP），每 writer 与 reader 各一行 + 各聚合（TOTAL）一行；
  `client_count` 为本行角色对应客户端进程总数（写行取 writer 总数、读行取 reader 总数）。
- **pipeline 多行语义**：每 writer 一行（指标取 pipeline_write 时延）、全 writer 聚合一行、
  每 reader 一行（pipeline_read 时延，含 node/instance/topology 区分通信路径）、全 reader
  聚合一行；reader 时延为本地 `store.get` 调用耗时（`perf_counter`，不依赖跨节点时钟；
  exist 预检与数据校验不计入）；writer 时延为每次 `put_batch` 调用耗时，total/success/fail
  按 key 数计（qps = 成功 key 数 / duration）；reader 行附 queue_wait/max_depth。
- **basic mixed**：put 与 get 分别统计、各输出一行（operation 取 `put`/`get`）；**detail
  csv**：pipeline 仅保留 writer/reader TOTAL 行，`config_name` 列组首填充。
- **旧 PNG 图**（显式 `--png` 且与 `--pull-raw-logs` 同开）：`scripts/plot_latency.py` 按
  RESULT 绘制点线图（横轴时间/request#，仅 OK 样本进主序列）；分布虚线受样本量门控
  （p99/p999/p9999 分别需 ≥100/1000/10000 样本）；离群值（缺省 p99×10 取整）红 x 标注并
  另出 `.trimmed.png`；pipeline reader 自动加绘 `queuewait.png`。

### 2.6 F 层 · WebUI（`webui/backend/` + `webui/web/`）

**职责**：本地网页控制台 + HTTP API——「选配置 → 建实例 → 运行 → 看日志/结果 →
改配置 → 管计划」；同时也是多用户工作区的视图入口。

**组织**

- `backend/main.py`：纯标准库 HTTP 服务与路由装配；`routers/` 按域拆分：
  `configs`（配置树/编辑/校验/继承链预览）、`instances`（实例 CRUD 与运行）、
  `runs`（运行历史、日志分页、停止）、`outputs`（结果文件浏览）、
  `schedule`（计划与 scheduler）、`nodes`（节点/用户上下文候选）、
  `workspace`（`/api/workspace/status|init|sync|push`）、`system`（系统信息/help）。
- `backend/runmgr.py`：run 生命周期（`start_benchmark` / `stop_run` / `stop_orphan` /
  `_stop_watch` / 重启接管），并发槽位与共享资源守卫、stop 文件写入、优雅停止+宽限强杀、
  子进程环境（`PYTHONUTF8=1` 等）。
- `backend/instances.py` + `inst_snapshot.py`：实例定义持久化与**实例快照**（创建瞬间冻结
  部署三件套、场景配置、用户链 `_configs.json`、`extends` 基线与 k8s 模板；运行只读快照）。
- `backend/conflicts.py`：共享资源冲突判定（namespace / ssh 节点 IP 集合 / etcd 端点 /
  master & metrics 同 store）与身份互斥。
- `backend/discard.py`：删除结果（Windows 进回收站、WSL/Linux 永久删）。
- `web/`：vendored Vue3 + Element Plus，**无构建步骤**（直接静态服务，`/static/` 前缀），
  侧边栏导航 + 亮暗双主题；视图在 `web/js/views/`（config/instance/perf/nodes/report…）。
- `data/`：运行时状态（`runs/`、`instances/`，gitignored）。

**公共契约**：HTTP API 详见 `webui/API.md`；错误状态枚举与 400/403/404/409 语义由
`webui/tests/layers/f_webui/test_api_surface.py` 的表驱动测试锁定。

**实现要点**

- **写权限与视图解耦**：视图由 `?user=` 决定（`local` 或各工号），写权限从路径推导
  （`users/<别人>/` → 403）。
- **停止语义**：`stop_run` 写 stop 文件 + 子进程发 Ctrl+C/CtrlBreak 等价信号（信号投递
  失败静默忽略，由 stop 文件兜底）；`_stop_watch` 等 `STOP_GRACE`（`MCWEB_STOP_GRACE`
  默认 60s）后强杀；`stop_orphan` 仅写 stop 文件让遗留进程自行收敛；run 状态先 `stopping`
  再 `stopped`，页面可续接日志。
- **重启接管**：历史 running 记录在 webui 重启后重新挂入 `active`，按 pid/stop 文件继续
  `_stop_watch` 收敛。
- **并发规则**：多实例可并行，共享资源命中即 409；同一实例不可并发；scheduler 执行中
  拒绝新 run。

### 2.7 共享基座

- `utils.py`：传输/日志/停止原语（停止单一来源 `_STOP_EVENT` 或 stop 文件 `_STOP_FILE`；
  `log`/`log_phase`/`log_detail`）。
- `scripts/`：工具层（client/runner、`logstats.py`/`tracestats.py`/`report.py`、`plot_latency.py`、
  `kvtest_partial_reduce.py`、`bench_notify_gil.py`、`test_scope.py`、`run_rank_recall.py`）。
- `configs/`（配置树与模板，详见 `configs/README.md`）与 `mc-config`/`moonperf/workspace.py`。

---

## 3. 横切机制

### 3.1 部署端口与双通道

- **端口约束**（`deployments/base.py`）：调用方只经 `Deployment` 端口执行部署/分发/
  执行/回拉/清理/监控/诊断；端口方法只接受通用对象（cluster dict、目标名列表、载荷
  文件），不出现引擎/场景概念；适配器不 import engines/scenarios。
- **ssh 通道**：`cluster.json` 列举节点与 SSH 参数；脚本/配置经 scp 上传，远程 `bash`
  执行；`remote_dir`/`remote_data_dir`/`remote_results_dir` 由 global.json 指定。
- **k8s 通道**：`cluster.json` 只描述 controller（`ip=127.0.0.1` 本地直跑 kubectl，否则
  SSH 到 controller）与 `k8s` 块（`namespace`/`kubecontext`/`image`/模板/两个 workspace）。
  - `namespace` 必须启动前不存在，由编排器创建；结束/异常/`--clean-up` 删除；中断遗留
    写入 `.state`，下次启动先回收。仅删除 `managed-by=mcbench` 标签的 namespace。
  - pod 模板占位符硬约束：`{{MC_POD_NAME}}`/`{{MC_IMAGE}}`/`{{MC_NAMESPACE}}`/
    `{{MC_RUN_LABEL}}`/`{{MC_ROLE_LABEL}}`/`{{MC_CONFIGMAP_NAME}}`/`{{MC_SCRIPTS_MOUNT}}`/
    `{{MC_WORKDIR_MOUNT}}`；渲染残留 `{{MC_` 直接报错。模板要求容器常驻
    （`sleep infinity`）、downward API `POD_IP`、scripts ConfigMap 卷 + workdir emptyDir 卷、
    labels（`app/run/role`）、默认不设 `nodeSelector`。
  - basic：每配置一个 pod（名 `mc-<ts>-<cfg>`）；pipeline：每角色一个 Deployment
    （`benchmark-deployment.yaml.tpl`，pod=进程、`replicas=count_per_node×N`、
    `topologySpreadConstraints` maxSkew=1 软均匀、Recreate 不自动补副本）；pod 内仍经
    `kubectl exec` 启动。
  - 宿主机日志持久化：pod logs 挂 hostPath，落 `<k8s.host_log_root>/<run_id>/<pod>/`
    （默认 `/var/lib/mooncake-bench`）；namespace 删除后日志仍在节点盘上，CLEAN-UP 不自动删。
  - store 容量探测（`execution/capacity.py` + `remove_keys` 指标原语）：k8s 经 controller
    把 svc DNS 翻 ClusterIP 直连，失败用 `kubectl get endpoints` 定位后端 pod 后
    `kubectl exec` 内网 curl；ssh 编排机直连、失败回退首节点 curl。label 多序列按 SUM 聚合；
    指标解析统一走 `_store_metric_usage()`（按 `master_memory_tier_in_use` 选择
    legacy / vsegment 指标族；vsegment 用 `mooncake_vsegment_total_capacity_bytes` +
    `allocated_bytes`，缺失 allocated 视为未知、绝不读作干净）。
  - 失败处理：容器没起来（镜像/调度）打印一行 `[FAIL] scenario … failed at stage 'deploy …'`
    + pod 列表 + 可复制命令，跳过 fail-cleanup；执行阶段失败打印阶段与每 pod 原始日志目录。
    任何失败保留 pod/Deployment/namespace 并进入 hold，等 STOP / `--clean-up` 收场。
- **env.sh 生成**（`deployments/envgen.py`）：按三件套 + 场景配置生成，按**消费者**分五组
  前缀（Mooncake C++ 进程只读 `MC_`）：

  | 前缀 | 读者 | 说明 |
  | --- | --- | --- |
  | `MC_` | C++ SDK `getenv` | 仅 `MC_TCP_BIND_ADDRESS`、`MC_YLT_LOG_PATH`（runner 逐 client inline 注入） |
  | `MOONCAKE_` | C++ SDK `getenv` | `MOONCAKE_LOCAL_HOSTNAME`：TENT 的 `rpc_server_hostname`（钉死通告地址） |
  | `SETUP_` | client 读取后显式传给 `store.setup()` | `SETUP_PROTOCOL/MASTER_TYPE/MASTER_ADDR/METADATA_SERVER/ETCD_ENDPOINTS/FABRIC_IP/UB_DEVICE/LOCAL_BUFFER_SIZE/TENANT_ID/RANDOM_SEED` |
  | `BENCH_` | 仅本仓库基准逻辑 | 场景参数与 pipeline 族（`BENCH_NOTIFY_*`、`BENCH_GIL_SWITCH_INTERVAL` 等） |
  | `ORCH_` | runner 脚本 | `ORCH_VENV`（解释器）、`ORCH_CPU_SHARD`（绑核分片） |

  `env.mooncake.sh` 面板全部 `MC_` 前缀；`LD_LIBRARY_PATH` 不再生成（需注入写面板）。
  k8s 差异：env.sh 共享一份（ConfigMap 挂载）；`SETUP_FABRIC_IP`/`MC_TCP_BIND_ADDRESS`/
  `MOONCAKE_LOCAL_HOSTNAME` 写 `$POD_IP`（downward API 晚绑定）；`SETUP_UB_DEVICE` 由容器
  内 `urma_admin show` 自动探测（仅 ub）；绑核变量不注入。

### 3.2 配置继承与快照冻结

- **框架根**：仓库 `configs/`（或快照内 `MC_CONFIGS_INHERIT_ROOT` 副本）；**用户根**：
  `workspace/hub/users/<工号>/`（或 `MC_CONFIGS_USERS_ROOT` 副本）。
- 用户配置放在 `users/<工号>/<engine>/<scenario>/`：只叠用户同层链，再 `extends`，
  最后文件自身（详见 2.1），不读取仓库 `configs/`。引擎身份由路径两段钉死。
- `extends` 有两种引用：相对路径与 `@工号/<路径>`（`expand_user_ref`；工号仅文件名安全
  校验；用户链被快照禁用时 `@` 引用直接报错）。
- **实例快照**（`webui/backend/inst_snapshot.py`）：创建实例时冻结部署三件套、场景配置、
  用户链 `_configs.json`、`extends` 基线与 k8s 模板到 `webui/data/instances/<iid>/files/`
  （不冻结、不读取仓库 `configs/` 框架链）；运行只读快照
  （`MC_CONFIGS_INHERIT_ROOT` + `MC_CONFIGS_USERS_ROOT` 指向快照内副本）。
  `env.mooncake.sh` 例外：运行时实时读取，不进快照，改完对下一次 run 生效。
- **继承链预览**：WebUI 用 `/api/config/chain` 展示与 A 一致的继承层级。

### 3.3 停止生命周期

- **单一来源**：`utils.stop_requested()` = 进程内 `_STOP_EVENT`（信号 / WebUI STOP 触发
  的 `request_stop`）或 stop 文件存在（`BENCH_STOP_FILE` / `--stop-file`）；cleanup 模式下
  恒 False。
- 信号处理器（`lifecycle.register_signal_handlers` / legacy `_install_stop_handlers`）：
  第一次信号打 `[STOP] signal N: entering cleanup` 并 `request_stop()`；第二次强制
  `os._exit(130)`。
- 检查点：`lifecycle.check_stop` / `ctx["check_stop"]` 在阶段边界与等待循环内轮询，抛
  `StopRequested`（`BaseException`，不被 `except Exception` 吞掉，也不伪装成失败）。
- 停止路径：任何 `check_stop` 触发 → C 内穿透 → B 的 `_settle_on_stop`（「停止收尾」
  分隔线 / requested / 汇合后台 / `cleanup_on_stop` / done / unregister）→ `main.py`
  顶层 `except StopRequested: sys.exit(130)`。停止也出报表：清理前用 `_STOP_CTX` 回拉
  原始日志并本地重算，产出带 `early_stop` 标注的报表（`MC_STOP_REPORT=0` 关闭）。
- 清理范围：k8s 删 namespace 并 `reap_state_entries`；ssh 按 `.state` 杀台账进程（reader
  先 HTTP `/shutdown`，pid 校验 marker，树杀）。普通停止保留远端日志/数据与 controller
  workspace，只有 `--clean-up` 全删。

### 3.4 日志契约

- **双层**：控制台（`log`/`log_phase`，带 `[HH:MM:SS]` 前缀）与 `benchmark.log`（`log_detail`
  追加细节）；`verbose`（`--verbose`/`MC_BENCH_VERBOSE=1`/WebUI 勾选）控制详细度。
- **阶段分隔线**：`──── 阶段 ────` / `  ── 子阶段 ──`，无时间戳、前置空行；清单：`run 参数
  与环境 / run 初始化 / 场景 engine×scenario / 资源创建 / 清库 remove-keys / 启动实例 /
  测量 / 收集 / 清理收尾 / 运行收尾 / 停止收尾 / 异常处理`。
- **语言约定**：中文只保留在分割行、`store mem` 容量行、`[探测]/[配置]`、心跳、kvtest
  退出进度与 `/stop` 通知；其余一律英文（`Results`/`benchmark log`、`params:`、`key pool`/
  `key space`、动作词、`health gate`/`rendezvous`、`NUMA/bind` 等）。
- **verbose 默认打印**：参数与环境摘要、容量结论、workspace/pre-run/namespace、upload
  scripts/configmap、pod ready、每 stage `running.../done rc=…`、health gate/rendezvous、
  测量心跳、日志拉取汇总；细节只进 `benchmark.log`。
- **测量心跳**：`heartbeat_interval_s`（默认 60，0 关闭）对全部 2×2 引擎×场景生效，格式
  `[<tag>] 测试已进行 hh:mm:ss，剩余 hh:mm:ss，预计结束于 hh:mm:ss`；kvtest 退出等待每 10s
  一行 `[kvtest] 实例正在退出: x/n (xs)`。
- **client 启动环境快照**：每个 client 首行 `[client-env] pid=... argv=...` 打印 `POD_IP /
  NODE_NAME / LD_LIBRARY_PATH / SETUP_FABRIC_IP / MC_FABRIC_IP / MC_TCP_BIND_ADDRESS /
  MOONCAKE_LOCAL_HOSTNAME / SETUP_UB_DEVICE / MC_URMA_TRANS_MODE / SETUP_PROTOCOL`。
- **客户端三流日志分离**：Python（`log()`/`emit()`/RESULT）→ `MC_WRITER_LOG`（stdout 重绑；
  未设回退 stdout）；C++ SDK glog → `<GLOG_FILE>`（fd1+fd2，含 Python fatal traceback；
  未经 `InitGoogleLogging`，`GLOG_v` 不生效；他库初始化过则改写 `/tmp/python3.<host>.<user>.log.*`）；
  C++ ylt easylog → `<LOG_FILE>.ylt.log`（绝对路径，multi-client 带分节头）。
- **节点身份口径**：报表「节点」= 节点 IP（k8s 取 `pod.status.hostIP`，ssh 取管理 IP；同宿主
  多 client 合并，pod 名保留在 `meta.pod`；取不到或重复 IP 回退节点名）。
- **日志编码**：run 日志统一 UTF-8；runmgr 注入 `PYTHONUTF8=1`/`PYTHONIOENCODING=utf-8`；
  非 tty 入口 `reconfigure`。
- **ylt easylog 已知行为**：async 写且无 flush，info 日志常不足以落盘（空 `.ylt.log`）；
  诊断时临时 `MC_YLT_LOG_LEVEL=debug`。`MC_LOG` 异步 1s 刷盘，排查挂死先 `kill -TERM` 或等
  ≥1s；编排器 FAIL 清理按 `kill → sleep 1 → kill -9`。

### 3.5 清理体系与 `.state` 台账

- **`.state` 台账**（`deployments/state.py`，仓库根或 run 独立路径）：所有远端 client
  进程启动即记录 `ip/节点/端口/pid/marker`；正常/失败退出清对应行。reap 前校验远端
  `/proc/<pid>/cmdline` 含 marker（防 pid 复用误杀），有端口的 reader 先 `/shutdown`，再
  树杀（`pgrep -P` 连子进程 TERM → KILL）。WebUI 管理的 run 使用独立
  `webui/data/runs/<id>.state`（Rank+Recall 子任务 `.state.rank|recall`）避免并发互扰。
  k8s 模式进程行由 namespace 删除覆盖，只保留 namespace 行等下次回收。
- **remove-keys 统一入口**（`execution/remove_keys.py`）：所有站点
  （basic/pipeline/kvtest/sweep/fail-cleanup）都经 `_remove_keys_stage()`：
  precheck → `run_stage` → 释放等待。
  - 闸门（`global.json` → `pipeline` 块）：`remove_skip_when_clean`（默认 true：探测
    master 指标，已分配空间 ≤1% 容差即判定已空、跳过；探测不可用照常执行）；
    `remove_release_timeout_s`（默认 120s，0 关闭：remove-all 异步回放，每 2s 轮询直到
    allocated ≤1% 或到时；仅 `--scope full` 等待）。`require_clean_store` 决定到时后
    WARN/FAIL。
  - `--scope full` 用 `remove_all()` 循环至 `cleared==0`（单次只入队 oplog 放行窗口内
    对象，`--oplog_batch_max_entries` 默认 1024；默认最多 32 轮、轮间 1s，超限 exit 1）；
    `--scope key-prefix` 用 `batch_is_exist` + `batch_remove` 分类统计（仅预检）。
  - k8s remove 服务（`k8s.remove_service`，默认开）：kvtest 测量窗口开始后台创建极小 remove
    Deployment（requests 10m/32Mi，limits 200m/256Mi，挂 run ConfigMap），进程内初始化一次
    store 客户端（`remove_service.py`，纯客户端不挂 segment，local_buffer 16MB），监听
    loopback `:9401` 的 `/health` 与 `/remove`；各 remove 阶段热调用，失败 WARN 并自动回退
    逐阶段 legacy。
  - 触发时机表（层级约定：场景 = 一次 `benchmark.py` 调用；配置 = 单配置文件运行）：

    basic：

    | 时机 | 动作 | 日志 |
    | --- | --- | --- |
    | 场景启动 | 无 | — |
    | 配置启动 | remove-all（full）+ 预检/释放等待 | `<配置名>.remove-keys.log` |
    | put/put_batch/mixed 每 combo 前 | remove-all（full，写入隔离）+ 预检/释放等待 | `<配置名>.remove-keys.log`（覆盖） |
    | 配置结束 | 仅删本配置写入 key（key-prefix，仅预检） | `<配置名>.remove-keys-end.log` |
    | 场景结束 | remove-all（full，兜底） | `final.remove-keys.log` |

    pipeline / kvtest：

    | 时机 | 动作 | 日志 |
    | --- | --- | --- |
    | 场景启动 | 无 | — |
    | 配置启动 | remove-all（full）+ 预检/释放等待 | `<配置名>.remove-keys.log` |
    | 配置结束 | remove-all（full；key-prefix 不可用）+ 预检/释放等待 | `<配置名>.remove-keys-end.log` |
    | 场景结束 | remove-all（full，兜底） | `final.remove-keys.log` |

    场景结束的 remove-all 在最后一个成功配置的主节点上执行；该步骤失败仅 `[WARN]`，
    不影响结果汇总。
- **失败清理**：k8s 失败 hold 等 STOP；ssh 失败 `reap_leftovers`；`finalize` 依次：
  汇合后台 → run 报表 → sweep-end → 拆除 → 中间产物清理 → `--clean-up` 整集群清理。

### 3.6 多用户配置中心

### 3.6 多用户配置中心

- **三层职责**：框架层（`configs/`、模板、校验、local 兼容与示例）｜用户层
  （`workspace/hub/users/<工号>/`：三件套、`_k8s/templates/`、`env.mooncake.sh`、
  `<engine>/<scenario>/*.json`、`_configs.json` 链）｜实例快照
  （`webui/data/instances/<iid>/files/`）。
- **workspace 隔离**：workspace 模式运行期只读用户家目录（场景链、三件套、k8s 模板、
  报表重建回退根、WebUI 配置发现/继承预览/快照），不读取仓库 `configs/`；`mc-config init`
  把 `_configs.json` 链与 k8s 模板从 `configs/` 拷成用户副本（示例来源）。
- **状态机**：`workspace/.user` 不存在且未设 `MC_USER` → 旧布局（三件套取
  `configs/{cluster,global,profile}.json` / `configs/_ssh` / `configs/_k8s`）；存在 →
  workspace 严格模式（三件套只取用户目录 `<channel>/`，缺失硬报错，不回落旧布局）；工号
  含空白/路径分隔符/`.` 开头显式报错。
- **`mc-config`**：`init --user <工号> [--remote <URL>]` / `sync` / `push` / `whoami`；
  实现在 `moonperf/workspace.py`，Windows 用 `python mc-config`。`sync` 为结构化同步：
  别人目录取远端版本（本地改动直接覆盖），自己目录保留本地状态；远端与本地双向改动
  自己目录时显式拦截。`push` 只提交 `users/<我的工号>/`，落后或待推送历史越界（手动
  merge 等）先自动瘦身为「远端 + 仅自己目录净改动」单提交；工作区干净但 ahead>0 仍
  正常推送。服务端 `hub-template/hooks/pre-receive` 只做结构兜底（`users/<单段工号>/`、
  JSON 可解析、禁符号链接/超大文件），「只写自己」由 `mc-config push` 保证。
- **WebUI 协同**：侧边栏「配置用户」切换 `local` 与各工号；用户管理对话框支持网页内
  初始化与同步/推送；选他人时只读（`users/<别人>/` 返回 403）。详见
  `docs/multi-user-config.md`。

### 3.7 数据模型与负载语义

- **数据集**：`remote_data_dir/<scenario>/` 下 `value.bin`（`data_size` 字节、固定种子
  `data_seed=42`）与 `keys.txt`；全部 key 共享同一 value，get 校验前 64 字节；`generate-data`
  前检查 `value.bin` 大小匹配当前 `data_size` 则跳过。正式 key `mc_bench*{scenario}*{index:08d}`
  （basic 各场景共享同一 key 空间，靠 remove-keys 串行隔离）；预热 key
  `mc_warmup*{scenario}*{pid}*{index:08d}`，结束即删。
- **basic 维度**：`params` 为 `{num_clients, num_threads}` 组合逐组顺序执行；运行矩阵 =
  `params × data_size` 笛卡尔积（外层 data_size、内层 params，CSV 行序=执行顺序）。默认
  扫描 22 组组合（`1×1 … 16×8`），demo 冒烟仅 `1×1`。
  - `duration` 模式：全部 basic 操作支持；get 家族循环读预填数据至到时；put 家族与 mixed
    以「完整遍历自己的 key 分片」为一轮，put 侧满一轮后客户端 `batch_remove` 清自己的 key
    （维护动作不计时、不产生 RESULT）再下一轮；mixed 按 put/get 交替（put 先，`put k0,
    get k0, …`；每个 get 读刚写入的 key；配额 = `put_ratio × key_count`）。
  - `target_qps`：整个场景总 QPS，按组合拆给 client 进程、再按线程均分，绝对时间表自纠偏。
  - `numa_bind` / `cpu_shard` / `numa_membind`：解析优先级=用例/层级显式值 > global.json >
    代码缺省（`numa_bind` 默认 true）；编排器统一算 (NUMA 节点, CPU 列表) 并以
    `numactl --physcpubind=<list> --membind=<node>` 包装；basic 多 client 按 `node (i-1)%K`
    轮询、pipeline 该节点 reader 先 writer 后 round-robin，经 `--client-binds` 下发；
    `cpu_shard: N` 每 client 绑互不重叠的 N 连续核（池不足回绕）；缺 numactl 时
    `numa_strict=false` 降级仅 CPU 绑定并 WARN，true 硬失败。
  - 零拷贝接口（put_from/upsert_from/get_into/get_buffer）进程内自动 `register_buffer` 并
    注销；`upsert_from` 为插入或覆盖写，duration 后续轮次循环覆盖同一批 key 不删。
- **pipeline（精排/召排）语义**：
  - 配置组织：`configs/{python,kvtest}/pipeline/` 下 `_configs.json` + `rank|recall|smoke|demo/`，
    每层 `_configs.json` 逐层继承；命名 `{work_mode}_{traffic_mode}_{w}w{notify}r_{倍数}x.json`。
  - 字段：`work_mode` rank/recall；`traffic_mode` balanced/pulse；`base_qps` 单节点基准写入
    QPS（rank 105 / recall 35）；`qps_multiple` 1/2/3；`notify_count` 每 writer 每批随机选
    reader 数（须 ≤ reader 池 cpn×N）；`writer`/`reader` 的 `count_per_node`/`operation`/
    `port_base`/`notify_threads`/`num_threads`；`store_count_per_node` 仅进 CSV `store_count`；
    `warmup.duration`、`duration`、`batch_size`；`key_count` 已移除（WARN 忽略）。
  - 时长字段（`duration` / `warmup.duration`）接受秒数或时长字符串
    `30s`/`30sec`/`10m`/`10min`/`1.5h`（s/sec、m/min、h；无单位数字=秒；不支持
    `ms` 与复合写法，非法值 `ConfigError`）。归一化在 A 层配置加载唯一入口
    （继承合并之后）完成，下游消费点只读秒数。
  - 档位矩阵（rank）：`1w1r/1w2r`（notify 1/2，cpn 1/1）、`1w4r/1w8r`（4/8，reader cpn
    2/4）、`1w10r/1w16r`（10/16，5/4）、`2w10r` 真双写（notify 10、writer cpn 2、reader
    cpn 5）；recall 恒 `1w1r` cpn=1。smoke：`rank_smoke`（base 105、notify 10、N≥6、cpn=2、
    端口 9301/9302、8MB）、`recall_smoke`（base 35、notify 1、cpn=6、端口 9301..9306、3.5MB）。
  - N 语义：N = ssh cluster 全部 nodes / k8s 全部 Ready 节点（master 也计入）；
    writer 总数 = cpn×N，reader 池 = cpn×N；端口按节点内编号（`port_base+i`；k8s 每 pod
    独立网络命名空间全部同端口）。split 为唯一拓扑（dual 已移除），`notify_count ≤ reader
    进程数` 校验；CSV 按 `*.writer_<node>_w<gid>.log` / `*.reader_<node>_r<idx>_p<port>.log`
    后缀归组。
  - etcd rendezvous：reader 绑 HTTP `/notify` 并自注册 `mcbench/<run_id>/readers/<index>`；
    编排器等全部 reader 就绪（`rendezvous_timeout_s` 默认 120s）；writer 拉取全量 reader 后注册
    `writers/<gid>`；编排器逐个 POST `/start`，writer 统一起跑（先 warmup 后测量）。键无
    TTL，靠启动清 `mcbench/`、每 size/场景结束/失败/STOP 清 `run_id` 前缀。
  - store 空间约束：per-writer 上限 = `floor(effective × 0.9 / data_size / writers)`（每 size
    重算）经 `--key-count` 恒注入；effective = min(`store_total_size`, master metrics 探测
    `segment_total_capacity_bytes`)；单源直用、双缺场景创建资源前秒级 FAIL（启动摘要打印
    `store capacity: configured=…, probed=…, effective=… (source)`）。writer 写满后回绕（put
    家族先未计时 `batch_remove` 旧 key 再写；`upsert_from` 直接覆盖）；CSV `key_count` 记生效
    的 per-writer 上限；basic 的 `key_count × data_size` 校验同样用 effective。
  - 负载与扇出：base_qps × qps_multiple = 单节点写入 QPS（该节点全部 writer 均分）；集群总
    写入 = 节点速率 × N（小数速率由窗口预算累积保长期精确）；每批后随机选 notify_count 个
    reader，单次 HTTP 携带整批 key；reader 按 notify 批入队（queue 深度单位=待处理批数）；
    warmup 带 `warmup=1` 标记不计指标（SUMMARY 计入 `warmup_total`）。
  - 异步通知：`writer.notify_async=true` 提交 HTTP notify 即继续写；`notify_queue_size` 控
    容量（旧字段 `notify_max_inflight` 默认 256），`notify_threads` 固定线程数；队列满背压、
    不丢通知；长连接池按目标分组（每目标最多 2 空闲连接），异常丢弃不重试；warmup 通知测量
    前排空、正式通知测量后排空（不计入测量时长）；SUMMARY/CSV 记录提交/成功/失败、在途峰值、
    背压、排空耗时、HTTP 时延、queue peak/wait、连接创建/复用。默认热路径为裸 socket 长连接
    + 自实现 HTTP/1.1 keep-alive，`MC_NOTIFY_HTTP=legacy` 可回退；`BENCH_GIL_SWITCH_INTERVAL`
    可调 GIL 切换间隔（写入 `gil_switch_interval`），微基准
    `python3 scripts/bench_notify_gil.py --server fast --threads 8`。
  - operation 角色化：`writer.operation`（put_batch/put/put_from/upsert_from）与
    `reader.operation`（get/get_batch/get_into/get_buffer）真实驱动调用；时延样本=单次接口
    调用，RESULT 携带 key_count，total/qps 按 key 计；RESULT 行首本地墙钟时间戳
    （`HH:MM:SS.micro`，不参与聚合，兼容旧格式）；`notify_pipeline` 收敛为预检 `exist`。
  - 规模行为：/start、/shutdown、日志拉取有界并行（并发 8，失败重连一次）；`/shutdown` 先
    查 pid（marker 校验）；store 预算缺失与无界 key 空间显式 WARN。
- **kvtest 引擎专项**（`execution/engine.py` `Kvtest`）：C++ `mooncake_kvtest` 二进制由
  `kvtest.binary` 提供；client Pod 块 `{count_per_node, port_base}`（每 Pod 内一 writer +
  一 reader 进程）；`writer_and_reader_in_one_pod` 控同 Pod 双进程；`key_pool_size`/
  `notify_queue_max`/`verify_level` 为专属键。两阶段数据面：pod 内单遍 map
  （`logstats.py --kvtest-map-instance`，写 `stats.json` + `csvstats.json`）→ controller
  partial reduce（`kvtest_partial_reduce.py`，仅 stdlib，合并除 digest 外聚合，尾部
  p99/p999/p9999 置 null + `_digest_pending`，输出 `partial.json.gz`）→ 编排机 finalize
  （回填 9 个尾部值、注入 monitors、写 `reduced.json`、渲染报表与 overview）。CSV 只读
  `reduced.json`；pod 与编排机需 datasketches，controller 零第三方库；无回退（产物/digest
  缺失直接报错）。

### 3.8 性能诊断（`profiling/`）

- 运行期自动激活诊断工具（spdiag / perf / bpftrace 调度与 off-CPU），结束后收集采样并生成
  异常值追踪；`configs/_{ssh,k8s}/profile.json` 控开关，`--profile` 显式指定，三件套缺一
  报错；诊断故障仅 `[WARN]`；诊断进程纳入 `.state` 台账。产出位于
  `outputs/<ts>/logs/<配置名>/profiling/<节点 IP>/` 与 run 级 `profiling/outliers.json`；
  手动追踪 `python profiling/profiling.py --trace outputs/<ts> --at HH:MM:SS.micro`。
- **spdiag 打点树**（`profiling/spdiag_tree.py` + `configs/_spdiag_trees/*.json`）：树定义
  `root{point, module, kind(root|phase|nested|leaf), order, children, glue_note}`，按
  `(point, module)` 精确匹配生成 `spdiag_tree.<接口>.txt`；`residual = parent.avg −
  Σ(子节点 avg)`，`|r| > 1µs` 且 > 2%·parent.avg → ALERT；手动重生成
  `python profiling/spdiag_tree.py --spdiag … --tree … [-o out.txt]`。详见 `profiling/README.md`。

---

## 4. 测试与验证体系

目标：**每条规则可追溯到测试、每个测试归属某条规则**；架构约束用可执行测试固化；
改动可精确选择相关测试。

### 4.1 registry 规则驱动

- 规则登记于 `webui/tests/registry.json`：每条 `{id, module, desc, req, unit[], e2e[]}`。
- `test_registry.py` 双向强制：规则引用的每个 unit 测试必须存在；**每个测试必须归属至少
  一条规则**（孤儿测试红灯：登记或删除）。
- `webui/tests/conftest.py` 按 registry 给测试打模块 marker（report / benchmark / kvtest /
  webui / profiling / utils），`pytest -m <模块>` 只跑子集。
- 改动定位：`python3 scripts/test_scope.py --since <ref>` 输出「改动文件 → 模块 → 测试
  清单」（也可 `--module` / `--all` / `--expr`）。
- 触发策略：单元层默认跑模块相关子集；E2E（重资源）默认不跑，批次触及 E2E 登记行为时
  先询问；全量单测仅用户主动要求排查时执行。事故修复后回写一条规则（必要时附 E2E）。
- E2E 位于 `webui/tests/e2e/`（`checks.py`、`matrix.json`、`baselines/`、
  `test_e2e_cells.py`）；`registry` 的 `e2e` 字段登记检查 id，`test_registry.py` 校验存在。

### 4.2 分层测试与 surface 映射锁定

```
webui/tests/
  registry.json / conftest.py       规则源与模块 marker
  test_*.py                         单元/回归（按模块分文件）
  layers/{a_config,b_orchestration,c_run,d_collect,e_report,f_webui}/
    surface.py（唯一触达生产代码的接口适配）· fixtures.py（假实现）· test_*.py
  layers/test_surface_map.py        层接口物理位置锁定（迁移清单）
  layers/test_layer_isolation.py    层间隔离断言
  cells/（8 格契约）· e2e/（重资源端到端）
```

- **`surface.py` 约束**：测试只经 surface 与 fixtures 触达生产代码，测试文件不写物理
  路径；猴补目标以模块句柄提供（如 `fixtures.mainloop`、`fixtures.lifecycle`）。
- **`test_surface_map.py`**：逐条断言接口对象的 `__file__`（如 `load_run_specs →
  moonperf/config/_spec.py`、`run → moonperf/orchestration/mainloop.py`）。物理重构时只改
  该文件的期望路径，其余层测试断言不动。
- **假实现注入**：`FakeRunner`（返回 outcome 或抛异常，记录 `destroy` 次数）、
  `RecordingCollector` / `RecordingReporter`（记录调用顺序与快照）、`RecordingCDeploy`、
  `FakeSketch`（datasketches 替身，精确 nearest-rank 分位，使 map→partial 无 wheel 可测）；
  `env` fixture 提供最小可运行 `ctx`。
- **层隔离**（`test_layer_isolation.py`）：断言层间仅经公共契约互相触达，防止跨层直接
  import 实现模块。

### 4.3 架构适应度测试

- **变体名普查棘轮**（`test_architecture.py::test_architecture_census_ratchet`）：对
  `benchmark.py` / `utils.py` / `scripts/report.py` / `scripts/logstats.py` /
  `webui/backend/runmgr.py` / `scripts/mooncake_benchmark_client.py` 统计变体名
  （engine/scenario/deploy 及 `pod`/`ssh`/`dual` 等）行数，基线在
  `architecture_baseline.json`，**只许降不许升**——向 legacy 文件新增日志/分支时若引入
  变体名直接红灯，强制把新逻辑放进 `moonperf/` 或避免增加耦合。
- **包布局与注册表断言**：`moonperf/` 子包必须存在（`core`/`artifacts`/`engines/python`/
  `engines/kvtest`/`scenarios/basic`/`scenarios/pipeline`/…）；`registry.py` 8 格声明
  `supported` 与 `reason` 显式。
- 其它门禁：`test_style.py`（前端设计规范 lint）、`test_frontend.py`、`test_registry.py`。

### 4.4 正确性关键契约（测试断言的行为清单）

- **停止不被吞**：`StopRequested` 是 `BaseException`，`except Exception` 不得拦截；
  `cleanup` 模式下 `stop_requested()` 为 False；`cleanup_on_stop` 后门控恢复。
- **四路径固定**：成功/失败/停止/bug 各自的 destroy、后台提交、记账、收尾序列由
  `layers/b_orchestration/test_flow.py` 断言；停止落点（含 finalize 窗口）日志尾巴为
  「停止收尾」+ `[STOP] cleanup done` 终局行。
- **失败契约**：`ScenarioFailed` 携带 `name/cause/stage/log_dir/plan`；失败路径在
  `cleanup_workers` 前抢救已登记窗口日志（`map_and_pull` → 本地产物 → 早报表），
  停机路径不抢救，抢救/诊断 `[WARN]` 不顶替原始异常；编程 bug 穿透不吞。
- **停止日志**：k8s namespace 不存在也有一行说明；`cleanup_k8s_namespace` 只删
  `managed-by=mcbench` 的 namespace。
- **配置身份**：引擎/场景身份由路径与显式键双向校验；继承链顺序（local：框架链；
  workspace：仅用户链 → extends → 文件自身，禁止引用 `configs/`）；`@工号` 越界/禁用报错；
  `_configs.json` 不可运行。
- **产物契约**：`stats.json` 版本标记（`hist_version`/`bucket_unit`）、`trace.json`
  `bins="us-v1"`；CSV 只读 `reduced.json`；两阶段 digest 回填 9 个尾部值；
  `--rebuild-report` 重算 CSV 失败 WARN+rc=1 仍重建报表。
- **接口面 / 安全 / 确定性**：WebUI 错误状态表（400/403/404/409）表驱动断言、`users/<别人>/`
  写 403；reap 前校验 `/proc/<pid>/cmdline` marker，`--clean-up` 删三件套前先 reap，运行中
  删除实例拒绝；数据固定种子、配置冻结为 `RunSpec`/读实例快照、`meta`/`effective cfg`
  随产物归档、报表以成功样本精确计数 + 直方图合并还原分位（D 层纯函数、无时钟依赖）。

### 4.5 E2E 与镜像策略

- **镜像唯一来源**：lab 沙箱 `configs/_k8s/cluster.json` 的 `k8s.image`，且必须是
  `<name>:latest`（日期 tag/stub 直接硬失败）；集群重启与 bench client 消费同一值；
  `check_image_consistency` 断言 bench 日志镜像 = rank pods 镜像 = `:latest`。构建流水线
  只保证 `latest` 指向最新。
- 端到端链路：本机 `~/Mooncake-Sandbox` 工作流驱动 k3s 集群的 compile→image→deploy→
  benchmark；E2E 失败诊断与基准对比基线落 `baselines/`。

---

## 5. 附录

### 5.1 目录结构总览

```
.
├── main.py / benchmark.py   新主链入口（A→B）/ legacy 单体宿主 + --rebuild-report
├── utils.py                 日志/停止/传输原语（停止单一来源）
├── mc-config                多用户配置 CLI（→ moonperf/workspace.py）
├── moonperf/
│   ├── config/ orchestration/ execution/ deployments/   A–C 层与部署适配
│   ├── engines/ scenarios/ collection/ report/          D–E 层与轴专属模块
│   ├── artifacts/ core/ registry.py workspace.py        产物契约/纯函数/8 格注册表/多用户
├── webui/                   backend/（F 层）· web/（无构建前端）· tests/（测试体系）· API.md
├── scripts/                 工具层（client/runner/stats/report/分析/test_scope）
├── configs/                 配置树（_ssh/_k8s 三件套、python/kvtest 引擎配置、模板）
├── docs/ profiling/ schedule/ k8s-deployment/ hub-template/  专项说明与配套
```

### 5.2 legacy → moonperf 迁移状态（快照）

A 配置（`moonperf/config/`，残留 `parse_arguments` 兼容壳）；B 编排（主链完整，残留旧
`_scenario_runner`/`run_*_scenario` 与 `main()` 旧段）；C 运行（`execution/` 轴 + `deployments/`
端口，残留旧 k8s controller 原语、远端命令、`cleanup_k8s_namespace` 等被适配调用）；D 收集
（接口 + 本地原语，远端 map 传播编排仍在 C 收尾）；E 报表（接口 + `_impl` + `rebuild`，残留
`--rebuild-report` 入口）；F WebUI 独立完成。

### 5.3 术语表

| 术语 | 含义 |
| --- | --- |
| engine / scenario / deploy | 请求方（python/kvtest）/ 负载形态（basic/pipeline）/ 通道（ssh/k8s） |
| workload / RunSpec | 一个待运行配置 / A 层冻结输出（flags + 解析后配置） |
| Runner / Deployment 端口 | C 层单 workload 生命周期模板 / 部署通道唯一抽象 |
| 框架根 / 用户根 | `configs/`（local/示例）与 `workspace/hub/users/<工号>/`（workspace 唯一配置源） |
| 实例快照 / `.state` 台账 | WebUI 创建实例时冻结的配置集合 / 远端进程与命名空间记录 |
| remove-keys 闸门 | 跳过预检（store 已空）与释放等待（oplog 回放） |
| map / partial / reduce | 节点内紧凑统计 → controller 部分合并 → 编排机终合 |
| registry / surface | 规则↔测试登记源 / 分层测试适配层（`layers/*/surface.py`） |
