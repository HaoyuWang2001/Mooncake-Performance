# configs/kvtest — mooncake_kvtest（C++ 原生压测）配置

## t-digest 统计与多 Pod 聚合

默认自动生成每组接口的 Pod Avg/P99/P99.99/Max 对比图、CDF、对数纵轴 CCDF，
位于 `logs/<配置名>/digest_plots/`。CDF/CCDF 叠加各 Pod 和合并 TOTAL 曲线。
rank/recall、writer/reader、数据大小与接口分别出图。单接口模式按接口出图。
绘图需要编排机安装 `pip install matplotlib`；默认不生成 PNG；`--png` 显式开启（需同时指定 `--pull-raw-logs`），JSON 统计始终生成。

在要运行的场景 JSON 中加入以下开关，可在 digest 之外额外记录所有请求：

```json
"kvtest": {
  "record_raw_samples": true
}
```

默认是 `false`。原生 C++ JSON 对应顶层 `record_raw_samples`。
开启后 t-digest 统计和三类分布/对比图继续生成，还会额外产生：

- 每实例 `*.samples.csv`，以及每接口一请求一点的 `*.latency.png` 点线图；
- `kvtest_raw_statistics.json` 和 `.csv`：原始样本的各 Pod 与 TOTAL 精确统计；
- `*.raw_stats.json`：各实例点线图对应的精确统计；
- `kvtest_distributions.json`：独立的 digest 统计/合并结果和出图数据。

原始样本统计包含 min/Avg/P50/P90/P95/P99/P99.9/P99.99/Max 和所有超限次数。
分位数使用旧版原始样本排序取位次规则；digest 的主 CSV 和分布图保持原统计口径。
两种统计使用同一报告区间和成功请求口径。开启后内存随请求数增长，长测需预留容量；
该开关保留全部样本，不受旧 `samples_max` 限制。

新版 kvtest 使用 t-digest 保存各操作的全程时延分布，默认不生成逐请求
`latency_samples.csv`。需要重新编译部署新版二进制。每个进程的 `summary.json`
包含质心均值/权重，Performance 合并质心后重算 P50/P90/P95/P99/P99.9/P99.99，
不会平均各 Pod 的分位数。rank/recall 按场景隔离，场景内按数据大小、writer/reader
及接口分别聚合；单接口模式按接口聚合，mixed 的读写接口分别计算。

min/avg/max 由精确累计值计算；`>2000us`、`>5000us`、`>6000us`、`>7000us`、
`>8000us`、`>9000us`、`>10000us`、`>20000us` 是成功请求的精确严格超限次数，
不是比例。失败与 warmup 不进入时延分布，错误数另行统计。

原有 `report.start_s/end_s` 会在运行前传给 C++，同时采集全程和所选区间两个
digest。digest 模式只支持全程或运行时指定的区间，事后更换区间会明确报错；
逐请求时序图需要开启原始记录。已有旧版原始 CSV 仍可用于重算旧报告。

`scenario: "kvtest"` 调用 mooncake-store 仓库 `benchmarks/kvtest` 编译出的
`mooncake_kvtest` C++ 二进制：Writer→Reader 通知由 `kvtest.notify_transport`
选择，`http`（默认）使用 HTTP keep-alive，`rpc` 使用 YLT `coro_rpc`；控制接口
始终使用 HTTP。通知队列、Mooncake 调用与指标采集全部留在 C++ 内（无
Python 请求路径），用于对照 Python client 的 pipeline（rank/recall）结果。

> 需要包含 `start_paused`、`POST /start|pause|drain|reset|arm|resume` 和 summary
> `elapsed_seconds` 的新版 `mooncake_kvtest`；开启 warmup 时，旧二进制会在
> `/pause` 控制门处明确失败。

## 运行方式（与现有场景一致）

```bash
# k8s 通道
python benchmark.py --k8s -f configs/kvtest/smoke/kvtest_smoke.json
# ssh 通道
python benchmark.py --ssh -f configs/kvtest/demo/simple_kvtest.json
# WebUI：配置树选 configs/kvtest/ 下任一场景，launch mode = single
```

## rank+recall 并行

`kvtest_rank_smoke.json` / `kvtest_recall_smoke.json` 分别对齐 pipeline 的
rank_smoke / recall_smoke 负载参数（105qps/8MB/notify10 vs 35qps/3.5MB/notify1），
`work_mode` 取 rank / recall 供 `run_rank_recall.py` 分组：

两者保留原有 Pod 数量并使用 `client.process_mode=split`：rank 每节点 2 个
client Pod，recall 每节点 6 个 client Pod；每个 Pod 内分别启动 1 个 writer
进程和 1 个 reader 进程。rank 使用端口 9101/9201，recall 使用
9301/9401。6 节点时 rank 共 12 个 Pod/12 对进程，recall 共 36 个 Pod/36 对进程。

两者的 C++ 线程预算对齐 YuanRong kvtest pipeline 基线：4 个 writer pipeline
线程、`num_total_threads=16`，因此每实例有 12 个 reader notification worker；
`notify_queue_max=65536`、`batch_size=1`、`metrics_interval_ms=3000` 和 lane jitter
也与 YuanRong 基线一致。

### 真机 SSH：一行命令

rank 与 recall 可以使用同一份 worker `cluster.json`（端口已经错开），但必须使用
两套互相独立的 Store/ETCD global 配置；两个任务都会执行全量 remove-keys，不能
指向同一个 Store。首次使用先复制模板并分别填写两套地址：

```bash
cp configs/_ssh/global.example.json configs/_ssh/global.rank.json
cp configs/_ssh/global.example.json configs/_ssh/global.recall.json
```

准备好 `cluster.json`、两个 global 和 `profile.json` 后，一行运行：

```bash
python3 scripts/run_rank_recall.py --ssh \
  -f configs/kvtest/smoke/kvtest_rank_smoke.json,configs/kvtest/smoke/kvtest_recall_smoke.json \
  --rank-cluster configs/_ssh/cluster.json --rank-global configs/_ssh/global.rank.json \
  --recall-cluster configs/_ssh/cluster.json --recall-global configs/_ssh/global.recall.json \
  --profile configs/_ssh/profile.json
```

真机共用节点时，rank 使用 HTTP 端口 9101/9201 和传输端口基址 12345；recall
使用 HTTP 端口 9301/9401 和传输端口基址 13345，避免两个并行任务端口冲突。

### K8s CLI

```bash
python3 scripts/run_rank_recall.py --k8s \
  -f configs/kvtest/smoke/kvtest_rank_smoke.json,configs/kvtest/smoke/kvtest_recall_smoke.json \
  --rank-cluster configs/_k8s/cluster.16node-rank.json --rank-global configs/_k8s/global.rank.json \
  --recall-cluster configs/_k8s/cluster.16node-recall.json --recall-global configs/_k8s/global.recall.json \
  --profile configs/_k8s/profile.json
```

### K8s WebUI

1. 启动前把 controller 密码放入环境变量（使用 SSH key 时不需要
   `passwd_env`），再启动 WebUI：

   ```bash
   export MC_K8S_16NODE_CONTROLLER_PASSWORD='<controller-password>'
   python3 -m webui.backend.main --bind 0.0.0.0 --port 8080
   ```

2. 浏览器打开 `http://<WebUI主机>:8080`，进入“运行”。
3. 选择 `k8s`，启动方式选择“Rank + Recall 并行”。
4. rank 选择 `cluster.16node-rank.json` + `global.rank.json`；recall 选择
   `cluster.16node-recall.json` + `global.recall.json`；profile 选择
   `configs/_k8s/profile.json`。
5. 点击“选择配置”，只勾选 `kvtest_rank_smoke.json` 和
   `kvtest_recall_smoke.json`，确认后点击 `RUN`。

WebUI 会按 `work_mode` 自动分组，在两边全部到达 `/start` 门后同时释放测试。

kvtest 进程以 `start_paused=true` 启动；全部实例 `/health` 后，编排器先进入
cross-child barrier，再并行 `POST /start`，由 C++ 清空启动阶段指标并释放
writer。这样 rank/recall 的 Store 初始化耗时不同也不会污染窗口对齐。注意并行建议单 data_size 场景
（barrier 是一次性的，后续 sweep 条目不再对齐，与 pipeline 并行语义一致）。

编排器把本目录的场景配置翻译成 **每实例一份 kvtest JSON**（`role`/
`listen_port`/`notify_rpc_port`/`target_qps`/`nodes`/`store` 全部由
cluster.json + global.json 派生），推送到每个
pod/节点后经 `scripts/run_kvtest.sh` 启动；运行窗口 = `duration`，到点后编排器
`POST /stop`，C++ 停机路径落盘最终 `summary.json`。

## 二进制部署

- `kvtest.binary`（公共继承配置为 `/home/Mooncake/bin/kvtest`，单个场景可覆盖；
  字段未配置时默认 `mooncake_kvtest`）：节点/pod 上的二进制路径，从 PATH
  或镜像内解析；
- `kvtest.binary_local`（可选）：编排器本地二进制路径；设置后自动 scp/kubectl cp
  推送到每个目标再执行。若二进制同级 `lib/` 或上一级的 `lib/` 中存在 `.so`，
  会一并推送并由 runner 加入 `LD_LIBRARY_PATH`。ssh 节点落在 scripts 目录，k8s
  pod 因 scripts 只读落在 pod 工作区 `kvtest-bin/`；推送路径优先于
  `kvtest.binary`。

## 配置形态

- **Pod 内分进程模式**（有 `client` 块时固定 split，旧 `process_mode` 参数仅警告并忽略）：仍创建
  `client.count_per_node × N` 个 Pod，但每个 Pod 启动一个 reader 进程和一个
  writer 进程；两者使用 `reader.port_base` / `writer.port_base` 两个端口；
- **完全分离模式**（无 `client` 块）：writer/reader 各自创建 Deployment 和 Pod，
  数量分别为各自的 `count_per_node × N`。

后两种模式默认**一次拉起全部 reader+writer 并过一道合并健康门**：`start_paused`
下 writer 直到 `/start` 才开始连接/发送（`/start` → `writer->Start`），因此
"reader 先于 writer"的次序约束只需"所有健康门在 `/start` 之前通过"即可满足，
省去一段串行配置推送与一整道健康门。`kvtest.reader_first_launch=true` 恢复
传统的"先启动全部 reader 过门、再启动 writer"两段式。
Pod 内分进程模式中，`local_buffer_size` 对每个进程分别生效，因此一个 Pod 的
内存预算至少要覆盖两个 client buffer 加进程额外开销。

K8s split 场景可用 `kvtest.numa_bindings` 按节点内 client 序号分别指定
writer/reader 的 NUMA 节点。runner 使用 `numactl` 的 `--cpunodebind=<node>` 和
`--membind=<node>` 同时绑定 CPU 与内存；目标节点必须位于 kubelet 为该 Pod
生成的 cgroup `cpuset.cpus` / `cpuset.mems` 允许范围内。rank smoke 的两对进程
映射为 `0/1`、`2/3`，recall smoke 的前三对映射为 `0/1`、后三对映射为
`2/3`。

| 字段 | 语义 |
| --- | --- |
| `client.count_per_node` | dual/split 模式每节点目标 Pod 数 |
| `client.process_mode` | `dual`（默认，单进程）或 `split`（同 Pod 两个独立进程） |
| `base_qps` / `qps_multiple` | 单节点 QPS 基数 × 倍率，集群总量 = per-node × N |
| `notify_count` | 每次写随机通知的 reader 数（dual：≤ client 数 - 1；split/完全分离：≤ reader 进程数） |
| `writer.operation` | `upsert` / `upsert_from` / `batch_upsert_from` / `remove` |
| `reader.operation` | `get_buffer` / `batch_get_buffer` / `exist` |
| `writer.port_base` / `reader.port_base` | split/完全分离模式的进程 HTTP 端口，必须不同 |
| `kvtest.local_port_base` | 每个节点/Pod 的 Mooncake 传输监听端口基址；真机并行场景之间必须错开 |
| `kvtest.numa_bindings` | K8s split 模式按 client 序号指定 `{writer, reader}` NUMA 节点，并同时绑定 CPU/内存 |
| `writer.num_threads` | 每进程 C++ 写管线线程数（默认 1） |
| `reader.num_threads` | 每进程 C++ 通知消费 worker 数（默认 4；纯 reader 进程同理） |
| `writer.notify_threads` | 出站 RPC 任务线程池大小 |
| `kvtest.notify_rpc_port_offset` | YLT RPC 端口相对 HTTP 控制端口的偏移，默认 10000 |
| `kvtest.notify_transport` | Writer→Reader 通知协议，可填小写 `http`（默认，HTTP keep-alive）或 `rpc`（YLT `coro_rpc`）；公共默认配置位于 `_configs.json`，场景可覆盖；不改变 Mooncake 数据传输协议 |
| `kvtest.notify_rpc_threads` | 每实例 YLT RPC server 的 I/O 线程数，默认 4 |
| `kvtest.notify_rpc_connections_per_peer` | 每个 Reader 的 YLT 长连接缓存容量，默认 4；突发时 YLT 可临时创建额外连接 |
| `kvtest.notify_rpc_reuse_limit` | YLT 连接开始 pipeline 复用的并发阈值，默认 4 |
| `kvtest.notify_rpc_timeout_ms` | 建连和单次 RPC 请求超时，默认 3000 ms |
| `batch_size` | 映射 kvtest `batch_keys_count` |
| `kvtest.key_pool_size` | `auto`（默认）= 按 Store 容量计算；0 = 无限新 key（YuanRong 行为）；>0 = 显式容量受限 key 池 |
| `kvtest.verify_level` | `off` / `size`（默认）/ `sample` / `full` |
| `warmup.duration` | warmup 窗口秒数，默认 5；`--no-warmup` 强制设为 0 |
| `duration` | 正式测量窗口秒数，不包含 warmup 和队列排空时间 |

## 结果

成功运行保留最终产物：**HTML 报表（map-reduce 产物，见下节）**、run 级
`<cfg>.csv` 和 `benchmark_detail.csv`、`profiling/`（监控 CSV），以及 `report/` 下
的可重建产物 `partial.json.gz` / `reduced.json` 和 `report/cfg.json`（run 时持久化
的生效配置快照，含继承解析结果与运行期键）。kvtest 与 kvtest_basic 的样本、摘要及报告上下文始终保留，
用于 t-digest 对照、统计区间分析及本地重建。Python 场景仍沿用 main 的成功清理规则。
失败/STOP 的 run 不清理，`samples.csv` 仍在，可补跑 map。失败 run 不再自动拉取原始日志：编排器只打印
失败场景/阶段/异常、全量 pod 列表（`get pods -o wide`）和每个 pod 一行原始日志目录
（k8s: `<host_log_root>/<run_id>/<pod>/`，ssh: `remote_log_dir`），原始 log/glog/exitrc
留在节点上；失败阶段本身是 `remove-keys` 时不会重试 store remove-all。注意：
kvtest 无 etcd rendezvous；测量窗口从全部实例 `/health` 后的并行 `/start`
开始。配置 warmup 时，`/start` 先释放 warmup；到时后编排器依次执行
`/pause`（停 writer 并排空出站通知）、`/drain`（排空 reader 入站队列）、
`/reset`（清除 warmup metrics/samples）、`/arm`（启动正式计时）和 `/resume`
（进入正式测量）。每实例 QPS/吞吐使用 summary 中从 arm 后开始计算的实际
`elapsed_seconds`，不包含跨任务 barrier 等待。
延迟统计只使用 `status=OK` 的请求；TOTAL 行合并成功请求 digest 后计算分位数，
精确累加时延总和与成功数计算 avg，并取各实例最大值计算 max。
旧版逐请求数据仍支持精确合并；仅有旧 summary 时沿用旧近似回退。
CSV 中 `qps=success/wall_s`，直接表示实测成功 QPS；TOTAL 行汇总所有并发
实例的成功 QPS。汇总延迟列为 min/avg/P50/P90/P95/P99/P99.9/P99.99/max，
并记录 `>2000us`、`>5000us`、`>6000us`、`>7000us`、`>8000us`、
`>9000us`、`>10000us`、`>20000us` 的成功请求数。

以下逐请求绘图说明适用于旧版原始数据和开启 `record_raw_samples` 的新版。
旧版 kvtest 在请求热路径中只把 `elapsed_us/operation/latency/status/bytes` 保存到
内存，`/stop` 后一次性写出 `latency_samples.csv`，不会逐请求刷盘。编排器将其
拉回为 `*.samples.csv`，`scripts/plot_latency.py` 按 operation 生成一请求一点、
并按完成时间顺序连接的点线图
`<实例>.<operation>.latency.png`；`notify_queue_wait` 使用
`<实例>.notify_queue_wait.queuewait.png`。横轴下方是测量开始后的秒数，上方是
request #i。旧的 `latency_timeseries.csv` 已删除，不再生成或拉回窗口聚合数据；
这份 PNG **默认不生成**：需显式 `--png`，且必须与 `--pull-raw-logs` 同开
（PNG 读原始日志；只开 `--png` 会直接报错）。HTML 报表不受影响（由 `--no-report`
单独控制）。

## HTML 报表（map-reduce）

kvtest 与 Python 共用同一套报表链路，map 阶段把 C++ 的请求级样本转换成
标准的 `<log>.stats.json`，reduce 阶段（`scripts/report.py`）按**形态（scenario）**
渲染单元报表。**格式只由形态决定，与引擎无关**：生成器写 `meta.scenario`
（`basic`|`pipeline`）与 `meta.engine`（`python`|`kvtest`），`meta.mode` 镜像
scenario 仅兼容旧页面；kvtest-pipeline 与 Python pipeline 同构，kvtest-basic
与 Python basic 同构（单「总览」）。kvtest 配置可用顶层
`"report_scenario": "pipeline"|"basic"` 声明形态（缺省 pipeline）；旧 run 的
`mode="kvtest"` 在读取/重建时自动归一化为 `scenario="pipeline" + engine="kvtest"`，
副标题显示「引擎 kvtest」。

1. **map**（编排器本地，场景结束、CSV 汇总后自动执行）：
   `scripts/logstats.py --kvtest-samples <实例>.samples.csv --start-epoch <测量起点
   epoch> --summary <实例>.summary.json --role writer|reader`。
   `samples.csv` 的 `elapsed_us` 是相对**测量起点**的偏移：无 warmup 时即 `/start`；
   配置 warmup 时 C++ 在 `/reset` 清空样本、`/arm` 启动正式计时，编排器在 `/arm`
   完成后刷新 epoch（`/start` 时刻先记录一次，warmup 中途 STOP 也能得到正确的
   warmup 时间轴）。报表时间轴、1s/1min 桶与慢点列表因此都是绝对时刻；每个实例
   按 operation 拆成 **writer**（`upsert*`/`remove`）与 **reader**
   （`get*`/`exist`）两份产物（dual 实例同时有两边，对应 Python dual client 的
   writer.log/reader.log）。
2. **reduce**（同一进程内）：`report.py` 按 data_size 汇总这些 stats，生成
   `logs/<cfg>/report/<size>/report.html` + `data.js` + `meta.json`，并在 run 结束
   时生成 `report/overview.html`。版式由 `report_scenario` 决定（缺省 pipeline）：
   pipeline 为 writer/reader 角色单选 + 总计 + 角色化节点（同一节点每角色仅一行）、
   角色概要、QPS/时延曲线、客户端/节点对象树、错误分布、慢请求 Top-N、异常窗口；
   basic 为单「总览」、无角色分组；若 `.glog` 含 SDK trace 还会出现 C++ 全链路卡片。
3. **重建**：`python benchmark.py --rebuild-report <ts>`（WebUI 结果页的「重建报表」
   按钮同一入口）。报表从 `report/<ds>/reduced.json` 重渲染，缺失时先由
   `partial.json.gz` 在本地 finalize 补齐（两者都没有才报错；不需要远端重跑
   map）。CSV 重算：按 `logs/<cfg>/report/cfg.json`（run 时持久化的生效配置）→
   实例快照 `snapshot/files/**/<cfg>.json`（cfg.json 持久化之前的旧 run）→ 仓库
   `configs/` 同名配置的优先级发现配置，运行期键（实例数、warmup 秒数等）从
   `reduced.json` 的 meta 回填，然后走与 run 时完全相同的 `write_scenario_csv`
   重算 `<cfg>.csv` 与 run 级 `benchmark_detail.csv`；重算不出行的配置读回既有
   CSV 原样合并（不覆盖）。节点名、每个 size 的测量起点 epoch 以及
   cluster/global 配置文件名都冻结在 `reduced.json` 的 meta 里，重建据此恢复
   真实节点名、精确时间轴与集群拓扑（cluster 上下文按 meta 文件名在实例快照/
   仓库 `configs/` 中查找，找不到时拓扑列降级、不报错）。失败/STOP 的 run 本就
   保留全部产物（含 `partial.json.gz`），同样可重建。

报表参数卡沿用 pipeline 字段（场景/协议/工作模式/QPS/notify/操作/节点数/客户端
总数/KV 配置名等），并标记「运行模式 = kvtest」。注意：

- `--no-report` 关闭 HTML 报表；绘图默认关闭，`--png`（必须配 `--pull-raw-logs`）
  才生成 PNG（与 pipeline 一致，两者独立）；
- 报表生成是 WARN-only，失败不影响压测结论；
- 中间产物只有在该配置**全部单元报表校验通过**后才清理（`report/` 与 `profiling/`
  保留；失败/STOP 配置保留）；`--keep-intermediates` 可保留整个 run；
- **只存在于 summary 的指标也已进 HTML**：reader 的「值校验失败」
  （`verify_failures`，数据正确性信号）与「队列等待均/峰」
  （`notify_queue_wait` 的 avg/max）由 map 从 `summary.json` 提升进 reader
  角色概要；通知发送侧指标（YLT 为 `notify_rpc`，旧二进制为 `notify_http`
  的提交/失败/平均/最大）仍只在 CSV；
- **节点日志体积取真实日志**：stats 的 `meta.bytes` 优先用该实例
  `log + glog` 体积（另存 `meta.samples_bytes` 为样本文件体积），
  run 总览的“节点日志量”不再被样本 CSV 低估；
- **STOP（Ctrl+C）也出部分报表**：中断时先向实例发 `/stop`（C++ 只在
  这里落盘样本）、等待退出、拉回样本与 summary，再做 map-reduce；
  报表标注 `early_stop`。收集中按 Ctrl+C 第二次仍为强制退出。

kvtest 实例文件使用紧凑名称
`kv<配置哈希>.i<instance>_p<port>.kvtest_<size>.*`。K8s Pod 全名不再进入
日志、summary/sample 或 PNG 文件名；instance 到真实节点/Pod 的映射保存在运行时
配置中并写入最终 CSV，从而避免 Windows 260/264 字符路径限制。旧版
`<cfg>.<node>_i...` 文件仍可被汇总和绘图脚本读取。


### kvtest 报告区间与原始数据保留（YLT）

`configs/kvtest/_configs.json` 中的 `report.start_s` / `report.end_s`
统一控制 kvtest（含 rank+recall）的 CSV 和 HTML 统计区间。
可用 `--report-start-s 120 --report-end-s 330` 覆盖；rank+recall 入口也支持这两个参数。
区间相对正式测量开始（不含 warmup），左闭右开，按请求完成时间 `elapsed_us` 归窗。
流量仍运行完整 duration；QPS/吞吐以区间时长为分母，提前停止则截到实际测量结束。
新版从运行时单独采集的区间 digest/计数重算读写、通知和队列等待；旧版从区间样本重算。
没有逐请求时间的校验失败、队列峰值等全程计数无法准确归窗，不继承到区间汇总。

报告输出：`logs/<配置名>/report/report.html` 与 `report/stats.json`，使用同一组 CSV 行，
不增加 C++ breakdown 日志解析，不引入其他分支的 WebUI 或报告框架。
原始 `*.summary.json`、`kvtest_report_meta.json` 以及旧版已有的 `*.samples.csv` 成功后始终保留，
不裁剪、不改写原始请求数据。旁挂文件记录统计区间、正式测量起点和实例/节点对应关系。
短测试在子配置中以 `"report":{"start_s":0,"end_s":null}` 覆盖为全程统计。
此处的新保留策略取代上文旧的 samples/summary 成功后删除说明。


区间绘图：`plot_latency.py` 自动读取同目录 `kvtest_report_meta.json`，
只绘制统计区间内的 OK 请求，区间外请求不显示，横轴限制在统计区间。
avg/P99/P999/P9999/Pmax 只使用区间内 OK 样本，标题给出区间和样本量；
区间内无 OK 样本时不画统计线。有区间配置时只生成全程图，不生成删除离群值的 trimmed 图。
旧原始数据也可通过 `--report-start-s 120 --report-end-s 330` 指定绘图区间口径。


### YLT 与 main 合并后的报表行为

- 默认运行 420 秒，统计 `[120, 420)` 秒；具体配置可覆盖。通知队列默认
  65536，`metrics_interval_ms` 继续透传，默认 0。
- `client` 固定为同 Pod 内 writer/reader 分进程，沿用 main 的启动、清理和后台后处理。
- `record_raw_samples=true` 时采用 main 的 map/reduce HTML（`report/<size>/`），
  同时生成 t-digest 分布数据和 `report/window.html` 区间报告。
- `record_raw_samples=false` 时只收集摘要，生成 CSV、区间报告及分布数据；
  不执行依赖逐请求样本的 map/reduce。PNG 仍由 `--png` 显式开启。
- kvtest 和 kvtest_basic 的原始样本、摘要与上下文保留，供区间分析和重建使用。
  `--rebuild-report` 同时支持保留摘要的运行；无样本时不能恢复逐请求视图。
