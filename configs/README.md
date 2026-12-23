# configs 目录结构与约束

本目录按 **运行通道** 和 **配置用途** 分层。所有文件遵守
`.opencode/skills/benchmark-rules/SKILL.md` 的硬规则：配置显式、禁止静默回退、
通道隔离、日志两态、产物必校验。

> **workspace 模式不读取本目录**：`workspace/.user`（或 `MC_USER`）存在时，运行期
> 只读取 `workspace/hub/users/<工号>/` 下该用户的配置；本目录仅用于 local 兼容与
> 示例/模板来源（`mc-config init` 从中拷贝部署三件套、`_configs.json` 链与 k8s 模板）。

## 目录职责

```text
configs/
  _k8s/            k8s 通道专属模板与实例（cluster / global / profile / templates）
  _ssh/            ssh 通道专属模板与实例（cluster / global / profile）
  python/          python 引擎配置
    _configs.json   engine=python
    basic/          basic 场景（scenario=basic）
    pipeline/       pipeline 场景（scenario=pipeline）
  kvtest/          kvtest 引擎配置
    _configs.json   engine=kvtest
    basic/          basic 场景（scenario=basic）
    pipeline/       pipeline 场景（scenario=pipeline）
  _spdiag_trees/   spdiag 文本打点树定义
  _trace_trees/    trace 阶段树定义
  cluster.json     共享运行时上下文（gitignored）
  global.json      共享运行时上下文（gitignored）
```

- `*.example.json` 入库，作为模板；复制为同目录 `*.json` 后使用。
- `cluster.json` / `global.json` / `profile.json` 实例文件被 gitignore。
- 具体目录以文件系统为准；新增通道时在 `_<channel>/` 下放置同名模板。

## 引擎与场景（正交）

- 身份 = `engine ∈ {python, kvtest}` × `scenario ∈ {basic, pipeline}` ×
  `deploy ∈ {k8s, ssh}`；8 格唯一注册表见 `moonperf/registry.py`。
- 运行用 `--engine {python,kvtest}` 显式选择；配置也可钉死 `"engine"`，
  两者不一致直接报错，缺失则拒绝运行（无默认引擎）。
- 引擎专属键放在 `kvtest: {}` / `python: {}` 块（python 当前无专属键，命名空间
  保留）；顶层只放共享键。
- 公共键（`scenario` / `protocol` / `duration` / `params` 等，见下节）两引擎语义
  一致；`scenario` 只剩 basic / pipeline。

## basic 场景配置面（python / kvtest 对齐）

共享键（顶层）：`scenario`、`operation`、`work_mode`、`protocol`、`data_size`、
`params`、`client_node`、`duration`、`warmup`、`key_prefix`、`key_count`、
`target_qps`、`batch_size`、`cpu_shard`。

- `params` 必填（两引擎同规则）：数组 `[{num_clients, num_threads}]`；
  `num_clients` = 单节点/容器内 client 进程数，`num_threads` = 每 client 进程
  线程数；运行矩阵 = `data_size × params` 顺序执行。
- `client_node` 仅 ssh 模式生效：basic 负载钉在该 cluster 节点（缺失或非集群
  节点显式报错）；k8s 忽略（单 client pod，容器内多实例）。
- basic 不再接受 `writer` / `reader` / `client` 块与顶层裸 `num_clients` /
  `num_threads`（显式报错；角色由顶层 `operation` 推导）。pipeline 不接受
  `params`。
- 引擎专属键只放块内：`kvtest: {binary, binary_local, port_base,
  local_port_base, verify_level, verify_sample_bytes,
  verify_sample_step_bytes, verify_fail_op}`（`key_pool_size` 仅 pipeline）;
  `python: {}` 预留。

## 通道隔离（硬约束）

| 配置目录 | 只能出现 | 禁止出现 |
| --- | --- | --- |
| `configs/_k8s/**` | k8s 专属键（namespace、Pod 选择器、Deployment/DaemonSet 模板） | ssh 专属键 |
| `configs/_ssh/**` | ssh 专属键（节点名、SSH 参数） | k8s 专属键 |

程序检测到对方通道的键时会打印 `[WARN]` 并忽略该键，不会据此推断或回退。

## profiling：`tools.spdiag`

`enabled` 是总开关。开启后默认范围 = benchmark client + master/store。
服务端目标只运行 spdiag，不加入 benchmark worker 集合。

### k8s（`configs/_k8s/profile.json`）

```json
"spdiag": {
  "enabled": true,
  "namespace": "mooncake-rank",
  "pod_selectors": {
    "master": "role=master",
    "store": "role=store"
  }
}
```

- `namespace`：**必填**，服务端 Pod 所在 namespace；未配置 → `[WARN]` 并跳过服务端目标。
  不从 `master_addr` / `master_metrics_url` 推导。
- `pod_selectors`：**必填**，角色 → 标准 `kubectl get pods -l` 选择器。
  - 每个 key 是一个逻辑角色，value 决定该角色测哪些 Pod；
  - 只测 master：删掉 `store` 键；
  - 不测服务端：`{}`（显式关闭，不产生告警）；
  - 收窄范围：给 Pod 打标签后在选择器里筛选，例如
    `{"store": "role=store,spdiag-enabled=true"}`；
  - 命中多少测多少，不设数量上限；只选择未删除、Running、Ready、有 podIP 的 Pod。

### ssh（`configs/_ssh/profile.json`）

```json
"spdiag": {
  "enabled": true,
  "service_nodes": ["master_node", "store_node"]
}
```

- `service_nodes`：**必填**，要运行 spdiag 的服务节点名列表。
- 不测服务端：`[]`（显式关闭）。
- 未知节点名 → `[WARN]` 并跳过该节点。
- 不再从 `mooncake_store_nodes` 或 `master_addr` 自动匹配。

## 日志与产物

- 启动/收集各只打印一条「动作 + 数量」汇总；失败按节点/Pod 逐条 `[WARN]`。
- `spdiag show` 为空、不可读或截断 → 按失败处理，不写入成功汇总。
- 服务端产物目录为 `logs/<配置名>/profiling/svc-<role>-<pod>/`。

## 新增配置项的自查

1. 是否只属于一个通道？是 → 放进对应 `_<channel>/` 模板。
2. 是否必填？是 → 缺失时 `[WARN]` + 跳过，不设隐式默认值。
3. 是否有“省略即关闭”的歧义？改为显式空集合。
4. 是否更新了 `webui/tests/registry.json` 的规则与测试映射？
