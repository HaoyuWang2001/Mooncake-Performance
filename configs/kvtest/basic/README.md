# configs/kvtest/basic — kvtest（C++ mooncake_kvtest）接口基准

与 `configs/python/basic` 共用同一 basic 配置面：顶层共享键逐键对齐，引擎专属
键只放 `kvtest: {}` 块。`params` 矩阵描述单主机（ssh：`client_node`；k8s：单
client pod）上的负载：每个 combo `{num_clients, num_threads}` × 每个 `data_size`
一个测量 window，window 内启动 `num_clients` 个实例（每实例 `num_threads` 线程），
HTTP 控制端口 `kvtest.port_base + local`、本地传输端口
`kvtest.local_port_base + local`，键区间按实例在 combo 内均分。

## 顶层共享键

`scenario`、`operation`（决定角色，写族=writer / 读族=reader）、`work_mode`、
`protocol`、`data_size`、`params`（必填）、`client_node`（仅 ssh 生效；k8s 忽略）、
`duration`（必须 > 0：时间窗模式）、`warmup.duration`、`key_prefix`、
`key_count`、`target_qps`（按 combo 内 client 均分）、`batch_size`、`cpu_shard`。

basic 不接受 `writer` / `reader` / `client` 块与顶层裸 `num_clients` /
`num_threads`（显式报错）。

## `kvtest: {}` 块

| 键 | 默认 | 语义 |
| --- | --- | --- |
| `binary` | `mooncake_kvtest` | 远端二进制名/路径 |
| `binary_local` | `""` | 控制器本地二进制路径（可选：run 前推送到节点/pod） |
| `port_base` | `9101` | 实例 HTTP 控制端口基址（`port_base + local`） |
| `local_port_base` | `12345` | store 客户端本地传输引擎监听端口基址 |
| `verify_level` | `size` | C++ 值校验级别 |
| `verify_sample_bytes` | `4KB` | 校验抽样字节数 |
| `verify_sample_step_bytes` | `1MB` | 校验抽样步长 |
| `verify_fail_op` | `false` | 校验失败是否计为操作失败 |

`key_pool_size` 仅 pipeline 使用（basic 键空间由 `key_count` 均分），不在 basic
基座中。
