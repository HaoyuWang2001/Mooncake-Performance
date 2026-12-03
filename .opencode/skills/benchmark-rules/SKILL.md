---
name: benchmark-rules
description: Use when editing benchmark.py, profiling/**, or configs/** in Mooncake-Performance: config channel isolation and explicit-required (no silent fallback), console log contract (one normal line = action + count; failures per object), artifact validation before success, and the default profiling scope of client + master/store.
---

# Benchmark / Profiling 设计规则（本仓库）

适用范围：`benchmark.py`、`profiling/**`、`configs/**`，以及 profiling 生命周期相关的控制台日志。
不适用：`scripts/report.py` 生成的报表 UI（见 `report-design`）、`webui/web/**`（见 `webui-design`）。

本文件是活规范：每轮新确认的约束必须回写；与临时实现冲突时，以本文件为准。

## 规则 1 · 配置显式，禁止静默回退

- 必填项缺失/非法 → 明确 `[WARN]` 并跳过该能力；不得从相邻字段、默认值或历史行为推断。
- 只有用户明确要求时才允许回退；回退逻辑必须在配置说明里写明。
- 通道隔离：`configs/_k8s/**` 只写 k8s 专属键，`configs/_ssh/**` 只写 ssh 专属键；
  出现对方通道的键必须告警并忽略。
- 显式关闭用空集合（`{}` / `[]`）表达，不用“省略字段”表达关闭。
- 服务端 spdiag 默认范围 = benchmark client + master/store；范围只由
  `pod_selectors`（k8s）或 `service_nodes`（ssh）决定，不设数量上限。

## 规则 2 · 控制台日志两态

- 正常路径：每个生命周期操作（启动、收集）只允许一行，
  内容 = 动作 + 数量（含 client / service 拆分）。
- 失败路径：只输出失败对象的身份（节点 / Pod）与原因，逐条保留，不折叠。
- 成功明细只进 `benchmark.log`（`log_detail` / `log_agg`），控制台不出现逐节点 / 逐 Pod 成功行。
- `[WARN]` / `[ERROR]` / `[FAIL]` 前缀的行永不折叠；进度、心跳类日志保持现有语义。

正确形态：

```text
[profile] start: 7/7 targets (client 3/3: spdiag,mem; service 4/4: spdiag [master 1, store 3])
[profile] collect: 7 targets (client 3, service 4), 8 files: spdiag.show.txt×7, monitor.config.json×1
[WARN] [profile] spdiag show empty on svc-store-pod-1: /.../spdiag.show.txt
```

## 规则 3 · 产物必校验

- 收集前校验：目标可达、二进制存在、status 可识别、start/restart 成功、
  show 文件存在且非空、收集前大小稳定。
- 任一失败 → 不计入成功，走失败路径 `[WARN]`，汇总行带错误计数。
- “命令退出码为 0”不等于“数据有效”；空文件、不可解析、截断都按失败处理。

## 规则 4 · 变更顺序

- 先定设计与配置/日志契约，再改日志，再补测试；结构性重构单独批次。
- 不用“加默认值”解决兼容问题；兼容通过显式配置迁移完成。
- 新规则/新字段同步更新 `configs/README.md` 与 `webui/tests/registry.json`。
