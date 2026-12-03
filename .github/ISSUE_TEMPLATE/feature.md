---
name: Feature / 重构
about: 新特性开发或重构：对齐设计、明确验收口径、预留 registry 规则
title: "[feat] "
labels: ["feature"]
assignees: ""
---

## 背景 / 动机

<!-- 为什么现在要做？解决什么问题？不做会怎样？ -->
<!-- 若有冻结规则/需求，引用对应 issue 编号或 registry.json 的规则 ID -->

## 目标与验收标准

<!-- 用 EARS 句式写可验证的验收条件，一条一行：
     WHEN <触发条件> THE SYSTEM SHALL <可观测行为>。
     验收标准是 /build 的边界：不满足即未完成。 -->

1. WHEN
2.

## 范围

- [ ] 不做（明确排除项，防止范围蔓延）：
- 涉及的公开契约（CLI 参数 / API / 报告字段 / 配置 schema）：
- 兼容性要求（存量报告、存量配置是否必须可读）：

## 涉及模块

<!-- 对应 webui/tests/registry.json 的 module；决定测试触发范围 -->

- [ ] `report`
- [ ] `benchmark`
- [ ] `kvtest`
- [ ] `webui`
- [ ] `profiling`
- [ ] `utils`

## 设计要点

<!-- 关键数据结构、状态机、目录/文件落点；与现有设计规范冲突时在此显式说明 -->
<!-- report 类改动需对照 webui/tests/registry.json 与 report-design skill -->

## 测试计划

- 单元/契约（默认）：
- E2E（`pytest -m e2e`，重资源，需明确列出要覆盖的检查项）：
- 事故回归规则：本特性预计占用 `E-___` 号段（修复类事故才需要）

## 完成定义（DoD）

- [ ] 验收标准逐条满足并有对应测试
- [ ] `registry.json` 已登记新规则（每测试必归属一条规则）
- [ ] 范围测试通过；涉及 E2E 的已跑并附结果
- [ ] 文档/需求同步（`docs/spec/**`、skill）
- [ ] 合并提交为 `Merge: #<本 issue> <标题>`，push 到 `main`
