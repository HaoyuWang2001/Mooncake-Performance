# 多用户配置中心（workspace + CodeHub）

目标：每个人保留自己的部署三件套、手调面板与场景配置，互相可引用但互不覆盖；
框架（代码、schema、校验、脱敏模板）仍在本仓库，配置本体在 CodeHub 配置仓。

> 命令写法：Linux/WSL 用 `./mc-config ...`；Windows 原生 Python 用
> `python mc-config ...`（`py mc-config ...` 等价）。两种写法调用同一实现、参数
> 完全一致；下文统一写 `./mc-config`。`./mc-config` 依赖 shebang，在 Windows
> PowerShell/cmd 下不可用。

## 1. 三层职责

| 层 | 位置 | 内容 | 生命周期 |
| --- | --- | --- | --- |
| 框架层（local / 示例） | 本仓库 `configs/`、`scripts/env.mooncake.sh`、`configs/_ssh/*.example.json`、`configs/_k8s/*.example.json` | 模板、校验规则、local 兼容配置与示例（`mc-config init` 从中拷贝骨架） | 随代码评审合入 |
| 用户层（workspace 模式唯一配置源） | `workspace/hub/users/<工号>/`（CodeHub clone） | `_ssh|_k8s/{cluster,global,profile}.json`、`_k8s/templates/*.tpl`、`env.mooncake.sh`、`<engine>/<scenario>/*.json`、`_configs.json` 链 | 用户 `mc-config push` |
| 实例快照 | `webui/data/instances/<iid>/files/` | 创建实例瞬间冻结的部署配置、场景配置、用户链 `_configs.json`、`extends` 基线、k8s 模板 | 实例创建时生成，运行只读 |

`workspace/` 被 `.gitignore` 忽略，位于仓库内（快照/容器仍能按仓库相对路径工作），
其中只有两个东西：`.user` 工号指针与 `hub/`（CodeHub clone）。

## 2. 状态机（过渡期兼容）

| 条件 | 行为 |
| --- | --- |
| `workspace/.user` 不存在且未设 `MC_USER` | **local/旧布局**：可读 `configs/{cluster,global,profile}.json` / `configs/_ssh` / `configs/_k8s`（兼容与示例） |
| `workspace/.user` 或 `MC_USER` 存在 | **workspace 严格模式**：配置链、部署三件套、k8s 模板、场景继承、报表重建、WebUI 配置发现**只读** `workspace/hub/users/<工号>/`，不读取仓库 `configs/` 下任何文件；缺失即硬报错，不回落旧布局 |
| 工号含空白/路径分隔符/`.` 开头 | 显式报错（`MC_USER` 与 `.user` 同样处理），不静默忽略 |

报错文案会给出目标路径与下一步（`mc-config init` / `mc-config sync`）。

## 3. 目录约定

```
workspace/
  .user                          # 工号，一行文本
  hub/
    users/<工号>/
      _configs.json              # 可选：个人跨场景默认（深合并）
      env.mooncake.sh            # 手调面板（运行时实时读取）
      _configs.json              # 用户级继承链（init 从 configs/ 示例拷贝）
      _ssh/{cluster,global,profile}.json
      _k8s/{cluster,global,profile}.json
      _k8s/templates/*.tpl       # k8s 模板（init 从 configs/ 示例拷贝）
      python|kvtest/**/_configs.json
      python/{basic,pipeline}/*.json
      kvtest/{basic,pipeline}/*.json
```

- 场景配置必须镜像 `<engine>/<scenario>/`，身份（engine/scenario）由路径钉死；
- 部署三件套与 `env.mooncake.sh` 也放在用户家目录：内网可见、团队内相互信任，
  不做权限管理；没有 `shared/` 命名空间；
- `_ssh`/`_k8s` 以 `_` 开头，`--config-dir` 收集时天然跳过，不会误当场景配置。

## 4. CodeHub 配置仓（一次性，管理员/首位使用者）

1. 在 CodeHub 新建空仓，例如 `Mooncake-Performance-Configs`（内网可见即可）。
2. 把本仓库的 `hub-template/README.md` 放到仓根；`hub-template/hooks/pre-receive`
   安装到服务端 `<repo>.git/hooks/pre-receive` 并 `chmod +x`（CodeHub 若不支持
   服务端 hook，跳过即可，客户端 `mc-config push` 仍会自律）。
3. 每个使用者在 Mooncake-Performance 仓库根执行：

```bash
./mc-config init --user <工号> --remote <CodeHub clone URL>
```

`init` 会 `git clone`、生成 `users/<工号>/` 骨架并首次推送。URL 不内置在工具里，
由使用者手工注入；**没有 URL 也能用**（本地 `git init`），之后再
`./mc-config init --remote <URL>` 绑定（对已有本地 hub 做 attach，不会重新 clone）。

### pre-receive 能做什么

CodeHub 不提供推送者身份，服务端只能做结构兜底：只放行 `users/<单段工号>/`
（仓根仅 `README.md`）、用户目录顶层条目白名单、`*.json` 可解析、禁符号链接与
超大文件。“只写自己工号”由客户端 `mc-config push` 保证。

## 5. 日常命令

```bash
./mc-config init --user <工号> [--remote <URL>]   # 幂等；不覆盖已有文件
./mc-config sync                                  # 结构化同步（见下）
./mc-config push [-m 说明]                        # 只提交 users/<我的工号>/（见下）
./mc-config whoami                                # 工号 / origin / ahead-behind
```

- `init`：无远端时本地 `git init` + 骨架 + 首次提交；有远端时 clone 并推送骨架。
  骨架除三件套与 `env.mooncake.sh` 外，还把仓库 `configs/` 里的 `_configs.json` 继承链
  与 `_k8s/templates/*.tpl` 拷成用户自己的副本（运行期只读这份）；已有文件不覆盖。
  老用户升级后重跑一次 `mc-config init --user <工号>` 补齐缺失碎片/模板。
  已绑定其它工号时拒绝，换工号须显式删除 `workspace/.user`。
- `sync`（结构化同步）：要求已配置 origin 与上游；拉取后**别人目录一律取远端版本**
  （本地对别人目录的未提交/已提交改动直接被覆盖），**自己目录保留本地状态**（未提交
  改动经 stash 保留，已提交改动重放为单个提交）。
  - 远端改了自己目录而本地未动 → 正常采纳远端（同工号双机场景）；
  - 远端与本地同时改了自己目录 → 显式报错拦截，本地工作区原样不动。
- `push`：只提交 `users/<我的工号>/`；工作区出现越界的**已跟踪**改动一律拒绝（越界的
  未跟踪文件仅 WARN 忽略）。
  - 落后 origin、或待推送历史越界（手动 merge 等）→ 先自动瘦身为「远端 + 仅自己目录
    净改动」的单提交再推，远端历史保持线性；
  - 工作区干净但本地领先（如手动提交/merge 后）→ 仍会正常推送，不再报「没有改动」。

## 6. 配置继承与引用

- **框架链（仅 local/示例）**：`configs/_configs.json` → `configs/<engine>/_configs.json` →
  场景目录各级 `_configs.json`；
- **用户链（workspace 唯一）**：只叠 `workspace/hub/users/<工号>/...` 同级链；
  **不读取仓库 `configs/` 下任何文件**；配置文件自身最后合并，永远最优先；
- **`extends`**：`"extends": "./base.json"`、`["@同事/python/basic/base.json", "./local.json"]`，
  支持字符串/列表（后者覆盖前者）、递归解析、环检测、限深 16；用户命名空间的
  extends 引用仓库 `configs/` 显式报错；基线合并后由派生文件覆盖；
- **`@工号/` 引用**：`--config @u2/python/basic/x.json`、`--config-dir @u2/python/basic`
  直接读 hub 中的共享配置；越界（`..`）显式拒绝；
- 只设置 `MC_CONFIGS_INHERIT_ROOT`（框架根）而不再提供用户根时，用户链禁用，
  遇到 `@` 引用显式报错——实例快照不得读取实时 hub。

## 7. `env.mooncake.sh`（手调面板）

- 归用户家目录；workspace 模式下不回落仓库模板；
- **运行时实时读取**，不进实例快照：改完对下一次 run 生效，不需要重建实例；
- 部署配置/场景配置则相反：实例创建瞬间冻结，之后改活 hub 不影响已建实例。

## 8. 实例快照

实例创建时把本次要读的配置冻结到快照（用户配置只冻结用户链与其 extends 基线、
k8s 模板；local 配置冻结 `configs/` 链）：

```
webui/data/instances/<iid>/files/workspace/hub/users/...    # 用户根（workspace 实例）
webui/data/instances/<iid>/files/configs/...                 # 仅 local 实例
```

运行期设置：

- `MC_CONFIGS_USERS_ROOT=<snapshot>/files/workspace/hub/users`（workspace 实例）
- `MC_CONFIGS_INHERIT_ROOT=<snapshot>/files/configs`（local 实例；workspace 实例的
  用户链不使用框架根）

`MC_INSTANCE_SNAPSHOT` 仍指向实例快照目录供审计。快照里没有用户目录时不设置
用户根（旧实例/旧布局兼容）。

## 9. 显式失败原则

缺文件、无 origin、自己目录与远端双向改动、待推送历史越界且无法瘦身、越界已跟踪改动、
越界引用、非法工号、路径/身份不一致，全部硬报错并给出下一步；不存在“猜一个默认值
继续跑”的静默回退。

## 10. WebUI 用户管理

WebUI 的配置视图不再只看当前机器绑定的工号，而是按「配置用户」选择：

- **local**：只显示框架 `configs/` 套件（兼容与示例）；未初始化 workspace 时默认。
- **<工号>**：只显示 `workspace/hub/users/<工号>/` 下的部署三件套与场景配置；
  自己和其他用户一视同仁（local 配置同时隐藏）。
- 初始化（`workspace/.user` 存在）后默认选自己（接口不带 `user=` 时也只返回该用户
  命名空间，不混入框架）；`local` 仍保留，显式选择即用框架三件套创建实例。

侧边栏「配置用户」下拉即切换视图；旁边的用户管理按钮：

| 状态 | 可执行操作 |
| --- | --- |
| 未初始化 | 填工号 + CodeHub URL（留空 = 本地 `git init`）→ 开始初始化；成功后自动切到该工号 |
| 已初始化 | 一键同步（结构化同步，别人目录跟随远端）/ 一键推送（只提交 `users/<工号>/`，缺省提交信息） |

配置维护页跟随所选用户：

- 选自己（或 local）：可正常新建/编辑/保存；
- 选其他用户：整页只读（隐藏新建/保存/校验，后端对 `users/<别人>/` 返回 403）。

实例创建请求带 `user` 字段（`local` 或工号），决定缺省部署三件套目录；实例快照
只冻结用户链与用户 k8s 模板（local 实例才冻结框架根），运行期不读活 hub、不读仓库
`configs/`。性能测试页与集群节点页的
cluster/global/profile 候选同样只来自所选用户。

对应 API：

```
GET  /api/workspace/status
POST /api/workspace/init    {user, remote?}
POST /api/workspace/sync
POST /api/workspace/push
GET  /api/configs?user=local|<工号>
```
