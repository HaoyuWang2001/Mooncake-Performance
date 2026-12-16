# Mooncake-Performance-Configs

Mooncake-Performance 的**配置中心仓**（CodeHub 内网）。只存放各工号自己的
运行配置；代码、schema、校验与脱敏模板仍在
[Mooncake-Performance](https://github.com/HaoyuWang2001/Mooncake-Performance)
仓库里。

## 目录约定

```
users/<工号>/
  _configs.json              # 可选：个人跨场景默认（深合并）
  env.mooncake.sh            # 手调面板（运行时实时读取，不进实例快照）
  _ssh/{cluster,global,profile}.json
  _k8s/{cluster,global,profile}.json
  python/{basic,pipeline}/*.json
  kvtest/{basic,pipeline}/*.json
README.md                    # 本文件（仓根只允许它）
```

- 场景配置必须镜像 `<engine>/<scenario>/` 布局；身份（engine/scenario）由
  路径钉死，与仓库 `configs/` 同语义。
- 部署三件套与 `env.mooncake.sh` 也放在 `users/<工号>/` 下：内网可见，
  团队内相互信任，不做权限管理。
- 没有 `shared/` 命名空间；需要复用就 `extends` 或 `@工号/` 引用。

## 怎么用

在 Mooncake-Performance 仓库根：

```bash
./mc-config init --user <工号> --remote <本仓 clone URL>
./mc-config sync
./mc-config push
./mc-config whoami
```

Windows 原生环境（PowerShell / cmd）把 `./mc-config` 换成 `python mc-config`
（或 `py mc-config`）；参数与 Linux/WSL 完全一致。`./mc-config` 的 shebang
仅在 Linux/WSL（以及 PATH 里有 `python3` 的 Git Bash）生效。

运行时：

```bash
python main.py --k8s --config @<工号>/python/basic/<name>.json
```

派生：

```json
{
  "extends": "@<同事工号>/python/basic/base.json",
  "duration": 120
}
```

`extends` 相对本文件目录或 `@工号/<路径>`，支持字符串/列表（后者覆盖前者），
递归解析、环检测、限深 16。

## 服务端约束

`hooks/pre-receive` 只做结构兜底：只允许写 `users/<单段工号>/`，JSON 必须
可解析，禁止符号链接/超大文件。CodeHub 不提供推送者身份，所以“只写自己”
由客户端 `mc-config push` 保证；请勿手动 `git push` 到别人的命名空间。

## 注意

- 不要把本仓内容复制回 Mooncake-Performance 仓库（那边只保留模板）。
- 三件套里的内网地址属于团队可见信息；不要放个人凭据/密钥。
- `env.mooncake.sh` 是手调面板：改了立即对下一次运行生效，不需要重建实例。
