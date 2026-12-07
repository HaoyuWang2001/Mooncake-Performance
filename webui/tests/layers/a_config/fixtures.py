"""A 层输入夹具（L1 填充）。

L1 将实现 ``make_configs_tree(tmp, spec)``：在 tmp_path 内构造
``configs/<engine>/<scenario>/`` 合成树（含 ``_configs.json`` 祖先链、
外部配置、废弃键等变体），与仓库真实配置解耦。
"""
