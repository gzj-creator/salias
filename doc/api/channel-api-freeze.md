# v7.0.0 公共接口基线

2026-12-16。从 `v6.2.1` 的提交 `b4ed95d` 整合，状态为 `v7_unified_endpoints`。
[接口清单](channel-api-manifest.json)记录 20 个核心名称、34 个已删除名称，
兼容别名和 extras 均为 0。[模块](../../src/salias.cppm)导出同一组 20 个核心名称。

[冻结记录](channel-api-freeze.json)涵盖 39 个文件，包括核心和公共头、模块接口、清单及
mcpp 包配置。聚合 SHA-256 为
`583c9368b0126807e9f94ce026f5f5d98962a0f4470dcad99667abc2ce97f33a`。
`basis_commit` 记录生成时的父提交，发布树以对应标签中的文件摘要为准。

通用与 Latest 控制段为 v16，固定控制段仍为 v1。协议版本独立于业务 schema 版本。
[迁移表](../migration/channel-api-convergence.md)列出已移除入口、签名变化和重建顺序。

## 复核

```bash
python3 tools/check_channel_api.py
mcpp test --strict
python3 tools/check_mcpp.py
bash checks/package.sh
```

检查器核对声明位置、模块导出、包版本、协议、迁移说明和各文件哈希。
它先确认伞头可编译，再用 41 项负向编译验证已删除的类型和头文件不可用。
审核接口变更并更新清单与迁移文档后，才用 `python3 tools/check_channel_api.py --write-freeze`
生成新记录，随后再运行一次普通检查。
