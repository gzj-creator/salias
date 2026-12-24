# v8.1.0 公共接口基线

2026-12-24。`main` 的基准提交为 `b10f11d`。
[接口清单](channel-api-manifest.json)记录 41 个核心名称、36 个已删除名称，
兼容别名和 extras 均为 0。[模块](../../src/salias.cppm)导出同一组 41 个核心名称。

[冻结记录](channel-api-freeze.json)涵盖 67 个文件，包括核心和公共头、模块接口、清单及
mcpp 包配置。聚合 SHA-256 为
`1678238da4e795e90bc6e8662abb23b00ae95d77e9794374e318cb0ab0e96616`。
`basis_commit` 记录本次接口改动的起点。

可靠通道控制段为 v18，Latest 为 v2，固定通道为 v3。协议版本独立于业务 schema 版本。
[迁移表](../migration/channel-api-convergence.md)列出已移除入口、签名变化和重建顺序。

## 复核

```bash
python3 tools/check_channel_api.py
mcpp test --strict
python3 tools/check_mcpp.py
bash checks/package.sh
```

检查器核对声明位置、模块导出、包版本、协议、迁移说明和各文件哈希。
它先确认伞头可编译，再用 44 项负向编译验证已删除的入口和头文件不可用。
发版时同步更新 `mcpp.toml` 的 `version`、接口清单的 `baseline_version`、
`tools/check_channel_api.py` 的 `FREEZE_RELEASE_TAG` 和 README 中的版本。审核接口变更并更新清单与迁移文档后，
用 `python3 tools/check_channel_api.py --write-freeze` 生成新记录，同步本文的版本、基准提交与聚合哈希，
随后再运行一次普通检查。
