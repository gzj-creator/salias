# Channel API 冻结基线

日期：2026-11-29（Asia/Shanghai）

本文件记录目标版本 `v6.2.1`（尚未打 tag）的 Channel API 兼容基线。打 tag 后它对应同名 tag，
是后续兼容比较的冻结真源。

机器可读冻结记录为 [channel-api-freeze.json](channel-api-freeze.json)，当前状态是
`v6_extras_removed_released`，发布 tag 为 `v6.2.1`（尚未打 tag）。API 语义基线来自 Phase 2 提交
`4e4789a7c890f8c42d1c418a0eb043d8d1ab3912` 及 v6.0.0 发布态更新；v6.2.0 仅因包版本元数据变化
重新冻结，公开 API 面未变化。文件哈希覆盖 42 个文件，聚合 SHA-256 为
`871a0e0560b8e687741b2cc55bc0ed2abfac935337f0e5fae27248d4e1fc9790`。

v6.2.1 的第一次重新冻结（代码简化工作流 W1）只因版本元数据切换为 6.2.1，公开 API 符号、
module 导出与 wire 协议没有变化。v6.2.1 发版前还会重新冻结，届时在此补充原因。

代码简化工作流 W3 的重新冻结原因是删除只由测试使用的进程内引擎（`hybrid_mpsc.hpp`、`hybrid_control.hpp`）并新增 `hybrid_detail.hpp`，公开 API 符号、module 导出与 wire 协议没有变化。

代码简化工作流 W4 的重新冻结原因是删除 `core/flow/` 层与 `core/ring/atomic_cell.hpp`，并新增 `core/channel/message.hpp`（`salias::Message` 的定义位置由 flow 改为 channel，类型由别名改为 `struct`），公开 API 符号、module 导出与 wire 协议 v15 没有变化。

代码简化工作流 W5 的重新冻结记录了 `PublishClaim` 删除两个未使用的私有成员函数后的行号变化，以及共享引擎构造期读取的调整。

## 冻结范围

- 逐 symbol 的 [公开 API 清单](channel-api-manifest.json)：30 core、0 compat、0 extras、23 removed。
- `src/salias/include/salias/**/*.hpp` 与安装到 `salias/core` 的 `src/core/**/*.hpp`。
- 核心 C++23 module interface；导出 29 个符号，extras module 导出为 0 且接口文件已删除。
- CMake target、install component、package config 和 `mcpp.toml` 导出面。
- 当前共享内存 wire protocol 版本 15；本冻结不修改协议。

## 校验与更新

`tools/check_channel_api.py` 在 manifest/module/文档检查之后校验冻结文件集合、逐文件 SHA-256、
聚合 digest、API/module 计数和 wire version。该检查已是
`salias_channel_api_documentation_check` CTest 的一部分。

只有经过评审的公开 API、安装/module 边界变更，或发版导致包版本元数据变化时，才允许重新生成。
仅因版本元数据重新生成时，必须保持 symbol、安装面和 module 面不变，并记录该边界：

```bash
python3 tools/check_channel_api.py --compiler /usr/bin/c++ --write-freeze
python3 tools/check_channel_api.py --compiler /usr/bin/c++
```

重新生成前必须确认 manifest 状态、迁移表、removed 契约和安装/module 消费均已同步；不能把
无关的头文件整理或未审阅的导出变化静默纳入基线。

## 发布边界

- `release_tag` 固定为目标版本 `v6.2.1`，尚未打 tag；打 tag 时 tag、release note 和冻结文件须指向
  同一发布提交。
- Phase 0 的仓库外使用证据仍未采集，对应审计复选框继续保持未完成，不能用本冻结基线推断外部使用情况。
- `v6.0.0` 的 Release、ASan/UBSan、TSan、安装、mcpp、shared-path、二进制与短时 benchmark 发布门禁
  均已完成；`v6.2.0` 作为示例/文档版本完成 Release CTest、ASan/UBSan 示例测试和 API/freeze 复核。
  仓库外使用证据仍是独立阻塞项，不影响本次由负责人批准的源码删除。
- 后续任何公开 API 或安装/module 边界变化都必须另立版本并重新评审、重新冻结。
