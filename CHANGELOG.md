# Changelog

## Maintenance Notes

This file records user-facing and engineering-significant changes before they
are released.

- Keep pending local commits under `## [Unreleased]`.
- When creating a release tag, move relevant entries into a version section
  formatted as `## [vX.Y.Z] - YYYY-MM-DD`.
- Group changes by `Added`, `Changed`, `Fixed`, `Docs`, or similar sections.
- Prefer concise behavioral summaries over mechanical file lists.
- Use major for breaking or large changes, minor for new capabilities, and patch
  for fixes; update this file before committing and collect changes since the
  previous tag when releasing.

## [Unreleased]

## [v9.0.0] - 2026-12-31

### Changed (Breaking)

- **统一旁路桥接接口**：移除 `salias::UdpEgressBridge` 与 `salias::UdpIngressBridge`，收敛为单一非模板句柄类 `salias::ChannelBridge`，通过 `ChannelBridge::attach<Mode, Schema>(shm_name, BridgeConfig)` 统一挂载具名 SHM 通道，并新增 `salias::BridgeConfig` 收拢桥接参数。
- **自解释桥接方向枚举**：新增 `enum class salias::BridgeDirection : std::uint8_t { LocalToRemote = 0, RemoteToLocal = 1 }`，替换 `BothConfig::ingress` 布尔字段，统一 `Transport::Both` 与 `ChannelBridge` 的方向语义。

## [v8.2.0] - 2026-12-30

### Added

- UDP 传输新增同进程多 `channel_id` 共享单 Socket 多路复用（`UdpConfig::share_socket`）与 `UdpTuningOptions` 协议/内核参数化微调能力，优化 MultiUnicast 共享 `iovec` 扇出批量发包。
- `Mapping` 新增只读观测接口 `native_handle()`；新增 `AGENTS.md` 固化运行期零异常、C++20 公开头纯净度与验证门禁约定。

### Changed

- 强化全部公开接口（`Channel`、`FixedChannel`、`LatestChannel`、`Publisher`、`Subscriber` 及 UDP/Both 桥接外观）的 `noexcept` 边界与异常消化处理。
- 全仓 C++ 代码与 `.clang-format` 统一为 4 空格缩进（`AccessModifierOffset: -4`、`NamespaceIndentation: None`），并统一公共 API 头文件的中文 Doxygen 注释风格。

### Fixed

- 加固 UDP 传输边界条件：完整校验 `RESET` 错误码枚举范围（含 SPSC/SPMC TX 与 RX 端）、独立维护 `RemoteConsumerTable` 预注册端点表防止槽位复用误判、未连接通配目标 `0.0.0.0:port` 握手后锁定真实对端 IP、拒绝 `Unicast + num_consumers > 1` 非法配置、组播接收保留非回环单播 `local_bind` 作为入组接口、精确区分严格模式预注册成员驱逐、`HELLO`/`GAP` 流位置防上溢及握手超时基准解耦。
- 修复公共底层边界与 macOS 兼容性：`Expected::Storage` 保留平凡移动语义、`ring_layout` 空指针校验、`cpu_relax` 非 x86/ARM 回退、`futex_waitv` 去重冲突立即唤醒与 `FUTEX_32` 宏保护、macOS `mkostemp(O_CLOEXEC)` 及环回测试异步等待。

## [v8.1.0] - 2026-12-24

### Added

- `Channel`、`FixedChannel` 和 `LatestChannel` 的具名共享内存新增 `salias::ShmLifetime`。默认 `Scoped` 随创建方最后一个句柄释放。`Persistent` 允许发布进程重启后接管原通道，已有订阅者可继续读取。
- 新增 `open_or_create` 和 `unlink`，分别用于创建或复用配置一致的通道、显式移除持久实例。`Transport::Both` 仅持久化本机共享内存，桥重启后仍需重建 UDP 会话。
- 持久可靠通道在确认写者退出后保留已提交的消息，回收未提交的尾部或跳过序号缺口。多写者 Ordered 在新建或接管发布端时复用当前全局序号和游标选择位，减少首次预留的 CAS 重试。

### Fixed

- `Scoped` 下，纯 IPC 与 Both 入站桥混用 `open_or_create` 会返回 `BadConfig`。本机进程仍可用 `Transport::Ipc` 的 `connect(name)` 连接桥接通道。
- `FixedChannel` 的 `connect` 和 `open_or_create` 在拓扑不符时统一返回 `BadConfig`，即使环大小和参与者数量相同。

### Upgrade

- 请统一重编库、模块和下游应用。从 v8.0.x 升级时，请排空并重建旧版 `Channel` 的 Both 桥接通道和非 SPSC 的 `FixedChannel`。详见[迁移说明](doc/migration/channel-api-convergence.md)。

## [v8.0.1] - 2026-12-23

### Fixed

- `src/ipc/channel.cpp` 改用 C++20 兼容的显式空值检查，解决 EL9 GCC 11.4 的 libstdc++ 缺少 `std::optional::transform` 导致的编译问题。公共接口和共享内存协议保持不变。

## [v8.0.0] - 2026-12-23

### Breaking changes

- `Channel` 共享内存控制段升至 v18，`FixedChannel` 升至 v3，独立的 `LatestChannel` 使用 v2。升级前请排空消息、停止旧进程，按[迁移表](doc/migration/channel-api-convergence.md)清理旧段，统一重编并重建通道。
- `LatestChannel` 替代 `LatestMpmcChannel`，定长容量按槽数配置，变长消息通过调用方缓冲区读取。需要可靠交付或 TTL 时使用 `Channel`。
- `Result<T>` 采用库内 `Expected`，支持 C++20 头文件调用方链接同版本的 C++23 静态库。

### Added

- `Channel` 和 `FixedChannel` 支持 UDP 单播、组播、多单播及接收端口分片。Both 桥可由专用线程、调用方或外部进程驱动。
- 具名共享内存支持权限配置、创建者身份校验和失效实例重建。

### Fixed

- 修复 UDP 握手重试、乱序 READY 和 NAK 误断连、小窗口成员加入时的预留帧检查，以及 Both 入站桥会话重置时的尾帧丢失。
- 修复共享内存订阅注册、等待唤醒和进程存活探测问题，避免创建共享段时临时修改进程的 `umask`。

## [v7.0.0] - 2026-12-16

### Breaking changes

- 通用 Channel 和 LatestMpmcChannel 的共享内存控制段由 v15 升至 v16，增加发布协议字段并使用发布槽占用位图。混连返回 `VersionMismatch`。请排空消息、停止旧进程，统一重编并重建通道。FixedChannel 控制段仍为 v1，本地端点和接口需要重编。
- 发布端、订阅端统一返回 `Result`，移除 `try_subscriber` 和 10 个按模式展开的端点别名。用 `send`、`send_for`、`send_batch`、`send_batch_for` 替代 `offer` 系列。单条发送与提交返回 `Result<void>`，类型化发送要求准确的消息类型。
- 轮询统一为 `poll(handler)` 或 `poll<Chunk, MaxMessages>(handler)`，删除运行时上限和回调上下文签名。移除重复的模式、水位和固定槽配置。固定槽只有多个参与者的一侧传索引。丢旧检查和跳读仅在 Latest 提供。
- 构建、测试、打包、示例和 IPC 对照统一使用 mcpp。移除旧构建文件、安装导出和独立构建脚本。测试迁至 `tests/`，下游和模块检查位于 `checks/`。

### Added

- 通用可靠通道新增 `Profile::Throughput` 和 `Profile::LowLatency`。创建端选择，连接端自动采用。默认按提交尾位置批读，低延迟按原子帧头读取，默认在途窗口最多 8 KiB。两种默认轮询上限分别为 32 和 8。
- 增加 `try_publish` 同步填写与自动提交、类型化轮询、有效窗口查询和发布槽耗尽错误 `NoPublisherSlots`。手动预留仍可延后提交。

### Changed and fixed

- FIFO 在同一环内批量推进读位置，Ordered 按全局序号跨环取消息。按块归还空间，复读慢订阅者进度以减少短暂背压期间的进程探测。乱序提交改用环内完成标记，缺口补齐后才交付连续前缀。
- 正常提交后回收发布槽，接替者沿用现有进度。固定槽直接持有端点游标，校验预留归属，避免回调期间嵌套读取提前归还槽位。
- 校验映射文件长度、大页参数和类型化窗口。修复创建失败时的清理、同名通道重建和 fork 后子进程误清理创建者资源的问题。

### Verification and docs

- 增加协议与窗口、端点交接、乱序提交、批次、回绕、映射和接口删除测试。新增独立消费、压力场景、四拓扑逐字节校验与版本对照。
- [接口与协议迁移](doc/migration/channel-api-convergence.md) · [性能与局限](doc/v7-integration.md) · [实测数据](doc/benchmarks/2026-12-16/README.md)。

## [v6.2.1] - 2026-11-29

### Added

- 新增代码简化的验证工具 `tools/disasm_check/`：`disasm_compare.py` 用去掉 LTO 的 Release 选项分别编译
  v6.2.0 基线树与当前树的对比编译单元（`channel.cpp`、`fixed_channel.cpp`、`magic_ring.cpp` 与探针
  `probe_tu.cpp`），逐函数比较归一化后的反汇编，clang 下另比较热路径结构体布局；`frozen_body_check.py`
  逐字比较冻结函数体与热路径结构体的数据成员；两者共用冻结清单与机械改名表 `frozen_functions.txt`。
- 新增 `bench/throughput_compare.py`：按 before、after、after、before 的顺序运行
  `salias_fast_ring_compare` 与 `salias_fixed_channel_poll_compare`，换算为每条消息的 ns，并与
  `bench/compare.py` 的结果一起按中位数和相对门槛（默认 1.03）汇总。
- 补充 v6.2.1 的 Linux CTest、反汇编与 mcpp 验收结果。[验收摘要](doc/benchmarks/2026-11-28-v6.2.1-simplification/README.md)。
- 新增 `test/api/layout_contract_test.cpp`（`salias_layout_contract_test` 布局断言），以编译期断言固定 `salias::Message`
  的大小、对齐与成员偏移，并固定 `PublishClaim<FifoMpsc>` 的大小；编入 `salias_api_tests`，没有单独的目标。

### Changed

- CMake、vcpkg、mcpp 与 README 包版本统一为 `6.2.1`，API manifest 与 freeze 绑定 `v6.2.1`。
  公开 API 符号、module 导出与共享内存 wire protocol v15 不变，冻结状态与 extras 删除 tag `v6.0.0` 不变。
- 把 `Order` 与 `hybrid_detail` 辅助函数移到新头文件 `src/core/channel/hybrid_detail.hpp`，共享引擎改为包含该头文件。
  函数体逐字不变，冻结函数体与结构体布局比对为 0 差异。
- `salias::Message` 由 `flow::Message` 的别名改为独立结构体，定义在新头文件 `src/core/channel/message.hpp`；
  `Claim`、`BatchClaim` 与 `ClaimResult` 改为定义在 `salias::channel` 中。`Message`、`Claim`、`BatchClaim`
  的布局与冻结函数体比对不变。公开接口不变。
- 因删除内部头文件，安装的头文件集合随之变化：`flow/*` 与 `ring/atomic_cell.hpp` 不再安装，新增 `channel/message.hpp`。
- 共享引擎的构造函数共用共享位置与序列号的 acquire 读取逻辑。
- 通用通道与 `FixedChannel` 共用私有的共享内存命名、大页标志和文件描述符操作。

### Removed

- 删除只被测试使用的进程内引擎 `HybridMpscChannel` 与 `HybridSharedControl`（`hybrid_mpsc.hpp`、`hybrid_control.hpp`），
  以及它的测试 `HybridMpscChannelTest`（20 个用例）。相关覆盖迁至公开 Channel API 和共享引擎测试。
- 删除 `batch_length_contract_test.cpp` 中的 `local_roundtrip()`，其覆盖由同文件的 `ipc_roundtrip` 承担。
- 公开 API、共享内存 wire 协议与共享引擎的行为不变，被删除的头文件不在公开 API 中。
- 删除内部 flow 层 `src/core/flow/` 下的 `consumer`、`producer`、`position`、`error` 头文件与 `consumer.cpp`、
  `producer.cpp`，以及 `src/core/ring/atomic_cell.hpp`。这些头文件不在公开 API 中，公开 API 不变。
- 删除 flow 层的测试 `SpscFlowTest`（4 个用例）、`AtomicCellTest`（1 个用例）与 `salias_flow_tests` 目标，
  以及 `bench/hotpath_ab.cpp` 中的 L3 基准用例 `l3_spsc_xthread` 与 `l3_spsc_roundtrip`。
- 删除共享引擎中没有调用者的计数、消费者校验与通知快照函数，以及 `PublishClaim` 中两个未使用的私有成员函数。

### Tests

- 新增 4 个公开 API 用例：`OrderedMpsc` 跨 producer 的序列号空洞、128 MiB 窗口的 `BadConfig` 拒绝（附 64 MiB 对照）、
  `offer_batch` 分配的连续全局序列号，以及 `FifoMpsc` 环绕复用同一槽位时不暴露上一轮的已提交帧。
- 新增 1 个共享引擎用例：`needs_wake()` 为 false 时 commit 不更新等待字；为 true 且策略没有 `activate()` 时只更新等待字，不调用 `wake()`。
- `FrameSequenceTest` 从 `salias_channel_tests` 移到 `salias_frame_tests`（`test/frame/codec_test.cpp`），用例内容不变。
- 新增共享内存对象名、大页路径和标志、映射尺寸的测试。
- 新增通用通道和 `FixedChannel` 控制段的布局断言，以及通用通道的控制段默认值测试。

### Docs

- API 冻结与迁移文档更新到 `v6.2.1`。使用公开 API 的下游可以用新版头文件重新编译原有调用。
  直接引用已删除内部头文件的代码需要调整 include。[API 冻结记录](doc/api/channel-api-freeze.md)。
- 删除 flow 层与 `salias::Message` 改为结构体后，`doc/api/channel-api-manifest.json` 与
  `doc/api/channel-api-freeze.{json,md}` 重新绑定；冻结文件由 46 个变为 42 个。

## [v6.2.0] - 2026-11-02

### Added

- 新增按公开 `Mode` 覆盖的通用 `Channel` 示例：`FifoMpsc`、`OrderedMpsc`、`FifoMpmc`、
  `OrderedMpmc`、`LatestMpmc`，并保留跨进程 FIFO MPSC 发布/订阅双程序。
- 新增 `FixedChannel` 四种固定槽拓扑示例，分别对应 `FastSpscRing`、`FastMpscRing`、
  `FastSpmcRing`、`FastMpmcRing`，覆盖身份、fanout、lane 内 FIFO、背压和零拷贝 claim 用法。

### Changed

- 将 `example/` 按使用方式收拢为 `simple/` 与 `concurrency/`：`simple/` 保留通用 `Channel`
  的 FIFO、Ordered、FifoMpmc、Latest 和跨进程 MPSC 示例，`concurrency/` 按 SPSC、MPSC、SPMC、MPMC
  四种拓扑展示 `FixedChannel` 与对应 `Fast*Ring`；新增分组 README，并在每个示例中补充适用
  场景、语义边界和错误处理注释。
- CMake、vcpkg、mcpp 与 README 包版本统一为 `6.2.0`；API manifest/freeze 重新绑定
  `v6.2.0`，公开 API、数据面和共享内存 wire protocol 保持 v15 不变。

### Docs

- `simple/` 按完整 `Mode` 命名，`concurrency/` 按完整 `FixedTopology` 命名；两组 README 补充
  场景选择表、运行命令、预期输出，以及 Latest/Ordered 不提供 SPSC/SPMC 独立类型的原因和替代配置。

### Tests

- Release CTest 30/30、Release/ASan/UBSan 示例测试 10/10、Channel API/freeze 检查通过。

## [v6.1.0] - 2026-11-02

### Added

- 在 `v6.0.0` 上复跑 SPSC/MPSC/SPMC/MPMC、64/256 B、1 轮预热 + 5 轮正式 ABBA 的 Salias/Aeron 对比；Fast 与同协议 FIFO 各 240 次正式运行全部启用全文校验，8/8 吞吐与 attempt p50/p99 门禁通过。证据见 `doc/benchmarks/2026-11-02-v6-aeron/`。

### Changed

- CMake、vcpkg、mcpp 与 README 包版本统一为 `6.1.0`；本次仅发布文档、性能证据、版本与 API 冻结元数据，不修改库源码、公共 API、数据面或共享内存 wire protocol，协议保持 v15。
- API manifest/freeze 重新绑定 `v6.1.0`；`tools/check_channel_api.py` 分离 extras 删除 tag（`v6.0.0`）与当前冻结 release tag（`v6.1.0`），公开 API 面不变。

### Docs

- 将 `docs/release_note.md` 合并到 `doc/release_note.md`，保留 v1.0.0、v1.1.0 与 v1.2.0–v6.0.0 的完整版本节，并删除独立 `docs/` 目录；同步更新性能报告、README、工具说明和历史引用。
- 更新性能总览与 README 的当前对比数据为 2026-11-02 `v6.0.0` 复跑结果，2026-10-29 数据保留为历史对照。

## [v6.0.0] - 2026-10-31

### Changed

- **Breaking source and packaging change**：永久移除 `salias::extras` 以及 `LatestByKey`、Priority 和进程内 `Ringbuffer` 能力，不提供兼容 namespace、转发头、CMake target/component 或 C++23 module。应用需要自行迁移或重新设计这些场景。
- 删除仅供 Priority Adaptive 等待使用的私有 Subscriber 桥，以及仅供 LatestByKey 使用的 `Error::CapacityExceeded`、`Error::SequenceExhausted` 名称；保留枚举数值空洞 10/11，剩余错误码值不变。
- CMake、vcpkg 和 mcpp 包版本统一为 `6.0.0`，发布 tag 为 `v6.0.0`；wire protocol 保持 v15。

### Removed

- 删除 extras umbrella/specialized headers、`src/salias_extras.cppm`、`salias_extras` 静态库与 `extras` install component，安装面只保留核心 target 和 `core` component。
- 删除 LatestByKey、Priority、Ringbuffer 的专项测试、安装消费者和 benchmark；mcpp/header/install consumer 与 channel stress benchmark 迁移为 core-only。
- `removed_api_contract_test` 和安装消费检查改为反向锁定 extras 头、符号、archive 与 CMake fragment 均不再存在。

### Docs

- README、L7/L1 API、仓库内使用矩阵与迁移表收敛为三个核心入口，九类 extras 规范符号统一标记为 removed 且无替代入口；README 同时保留四个 v5 raw 别名和集中迁移说明。
- 机器可读 API manifest 更新为 30 core、0 compat、0 extras、23 removed；API freeze 覆盖 47 个文件，状态为 `v6_extras_removed_released`，对应 tag `v6.0.0`。
- `tools/check_channel_api.py` 删除对已移除 extras umbrella/module 的读取，新增 22 个旧类型名和 8 个旧 header 的真实编译失败检查，并锁定 extras target/component/archive/fragment 均不存在。

### Tests

- Release CTest 23/23、ASan/UBSan CTest 22/22、TSan CTest 22/22 通过，覆盖 v6 版本一致性、removed API 契约、安装消费和 API 文档检查；mcpp core module、5 模式 module/header 消费及两套 shared-path consumer 通过。
- `v5.0.0` 与当前树同参数非 LTO 构建的 core archive external symbol 集合均为 25 个且一致；公共归档新增 0 个、移除 23 个由 extras/adaptive 路径不再实例化的私有或传递 symbol。固定槽 benchmark 二进制逐字节相同，`salias_ipc_compare` 的代码与数据段相同；短时 benchmark 共全量校验 104M 条消息，未以此宣称性能改善或退化。

### Compatibility

- 通用 `Channel` 与 `FixedChannel` 数据面未合并，`Fast*Ring` 未重命名，共享内存 wire protocol 仍为 v15；本次源码/打包删除不要求重建既有共享通道。

## [v5.0.0] - 2026-10-31

### Changed

- **Breaking source change**：删除四个 raw `*Channel` 快捷别名，统一使用 `Channel<Mode>`；源码迁移要求重新编译，但共享内存 wire protocol 和通道版本保持 15，不要求重建既有共享通道。
- latest fanout 收敛为唯一入口 `LatestMpmcChannel<Capacity, HighWatermarkPercent[, Schema]>`：直接 `Channel<Mode::LatestMpmc>` 的 `create()`/`connect()` 由编译期约束关闭，底层 Channel 数据面继续由 wrapper 使用。
- `LatestMpmcChannel` 增加可选 schema 参数，typed latest 继续校验 schema ID、版本和 payload 大小；raw/typed 两种 payload 模式共享相同的静态容量、水位、背压、订阅策略和故障语义。
- 通用 `Channel` 与 `FixedChannel` 继续使用独立数据面，未合并模板或热路径；`Fast*Ring` 到 `SpscRing`/`MpscRing`/`SpmcRing`/`MpmcRing` 的最终重命名仍由 Fast Ring 计划控制。

### Added

- 新增独立 `salias::extras` 边界：`salias::extras` CMake target、可拆装的 `core` / `extras` install components，以及 `import salias.extras;` module。LatestByKey、Priority 和 Ringbuffer 是可选能力，不进入核心快速入口。
- LatestByKey、Priority 和 Ringbuffer 的规范能力完整保留在 `<salias/extras/*.hpp>`、`salias::extras` 和 `import salias.extras;`；核心 `<salias/salias.hpp>`、`import salias;` 与 `libsalias.a` 不再包含 extras 依赖。

### Removed

- 删除九个顶层 extras 别名和三个旧 extras 转发头；LatestByKey、Priority 和 Ringbuffer 的规范能力未删除。
- 删除直接 `Channel<Mode::LatestMpmc>` 的公开创建/连接路径，保留其底层数据面供 `LatestMpmcChannel` 使用。

### Tests

- API、poll、allocation、安装消费者和 mcpp module/header 消费迁移到唯一 latest 与规范 extras 入口；新增直接 Channel 工厂不可调用、typed wrapper 静态配置/schema 校验、raw/typed 跨消费面和 removed API 反向契约验证。
- core-only 安装验证不包含 extras 头、归档或 import target；extras 独立安装验证 LatestByKey 跨进程收发、Priority 失败语义和 Ringbuffer 丢旧行为，并反向断言三个旧转发头未安装。
- Release CTest 26/26、ASan/UBSan CTest 25/25、TSan CTest 25/25、`salias_install_consumer`、mcpp core-only/core+extras module 消费、`test_mcpp_import` 与两个独立 shared-path consumer 均通过。
- removed 门禁对 13 个旧类型和 3 个旧 include 执行 16 次真实编译失败检查；以 `c898a6c` 为基线的同参数非 LTO 构建中，核心/extras 归档及三个数据面对象逐字节相同。
- `v4.1.0` 与 Phase 4 当前树的固定槽、通用 Channel benchmark 可执行文件逐字节相同；5 组 ABBA、每 case 每臂 10 次正式运行全部通过全量 payload 校验。吞吐、planned p50/p99 原始结果与脚本保存在 `doc/benchmarks/2026-10-31-channel-api-abba/`。

### Docs

- README、L7/L1 API、仓库内使用矩阵、迁移/回滚表和机器可读 API manifest 同步 latest 唯一入口、extras 边界和 removed 入口；manifest 记录 30 core、0 compat、9 extras、14 removed，core module 29 个符号、extras module 9 个符号。
- 发布基线改为 `post_phase4_released`，绑定 `v5.0.0`、53 个公开/安装文件和聚合 SHA-256；`tools/check_channel_api.py` 自动校验逐文件哈希、文件集合、API/module 计数和 wire 版本。
- 按本轮接口收敛边界，不检查仓库外源码消费方，也不将其使用量或迁移成本作为发布门禁；Phase 0 外部证据继续保持未完成，不能解释为全局零使用。

## [v4.1.0] - 2026-10-30

### Added

- 新增 `FastSpscRing`、`FastSpmcRing`、`FastMpscRing`、`FastMpmcRing` 固定槽跨进程候选实现，覆盖固定 payload、固定参与者、可靠背压、独立 producer lane、独立 consumer cursor 和批量消费游标释放。
- 新增 schema-bound `FixedChannel` 及安装消费验证；固定参与者、固定消息布局和共享段身份/版本校验不改变通用 `Channel` 的 Ordered、Latest、TTL、动态订阅和恢复语义。
- 新增 Fast Ring 四拓扑吞吐/延迟客户端与开发门禁脚本，支持 ABBA 配对、分组、全文校验、协议一致性和独占 Aeron driver 检查。
- 新增 `Schema<T, Id, Version>` 编译期辅助模板：schema ID/version 仍是必填显式模板参数，辅助类型无数据成员、无运行时路径，不改变 wire 布局或连接校验。

### Changed

- 扩展 Salias/Aeron 四拓扑 runner 与三个 benchmark 客户端，统一支持 `--groups`、`--rounds`、`--verify full` 和专用 driver 门禁；性能轮现在逐字节校验 payload、producer 身份、每 producer 序号、顺序和重复。
- 新增 1 轮预热 + 5 轮正式全文校验开发矩阵：Fast 对 Aeron 吞吐为 1.31x–5.02x，对同协议 FIFO 为 1.48x–16.31x，attempt p50/p99 在 8/8 单元通过；MPMC p99.9 仍未全面领先，最终 6×20 ABBA 重命名门禁保持未通过。
- `FixedSubscriber::poll()` 改为先复制消息、`release(false)` 推进本地位置、handler 返回后在批次结束或 ring 暂时为空时统一刷新 consumer cursor；单条 `try_recv_copy()` 仍立即发布，SPSC 64 B 饱和吞吐由 8.20 提升到 40.03 Mmsg/s，配对中位数 4.84x，但不宣称延迟改善。
- Channel API 主教程统一到 `Channel<Mode, Schema>`、`FixedChannel` 和 `LatestMpmcChannel` 三个核心入口；raw/typed 明示为同一通用 Channel 的 payload 模式，示例、benchmark 和主测试迁移到规范写法。
- `FifoMpscChannel`、`FifoMpmcChannel`、`OrderedMpscChannel`、`OrderedMpmcChannel` 标记为 `[[deprecated]]` 兼容别名，继续保留到至少 5.0；直接 `Channel<Mode::LatestMpmc>` 标为 compat，raw latest 主推 `LatestMpmcChannel`，typed latest 留待 Phase 2 决策。
- CMake、vcpkg、mcpp 和 README 包版本统一为 `4.1.0`；本版不修改共享内存 wire protocol，不升级通道版本，也不执行 `Fast*Ring` 最终重命名或主版本删除。

### Tests

- 新增 Fast Ring 单环、跨进程四拓扑、慢订阅者背压、回绕和完整 payload 测试，以及固定 Ring 门禁的失败路径单元测试。
- 新增批量 poll 的批末 cursor 回收测试，并覆盖 MPSC 多 producer lane、SPMC/MPMC fanout 的脏 cursor 刷新与最慢订阅者背压。
- 新增四个 raw 别名的同型兼容测试、`Schema<T, Id, Version>` typed Channel roundtrip 测试，以及文档/API 清单一致性检查；兼容测试显式屏蔽弃用告警，规范代码路径不再引用旧别名。
- Release 构建与 CTest 25/25、ASan/UBSan CTest 24/24 通过，包含 `salias_install_consumer`；mcpp 离线 Release 模块/头文件混合消费、`test_mcpp_import` 和两个独立 shared-path 消费者均通过。

### Tools

- 新增四拓扑 Salias/Aeron 对比 runner，统一覆盖 SPSC、MPSC、SPMC、MPMC 的吞吐及 attempt/planned 延迟测量，校验资源边界、消息计数和订阅者结果，并生成可复核的聚合、环境信息、冻结 runner 与 SHA-256 清单。
- 增加 runner 的合成单元测试，覆盖拓扑与 CPU 布局、计数预期、最慢订阅者聚合和预热排除。
- 新增 `FixedChannel` 逐条接收与批量 poll 的吞吐/开环延迟对比工具，支持 ABBA 复现、attempt/planned 百分位、poll 窗口和全文校验。
- 新增 `tools/check_channel_api.py` 文档门禁：校验可检索 API manifest 的状态、代码位置、替代入口、header/module 导出集合、README 快速开始禁入项和版本一致性。

### Docs

- 建立 Channel API 收敛 Phase 0 基线：新增仓库内 test/bench/example/install/mcpp 使用矩阵，并采集四个同工作区下游仓库的源码快照；确认其仍引用 raw 别名，未检索到 `LatestByKey`、Priority 或 Ringbuffer 引用，但完整外部用户清单、包消费遥测、迁移成本和负责人签署仍未闭合，相关删除门禁保持未完成。
- 建立机器可读 API manifest 与兼容迁移说明，冻结 core/compat/extras 状态、代码位置、替代入口及 4.1/5.0 两阶段弃用策略；README 快速开始和 L7 API 不再并列主推兼容入口。
- 归档 v4.0.1 四拓扑正式对比证据，更新 README、最终性能报告与 Aeron 工具说明。结果明确 SPSC/SPMC 吞吐差距、MPSC 接近持平、MPMC 核共享边界及延迟尾部限制，不与历史拓扑或版本数据拼接。
- 新增固定槽 Ring 与 Aeron 架构分析、Fast Ring 性能替换计划和全文校验开发验收证据；区分四拓扑 ring 热路径结果与 SPSC 产品 API 批量 cursor 结果。
- 归档 SPSC 64 B 产品 API 的 10 组 ABBA：批量 cursor 吞吐提升 4.84x，attempt p50/p99 配对中位数为 1.06x/1.03x，明确不把吞吐收益扩大为延迟改善。

## [v4.0.1] - 2026-10-25

### Fixed

- 连接具名共享通道时先用 `fstat()` 校验控制段大小，避免创建端 `shm_open()` 与 `ftruncate()` 之间的零长度窗口触发 `SIGBUS`；未达到固定大小返回可重试的 `NotFound`，查询状态失败返回 `PlatformFail`，两种失败均关闭文件描述符。
- 增加零长度控制段连接回归测试。公共 claim API、消息布局及共享通道 v15 协议不变，已有 v4 调用点无需迁移；下游需重新构建、部署才能获得修复。

### Docs

- 归档已有的第三次 v4.0.0 三臂 A/B 报告、分析 JSON 和实验清单，同步 API、性能报告及迁移计划。64 B claim API 的 S/B 比为 1.245886，仍判 `INCONCLUSIVE`；组合收益和历史数据不代表 v4.0.1 已重跑压测或通过 HFT 长尾门禁。
- CMake、mcpp、vcpkg 与 README 的当前包版本统一为 4.0.1。

## [v4.0.0] - 2026-10-22

### Release Decision

- 用户确认两次正式压测均有效，只是未达到理论收益值，并明确批准发布 v4.0.0。两次三臂 A/B 的 64 B claim API 收益为 +25.88%/+23.84%，256 B 为 +28.17%/+29.07%，均为 p=0.002165、6/6 组同向；第二次 64 B 未达到预注册 1.25 门槛，判定为 INCONCLUSIVE。本次发布记录稳定正向收益，但不宣称吞吐 GO 已复现、延迟非劣或 HFT 长尾门禁通过。

### Changed

- **不兼容的零拷贝 claim API 变更**：`PublishClaim` 不再持有 `shared_ptr<PublisherEndpoint>`，仅保存预留位置和发布端身份；`claim.commit()` 已移除，改由 `publisher.commit(std::move(claim))` 提交。Publisher 在提交时校验 claim 归属，跨 Publisher 提交在调试构建断言、发布构建拒绝；同一 Publisher 的副本仍可提交。未提交 claim 在调试构建析构时断言。旧代码必须迁移，schema-bound claim 同步改用 typed Publisher 的 `commit()`。
- 新增 claim API v4 契约测试，覆盖 raw/schema-bound 提交、移动后提交、同一 Publisher 副本提交、跨 Publisher 拒绝和未提交可见性；示例、mcpp 测试、Aeron/HFT 工具全部迁移到新提交方式。
- 发布路径改用非对称屏障：具名共享通道协议升级到 v15，在既有填充区新增一字节 `claim_fence_protocol`（控制段尺寸与热字段偏移不变，旧通道返回 `VersionMismatch` 需重建）。协议取 `1` 时 `Tx::claim` / `claim_batch` 只保留编译器屏障，完整屏障移到订阅者注册、注销与首轮阻塞接收的通知激活路径，由 `membarrier(GLOBAL_EXPEDITED)` 送达到已注册的发布进程；注册握手、动态订阅、代际回收、最慢订阅者背压、TTL 与借用期语义全部不变。发布进程在创建首个 Publisher 时自行注册，注册失败或平台不支持时该进程退回原有 seq_cst 路径；`SALIAS_DISABLE_ASYMMETRIC_FENCE=1` 可让新建通道退回 seq_cst。注册端在 heavy fence 失败时 fail closed（注册报 `PlatformFail`、注销放弃清理、通知激活退回轮询），不会在缺失屏障时读写 `claim_active`。

### Tools

- 新增 claim API v4 三臂 A/B 构建、正式吞吐/延迟 runner 和独立分析器；B=v3.0.0、S=v4 顺序屏障、A=v4 默认屏障，分别隔离 claim API 与 fence 改动，并校验客户端源码提交点、二进制身份、runner 环境、原始 RESULT、延迟 stdout、完成轮次和组级校验和。完成两次完整正式矩阵：第一次 64 B S/B 中位数比 1.258804，达到预注册 1.25 门槛；同日复跑为 1.238393，判为 INCONCLUSIVE。两次 p=0.002165、方向均为 6/6，256 B 分别为 +28.17%/+29.07%，说明收益方向稳定，但 claim API 吞吐 GO 未复现。1P1S 短延迟仍见毫秒级轮间尖峰，未重跑 HFT 长尾，不能据此宣称延迟非劣或整体发布验收通过。

### Diagnostics

- 完成 64 B 广播吞吐 Phase 1 长测、共享/本地计数及逐条 claim 计时实验；增加可关闭的比较器诊断、严格解析器、源码驱动帧布局分析及回归测试，保留完整本地证据与 SHA-256 清单。
- 100M 消息长测仍有 7.63 倍 64 B 差距，但稳定性与插桩扰动门禁未通过；报告不把空 poll、非对齐或完整 try_claim 耗时误认成根因，仅有条件推荐 Phase 2B 隔离验证，不修改产品源码。
- 完成本轮 Session 3–6：64/256 B 各三模式、五轮正式同二进制诊断，补充分模式/合并计数指标、严格 stdout 与源码哈希校验、解析及帧布局回归；冻结独立本地证据并更新报告、产物清单和接续状态，不混用历史诊断。假设阈值未触发，Phase 2B 仍仅为有条件隔离验证。
- 完成 Phase 1.5 测量稳定性复测：timed 改为每 1000 条成功消息采样，runner 默认 10 轮，解析器补充四分位/IQR/CV 与采样分母校验；64 B counters 相对 off 的中位变化 +2.00%，通过 <5% 扰动门禁，CV 7.05% 仅通过放宽后的 <8% 门禁，原 <5% 稳定性门禁仍未通过。

### Verification

- 发布前 Release CTest 22/22、ASan/UBSan CTest 21/21 通过；`tools/aeron_compare` 196 项通过、6 项跳过，`tools/hft_acceptance` 62 项通过，claim API v4 分析器 11 项通过。两次正式 A/B 的客户端身份、块账本、原始 RESULT、延迟 stdout、完成轮次和组级校验和均经独立分析器复核。

### Docs

- 将性能入口统一为 `doc/performance-report.md`，汇总 v3.0.0 的 Salias/Aeron 1P2S 同组对比、单/双订阅变化、已采用优化和失败验收；明确 64 B 广播吞吐短板、典型延迟差和短测公平性边界，给出下一位 agent 的归因/优化顺序与正确性约束。
- 日期性能报告移入 `doc/archive/performance/`，冻结两组新测量的精简 JSON/JSONL、环境、stdout 与 runner 哈希；未入库草稿及重复生成证据移至 Git 忽略的本地归档，不改写历史发布记录或 v3.0.0 tag。
- 清理其余本地压测散文件：四组旧实验逐文件 SHA-256 核验后无损归档，保留失败原始证据；三个未完成 fast-path/guard 探针移出正式工具目录，保留现行基准、二进制、依赖与回归工具，并同步恢复说明。

## [v3.0.0] - 2026-10-19

### Changed

- 本次为不兼容主版本：下游须更新重命名的 API 并重编译；具名共享通道最终协议为 v14，LatestByKey 内部布局为 v2，旧通道须清理重建且所有参与进程同步升级。下列 v8..v13 为开发阶段的历史迁移记录，不是本次兼容版本。
- `Subscriber::poll` 的两种重载改用调用独占的栈上描述符存储，移除空轮询时对 32 个 `Message` 的无用清零；保留公开默认值、批处理边界、借用与 flush 时机，不引入端点共享缓冲或堆分配。
- 补充空批次、递归轮询、默认初始化和变长帧回绕的回归测试，以及覆盖五种模式和两种 poll 重载的独立 ASan/UBSan 契约测试；文档明确未填充描述符不可读取。
- Reliable FIFO 发布慢路径先检查字节/消息窗口游标，仅对真正阻塞的消费者进行进程存活探测；保留注册代际复核、死亡回收、最慢消费者背压和批量安全前缀，不改变共享布局或 Latest 路径。该实现作为性能仍待改进的候选记录，不宣称全部配置尾延迟改善。
- 历史独立进程性能汇总增加 64 B payload 的发布/交付 MiB/s，区分消息吞吐、广播交付及逻辑有效载荷带宽。验收矩阵默认将临时原始输出放到 Git 忽略的 `build/benchmarks/`。
- 具名共享控制块协议升级至 v13，固定 schema payload 长度用于接收帧定位；raw 通道仍逐消息解析长度，schema-bound 路径不再做逐条 payload 大小相等比较。旧协议须重建，所有进程须同步升级。
- 帧头增加可选 8 字节 TTL 扩展元数据，TTL 开销计入容量、水位和批次步进；共享通道协议升至 v12，旧通道须重建并同步升级两端。
- 共享控制段协议升级至 v11，新增消息数窗口的 producer reservation、retention 和 consumer 进度字段；旧布局通道需重建并同时升级发布端与订阅端。
- 共享控制段协议升级为 v8，以支持独立淘汰意图字、LatestMpmc 丢旧/主动跳过计数；旧布局返回 `VersionMismatch`，需重建通道并同时升级发布端与订阅端。
- 公共多消费者模式统一命名为 `FifoMpmc`、`OrderedMpmc` 和 `LatestMpmc`，按 key 合并最新值的 channel、端点、消息及内部 storage 统一命名为 `LatestByKey*` / `latest_by_key_*`；`Mode` 数值保持 0..4，既有共享内存布局不变，下游源码需更新旧 API 标识符。
- `LatestByKeyChannel` 增加应用管理的 `SchemaVersion` 模板参数以显式拒绝不兼容的数据模式；阻塞 `recv()` 返回带错误的 `Result`，仅重试临时背压，并明确 fork 前静置线程的约束。
- `PrioritySubscriber::recv()` 增加等待策略参数，其成员函数指针类型随之变化；默认调用保持可用，显式保存旧签名的下游代码需要迁移。

### Added

- 增加 Yield / Spin / Adaptive 等待策略，优先级订阅者可选择自旋或自适应等待；Linux 使用共享 epoch、一次性通知票据与 futex/futex_waitv，普通阻塞接收也具备跨进程通知。
- LatestByKey 增加崩溃恢复：Linux 使用进程共享 robust mutex，macOS 使用进程退出可释放的 flock 与本地互斥锁；双缓冲提交、事件发布保护和 owner-death 校验避免半写值可见或永久死锁，内部布局升级至 v2。
- Salias/Aeron 对比工具增加开环 planned/attempt 计时、受限资源串行运行器和逐轮汇总；补充真实 perf/火焰图、阶段探针、调度关联及隔离构建的布局/轮询设计原型，不将不安全实验接入产品。
- Publisher 尾延迟工具增加独立诊断开关、逐 worker 资源快照、冻结二进制构建和三组串行 ABBA 入口；正式汇总拒绝诊断、故障注入、配置不匹配及被篡改的原始文件，逐 publisher 合并桶并分别执行 20% 收益 / 5% 退化门禁。
- 新增合成行情 IPC 验收工具：按原计划到达时钟评估 2P1S/2P2S、64/256 B 稳态与突发负载，逐消息核验序号和 payload，记录背压、输入完成性及每个订阅者时延；提供交错 A/B、环境采集和原始桶汇总脚本。
- 新增 `Channel<Mode, Schema>` 固定布局通道：以应用声明的非零 schema ID、显式版本和 `message_type` 绑定类型；连接时拒绝 raw/typed 混连及 schema 不匹配，typed publisher 提供定长 claim、typed subscriber 只返回本地复制值。
- 新增 `Publisher::send<T>()` / `send_for<T>()` 与 `Subscriber::try_recv_copy<T>()` / `recv_copy<T>()`，为固定布局的平凡可复制类型提供无需逐消息堆分配的类型化发送和本地复制接收；不兼容长度返回 `PayloadSizeMismatch` 并释放消息。
- 新增 `PriorityPublisher<Mode...>` / `PrioritySubscriber<Mode...>`，将独立 IPC 通道按模板顺序组合；发布按优先级路由且各通道背压隔离，订阅端以 N..1 加权轮询避免低优先级饥饿，并标记消息来源通道。
- 新增静态容量的 `LatestByKeyChannel<Key, Value, Capacity, SchemaVersion = 0>` IPC latest-value 表，跨进程按 key 合并重复更新；订阅者获取独立的当前值快照，值以本地拷贝返回，满表的新 key 明确返回 `CapacityExceeded`。
- 为 IPC 消息增加 per-message TTL：`offer_for`、`try_claim_for`、`offer_batch_for` 将非负时长编码为同主机 `CLOCK_MONOTONIC` 截止值；订阅端在 poll/recv 时跳过过期帧并及时释放过期前缀，未过期帧和已借用 payload 仍受 Reliable/DropOldest 原契约保护。
- 新增 `Config::publication_window_messages`，按每个 producer ring 限制在途/保留消息数；可靠模式达到窗口后背压，LatestMpmc 的 DropOldest 订阅可淘汰最旧帧，Reliable 订阅仍保护未读帧。该窗口可与字节窗口并用，LatestMpmc 仍要求字节窗口为 0。
- 为 `LatestMpmc` 增加按订阅者选择 `Reliable` 或 `DropOldest` 的交付策略；可靠游标限制保留头推进，慢的可靠订阅者会触发背压而不会丢失未读消息，丢旧订阅者仍可独立跳过过期窗口。其他模式拒绝 `DropOldest` 策略，共享控制段版本升至 v10。
- 为 IPC 订阅者增加可复用注册槽：最后一个 `Subscriber` 副本销毁时注销，后续注册回收进程崩溃遗留槽位；代际令牌隔离旧端点，late join 从稳定的 reservation 尾开始。新增 `Channel::try_subscriber()` 与 `Error::NoSubscriberSlots`，共享控制段版本升至 v9。
- 新增编译期定容量的 `salias::Ringbuffer<T, Capacity, HighWatermarkPercent>`，默认以 90% 高水位丢弃最旧元素并保留最新数据；明确该类型为进程内单线程容器，不改变 IPC channel 的背压语义。
- 新增 `Channel::connected_consumer_count()`，按共享注册槽记录的 PID 与进程启动标识统计仍存活的消费者，并在跨进程消费者退出后将其排除；该诊断能力不回收槽位，也不改变背压语义。
- 新增 `LatestMpmc` IPC 通道策略及对应 Publisher / Subscriber 端点；`LatestMpmcChannel<Capacity, HighWatermarkPercent>` 在编译期固定 ring 容量与保留水位（默认 90%），慢消费者可跳过保留窗口外的消息，连接时校验模板配置，并在借用 payload 时防止覆盖、在订阅进程退出后回收失效 lease。共享控制段版本升至 v8，旧布局通道不能与新版本交叉连接。
- 新增 6 项 LatestMpmc 专项压测，覆盖 50%/90% 水位下的即时消费、停滞持续丢旧和并发扇出，校验保留后缀与消息顺序，并输出接收、丢弃和背压重试计数；并发场景按实际经过时间计量，README 补充复跑命令。
- `Subscriber::try_recv_checked()` 在 LatestMpmc 观测到消费者进度被淘汰时返回 `Error::Lagged`，并推进到可读保留窗口；新增 `skip_to_latest()`、`lagged_messages()` 和 `skipped_messages()`，支持显式跳到指定 producer ring 的最新已提交帧，同时保留缺口计数。

### Fixed

- LatestByKey 使用内核自动释放的跨进程文件锁和双缓冲提交字；进程在更新中被杀不会暴露半写入的值，也不会永久占住通道锁。直接指针 key/value 在编译期拒绝，避免把进程地址当作共享数据。
- LatestMpmc 单帧与等长批次严格受保留水位限制，单帧超限返回 `MessageTooLarge`，不再扩大窗口；空消息避免向空指针执行零长度拷贝，超出 32 位长度的输入不再截断。
- 将拟淘汰位置 `retention_intent` 与实际保留头分离：lease 检查成功后才淘汰旧帧，受 pin 阻止的单条或批量写入不再额外丢消息或消耗序列号；消费者在公布 lease 后核对 intent 和保留头快照，无需共享自旋锁。
- 淘汰前校验帧的已提交标志与长度边界，慢消费者跳读时同步本地和共享进度；修正 claim 注释，明确未提交空洞的可见性与不支持放弃 claim 的真实契约。
- 修复静态 LatestMpmc 包装器复制配置时泄漏 `bad_alloc`，以及共享引擎/订阅端初始化错误的 `noexcept` 导致分配失败直接终止进程的问题；将创建阶段的 reserve 纳入回滚范围，通过移动清理名称避免 OOM 路径遗留共享内存。

### Tests

- 2026-10-19 发布前 Linux Release 串行构建与 CTest 21/21、HFT Python 36/36、Aeron Python 23/23、独立 HFT self-test、比较器构建、Shell 语法和版本/安装消费者检查通过；下列 sanitizer、mcpp 及历史基准记录保留其原验证范围，本次未重跑长时性能验收、macOS、mcpp 或全部 sanitizer。
- 新增 Reliable 探测 fixture 共 80 实例（78 通过、2 项单帧参数下的批量测试预期跳过），覆盖健康游标免探测、阻塞者探测、PID/注册复用、死亡回收、双窗口和借用期保护；全量 Release 20/20、定向 ASan/UBSan 与 TSan 各 3/3 通过。验收汇总回归共 12 项，改用独立合成输入，不依赖已清理的压测文件。
- 记录 2026-10-18 候选总计 30 分钟、计划 20.7 亿条的八配置验收：已发布消息完整交付，但截止时有 1 条计划输入未发送，50 µs p99.9 为 0/8 配置通过；交错 A/B 收益不一致，64 B 双订阅突发 p99.9 增加约 96.4%，不作为上线性能通过结论。
- 增加 schema create/connect 匹配与 ID/版本/raw 混连拒绝、五种模式固定长度解析、schema-sized claim、fanout 独立复制和 fork 跨进程 roundtrip；mcpp module/header 测试覆盖 typed connect。新增 raw-size-check 与 schema-bound fixed-parser 的单消费者/双消费者 benchmark；本机一次 0.1 秒冒烟中 raw/schema 分别为 124/126 ns (64B)、127/137 ns (256B)、202/209 ns (1KiB)，fanout 为 183/203 ns，未显示整体加速；Google Benchmark 库为 DEBUG 构建，结果不作为性能结论。
- 增加 typed send/copy receive 的类型约束、长度错误释放、LatestMpmc lag、TTL、五种模式 fanout、模块/头文件 roundtrip 与 1,000 次零堆分配契约测试；新增 64B/256B/1KiB typed-vs-borrowed roundtrip 和 64B 两订阅者 fanout benchmark。Release CTest 167/167、mcpp 混合消费通过；本机短基准中位约为 typed/raw 122/98 ns (64B)、134/105 ns (256B)、209/152 ns (1KiB)，两消费者 fanout typed/raw 195/155 ns。Google Benchmark 依赖是 DEBUG 构建，这些数据仅作冒烟参考。
- 新增优先级通道测试，覆盖 3:2:1 加权轮询、流内顺序、背压隔离、LatestMpmc Lagged 隔离、borrow/release 与 poll 自动释放、跨进程发布、无效和移动后端点；增加 64B weighted-roundtrip 基准及 mcpp 模块/头文件混合 IPC roundtrip。Release/ASan/UBSan 全量、优先级 TSan 专项与 mcpp roundtrip 均通过，结果记录在能力计划中；三次 0.5 秒基准中位 0.122 us，Google Benchmark 依赖为 DEBUG 构建，该数据仅供冒烟参考。
- 新增 LatestByKey 测试，覆盖重复 key 合并、独立及复制订阅游标、hash 冲突、满容量、模板/类型不匹配、事件日志溢出、版本与事件序列耗尽、跨进程写入、多线程一致性、锁竞争和写进程 `SIGKILL`；增加 64B 发布/接收往返压力基准及 mcpp 模块/头文件 roundtrip，并验证显式 schema 版本。
- 新增 TTL 回归，覆盖零/负/正时长、零拷贝 claim、均匀和变长部分批次、过期前缀释放同时保留后续借用帧、借用跨过期点仍受保护、LatestMpmc retention/loss、Ordered 跨 producer 序列、物理回绕和跨进程单调时钟。Release 142/142、ASan/UBSan 141/141 通过；TSan API suite 1/1 通过，完整 TSan 另有 4 个小型契约程序因运行时 `unexpected memory mapping` 启动失败。mcpp module/header TTL IPC 测试通过。TTL expiration 短基准 3 次中位数 0.259 us/迭代；Google Benchmark 依赖是 DEBUG 构建，结果仅作冒烟参考。
- 新增消息数窗口测试，覆盖 Ordered 多 producer 独立上限、字节/消息窗口独立生效、fanout 最慢消费者、部分批次、poll 后恢复、connect 后限制、LatestMpmc 可靠读者背压、空消息/变长帧与物理回绕；新增停滞订阅者保留 64 条消息的压测校验。Release 134/134、ASan/UBSan 133/133、TSan API suite 和 mcpp module/header IPC 测试通过；短基准 3 次复跑通过，Google Benchmark 依赖为 DEBUG 构建，结果仅作冒烟参考。
- 新增 20 个 LatestMpmc 回归测试，覆盖最小/默认/全容量水位、空消息和精确帧边界、超限与部分批次、混合长度回绕、序列号低位回绕、未提交空洞、非法帧头/lease 边界、借用与批量回调生命期、独立 producer/consumer 和 `SIGKILL` 后的失效 lease 回收。
- Linux x86_64 上 ASan/UBSan 全量 99/99、Release 全量 100/100（含 benchmark smoke）通过；三生产者与单条/批量双订阅者并发回绕在 ASan/UBSan、Release 下各复跑 50 轮，TSan 下复跑 10 轮。
- 分配契约测试逐点注入五模式及静态 LatestMpmc 的创建、连接和订阅端分配失败，验证 typed error/异常传播与同名通道重建。静态包装器 OOM 测试修复前失败、修复后通过；五模式 mcpp 模块/头文件混合消费复验通过。macOS 和长期压力运行未在本次验证。
- 6 项专项短压测各重复 3 次，保留后缀及并发顺序校验通过；当前 Google Benchmark 依赖提示以 DEBUG 构建，结果不作为正式性能基线。

### Docs

- CMake、vcpkg、mcpp 与 README 版本统一为 3.0.0；`doc/release_note.md` 收束自 v2.1.0 以来的累计变更、兼容性迁移和性能证据边界，注解 tag 与该版本节逐项对齐。
- 补齐 2026-10-19 Salias/Aeron 延迟对比、设计诊断、实现与后续候选报告；仅收录逐轮数据、8 组直接引用的真实 profile 及精简核验记录，明确约 100 ns 差距尚未完整归因、六个候选未晋升，不构成长时尾延迟 SLA 验收。
- 补齐 2026-10-18 三组 ABBA、96 个正式阶段的相对收益失败报告；被否决的产品补丁不发布，48 分钟测量不等于通过性能验收，原始大文件和临时日志仅保留于本地 build 目录。
- 汇总 Publisher 时延、基线/候选长测、交错 A/B、安全审查及使用边界；保留最终表、精简标量结果与来源哈希，将本日压测目录从 283 个文件、27.4 MB 精简至 4 个文件、约 0.29 MB。删除原始桶及临时日志后不能重新计算历史百分位，文档明确该限制。
- 说明显式 wire schema、连接时检查、固定帧步进、`SchemaMismatch` 与 v13 不兼容边界，并区分 raw 泛型复制 API 和 schema-bound API。
- 补充 per-message TTL API、同主机单调时钟域、接收时惰性过期、借用期约束和 v12 协议兼容说明，并增加 TTL drain 压测入口。
- 补充消息数窗口的配置单位、可靠/丢旧模式语义、批量部分成功行为、协议版本和压力基准说明。
- 补充完整帧水位计算、失败写入不淘汰、每环借用限制、批量回调 pin 和协议兼容要求。
- 补充 checked 接收、LatestMpmc 主动跳读、缺口计数和可靠模式不丢失的 API 语义。
- 补充 LatestByKey schema 版本、接收错误、fork 约束及 Pub/Sub 绑核和 NUMA 能力边界说明。

## [v2.1.0] - 2026-10-11

### Added

- 原生 mcpp 包 `gzj-creator.salias` 和 `import salias;` 模块入口，默认编译公共库及必要的 core 实现，不要求 GTest、Google Benchmark 或 Aeron。
- 提供显式启用的模块/头文件混合消费测试，以及两个独立消费者目录的共享绝对路径、离线与 locked 构建验证。

### Fixed

- 修复进程内和跨进程的等长批量发布丢失原始 payload 长度的问题：`BatchClaim` 保存 `payload_len`，commit 帧头写原始长度，ring 步进保留对齐后的 `frame_len`。例如 4 字节批量消息接收长度保持 4 字节，不再包含 4 字节填充。
- 新增批量长度契约测试，覆盖 24 种长度（含空消息、非对齐和 800 字节）、部分批次、反复回绕、FIFO/Ordered、四种跨进程通道和双消费者 fanout，逐条核对长度与内容并验证共享内存清理。

### Changed

- CMake、vcpkg 和 mcpp 包版本统一为 `2.1.0`，版本一致性检查纳入 mcpp 清单。使用 `BatchClaim` 的源码和模块消费者需要重新编译；共享帧头和控制段布局保持不变。
- 对齐 salias/Aeron 最终基准的 64B payload、`try_claim`/`tryClaim` 零拷贝发布与空转/背压 `yield` 策略，新增可选 `--aligned` 模式，减少测试策略差异对 MPSC/扇出结论的干扰。
- 优化进程内与跨进程 MPSC 热路径：用连续已提交水位统一发布帧头与 payload，为乱序 commit 保留空洞保护，并缓存 ring 几何信息以减少原子操作、取模和重复共享状态读取。
- 扩展 FIFO/Ordered 批量接收与轮询逻辑，在三生产者、稀疏 ring、跨 ring 空洞、部分批次和 fanout 背压下保持顺序、公平性与 payload 生命期。
- 新增 `salias_hotpath_ab`、`salias_receiver_scan` 及 ABBA 对照脚本，并保留 2026-09-25 的热路径、扫描、多生产者与被拒绝方案原始结果。

### Tests

- 新增混合策略独立交付、可靠订阅者高水位背压、single/batch 借用期间防淘汰、精确 lag、策略非法值及不支持模式拒绝测试；mcpp 模块导出并验证订阅策略 API，增加策略 roundtrip benchmark。
- 新增订阅槽位耗尽与复用、末副本注销、分配失败回滚、late join 边界、旧 generation endpoint 隔离、正常退出与 SIGKILL 回收、fork 子进程析构隔离，以及发布期间并发注册/注销覆盖。
- 修复前批量长度测试失败，修复后通过；release CTest 全量、ASan/UBSan 批量长度测试、mcpp 混合消费和外部消费者、gts-quote 契约与跨进程背压/清理验证通过。macOS mcpp 构建尚未实测。
- 新增 commit 可见性契约测试，覆盖同一 producer 连续 claim 后乱序 commit，验证 consumer 不会越过未提交空洞且共享可见位置不会回退。
- 新增 FIFO 三 ring 公平扫描、Ordered 跨 ring 批量、fanout 慢消费者保留、并发回绕背压与 SPSC 本地游标回归测试。

### Docs

- 说明固定 `/opt/mcpp-deps/salias` 路径消费、模块导出边界、源码与 BMI 缓存关系、版本和平台验证范围；共享 `.codex` 使用指向 gts-ai 的链接。
- 更新 L7 API、优化复盘与低延迟窗口建议，新增 2026-09-25 性能优化验证报告和可复核的基准原始记录。

## [v2.0.0] - 2026-07-12

### Changed

- 移除未实现但曾公开暴露的 `Config::fixed_size` 与 `Config::record_size`，明确当前公共协议只支持变长帧；控制段以保留槽位维持内部布局尺寸。
- `Channel::publisher()` 与 `Channel::subscriber()` 不再错误声明为 `noexcept`，端点状态分配失败可正常传播 `std::bad_alloc`，避免触发 `std::terminate`。
- 公共配置与 L7 API 文档明确 ring 容量必须同时满足 2 的幂、系统页对齐，以及显式大页大小对齐要求。

### Fixed

- 新增 `Error::OutOfMemory`，`Channel::create()` 与 `Channel::connect()` 捕获动态内存分配失败并通过 `std::expected` 返回 typed error。
- 创建通道过程中发生分配失败时回收已创建的控制段与 ring 名称，避免 OOM 路径遗留共享内存资源。
- CMake 与 vcpkg 包版本统一为 `2.0.0`，新增 CMake/vcpkg/精确 Git tag 一致性检查，修复安装包版本长期停留在 `0.0.1` 的问题。

### Tests

- 新增不依赖 GTest 的配置表面、容量约束和分配失败契约测试，并保留安装消费者测试覆盖。

### Docs

- 更新 L7 公共 API 文档，并新增 API 契约对齐设计与实施计划。

## [v1.3.0] - 2026-07-12

### Added

- CMake 安装导出能力：顶层新增 `install` 规则导出 `saliasTargets`（`salias::`
  命名空间）、安装 salias 与 core 公共头，并通过 `CMakePackageConfigHelpers`
  生成 `saliasConfig.cmake` / `saliasConfigVersion.cmake`（`SameMajorVersion`
  兼容）。下游工程可通过 `find_package(salias CONFIG REQUIRED)` +
  `target_link_libraries(... salias::salias)` 直接消费。`salias_core` 与
  `salias` 补 `salias::` ALIAS 目标，`salias` 增加 `INSTALL_INTERFACE` 头路径。
- 安装消费冒烟测试：新增 `cmake/saliasConfig.cmake.in` 包配置模板、
  `cmake/install_consumer_test.cmake` 安装并配置/构建下游工程的脚本，以及
  `test/install/` 最小 `find_package` 消费示例，统一挂到 CTest
  `salias_install_consumer`。
- 测试新增 `LongChannelNameSupportsCreateAndConnect`（最长 128 字符通道名创建 /
  连接 / 收发）与 macOS 专属 `ExplicitHugePagesAreUnavailableOnMacOS`。

### Changed

- `channel.cpp` 对公共通道名引入 FNV-1a 64 位哈希编码（`channel_name_hash` +
  `encoded_channel_name`），控制段与 ring 的 POSIX shm 名称统一改用固定 16 位
  hex 键（`/salias-<16hex>-c`、`/salias-<16hex>-r-<id>`），Linux 与 macOS 共用
  同一资源寻址，规避 macOS 对 POSIX shm 名称的短限制。公共 API、字符集与最大长度
  不变。
- README 由 "Linux-only" 改为 "支持 Linux 与 macOS"，补充 CMake 安装与
  `find_package` 消费说明。

### Fixed

- `create_named_state` 在非 Linux 平台（macOS）对显式 `HugePage` 请求提前返回
  `PlatformFail`，不再依赖后端隐式失败或触碰 Linux 专属 hugetlbfs 路径。

### Docs

- 新增 `docs/plans/2026-07-11-macos-install-support-design.md` 与
  `2026-07-11-macos-install-support.md` 设计与实现计划。

## [v1.2.0] - 2026-07-11

### Added

- Added independent-process salias and Aeron benchmark workers for Publisher and
  Subscriber roles, coordinated externally without forking benchmark workers.
  The final matrix covers 2P1S/2P2S, 1/4/64 MiB capacities, FIFO fairness,
  Ordered batch 1/8, message validation, and backpressure statistics.
- Added a standalone interactive HTML animation explaining Channel,
  Publisher/Subscriber, Producer/Consumer, per-producer MagicRing, ordering,
  fanout, release, and backpressure message flow.

### Changed

- Replaced historical performance comparison documents and logs with one final
  independent-process report, machine configuration, 480 validated raw samples,
  generated summaries, and the core salias/Aeron table embedded in README.
- Updated the optimization retrospective to treat the final independent-process
  report as the sole current performance truth source.

### Chore

- Added `*.log` to `.gitignore` so benchmark and runtime logs are no longer
  tracked by version control.

### Removed

- Removed superseded Tencent/Aeron comparison reports and intermediate benchmark
  logs that used earlier harnesses or conflicting measurement conditions.

## [v1.1.0] - 2026-07-11

### Added

- macOS platform support: the magic-ring double-mapping backend now builds and
  runs on macOS alongside Linux. macOS backs the ring with an immediately-unlinked
  `mkstemp` temp file where Linux uses `memfd_create`; `MAP_POPULATE` is applied
  only where the platform defines it (via a `kPopulateFlag` fallback in
  `mapping.cpp` and `channel.cpp`), and Linux-only headers (`linux/memfd.h`,
  `sys/syscall.h`) are guarded by `__linux__`. Explicit huge-page backends remain
  Linux-only (rejected on macOS).
- Channel publication flow-control window: a new `Config::publication_window`
  (bytes, `0` = full ring) caps how far a producer may lead its consumer at
  `min(ring_capacity, window)` in-flight bytes, letting steady-state queueing
  latency be driven down from "full ring" to "window size" without changing the
  ring geometry or wraparound. Plumbed through `hybrid_control.hpp`,
  `hybrid_mpsc.hpp`, and `shared_hybrid_mpsc.hpp` via a new
  `effective_capacity()` gate, and validated at named-channel create/connect
  (a non-zero window must fall in `[page, capacity]`).
- Consumer batch-receive hot path on both hybrid engines: a new
  `try_recv_run()` drains a single ring in a tight loop, while `consume()` /
  `flush_progress()` collapse per-message shared release-stores to a per-batch
  per-ring pair, and a cached `visible_producer_pos` drops cross-core
  acquire-loads from per-message to per-batch per-ring.
- Inlined L7 `Subscriber::poll` handler: the template path now batches into a
  32-entry buffer and runs the handler in-header, removing the per-message
  `.so` indirect call and flushing progress once per batch.
- `--publication-window` option on the `salias_ipc_compare` harness.
- Eight GTest cases covering window-bounded inflight, zero-window full-ring
  regression, batched flush reclaiming space, cached visible-position staging,
  and same-ring run draining / truncation for FIFO and Ordered.
- Two minimal end-to-end demos (`example/minimal_fifo.cpp`,
  `example/minimal_ordered.cpp`) plus `example/README.md` showing the shortest
  path to FIFO vs Ordered MPSC semantics; wired into the build and test graph
  via `example/CMakeLists.txt`.

### Changed

- Relaxed the top-level build from Linux-only to Linux + macOS; added a
  `BUILD_TESTING` option, defaulted `SALIAS_BUILD_BENCHMARKS` to OFF, and made
  Google Benchmark / GTest optional (`find_package ... QUIET`) with graceful
  skip messages. `salias_ipc_compare` is now gated to Linux-only.
- Refactored `SharedHybridMpscChannel` sequence-number acquisition from an
  immediately-invoked lambda to a plain if/else on both the single-frame and
  batch claim paths (portability cleanup; behavior unchanged).
- Named IPC control block now carries `publication_window`; `kNamedVersion`
  raised `3 -> 4` (binary-incompatible protocol bump).

### Docs

- Added `doc/13-optimization-retrospective.md`: a full retrospective of the
  optimization timeline (per-producer architecture → shared-state dedup →
  consumer hot path → frame-header micro-opts) with final recommended configs
  and measurements; referenced from `README.md` and the Tencent comparison doc.
- Appended the final 64-bit frame-header publish optimization re-verification to
  the Tencent 4 vCPU Aeron comparison (FIFO batch=1 lifted to 115.0% of Aeron;
  Ordered batch=8 at 93.4%), with the matching batch1/8/16 × 20-round raw logs.
- Updated the Tencent 4 vCPU Aeron comparison with flow-control-window and
  Phase A re-verification results (FIFO throughput lifted to ~85% of Aeron; a
  128 KiB window cuts FIFO p50 from 5.37 ms to 147 µs), plus the matching raw
  benchmark logs.
- Added Chinese Doxygen header docs and inline rationale comments across the
  entire C++ tree (src/test/bench/tools/example): file-level
  `@file/@brief/@details` with layering and thread/process model, per-function
  `@param/@return/@note`, and inline notes on memory ordering, flow control,
  sequence wraparound, and cache-line layout. Code unchanged (verified by a
  comment-stripped skeleton diff against the pre-change baseline).

## [v1.0.0] - 2026-07-10

### Added

- Redesigned the channel layer onto a per-producer hybrid magic-ring engine
  (`hybrid_control.hpp`, `hybrid_mpsc.hpp`, `shared_hybrid_mpsc.hpp`) where each
  producer owns a private ring and the consumer merges by `global_seq`, replacing
  the single-ring CAS MPSC/MPMC designs.
- Exposed four public channel modes through `salias::Mode`
  (`FifoMpsc` / `FifoFanout` / `OrderedMpsc` / `OrderedFanout`): FIFO modes keep
  the producer hot path free of shared read-modify-write, ordered modes establish
  cross-producer global total order via a single `global_seq.fetch_add`.
- Added `salias::HugePage` (`None` / `Size2MB` / `Size1GB`) on the public
  `Config`, mapping to `memfd_create(MFD_HUGETLB)` in-process and
  hugetlbfs-backed named IPC rings.
- Added runnable MPSC/MPMC publisher/subscriber examples under `example/` with a
  CTest smoke script.
- Added sampled p50/p99 one-way latency reporting to the salias and Aeron IPC
  comparison tools, backed by a header-only logarithmic histogram helper
  (`latency_histogram.hpp`) and unit tests.
- Added frame sequence split/encode helpers (`frame/sequence.hpp`) carrying the
  24-bit in-header sequence plus side high bits.
- Added design and implementation plan docs under `doc/plans/` for the hybrid
  ring, dual-engine redesign, huge page support, named huge IPC, throughput /
  CAS-backoff optimization, example pub/sub, and IPC latency sampling, plus a
  Tencent CVM Aeron comparison report.
- Initialized the Linux-only C++20 CMake project structure for salias.
- Added the documented layered source layout under `src/`, covering platform,
  ring, frame, flow, wait strategy, channel, metrics, and public API modules.
- Implemented L0 double mapping and futex primitives, plus focused tests.
- Added initial SPSC ring/channel flow, metrics counters, public API wrappers,
  benchmark smoke target, sanitizer presets, and GTest coverage.
- Added L5 MPSC, reliable Broadcast, and Bulk channel implementations with
  focused GTest coverage for committed-gap ordering, independent subscribers,
  slow-subscriber backpressure, and single-frame large messages.
- Extended the in-process L7 `Channel` facade to create SPSC, MPSC, Broadcast,
  and Bulk modes through the public `Config::mode` setting.
- Added named SPSC driverless create/connect over POSIX shared memory, including
  peer-first ready waiting and fork-based end-to-end API coverage.
- Added L7 named connect rejection coverage for version mismatches and
  untrusted metadata before mapping peer-controlled ring capacity.
- Added a channel stress benchmark covering SPSC, MPSC, Broadcast, and Bulk
  in-process workloads.
- Added release comparison runners and an Aeron C++ IPC baseline report for
  SPSC, SPMC, and all-to-all MPMC pub/sub workloads.
- Added L0 support for double mapping an existing shared-memory file descriptor.
- Added read-only `CountersReader::open(path)` support for external metrics
  observers over mmap-backed counter files.
- Added the project design documentation set under `doc/`.
- Added public `Subscriber::poll` batch consumption and public
  `Publisher::try_claim` / `PublishClaim::commit` zero-copy publishing APIs.
- Added an SPMC/MPMC hot-path design and implementation plan under `doc/plans/`.
- Added named cross-process MPSC create/connect support over POSIX shared memory.
- Added named cross-process MPMC fanout support where every subscriber receives
  every publisher's messages over one shared ring.
- Added a true multi-process salias IPC vs Aeron IPC comparison harness for
  MPSC and MPMC workloads.

### Changed

- Rewrote the public `salias` layer (`channel.cpp`, `channel.hpp`, `config.hpp`,
  `message.hpp`, `publisher.hpp`, `subscriber.hpp`) onto the four-mode
  per-producer engine.
- Rewrote `README.md` to describe the converged per-producer engine and the four
  modes, trimming the stale per-layer implementation status.
- Migrated the build and public/core result types to C++23 `std::expected`,
  removing the custom platform result wrapper and the `tl-expected` dependency.
- Expanded README coverage for the current API surface, Linux runtime
  dependencies, benchmark entrypoints, Aeron comparison limits, and known gaps.
- Localized and clarified API, core, benchmark, test, and platform comments so
  ownership, synchronization, and failure contracts are easier to audit.
- Updated `salias_bench_compare` to use batch polling with an explicit
  `--poll-limit` option for fairer comparison with Aeron's fragment limit.
- Updated the Aeron comparison runner to use forked producer/subscriber
  endpoints for both salias named IPC and Aeron IPC.

### Removed

- Removed the now-redundant channel implementations (`broadcast`, `bulk`, `mpsc`,
  `spsc`, `shared_mpmc`, `shared_mpsc`, `shared_spsc`, `channel_config`), the L6
  metrics module (`counters` / `layout` / `reader` / `error`), the platform futex
  primitive, and the `futex_wait` / `busy_spin` / `yielding` wait strategies,
  consolidating the wait layer onto `SpinPause` plus the hybrid engine.
- Removed the obsolete `channel_compare` and `smoke` benchmarks and the
  broadcast / bulk / mpsc / spsc / metrics / futex / wait-strategy unit tests,
  superseded by the hybrid channel and latency-histogram tests.

### Fixed

- Fixed ring capacity checks after position wrap so recreated publisher state
  cannot bypass backpressure through unsigned underflow.
