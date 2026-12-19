# salias 按场景拆分专用 Ring 与三通道架构实施计划

- **日期**：2026-12-18
- **分支**：`perf/latest-channel`（基于 `origin/main` `89cbabb` / `v7.0.0`）
- **状态**：2026-12-19 已完成三个阶段，详见[审查与验收记录](#7-审查与验收记录)和[接口迁移表](../migration/channel-api-convergence.md)。
- **目标**：按真实业务场景拆分专用底层 Ring，公共 API 收敛为 3 个正交模板（`FixedChannel` / `LatestChannel` / `Channel`），消除热路径无关同步与分支开销。

---

## 1. 架构总览：三通道 × 四拓扑对齐

整个 `salias` 公共 API 最终收敛为 **3 个正交的 Channel 模板**，全部遵循 `FixedChannel` 的“按场景与拓扑编译期分派到专用底层 Ring”的设计风格：

| 公共 Channel | 核心语义 | 支持拓扑 | 底层专用 Ring |
|---|---|---|---|
| **`FixedChannel<FixedTopology, Schema, Slots, P, C>`**（已有，不动） | 定长 POD、固定参与者、**可靠背压、零丢包** | `Spsc / Mpsc / Spmc / Mpmc` | `Fast{Spsc,Mpsc,Spmc,Mpmc}Ring` |
| **`LatestChannel<LatestTopology, Schema, Capacity, P>`**（Phase 1 + 2） | 丢旧最新窗口、**无背压、动态无限只读（`PROT_READ`）消费** | `Spsc / Mpsc / Spmc / Mpmc` | 定长 `WireSchema` → `LatestSpmcRing` / `LatestMpmcRing`<br>变长 `RawPayloadSchema` → `VarLatestSpmcRing` / `VarLatestMpmcRing` |
| **`Channel<Mode, Schema>`**（Phase 3 瘦身与补齐） | 通用**可靠变长 / 全局有序**、动态可靠订阅、TTL、零拷贝借用、阻塞唤醒 | `FifoSpsc / FifoSpmc / FifoMpsc / FifoMpmc / OrderedMpsc / OrderedMpmc` | 瘦身后的 `SharedHybridMpscChannel`（剥离 `DropOldest`，补单环快路径 + `LowLatency` 内联空轮询） |

```mermaid
flowchart LR
  subgraph L7["公共外观层 (3 个正交 Channel)"]
    FC["FixedChannel&lt;FixedTopology, Schema, Slots, P, C&gt;"]
    LC["LatestChannel&lt;LatestTopology, Schema, Capacity, P&gt;"]
    CH["Channel&lt;Mode, Schema&gt;"]
  end

  subgraph L1["专用底层 Ring 层"]
    FR["Fast{Spsc,Mpsc,Spmc,Mpmc}Ring"]
    LF["Phase 1: LatestSpmcRing / LatestMpmcRing\n(Per-slot Seqlock, PROT_READ)"]
    LV["Phase 2: VarLatestSpmcRing / VarLatestMpmcRing\n(Seqlock 描述符环 + 无头 MagicRing, PROT_READ)"]
    SHM["Phase 3: SharedHybridMpscChannel\n(纯可靠流 + FifoSpsc/Spmc 单环快路径 + LowLatency 内联空轮询)"]
  end

  FC --> FR
  LC -- "WireSchema (定长)" --> LF
  LC -- "RawPayloadSchema (变长)" --> LV
  CH --> SHM
```

---

## 2. 分阶段实施路线

1. **Phase 1（优先落地）**：定长丢旧 `LatestSpmcRing` / `LatestMpmcRing` + 统一 `LatestChannel<LatestTopology, WireSchema, CapacitySlots, P>`（覆盖 `Spsc / Mpsc / Spmc / Mpmc`）+ 单测/并发/跨进程测 + 基准验证。
2. **Phase 2**：变长丢旧 `VarLatestSpmcRing` / `VarLatestMpmcRing`（基于 Per-slot Seqlock 描述符环 + 无帧头 `MagicRing` 字节 Arena）+ 在同一 `LatestChannel` 模板下特化 `RawPayloadSchema` + 测试与基准。
3. **Phase 3**：`SharedHybridMpscChannel` 与 `Channel` 瘦身升级：
   - 移除旧 `LatestMpmcChannel`、`Mode::LatestMpmc`、`SubscriptionPolicy` 及 `shared_hybrid_mpsc.hpp` 中的 `DropOldest` 分支；
   - 新增 `Mode::FifoSpsc` 与 `Mode::FifoSpmc`（与 `FixedChannel` / `LatestChannel` 完整对齐 4 拓扑，编译期单环消除 `vector` 间接寻址与多生产者循环，`FifoSpsc` 省去多消费者最慢游标遍历）；
   - 将 `LowLatency` 空轮询快路径内联到 `subscriber.hpp`（消除跨 TU 调 `fetch_batch` 的 ~10 ns 开销）；
   - 调大 `LowLatency` 默认 `publication_window`（如 `min(256 KiB, capacity - 8)`）。

---

## 3. Phase 1 详细设计：定长 `LatestChannel`

### 3.1 公共 API 形态
```cpp
enum class LatestTopology : std::uint8_t { Spsc, Mpsc, Spmc, Mpmc };
enum class OpenMode : std::uint8_t { ReadOnly, ReadWrite };

template <LatestTopology Topology, class Schema, std::size_t Capacity,
          std::size_t ProducerCount =
              (Topology == LatestTopology::Spsc || Topology == LatestTopology::Spmc ? 1 : 2)>
class LatestChannel;
```

- `create(std::string_view name, HugePage huge = HugePage::None)`：RW 映射，支持获取 `publisher(...)` 与 `subscriber()`。
- `connect(std::string_view name, OpenMode mode = OpenMode::ReadOnly)`：默认 `O_RDONLY` + `PROT_READ` 纯只读映射（策略进程天然无法误写共享内存）；多进程发布场景（如 `Mpsc`/`Mpmc` 远程写端）显式传 `OpenMode::ReadWrite`。只读句柄调用 `publisher(...)` 返回 `Error::BadConfig`。
- `publisher()`（`Spsc`/`Spmc` 无参） / `publisher(std::size_t index)`（`Mpsc`/`Mpmc` 指定 lane 索引）。
- `subscriber()`：动态无限创建，零共享内存注册，无最大策略数限制。
- `LatestSubscriber` 接口对齐 `FixedSubscriber`：
  - `try_recv_copy()` → `Result<std::optional<T>>`（空返回 `std::nullopt`，丢旧/撕裂检测命中返回 `Error::Lagged`）
  - `poll<MaxMessages = 32>(Handler&& handler)` → `std::size_t`
  - `lagged_messages() const noexcept`、`skipped_messages() const noexcept`、`skip_to_latest()`

### 3.2 底层 Ring 设计

#### `LatestSpmcRing<PayloadSize, CapacitySlotCount>`（`Spsc` / `Spmc`）
文件：`src/salias/include/salias/detail/ring/latest_spmc_ring.hpp`
- **共享内存布局**（复用 `fast_ring_layout.hpp` 的 `kCacheLine = 128`）：
  - Offset `0`（128 B）：Identity（`kMagic = "SALSPMC1"`, `kVersion = 1`, `PayloadSize`, `CapacitySlotCount`, `ready`）
  - Offset `128`（128 B）：`latest_pos`（独立缓存行；热路径消费者不读，仅新 attach / lag 恢复 / `skip_to_latest` 读取）
  - Offset `256`：`CapacitySlotCount` 个 64B 对齐 Slot（`kSlotStride = align_up(8 + PayloadSize, 64)`，槽内 `[0..7]` 为 `seq`，`[8..]` 为 `payload`）
- **Per-slot Seqlock 协议（零 `seq_cst`，TSan 安全）**：
  - 写侧：`seq.store(2*pos+1, relaxed)` → `atomic_thread_fence(release)` → relaxed 原子字拷贝 payload（`try_push`）或 `try_claim()` → `seq.store(2*pos+2, release)` → `latest_pos.store(pos+1, release)` + 下一槽 `__builtin_prefetch`。
  - 读侧（仅持有 `const std::byte*`，兼容 `PROT_READ`）：
    1. `v1 = seq.load(acquire)`，对比 `expected = 2 * next_pos_ + 2`：
       - `v1 < expected` → 返回 `FastRingError::Empty`（空轮询仅 1 次 `acquire` load + 1 次比较）
       - `v1 > expected` → 绕环覆盖，推进到最新可读位置（保留最新 1 条未读）并累计 `lagged_messages_`，返回 `FastRingError::Lagged`
    2. `v1 == expected` → relaxed 原子字拷贝 payload → `atomic_thread_fence(acquire)` → `v2 = seq.load(relaxed)`；若 `v2 != v1` 判定撕裂读，推进并累计 `lagged_messages_`，返回 `FastRingError::Lagged`；否则 `++next_pos_` 返回成功。
- **彻底去掉**：`lease_start`、`retention_intent`、所有 `seq_cst`、消费者注册表、背压检查、最大策略数限制。

#### `LatestMpmcRing<PayloadSize, CapacitySlotCount, ProducerCount>`（`Mpsc` / `Mpmc`）
文件：`src/salias/include/salias/detail/ring/latest_mpmc_ring.hpp`
- 128B 顶层 Identity（`kMagic = "SALMPMC1"`）+ `ProducerCount` 条 128B 对齐的独立 `LatestSpmcRing` lane。
- `producer(index)` 独占单 lane 零争用写入；`consumer()` 按 round-robin 公平轮询全部 lane，支持按 lane 或全局 `skip_to_latest()` 与 `lagged_messages()` 汇总。

### 3.3 Phase 1 改动文件清单

| 操作 | 文件路径 | 说明 |
|---|---|---|
| MODIFY | `src/salias/include/salias/detail/ring/fast_ring_error.hpp` | 新增 `FastRingError::Lagged` |
| MODIFY | `src/salias/src/fixed_channel.cpp` | `map_fixed_ring_error()` 映射 `Lagged -> Error::Lagged` |
| NEW | `src/salias/include/salias/detail/ring/latest_spmc_ring.hpp` | Per-slot Seqlock 单 lane 丢旧 Ring（支持 `PROT_READ`） |
| NEW | `src/salias/include/salias/detail/ring/latest_mpmc_ring.hpp` | 多 lane 独立写入丢旧 Ring（支持 `PROT_READ`） |
| MODIFY | `src/salias/include/salias/latest_channel.hpp` | 新增 `LatestTopology`、`OpenMode`、`LatestChannel` 及端点类型（暂留 `LatestMpmcChannel` 至 Phase 3） |
| NEW | `src/salias/src/latest_channel.cpp` | `detail::LatestSharedSegment` 具名 SHM 控制段与 `PROT_READ`/`PROT_WRITE` 映射 |
| MODIFY | `src/salias.cppm` | 导出 `LatestTopology`、`OpenMode`、`LatestChannel`、`LatestPublisher`、`LatestSubscriber`、`LatestPublishClaim` |
| NEW | `tests/ring/latest_ring_test.cpp` | Ring 布局、只读 attach、绕环 `Lagged`、多线程零撕裂压测 |
| NEW | `tests/api/latest_channel_test.cpp` | 4 拓扑 API、`PROT_READ` 校验、`OpenMode::ReadWrite` 多进程发布、`fork()` 跨进程广播测试 |
| MODIFY | `tests/api/public_surface_test.cpp` | 补充 `LatestChannel` 4 拓扑概念静态断言 |
| MODIFY | `checks/modules/import.cpp` | 补充 C++23 module 导入验证 |
| NEW | `bench/latest_ring_bench.cpp` | 空轮询延迟、1P→N（N=1,2,4,8）吞吐与 P50/P99 延迟、对比 `LatestMpmcChannel` |
| MODIFY | `mcpp.toml` | 注册 `salias_latest_ring_bench` 基准目标 |

---

## 4. Phase 2 概要设计：变长 `LatestChannel`（`RawPayloadSchema`）

- 新增 `VarLatestSpmcRing`（控制段 Per-slot Seqlock 描述符环 + `MagicRing` 无帧头双映射连续字节 Arena，`O(1)` 覆写前哨无扫帧淘汰）与 `VarLatestMpmcRing`（`ProducerCount` 条独立 `VarLatestSpmcRing` lane）。
- 读取端采用拷贝到调用方 `std::span<std::byte>` / 本地缓冲（不暴露跨调用零拷贝借用），先以槽级 Seqlock 取元数据，再于字节复制前后复核 `reserve_end - offset <= Capacity`，彻底去掉 `seq_cst` lease 握手与水位扫帧毛刺，兼容 `PROT_READ` 只读映射。
- 作为 `LatestChannel<LatestTopology, RawPayloadSchema, CapacityBytes, ProducerCount>` 的偏特化挂入同一模板。

---

## 5. Phase 3 概要设计：`Channel` 与 `SharedHybridMpscChannel` 瘦身升级

- 剥离 `src/core/channel/shared_hybrid_mpsc.hpp` 中的 `DropOldest` 模板参数及 `lease_start` / `retention_intent` / 淘汰分支；移除 `Mode::LatestMpmc`、`SubscriptionPolicy` 与旧 `LatestMpmcChannel`。
- 新增 `Mode::FifoSpsc` 与 `Mode::FifoSpmc`：
  - 编译期单环布局，消除 `producer_rings_` 间接寻址与多生产者轮询循环；
  - `FifoSpsc` 单消费者直读单游标，省去最慢游标遍历。
- 将 `LowLatency` 空轮询快路径内联至 `src/salias/include/salias/subscriber.hpp`，消除跨 TU 调用 `fetch_batch` 的 ~10 ns 开销。
- 调大 `LowLatency` 默认 `publication_window`（如 `min(256 KiB, capacity - 8)`）。

---

## 6. 验证计划（Phase 1）

```bash
export PATH="/Users/gongzhijie/Desktop/bin/mcpp:$PATH"
mcpp test latest_ring_test
mcpp test latest_channel_test
mcpp test
mcpp run --features mcpp-tests test_mcpp_import
mcpp test --profile asan latest_ring_test
mcpp test --profile tsan latest_ring_test
mcpp run --profile release --features benchmarks salias_latest_ring_bench
```

**验收标准**：
- 全量测试、ASan、TSan、C++23 模块检查全部通过；
- 并发绕环压测下 **0 撕裂读**；
- `connect()` 默认 `PROT_READ` 只读映射验证通过；
- 微基准实测确认空轮询延迟与 N=1/2/4/8 吞吐扩展性显著优于现有 `LatestMpmcChannel`。

## 7. 审查与验收记录

### 实施结果

| 阶段 | 已完成的工作 | 验证重点 |
|---|---|---|
| 1 | 定长槽序号校验、独立发布环、四拓扑 `LatestChannel`、默认只读连接 | 内核映射权限、100 个独立订阅者、跨进程发布与广播、写端接替 |
| 2 | `RawPayloadSchema`、Seqlock 描述符环 + 无头双映射字节 Arena、预分配写缓冲 | 空帧、短缓冲 `try_poll`、跨边界复制、失步恢复、有界二分跳读和计数 |
| 3 | 移除旧 Latest 与订阅策略，增加 `FifoSpsc`、`FifoSpmc` 单环路径，内联 `LowLatency` 判空并调整默认窗口 | 六种可靠模式、晚加入时的提交缺口、TTL、背压、批量收发与模块导入 |

### 审查决定

- 覆盖写时，直接将共享槽的可写 `span` 交给调用方会让普通写与读者的原子读取发生竞争。`try_claim` 和 `try_publish` 使用写端本地缓冲，提交时按原子字复制，放弃预留会取消本次写入。
- 新读者从各环已提交的尾部开始。定长与变长失步后均跳至最新完整消息待取。无参 `skip_to_latest()` 推进所有环，指定索引时仅推进该环。
- 每环只允许一个发布端，正常析构后可重新申请。发布进程异常退出可能留下占用标记，需协调重建。可靠控制段使用 v16，旧模式值 4 保留。Latest 和 Fixed 各自使用独立的 v1 控制段。升级时需统一重编并重建旧 Latest 通道。
- macOS 的共享内存实现对名称长度、打开标志和文件大小取整有额外约束。调整了 Darwin 的 `shm_open` 标志、Fixed 名称前缀和页大小校验，并用系统链接器运行 macOS ASan。

### 验证结果

在 macOS arm64、16 KiB 页、Clang 23.1.3 上，开发版、发布版、ASan、TSan 和 `--strict` 各通过 31 个测试程序。GoogleTest 在本机跳过 5 个依赖 Linux 非对称屏障的用例和 2 个不适用的参数组合。定长和变长并发绕环各执行 15 万次发布，4 名读者逐字校验，检测到 0 次撕裂，接收数与丢失数之和均正确。

`test_mcpp_import`、`checks/verify.sh`、`tools/check_mcpp.py` 及 `tools/check_channel_api.py` 均通过，覆盖独立消费者、打包、示例、压力测试、24 个核心导出与 44 项负向编译检查。Linux `hugetlbfs` 实机验证及 `--ipc` 中的 Aeron 对照留待 Linux 环境。

### 广播基准

[基准程序](../../bench/latest_ring_bench.cpp)在发布版交替运行新旧实现 7 组，表中取各组结果的中位数。每组预热 1 轮、计时 5 轮，每轮发布 16,384 条 64 B 消息。每名读者必须按序收到全部消息，发布吞吐按首条发送至最慢读者完成计时，总交付吞吐包含所有读者。每 16 条采样一次端到端延迟。空轮询以 7 轮各 100 万次的循环耗时折算。

旧版基于 `89cbabb`，在临时副本中适配 Darwin 打开标志和第三方头文件，注册同一基准并定义 `SALIAS_BENCH_BASELINE=salias::LatestMpmcChannel`。旧版为 2 MiB、90% 水位的类型化通道，新定长为 16,384 槽，新变长为 2 MiB。吞吐单位为百万条/秒，延迟单位为 ns。

| 实现 | 读者 | 空轮询 | 发布吞吐 | 总交付吞吐 | P50 | P99 |
|---|---:|---:|---:|---:|---:|---:|
| v7 定长消息 | 1 | 3.85 | 8.10 | 8.10 | 292 | 7,583 |
| 新定长 | 1 | 0.42 | 19.38 | 19.38 | 125 | 6,458 |
| 新变长 | 1 | 0.29 | 24.43 | 24.43 | 125 | 14,667 |
| v7 定长消息 | 2 | 3.92 | 10.28 | 20.55 | 250 | 792 |
| 新定长 | 2 | 0.42 | 18.40 | 36.79 | 125 | 167 |
| 新变长 | 2 | 0.29 | 22.39 | 44.77 | 166 | 37,666 |
| v7 定长消息 | 4 | 3.88 | 4.15 | 16.60 | 416 | 1,125 |
| 新定长 | 4 | 0.42 | 13.76 | 55.05 | 167 | 5,625 |
| 新变长 | 4 | 0.29 | 17.83 | 71.32 | 167 | 9,083 |
| v7 定长消息 | 8 | 3.88 | 2.18 | 17.48 | 875 | 4,792 |
| 新定长 | 8 | 0.42 | 6.13 | 49.04 | 292 | 2,166 |
| 新变长 | 8 | 0.29 | 8.87 | 70.98 | 292 | 802,000 |

同机同负载下，新定长的发布吞吐为旧版的 1.79–3.32 倍，空轮询摊销耗时降至 0.42 ns。4 读者定长 P99 从 1.125 µs 升至 5.625 µs，8 读者变长 P99 达 802 µs。该基准衡量整批消息均能放入环内时的广播性能，持续覆盖场景由并发绕环测试单独验证。
