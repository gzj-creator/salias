# salias

salias 是一个 C++23 消息库，支持同机共享内存、跨机 UDP 和连接两者的 Both 桥。
同机进程通过名称连接，无需单独运行消息服务。
只用 **mcpp** 构建和管理依赖，支持头文件和 `import salias;` 两种写法。

**升级到 v9.0.0**　请统一重编库、模块和下游应用。独立旁路桥接入口由
`UdpEgressBridge` / `UdpIngressBridge` 收拢为单一非模板类 `ChannelBridge::attach<Mode, Schema>(shm_name, BridgeConfig)`，
`BothConfig::ingress` 替换为 `BridgeDirection direction`（`LocalToRemote` / `RemoteToLocal`）。从 v8.0.x 升级时，先排空并重建旧版
`Channel` 的 Both 桥接通道和非 SPSC 的 `FixedChannel`。从 v7.0.0 升级还需将
`LatestMpmcChannel` 迁移到 `LatestChannel`，并重建所有共享内存通道。
详见[迁移表](doc/migration/channel-api-convergence.md)。

## 快速开始

在下游项目的 `mcpp.toml` 中加入路径依赖。示例假设两个项目位于同一目录下。

```toml
[dependencies]
salias = { path = "../salias" }
```

以一条行情为例。先注册订阅者，再发送第一条消息。`poll` 在回调结束后自动归还空间。

```cpp
#include <cstdint>
#include <iostream>
#include <salias/salias.hpp>

struct Quote {
  std::uint64_t symbol;
  std::int64_t price;
};

using QuoteSchema = salias::Schema<Quote, 0x51554F5445, 1>;
using Quotes = salias::Channel<salias::Mode::FifoMpsc, QuoteSchema>;

int main() {
  auto channel = Quotes::create({.name = "quotes"});
  if (!channel) return 1;

  auto pub = channel->publisher();
  auto sub = channel->subscriber();
  if (!pub || !sub) return 2;

  if (!pub->send(Quote{1001, 12345})) return 3;
  const auto count = sub->poll([](const Quote& q) noexcept {
    std::cout << q.symbol << ' ' << q.price << '\n';
  });
  return count == 1 ? 0 : 4;
}
```

拆成两个进程时，创建端保留 `Quotes::create({.name = "quotes"})` 和订阅代码，
发布端用 `Quotes::connect("quotes")` 取得通道后调用相同的 `publisher()` 和 `send()`。
连接方自动读取创建方选择的协议和窗口。[跨进程示例](example/ipc/simple/README.md)包含启动顺序和错误处理。

## 发布端重启后继续使用原通道

默认的 `ShmLifetime::Scoped` 随创建方最后一个句柄释放。需要由发布端建段、订阅端跨发布进程重启继续读时，
发布端首次启动和后续重启都可以使用同一段代码。

```cpp
auto channel = Quotes::open_or_create({
    .name = "quotes",
    .shm_options = {.lifetime = salias::ShmLifetime::Persistent},
});
if (!channel) return 1;
auto pub = channel->publisher();
if (!pub) return 2;  // 按 pub.error() 区分槽位占用和需要恢复的情况
```

订阅端用 `Quotes::connect("quotes")` 和 `subscriber()` 注册一次。发布进程在写入途中退出时，
新发布端取得 `publisher()` 后可继续发送。原订阅端保留游标，只读完整提交的消息，无需重连。
FIFO 通常直接复用未提交的尾部。已有后续提交或已分配跨发布者全局序号时，订阅端自动跳过缺口。

仅在业务下线、停止发布并排空消息后调用 `Quotes::unlink("quotes")`。
共享内存只在本机系统保留它期间有效，机器重启后可能丢失。已有段的身份或元数据无法验证时，
请检查 `RecoveryRequired` 的原因，避免自动删段。
参见[三类通道的恢复边界](doc/11-L7-api.md#持久共享内存)。

## 选哪种通道

| 消息与交付要求 | 使用入口 | 需要决定什么 |
|---|---|---|
| 变长数据、动态订阅、TTL 或全局顺序 | `Channel<Mode>` 或 `Channel<Mode, Schema>` | 排序方式和订阅人数 |
| 固定大小、参与者固定、每个写者内部有序 | `FixedChannel<Topology, Schema, Slots>` | 拓扑与每个写者的槽数 |
| 读者可以落后，写者持续发布 | `LatestChannel<LatestTopology, Schema, Capacity>` | 拓扑、每个写者的槽数或字节数 |

- 单写者用 `Mode::FifoSpsc` 或 `FifoSpmc`。多写者用 `FifoMpsc` 或 `FifoMpmc`。
  需要跨写者全局顺序时换成 `OrderedMpsc` 或 `OrderedMpmc`。
- 固定槽有 `Spsc`、`Mpsc`、`Spmc` 和 `Mpmc` 四种拓扑。
  只有一个发布者或订阅者时直接调用 `publisher()` 或 `subscriber()`，有多个时各自传独占索引。
- Latest 支持四种拓扑。每个订阅者持有本地游标，默认只读连接。`Spsc` 和 `Spmc` 使用 `publisher()`，
  `Mpsc` 和 `Mpmc` 使用 `publisher(index)`。跨进程发布要用 `connect(name, salias::OpenMode::ReadWrite)`。
- 所有多订阅模式都广播消息，每位订阅者有自己的进度。要让多个线程分摊处理同一条流，需由应用分工。

沿用上面的 `QuoteSchema`，固定槽和最新窗口可分别这样声明。

```cpp
using FastQuotes = salias::FixedChannel<salias::FixedTopology::Spsc, QuoteSchema, 1024>;
using RecentQuotes = salias::LatestChannel<salias::LatestTopology::Spmc, QuoteSchema, 1024>;
using RecentBytes = salias::LatestChannel<salias::LatestTopology::Spmc, salias::RawPayloadSchema, 1u << 20>;
```

固定槽使用 `FastQuotes::create("fast-quotes")`，Latest 使用
`RecentQuotes::create("recent-quotes")`。上例的端点、发送和轮询代码可直接复用。
变长 Latest 用 `sub->try_recv_copy(buffer)` 或 `sub->poll(buffer, handler)` 读取到调用方缓冲区。
单条读取遇到 `Error::Lagged` 时游标已恢复，重试即可。
类型化通道要求两端约定相同的消息类型布局、非零 ID 和版本，消息对象不能携带进程内指针。

## 常用操作

| 目的 | 调用 | 要点 |
|---|---|---|
| 发送一个值或一段字节 | `pub->send(value)` | 返回 `Result<void>`，成功只检查一次 |
| 同步填写正文 | `pub->try_publish(writer)` | 变长通道在回调前加正文长度，成功预留才执行回调 |
| 延后提交 | `pub->try_claim()` 和 `pub->commit(std::move(*claim))` | 变长通道需传长度，Latest 在提交时从本地预留区复制 |
| 批量消费 | `sub->poll(handler)` | 回调须为 `noexcept`，空队列立即返回 0 |
| 单条复制接收 | `sub->try_recv_copy()` | 返回 `Result<std::optional<T>>`，空值表示暂无消息 |
| 可靠 `Channel` 借用变长正文 | `sub->try_recv()` 和 `sub->release(*msg)` | 释放后不可再访问正文 |

一般无需指定轮询参数。需要控制每次的工作量时，`poll<8>(handler)` 最多读 8 条，
`Channel` 和 `FixedChannel` 还支持 `poll<8, 64>(handler)`，每块最多 8 条、整次最多 64 条。每块处理后确认进度。
端点由一个线程串行使用。背压时重试，其他错误按 `result.error()` 处理。

通用可靠通道默认用 `Profile::Throughput`。短请求应答可以在创建时加
`.profile = salias::Profile::LowLatency`。默认每环在途窗口为 `min(256 KiB, capacity - 8)`，每条 64 B 消息含帧头占
72 B，默认 1 MiB 环最多积压 3,640 条。大消息需要检查 `publication_window`。
详见[接口与边界](doc/11-L7-api.md)。

## 在本仓库构建与验证

```bash
mcpp build --release
mcpp test
mcpp test --profile release persistent_recovery_test
mcpp run --release --features examples salias_example_simple_fifo_mpsc
mcpp run --release --features benchmarks salias_bench_channel_stress
mcpp run --release --features benchmarks salias_bench_channel_stress -- --compare-lifetimes
mcpp run --release --features benchmarks salias_latest_ring_bench
```

默认只构建库，测试由 mcpp 自动发现并解析 `compat.gtest`。外部项目无需手动填写头文件目录。
可运行 `mcpp pack --release salias` 生成本机包，将下游的路径依赖指向解压后的包根目录。
[最小下游项目](checks/consumer/mcpp.toml)演示了这种接入方式。

在 GCC 16 下，如果下游同时编译头文件和模块，依赖路径中的非 ASCII 字符可能触发
`INCLUDE-TRANSLATE` 错误。可将包解压到纯 ASCII 路径，或让路径依赖指向一个纯 ASCII
路径的符号链接。仓库自身的测试和示例可直接在中文目录运行。

```bash
mcpp test --profile release
mcpp test --profile asan
mcpp test --profile tsan
bash checks/verify.sh
# Linux 上追加命令行边界、跨进程收发和 Aeron 对照
bash checks/verify.sh --ipc
```

`asan` 同时启用 ASan 和 UBSan。Linux 上若 TSan 启动遇到地址布局冲突，可仅对测试进程使用
`setarch "$(uname -m)" -R mcpp test --profile tsan`。完整检查使用 Python 3.11+ 和 tar。
`python3 tools/check_mcpp.py` 另行验证独立下游的头文件、模块和锁定重建。
Aeron 1.52.0 仅供 Linux 对照工具使用，从仓库自带的源码归档构建。

## 性能与文档

`salias_bench_channel_stress --compare-lifetimes` 交替测量 Scoped 和 Persistent。
每种配置预热一轮、计时十轮，报告每条 64 B 消息的平均耗时。建段、申请端点和清理都在计时区间外。
多写者 Ordered 需要原子分配全局序号。若业务允许攒批，可比较 `ordered_2p_64b_poll` 和
`ordered_2p_64b_batch8_poll`，后者用 `send_batch` 一次预留最多 8 条消息。

[合并后的同机对照](doc/v7-integration.md)分别给出公开固定槽接口、底层 Fast Ring、通用 FIFO
和 Aeron 的数据，并用相同负载比较 v6.2.1 和 v7.0.0。历史结果可在
[性能报告](doc/performance-report.md)中查找。

[示例](example/README.md) · [迁移表](doc/migration/channel-api-convergence.md) ·
[实现布局](doc/12-project-layout.md) · [基准复现](tools/aeron_compare/README.md) ·
[发布记录](doc/release_note.md)
