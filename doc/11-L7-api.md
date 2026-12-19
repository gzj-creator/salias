# salias 公共接口

应用包含 `<salias/salias.hpp>` 或在 C++23 翻译单元使用 `import salias;`。
[可运行入门程序](../README.md)和[迁移表](migration/channel-api-convergence.md)分别覆盖首次接入和升级。

## 创建、连接和端点

| 类型 | 创建 | 连接时核对 |
|---|---|---|
| `Channel<Mode, Schema>` | `create({.name = "orders"})` | v16、模式、类型、容量、窗口、发布协议 |
| `FixedChannel<Topology, Schema, Slots, Producers, Consumers>` | `create("ticks")`，可传第二个参数 `HugePage` | 固定控制段 v1、槽布局、参与者数量、类型 |
| `LatestChannel<LatestTopology, Schema, Capacity, Producers>` | `create("recent")`，可传 `HugePage` | Latest v1、拓扑、类型、容量、发布者数 |

三者都用 `connect(name)` 连接。名称为 1 至 128 个 ASCII 字母、数字或 `-_.`。
创建者独占名称，最后一个持有创建方状态的对象销毁时移除名称。连接端只解除本地映射。
同名重建前旧控制段会退役，连接端在打开数据段后再次检查状态。连接操作允许有限等待，
未找到或未就绪返回 `NotFound`。应用应在接收端完成注册后再发送需交付的第一条消息。

`create`、`connect`、`publisher()` 和 `subscriber()` 都返回 `salias::Result<T>`，
即 `std::expected<T, salias::Error>`。直接检查结果即可。常见错误包括
`BadConfig`、`VersionMismatch`、`SchemaMismatch`、`PlatformFail`、`OutOfMemory`、
`NoPublisherSlots` 和 `NoSubscriberSlots`。通用通道可用
`connected_consumer_count()` 查询当前进程身份仍有效的注册数量。

- 通用通道的发布槽数为 1 至 16，订阅槽数为 1 至 8。SPSC 和 MPSC 只能有一个订阅槽。
  端点副本共享同一个槽和游标，每个端点及其副本须串行使用。多个并行写者应各申请一次。
  最后一个副本销毁时归还订阅槽，正常完成全部提交后也归还发布槽。进程异常退出时，不能假定
  发布槽或全序缺口会自动恢复。若写者留下未提交预留，需协调所有进程重建通道。
- 通用通道的新订阅从注册时的预留尾开始，跳过此前已预留的消息。不要通过反复新建订阅端轮询。
  新发布者取得已归还的环后延续序号。跨进程切换写者时，即使对端很早就已连接，也从最新进度继续。
- 固定槽端点只可移动。每个索引由一个执行线程独占，参与者在发送前全部就位。
  单一参与者省略索引，多参与者用从 0 开始的索引，例如 `publisher(1)`。
  应用负责索引唯一性和进程协调。不能在运行中重新打开同一索引接替已有读写者。
- `fork` 后子进程应重新 `connect` 和取得自己的端点。仅销毁继承的对象不会释放父进程的注册或名称。

## 排序、窗口与发布协议

`FifoSpsc` 和 `FifoSpmc` 要求 `num_producers = 1`，分别用于单订阅者和多订阅者。
`FifoMpsc` 和 `FifoMpmc` 在每个发布者内按预留顺序交付。
`OrderedMpsc` 和 `OrderedMpmc` 按跨发布者的全局预留序号交付，遇到较早缺口会停下。
多订阅者独立接收全量，可靠通道按最慢读者的进度释放空间。没有活跃订阅者时也不承诺无限写入。

| `Config` 字段 | 默认 | 适用范围与限制 |
|---|---|---|
| `name` | 空，必须提供 | 通用通道的名称 |
| `capacity` | 1 MiB | 通用通道每环字节数，2 的幂且为系统页大小的整数倍 |
| `num_producers`、`num_consumers` | 各 1 | 通用通道的发布槽和订阅槽数 |
| `huge` | `HugePage::None` | Linux 的 `Size2MB`、`Size1GB` 要求相应的页资源和对齐。目录由 `SALIAS_HUGETLBFS_DIR` 指定 |
| `profile` | `Profile::Throughput` | 通用可靠通道可改为 `Profile::LowLatency` |
| `publication_window` | 0 | 通用通道取协议默认窗口 |
| `publication_window_messages` | 0，不额外限制 | 可靠通道按每环在途条数背压 |

`Throughput` 按连续提交的尾位置批量读取，默认窗口为整环。`LowLatency` 以原子帧头标记可见性，
每环留 8 B 的停止标记，默认窗口为 `min(256 KiB, capacity - 8)`，显式设置也必须留出这 8 B。
连接方自动采用创建者的选择，可用 `profile()` 和 `publication_window()` 查看。
字节和条数上限同时生效。全序模式还会拒绝能使其他环领先完整 24 位序号周期的窗口。

普通帧大小为 `8 + align_up(payload_size, 8)` 字节，带有效期的帧另加 8 字节。
例如默认 1 MiB 环的低延迟窗口中，普通正文最多 262,136 B，带有效期时最多 262,128 B。
类型化通道创建时必须至少能容纳一条普通消息。超过单帧上限会返回 `MessageTooLarge`，
可恢复的空间不足返回 `BackPressured`。固定槽的容量单位是每个发布者的槽数，至少 2 个并且为 2 的幂。

## 可靠通道的发送与借用

- `send(value)` 复制一次对象表示，`send(bytes)` 发送字节内容，包括空消息。成功返回
  `Result<void>`。原始字节通道可以用 `send_batch(views)` 发送一组只读字节视图。
  返回实际发布的前缀长度，空批次返回 0，下一次只重试未发送的后缀。
- `try_publish(size, writer)` 在成功预留后执行一次同步的 `noexcept` 写入函数，
  随后自动提交。类型化和固定槽通道省略 `size`。写入函数签名为
  `void(std::span<std::byte>) noexcept`，必须填满正文，不应重入或销毁同一端点。
- 需要延后提交时，使用 `try_claim(size)`，类型化和固定槽使用 `try_claim()`。
  写完 `claim->payload()` 后，原发布端调用 `commit(std::move(*claim))`。
  错误归属、已移出和重复提交返回 `BadConfig`。归属错误不会消耗预留，仍可交回原发布端。
  固定槽每个端点最多一份待提交预留。通用通道乱序提交只公开连续前缀。
- 正文视图不可跨越提交或回调返回。发布端必须覆盖手动预留的完整生命周期。
  遗弃预留会阻塞后续交付，通用预留在调试构建中还会触发断言。
- 通用通道支持 `send_for`、`try_claim_for`，变长通道还支持
  `send_batch_for`。最后一个参数是 `std::chrono::nanoseconds`。负值返回
  `BadConfig`，零值立即过期。截止时间从调用开始计算，预留后的填写时间也包括在内。
  批次共享一个截止时间，订阅端自动跳过过期消息并累加 `expired_messages()`。

## 默认吞吐模式怎么读

直接调用 `poll(handler)`。通用可靠通道仍然使用 `Channel`、`Publisher` 和 `Subscriber`。
`Profile` 是创建者选择的枚举，默认值为 `Throughput`。无需设置批量参数或额外创建端点。

```cpp
#include <cstdint>
#include <salias/salias.hpp>

int main() {
  using Quotes = salias::Channel<salias::Mode::FifoMpsc>;
  auto ch = Quotes::create({.name = "quotes-demo"});
  if (!ch) return 1;
  auto sub = ch->subscriber();
  auto pub = ch->publisher();
  if (!sub || !pub) return 2;

  for (std::uint64_t i = 0; i < 3; ++i) {
    if (!pub->send(i)) return 3;
  }
  std::size_t bytes = 0;
  auto consume = [&](const salias::Message& m) noexcept {
    bytes += m.payload.size();
  };
  auto n = sub->poll(consume);  // 本例有 3 条，调用回调 3 次
  if (n != 3 || bytes != 3 * sizeof(std::uint64_t)) return 4;
  return sub->poll(consume) == 0 ? 0 : 5;
}
```

1. 发布端每次提交后公布可连续读取的尾位置，发送一条也能让对端读到。
2. FIFO 订阅端复用上次观察到的尾位置，追平后才重新读取共享进度。在可见范围内，
   它从同一个环连续解码并在栈上保存一块消息描述符。变长正文留在共享环内。
3. 每条消息分别调用一次回调，块内回调全部结束后才把这一块的消费进度写回共享区。
   如果本次还有额度，可继续扫描其他发布环。Ordered 按全局预留顺序取消息。
4. 没有可读消息就返回已处理的条数，不等待凑满。单独使用 `try_recv()` 仍然只借用一条。

频繁调用且每次只希望取一条时可用 `poll<1>(consume)`。若要提高单次处理上限并及时归还空间，
可用 `poll<8, 64>(consume)`。切换为低延迟时只改创建参数
`Quotes::create({.name = "quotes-demo", .profile = salias::Profile::LowLatency})`。
连接方仍使用 `Quotes::connect("quotes-demo")`。两端通过 `ch->profile()` 查看实际协议。

## 可靠通道的接收与轮询

| 写法 | 每块上限 | 一次调用的总上限 |
|---|---:|---:|
| `poll(handler)` | Throughput、固定槽 32，LowLatency 8 | 与块上限相同 |
| `poll<8>(handler)` | 8 | 8 |
| `poll<8, 64>(handler)` | 8 | 64 |
| `poll<1>(handler)` | 1 | 1 |

两个参数都是编译期正整数。空轮询立即返回 0。通用轮询的栈上消息描述符个数为
`min(Chunk, MaxMessages)`，总量大时用较小的第一参数控制栈空间。每个非空块在回调完成后归还，
跨环、过期或可见尾都可能使块提前结束。回调须为 `noexcept`，不要重入或手动释放同一端点。
字节通道传入 `const salias::Message&`，类型化和固定槽传入 `const T&`。需要保留数据时在回调内复制。

`try_recv_copy()` 返回 `Result<std::optional<T>>`。成功但为空表示当前没有消息。
字节通道用 `try_recv_copy<T>()`，长度不符时消费这条消息并返回 `PayloadSizeMismatch`。
通用通道另有阻塞的 `recv_copy()`。字节通道可以用 `try_recv()` 或阻塞的 `recv()`
借用消息，处理完调用 `release(*message)`。阻塞接收内部先自旋再等待通知，没有应用级超时，
需要退出条件时使用非阻塞接口。固定槽只返回本地值。

## 类型与 Latest

`Schema<T, Id, Version>` 要求非零 ID 和版本。类型必须平凡可复制且可平凡复制构造，
不得携带进程内指针或视图。传输包含对象填充，协议两端共享相同布局和字节序。
同尺寸字段含义改变时也要增加版本。类型化发送只接受声明的类型，不能用隐式数值转换。
变长通道与类型化通道不能混连。

### Latest 的订阅、跳读与复制

`LatestChannel<LatestTopology, Schema, Capacity, Producers>` 的 `create(name)` 获取读写映射，
`connect(name)` 用 `O_RDONLY` 打开控制段和数据段，以 `PROT_READ` 映射。只读端申请发布者返回
`BadConfig`。远端写者用 `connect(name, OpenMode::ReadWrite)`。

- `Spsc`、`Spmc` 调 `publisher()`。`Mpsc`、`Mpmc` 默认有两个写者，调用 `publisher(index)`，
  `index` 从 0 开始。每条发布环只允许一个写端，重复申请返回 `NoPublisherSlots`。正常析构后可以接替。
  发布进程异常退出可能留下占用的写端，需要协调重建通道。
- 四种拓扑均可动态调用 `subscriber()`。创建时从各环的已提交尾开始，后续在各环间轮转。
  读者的游标和计数器属于本地端点，写者无须等待慢读者。端点只可移动，由单线程串行使用。
- 定长 `Capacity` 是每环槽数，至少 2 且为 2 的幂。`send(value)` 发布，`try_recv_copy()` 返回本地值。
  发生覆盖或复制期间序号改变时，读取返回 `Error::Lagged`，跳到最新完整消息并保留该条未读。
- `RawPayloadSchema` 的容量按字节计，须为 2 的幂并按系统页和指定大页对齐。`send(bytes)` 支持空消息。
  控制段维护 Per-slot Seqlock 帧描述符环，数据段为无帧头的 8B 对齐双映射字节环；单帧最大长度由
  `Ring::max_payload_size()` 给出（约容量的 93.75%），超出返回 `MessageTooLarge`。环绕写按 `O(1)` 分块推进覆写前哨并原地覆盖，
  失步时与定长环一致跳到最新完整消息并保留该条未读。
- `try_recv_copy(buffer)` 返回 `Result<std::optional<std::size_t>>`，空值表示暂无消息，长度 0 表示空帧。
  目标空间不足返回 `PayloadSizeMismatch`，可用更大的缓冲区重试。只使用成功返回的有效字节。
- `poll<N>(handler)` 或变长的 `poll<N>(buffer, handler)` 最多交付 N 条，默认 32；变长另提供 `try_poll<N>(buffer, handler)`
  显式报告 `PayloadSizeMismatch` 等接收错误。处理器须为 `noexcept`，
  分别接收 `const T&` 或 `std::span<const std::byte>`。变长回调复用调用方的缓冲区。
- `lagged_messages()` 累计因失步未交付的条数。`skip_to_latest()` 将各环推进到最后一条未读消息，
  可传索引只处理一个环。返回本次总推进条数，已淘汰部分计入 `lagged_messages()`，主动跳过的部分计入
  `skipped_messages()`。`lagged_messages(index)` 查询单环。
- `try_claim()` 和 `try_publish(writer)` 使用写端本地缓冲，变长版本在首参数传正文长度。
  每端点同时最多一份预留，`commit` 用原子字复制到共享区，销毁未提交的预留即取消。

```cpp
#include <algorithm>
#include <array>
#include <span>
#include <salias/salias.hpp>

int main() {
  using Stream = salias::LatestChannel<salias::LatestTopology::Spmc,
                                       salias::RawPayloadSchema, 65536>;
  auto owner = Stream::create("samples").value();
  auto connection = Stream::connect("samples").value();
  auto reader = connection.subscriber().value();
  auto writer = owner.publisher().value();
  std::array<std::byte, 3> sample{std::byte{1}, std::byte{2}, std::byte{3}};
  writer.send(sample).value();
  std::array<std::byte, 128> buffer;
  auto received = reader.try_recv_copy(buffer);
  if (!received || !*received) return 1;
  return std::ranges::equal(std::span(buffer).first(**received), sample) ? 0 : 2;
}
```
