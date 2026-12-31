# salias 公共接口

应用包含 `<salias/salias.hpp>` 或在 C++23 翻译单元使用 `import salias;`。
[可运行入门程序](../README.md)和[迁移表](migration/channel-api-convergence.md)分别覆盖首次接入和升级。

## 默认 IPC 后端的创建、连接和端点

| 类型 | 创建 | 连接时核对 |
|---|---|---|
| `Channel<Mode, Schema>` | `create({.name = "orders"})`，可用 `Config::shm_options` 配置权限与 stale 重建 | v18、模式、类型、容量、窗口、发布协议、创建者身份 |
| `FixedChannel<Topology, Schema, Slots, Producers, Consumers>` | `create("ticks")`，可传 `HugePage` 与 `ShmOptions` | 固定控制段 v3、拓扑、桥槽字段、槽布局、参与者数量、类型、创建者身份 |
| `LatestChannel<LatestTopology, Schema, Capacity, Producers>` | `create("recent")`，可传 `HugePage` 与 `ShmOptions` | Latest v2、拓扑、类型、容量、发布者数、创建者身份 |

三者都用 `connect(name)` 连接。名称为 1 至 128 个 ASCII 字母、数字或 `-_.`。
`ShmOptions::lifetime` 默认 `ShmLifetime::Scoped`。最后一个持有创建方状态的对象销毁时移除名称。
连接端只解除本地映射。选择 `ShmLifetime::Persistent` 后，发布成功的通道保留至显式清理。
两种生命周期都支持 `open_or_create`。重开时若在纯 IPC、Both 入站桥和 Both 出站桥之间切换，
会返回 `BadConfig`。本机进程要接入已有的 Both 通道时，可用 `Transport::Ipc` 的 `connect(name)`。
`ShmOptions::permissions` 默认 `ShmPermissions::OwnerOnly`（`0600`），可选 `GroupReadOnly`（`0640`）、
`GroupReadWrite`（`0660`）、`PublicReadOnly`（`0644`）和 `PublicReadWrite`（`0666`）。
`ShmOptions::on_existing` 默认 `OnExisting::Exclusive`，此时 `create` 遇到同名就绪通道会返回 `AlreadyExists`。
选择 `OnExisting::RecreateIfStale` 时，确认同账号原创建进程已退出后可回收 Scoped 实例并创建空通道。
此选项不会回收已就绪的持久通道。连接端在打开数据段后再次检查状态，Scoped 创建进程已死时返回 `SessionLost`。
连接操作允许有限等待，未找到或未就绪返回 `NotFound`。应用应在接收端完成注册后再发送需交付的第一条消息。

`create`、`connect`、`publisher()` 和 `subscriber()` 都返回 `salias::Result<T>`，
底层使用 `salias::detail::Expected<T, salias::Error>`。`if (result)` 检查成功状态，
`*result` 读取成功值。常见错误包括
`BadConfig`、`VersionMismatch`、`SchemaMismatch`、`PlatformFail`、`OutOfMemory`、
`NoPublisherSlots`、`NoSubscriberSlots`、`AlreadyExists`、`PermissionDenied`、`RecoveryRequired` 和 `SessionLost`。
通道与端点的 `alive()` 查询实例是否就绪，Scoped 还检查创建者存活。通用订阅端的 `recv_result()`
在通道退役或 Scoped 创建者退出时返回 `SessionLost`（`recv()` 返回空消息，`recv_copy()` 返回 `SessionLost`）。通用通道可用
`connected_consumer_count()` 查询当前进程身份仍有效的注册数量。

- 通用通道的发布槽数为 1 至 16，订阅槽数为 1 至 8。SPSC 和 MPSC 只能有一个订阅槽。
  端点副本共享同一个槽和游标，每个端点及其副本须串行使用。多个并行写者应各申请一次。
  最后一个副本销毁时归还订阅槽，正常完成全部提交后也归还发布槽。Scoped 写者异常退出并留下
  未提交预留时，接管可能返回 `RecoveryRequired`。需要跨写者崩溃继续交付时请选择持久模式。
- 通用通道的新订阅从注册时的预留尾开始，跳过此前已预留的消息。不要通过反复新建订阅端轮询。
  新发布者取得已归还的环后延续序号。跨进程切换写者时，即使对端很早就已连接，也从最新进度继续。
- 固定槽端点只可移动。每个索引由一个执行线程独占，参与者在发送前全部就位。
  单一参与者省略索引，多参与者用从 0 开始的索引，例如 `publisher(1)`。
  Scoped 由应用保证索引唯一性。持久模式下每个索引由库独占，端点关闭或确认进程退出后可接管。
- `fork` 后子进程应重新 `connect` 和取得自己的端点。仅销毁继承的对象不会释放父进程的注册或名称。

## 持久共享内存

同一账号的发布进程可反复调用 `open_or_create`，参数与各自的 `create` 一致。
创建、重开、清理使用同一名称锁。所有管理进程应使用相同的 `SALIAS_RUNTIME_DIR`，使用大页时还要指向同一个
`SALIAS_HUGETLBFS_DIR`。新端点申请和接管要求 PID 命名空间可核对。其他账号按权限用 `connect`。

```cpp
constexpr salias::ShmOptions keep{.lifetime = salias::ShmLifetime::Persistent};
auto orders = Orders::open_or_create({.name = "orders", .shm_options = keep});
auto ticks = FixedTicks::open_or_create("ticks", salias::HugePage::None, keep);
auto latest = RecentTicks::open_or_create("recent", salias::HugePage::None, keep);
```

- `create` 保持独占创建语义。对就绪的持久通道再次调用会返回 `AlreadyExists`。
- `open_or_create` 在名称空闲时创建，否则检查生命周期、权限、大页、schema、拓扑和容量。
  可靠通道还要匹配发布协议、实际窗口、参与者数量和桥槽。配置不符时保留原实例并返回错误。
  创建进程在发布就绪前崩溃时，重开会在确认原进程死亡后回滚未完成的初始化。
- `connect` 从控制段读取生命周期。持久通道即使所有句柄都关闭也可再次连接。
  `alive()` 表示实例可用，发布者可以暂时离线。阻塞接收者会继续等待。

| 通道 | 发布端重启时 | 订阅进度 |
|---|---|---|
| `Channel` | `publisher()` 检查已退出的写者，保留完整提交，复用未提交尾部或修复缺口 | 原订阅者保留进度。新订阅从注册时的预留尾开始 |
| `FixedChannel` | 按原索引打开，依据槽位完成序号恢复写尾。未提交的槽可重新填写。存活的端点及手动预留继续占有索引 | 按原索引从上次确认的位置继续。批次中断可能再次交付尚未确认的消息。离线读者仍会引起背压 |
| `LatestChannel` | 按原索引重新申请写端，或通过 `connect(name, OpenMode::ReadWrite)` 挂载后申请 | 原订阅者保留本地游标，落后时仍可能返回 `Lagged`。新订阅从已提交尾开始 |

### 可靠通道在写入中断后如何恢复

`open_or_create` 负责挂载共享段。申请 `publisher()` 或注册 `subscriber()` 时，库会先核实写者身份，
只接管已确认退出的进程。暂停、调度延迟或超时都不能证明写者死亡。所有槽仍被占用时返回
`NoPublisherSlots`。存活的发布者仍需完成自己的手动预留。

- FIFO 的每个发布环独立恢复。只有一个发布槽的 Ordered 也按此规则处理。若中断的写入位于尾部，
  接管者通常直接从最后一次提交处续写，同时归还对应的字节和消息数窗口。
- 若缺口后已有乱序提交，或已有订阅者从更晚的预留位置开始读，恢复会保留这些位置。
  多发布槽 Ordered 还要保留分配给其他写者的全局顺序。无法回退的未提交帧标为填充帧，
  订阅端自动跳过，按原有流控规则归还空间。填充帧不会进入回调，也不增加 `expired_messages()`。
  可见的 `Message::sequence` 因此可能跳号。小窗口下，发布者可能要等订阅者跳过填充帧后才能继续发送。
- 多发布槽 Ordered 中，若其他发布者被较早的预留挡住，持续轮询或阻塞接收的订阅者也会低频检查
  写者状态并尝试恢复，无需等故障进程重启。恢复过程可重复执行。
- 等长批次以本次实际预留的首帧提交为界。提交前中断的整批都不可见，变长批次逐帧保留已提交的前缀。
  进程可能在提交后、调用返回前退出。应用若要重试同一笔业务，可用业务 ID 去重。

身份、后端目录或恢复元数据无法安全核对时，仍可能返回 `RecoveryRequired`。先核对运行环境和原实例，
再决定是否需要停机重建。详见[恢复协议](9-L5-channel.md#持久通道的预留与接管)和
[跨进程场景测试](../tests/ipc/channel/persistent_recovery_test.cpp)。

### 清理持久通道

业务下线时，先停止写入、排空需要的消息，再用同类型的 `Orders::unlink("orders")` 清理。
此操作返回 `Result<void>`，只移除当前名称对应的持久实例。名称不存在返回 `NotFound`，Scoped 返回 `BadConfig`。
清理会标记退役、唤醒阻塞读者并移除数据和控制名称。旧映射在最后一个持有者关闭后释放，旧句柄的
`alive()` 返回 false。非阻塞收发保留原热路径，可能继续访问旧映射，因此清理后应丢弃所有旧端点。
同名新实例要求重新连接。机器重启或操作系统清理共享内存后，消息和进度均可能丢失。

## UDP 和 Both 的窗口与驱动

`Channel` 和 `FixedChannel` 的最后一个模板参数可选 `Transport::Udp` 或 `Transport::Both`。
UDP 接收端用 `create(UdpConfig)`，发送端用 `connect(UdpConfig)`，两端的 `channel_id`
相同且非零。发布端持有发送引擎需要的通道状态，可在创建它的 UDP 通道句柄销毁后继续使用。
同一 UDP 端点及其副本须串行驱动。变长发布端副本共享刷新策略，订阅端副本共享轮询游标。
最后一个副本销毁后可重新申请该槽。重开发布端会建立新会话，接收方检测到同一 IP 上
来自新端口的有效新会话 HELLO 时也会报告 `SessionLost`。同一单播地址重新打开订阅者会生成新 token，
发送端发现身份变化后报告 `SessionLost`。双方应重建会话。`wait_ready(timeout)` 使用调用方传入的超时。
开启 `port_sharding` 且有多个接收队列时，接收端 `native_handle()` 聚合全部分片的可读事件。
用 `poll` 等待该句柄，再调用 `progress()` 或接收接口处理数据。接收环中还有可读消息时
`next_timeout()` 返回 `0ns`。`Inline` 桥因目标环背压暂停时，`next_timeout()` 给出的重试间隔最多为 50 µs。
纯 UDP 的 `OrderedMpsc` 和 `OrderedMpmc` 配置多个写者时返回 `BadConfig`。
需要本机多个写者共享全局顺序时，可在具名 SHM 中排序，再通过一个 Both 出站桥转发。

UDP 的变长和定长发布者在 `Profile::Throughput` 下默认开启多帧整包合并（Multi-Frame MTU Coalescing）：`send()` 和 `commit()`
成功表示消息已进入发送环，多条小帧自动按整帧边界拼入同一 MTU 数据报，积累到 `tuning.coalesce_batch_packets`（默认 16 包）的满包水位会自动经单次 `sendmmsg` 批量发出（余下不足一整包的尾帧保留至下一批或显式刷新），**每批末尾和空闲前须调用
`progress()` 发出不足一包的尾批**，随后继续处理回执和重传。`send_batch()` 自带批末刷新。
`Profile::LowLatency` 默认逐条刷新，可用 `set_auto_flush(bool)` 覆盖两种默认值。
需要后台独立绑核 I/O 线程消除主线程 syscall 抖动时，请使用 `Transport::Both`（`BothDriveMode::DedicatedThread`）。
同进程多个不同 `channel_id` 的单播或多单播通道绑定同一本地 `IP:Port` 时，可开启 `UdpConfig::share_socket = true`，底层自动共享单个 UDP Socket，单次 `recvmmsg` 后按 `channel_id` O(1) 分发并借助 Poll-Epoch 消除多流轮询空系统调用；Socket 缓冲、批大小、合包水位、SM 稀疏分母及 RTT/PTO 等高级参数统一收拢在 `UdpConfig::tuning`（`UdpTuningOptions`）中。
多生产者的 `connected_consumer_count()` 返回各发送流活跃计数的最大值，静态预注册目标
也计入其中。它不能表示所有生产者均已完成握手，需分别确认发布端就绪。

UDP 变长帧通过双映射连续跨越环尾，接收端兼容并跳过旧版 SLUD v2 的 Padding 帧。
`num_consumers` 在 1 到 64 之间。仅 `MultiUnicast` 使用 `unicast_peers`，目标须唯一且数量不超过容量。
开启慢消费者驱逐时，预注册端在握手前也可能被驱逐。该会话拒绝其迟到的 READY。
纯 UDP 和 `LocalPriority` 的变长发送环在握手前最多允许 4 KiB 在途数据，包含帧头、TTL 和对齐。
纯 UDP 超过该预算时返回 `BackPressured`，收到 READY 后可重试。单帧超过本地环或已确认的
远端窗口时返回 `MessageTooLarge`。静态多单播收到所有目标的 READY 后按最小窗口发布。
`LocalPriority` 会跳过当前无法入环的消息并计入 `dropped_remote_messages()`。
多生产者接收端按 `producer_id` 隔离协议错误。配置不兼容的发布者收到 RESET，其他生产者可继续交付。
所有生产者均已建立过会话且全部终止时，接收端向调用方报告终止错误。

`UdpConfig::mtu_bytes` 默认 `0`。端点启动时探测本机预算，自动模式发送端在 HELLO 中声明上限。
接收端上限较小时，通过扩展 READY 返回接收预算。发送端只向下调整，合包、发送和重传使用同一预算。
握手前超出接收预算的数据包依靠 NAK 或超时探测补发。显式设置发送端上限时，接收端仍会拒绝超出其预算的 HELLO。
系统 MTU 调整后重建端点或桥接器。IPv4 出口 MTU 为
1,500 B 时，UDP 载荷预算为 1,472 B，其中含 24 B SLUD 头及可选的 4 B CRC。
指定 `96..9216` 可进一步限制包长。定长对象须能整条放入一个数据包，否则返回 `BadConfig`。
UDP 端点、Both 通道及独立桥提供 `effective_mtu_bytes()`，单位为 UDP 载荷字节。

多单播取各配置目标的最小预算。`multicast_interface` 为空时，组播加组和发送使用系统默认接口，
发送端按路由探测包长，默认回环绑定地址自动换为通配地址。本机组播可显式设为 `127.0.0.1`。
通道的 `local_endpoint()` 返回预绑定的主地址。首个订阅者可以使用任意合法索引，
默认发布者由 `producer_id` 指定。主端口已被占用时，其他单播端点使用临时端口。
发布者、订阅者各自的 `local_endpoint()` 返回实际绑定地址，分片时返回首个接收端口。
组播 `connect` 为 `producer_id` 预留 `control_local` 指定的发送控制口，省略时使用 `local`。
组播 `create` 默认加入组播组。省略 `control_local` 且 `local.port` 非零并与组端口不同时，
`create` 将该端口预留给发布者，订阅者使用组端口。
组播发送端在空闲时也需要驱动 `progress()`，以便定期发送 HELLO。
新订阅者从 HELLO 指定的整帧边界加入，已有订阅者保留各自的读取位置。
通配监听且无法确定入接口时，自动接收预算为 9,216 B。自动发送需要可确定的出口，
查询失败返回 `PlatformFail`，缺少目标且绑定通配地址时返回 `BadConfig`。
系统查询只能反映本机已知的路由信息，跨隧道或混合 MTU 网络可显式填写共同上限。

`Both` 用 `create(BothConfig)` 或 `open_or_create(BothConfig)` 打开具名共享内存。
通过 `shm.shm_options.lifetime` 选择持久模式，`unlink(name)` 仅清理本机共享段。重启仍须重建 UDP
会话，远端确认进度和网络缓冲不会随共享段保留。桥启动失败会回滚本次新建的段，保留已有段。
`direction = BridgeDirection::LocalToRemote` 表示从本机 SHM 转到远端 UDP，
`BridgeDirection::RemoteToLocal` 表示从远端 UDP 写入本机 SHM。`Inline` 允许独立端点并发请求 `progress()`。
同一桥接器串行处理显式和隐式步进，忙时并发请求跳过本次步进，订阅者仍可读取 SHM。
`DedicatedThread` 由后台线程推进，此时通道及独立桥的 `progress()` 返回 `false`，
`next_timeout()` 返回 `0ns`。`ExternalBridge` 的业务进程只创建 SHM，桥接进程调用
`ChannelBridge::attach<Mode, Schema>(shm_name, bridge_cfg)`。使用专用线程时，业务端须持有
Both 通道或独立桥，最后一个拥有该线程的对象销毁时线程停止。通用入站订阅者仍可读完本机缓存，
随后 `recv_copy()` 返回已有终止错误或 `SessionLost`。

每个出站桥将本机 SHM 合并为一条 UDP 流。多个出站桥向同一个接收端汇聚时，所有端设置相同的
`udp.num_producers`，各桥使用不同的 `udp.producer_id`。变长和定长桥均保持每条流内部的顺序，
跨主机的流之间按接收端轮询顺序交付。

`bridge_status()` 返回 `Result<bool>`。先检查结果是否有错误，再读取布尔值。
`false` 表示等待握手，`true` 表示已就绪。`Inline` 需要持续调用 `progress()` 推进握手。
`ExternalBridge` 的业务侧没有网络引擎，查询状态返回 `BadConfig`，包长返回 0，
请在独立桥上查询。入站桥收到首个兼容的 HELLO 后就绪。

通用 `Both` 出站额外预留一个桥接槽。`shm.num_consumers` 指本机业务订阅槽数，
`Both` 及连接同一段的 IPC 通道用 `connected_consumer_count()` 统计本机业务订阅者。`FifoSpsc`、`FifoMpsc` 和
`OrderedMpsc` 仍按原模式连接，可同时使用一个本机订阅者和一个出站桥。独立出站桥挂载到
普通 IPC 时仍使用普通订阅槽。出站桥直接从 SHM 借用消息，复制到独立的 UDP 重传环后按批归还。
通用 `Both` 入站的 `recv()` 和 `recv_copy()` 在 `Inline` 下会驱动桥并等待网络输入。
`Inline` 和 `DedicatedThread` 的入站桥失败后，阻塞接收会先交付 SHM 中可读的消息，
随后 `recv()` 返回空消息，`recv_copy()` 返回桥接错误。

固定槽 `Both` 出站占用最后一个消费者，入站占用生产者 0。入站按 `udp.num_producers`
为各远端写者建立独立接收环，轮询转发并保持各写者内部顺序。通过 `Both` 或 `Ipc::connect`
打开这些索引会返回 `NoSubscriberSlots` 或 `NoPublisherSlots`。要同时本机和远端消费，
请使用至少两个消费者的 SPMC 或 MPMC。固定槽 `ExternalBridge` 返回 `BadConfig`。
后台等待策略 `IoWaitPolicy::AdaptiveSpin` 支持通过 `spin_budget_us`（默认 50 µs）与 `idle_sleep_us` 配置纯用户态 `PAUSE` 自旋驻留预算及超时内核态等待步长；`IoWaitPolicy::Sleep` 在短暂自旋后休眠 200 µs，旧名称 `Futex` 仍可用。
当 `BothConfig` 在 `StrictReliable` 且 `shm.profile = Profile::LowLatency` 下使用原始字节入站（`direction = BridgeDirection::RemoteToLocal`）时，须显式满足 `udp.ring_bytes <= shm.publication_window <= shm.capacity - 8`（不会静默修改 `shm.capacity`），否则返回 `BadConfig`。

严格出站在收到兼容的 READY 后才开始读 SHM。静态多单播要求所有配置目标就绪，
开放组播要求至少一个兼容成员就绪。单播和必需成员的窗口或包长不兼容时报 `BadConfig`。
只有不兼容成员响应的开放组播在握手期限结束时报告拒绝。无响应时严格出站报告
`TimedOut`，期限由 `udp.handshake_timeout` 指定，默认 1 秒。发送端必须在期限内处理完所需的
READY，超时后收到的 READY 无法恢复会话。终止错误会保留至重建。
业务要求远端就绪时，请在开始写入前检查状态。此前提交的消息可能已经进入本地 SHM。

类型化 `Channel` 的严格桥在创建或挂载时校验带 TTL 的最大整帧，即 8 B 帧头、8 B 到期字段和
按 8 B 对齐的正文。SHM 窗口和 UDP 环都必须容纳这一整帧。
在 `RawPayloadSchema` 的 `StrictReliable` 模式下，源端允许的整帧必须能放入本机目标窗口。
UDP 环取按系统页大小归一化后的 `ring_bytes`。

| 方向 | 创建或挂载时的检查 |
|---|---|
| 内置出站桥 | 默认 SHM 字节窗口取 IPC 默认值和 UDP 环的较小值。显式窗口超过 UDP 环返回 `BadConfig` |
| 独立出站桥 | 现有 SHM 字节窗口超过 UDP 环，`attach` 返回 `BadConfig` |
| 内置或独立入站桥 | UDP 环超过 SHM 有效字节窗口，`create` 或 `attach` 返回 `BadConfig` |

出站桥的 `publication_window()` 也约束直接挂载该 SHM 的 IPC 写者，`capacity()` 表示物理环容量。
单帧超限返回 `MessageTooLarge`，暂时满窗按 `BackPressured` 处理。批量发布可能只接受前缀。
`LocalPriority` 允许跳过目标无法接收的帧并增加 `dropped_remote_messages()`。
`forwarded_messages()` 统计写入下一环的消息，确认最终交付应核对接收端数据。
创建本地桥时只能检查本机配置。严格出站时，应将 `shm.publication_window` 设为所有接收端
都能容纳的整帧字节数。例如本机 UDP 环为 64 KiB，最小远端环为 16 KiB，可设为 `16384`。
普通正文上限为 16,376 B，带 TTL 为 16,368 B。严格变长桥在 HELLO 中声明最大整帧字节数。
握手后同一已接纳成员修改窗口会导致 `BadConfig`。临时满窗仍按序重试。
本地优先出站在远端拒绝后继续释放本地消息并累计丢弃数，`bridge_status()` 保留错误。

原始字节和类型化 `Channel` 都保留 TTL。发送端从预留时开始计时，首次发出到期字段时扣除本机排队时间，
重传沿用原字节。UDP 接收端在整帧连续可读时将剩余 TTL 换算为本机截止时间，入站桥写 SHM 时沿用该时间。
两端各自使用单调时钟，网络传输和重传等待时间不计入 TTL。读取时跳过已经过期的帧。

以下共享内存发布与排序规则适用于 IPC 和 Both 的本机侧。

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
  重新申请已退出写者的索引时，库会检查槽序号与提交尾。两者矛盾且无法恢复时返回 `RecoveryRequired`。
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
