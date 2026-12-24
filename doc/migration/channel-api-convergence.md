# 通道接口迁移

## v8.1.0 的持久共享内存

`ShmOptions` 增加 `lifetime`，请统一重编库、模块与下游。默认 `Scoped` 沿用原控制段大小和退出清理行为。
新版在原有预留字节中记录 `Channel` 的桥接方向和 `FixedChannel` 的拓扑。升级时请排空并重建旧版创建的
Scoped 桥接通道和非 SPSC 固定槽通道，以便新版正确校验这些字段。
持久通道在控制段和实例标识的 flags 中使用位 3，持久可靠通道还用位 4 标识可恢复预留协议。
旧实现会拒绝未知标志。新版连接只有位 3 的早期持久可靠通道时返回 `VersionMismatch`。
固定槽的持久模式在环后预留每个读写索引的进程身份。
切换生命周期或升级早期持久可靠通道时，先排空并关闭原实例。持久实例还需显式 `unlink`，再用新选项建段。
发布进程每次启动调用 `open_or_create` 并指定 `ShmLifetime::Persistent`，下游继续使用 `connect`。
详见[接管条件和显式清理](../11-L7-api.md#持久共享内存)。

## 具名共享内存跨用户权限与崩溃恢复（v18 / Fixed v3 / Latest v2）

通用 `Channel` 控制段升至 v18，`FixedChannel` 统一升至 v3（桥槽类型由独立字段表达），`LatestChannel` 升至 v2。
三种控制段均在偏移 128 写入创建者身份（PID、启动标识、PID 命名空间、名称指纹、随机实例 ID 与后端信息），
数据段名称改为按实例 ID 生成。旧版控制段缺少创建者身份，升级时请先停止相关进程并由所属账号离线清理原有控制段和数据段，
再统一重编并重建通道。同名创建冲突现返回 `Error::AlreadyExists`；跨用户权限不足返回 `Error::PermissionDenied`；
身份无法核对、恢复元数据矛盾或 Scoped 可靠写者留下未提交预留时，可能返回 `Error::RecoveryRequired`。
持久可靠通道会在确认写者退出后自动处理未提交预留，已有订阅者可以继续读取。

## v8.0.0 的 UDP 和 Both 传输

使用同一版本的头文件、模块和静态库重编调用方。`Channel`、`FixedChannel` 和 `LatestChannel`
增加了默认值为 `Transport::Ipc` 的模板参数。`LatestChannel` 当前仅实现 IPC。
使用头文件的 C++20 调用方可与同版本的 C++23 库混链。`salias::Result<T>` 采用库内
`Expected`。需要构造错误时可用 `salias::unexpected`，启用异常时捕获
`salias::BadExpectedAccess<salias::Error>` 来处理对错误结果调用 `value()` 的情况。

引入桥槽时，通用 `Channel` 控制段曾从 v16 升至 v17。当前控制段版本见上文。升级 `Ipc` 和 `Both` 时，先停止写入并排空
需要保留的数据，退出旧进程，再统一重编并重建通道。跨版本连接返回 `Error::VersionMismatch`。
控制段为 16 KiB，订阅注册、消费序号和各发布者的读游标统一使用 9 槽数组。
`shm.num_consumers` 最多配置 8 个业务读者，出站桥额外使用一个槽。连接计数只统计业务读者。
固定通道的桥槽计入模板参数。

SLUD v2 变长环采用双映射，帧可连续跨越环尾。接收端仍会跳过旧发送端产生的 Padding 帧。
升级 UDP 发布者时检查批末的 `progress()`。`Throughput` 默认合包，要求逐条发送的应用可用
`LowLatency` 或 `set_auto_flush(true)`。

使用组播时，如需本机环回，请显式指定 `multicast_interface = "127.0.0.1"`。
多接收队列的 `native_handle()` 返回聚合事件句柄，仅用于等待可读通知。
首个订阅者可使用非零索引，默认发布者由 `producer_id` 指定。需要公告各个端点时，
直接读取发布者或订阅者的 `local_endpoint()`。同地址重开单播订阅者后，双方应重建会话。

使用 `Both` 桥前，按照[窗口与驱动规则](../11-L7-api.md#udp-和-both-的窗口与驱动)
核对两个方向的窗口。显式窗口冲突时可增大目标环或缩小源端窗口。检查大消息的发布返回值，
遇到 `MessageTooLarge` 应调整消息或窗口。类型化变长桥在两个方向保留 TTL，严格窗口须包含 8 B 到期字段。
多个出站桥可以配置相同的 `udp.num_producers` 和各自唯一的 `udp.producer_id`，单桥沿用默认值 1 和 0。
使用后台桥时由其专用线程推进网络。

`UdpConfig::mtu_bytes` 默认值由 `1472` 改为 `0`，端点启动时自动选择。
自动模式在 SLUD v2 HELLO 中设置 `kFlagAutoMtu`。若接收预算较小，新接收端通过 32 B 扩展 READY
返回上限，其他情况下沿用 24 B 基础 READY。滚动升级先更新接收端，旧接收端仍可能拒绝较大的 HELLO。
原先按 1,472 B 规划的网络可显式设置该上限。严格变长出站在 SLUD v2 HELLO 末尾增加
8 B 整帧上限，要求 READY 回显容量标志。滚动升级时先更新接收端，旧接收端窗口足够但缺少
回显时，严格单播出站报告 `VersionMismatch`。新接收端仍接受符合包长限制的基础 HELLO。
创建成功表示本地资源已就绪。远端握手结果通过 `bridge_status()` 获取，`Inline` 调用方
应在等待期间驱动 `progress()`。修正错误后重建会话，按业务确认序号处理需要重放的消息。

## 从 v7.0.0 迁移到独立 Latest 环

所有使用方统一重编。停止旧 Latest 发布者，处理完要保留的数据，退出各端后重新创建通道。
Latest 初版使用独立控制段 v1，默认连接只读。当前版本的重建顺序见本文开头。

| 原有入口 | 当前入口 |
|---|---|
| `salias::LatestMpmcChannel<Bytes, Watermark, Schema>` | `salias::LatestChannel<salias::LatestTopology::Mpmc, Schema, Slots, Producers>`，定长容量改为槽数 |
| `salias::LatestMpmcChannel<Bytes, Watermark>` | `salias::LatestChannel<salias::LatestTopology::Mpmc, salias::RawPayloadSchema, Bytes, Producers>`，采用描述符 Seqlock 环 + 无头双映射字节环 |
| `create(config)`、`connect(name)` 后发布 | `create(name)` 或 `connect(name, salias::OpenMode::ReadWrite)`，多写者调用 `publisher(index)` |
| `subscriber(salias::SubscriptionPolicy::DropOldest)` | `subscriber()`。读者从已提交尾开始，可随时加入 |
| `subscriber(salias::SubscriptionPolicy::Reliable)`、TTL、阻塞或共享正文借用 | 使用独立的 `salias::Channel` 可靠流，单写者可选 `FifoSpsc`、`FifoSpmc` |
| 变长 `try_recv_checked()`、`release()` | `try_recv_copy(buffer)` 返回有效字节数。`poll(buffer, handler)` 的回调接收本地字节视图 |
| `skip_to_latest()` 默认跳读第 0 环 | 用 `skip_to_latest(0)` 指定环。无参形式推进所有发布环 |

`LowLatency` 默认窗口调整为 `min(256 KiB, capacity - 8)`。应用可显式传入原来的窗口值。

## 历史版本 v6.2.1 到 v7.0.0

v7 只保留一套调用方式。常用流程是 `create` 或 `connect` → 取得端点 → `send` → `poll`。
配置发布协议是可选的。头文件与 `import salias;` 同步变更。

## 升级顺序与回滚

1. 先停止向旧通道写入，排空仍需处理的消息，释放借用并完成所有待提交的预留。
2. 用 mcpp 和 v7 的头文件、模块、静态库重新编译所有参与进程。
3. 让旧进程退出，释放旧通道。创建者用原有名称重建通道。也可让新版本使用另一个名称，
   等新订阅端就绪后再切换流量。不同名称之间不会自动转发或复制消息。
4. 订阅进程先连接并注册，随后启动发布。回滚时执行同样的排空和重建流程，全体切回 v6.2.1。

| 对象 | v6.2.1 → v7.0.0 | 部署影响 |
|---|---|---|
| 通用 `Channel`，含类型化与 Ordered | v15 → v16 | 同步重编，重建具名通道 |
| `LatestMpmcChannel` | v15 → v16 | 共用通用控制段，也需重建 |
| `FixedChannel` | 固定控制段 v1 → v1 | 固定槽共享布局不变，端点对象和签名变化需重编 |

v16 在控制段偏移 105 写入 `Profile`，偏移 384 的发布槽分配字段改为占用位图。
即使使用默认 Throughput，新旧分配规则也不能混用。双方遇到不同协议版本返回
`Error::VersionMismatch`。应用定义的 schema 版本与控制段版本相互独立。

## 接口替换表

| 原写法 | v7 写法 | 注意事项 |
|---|---|---|
| `auto p = c.publisher(); p.send(x);` | `auto p = c.publisher(); if (p) p->send(x);` | 创建端点时检查一次，耗尽为 `NoPublisherSlots` |
| `c.try_subscriber()`、`c.subscriber()` | `c.subscriber()` | 统一返回 `Result<Subscriber<…>>`，耗尽为 `NoSubscriberSlots` |
| 可靠通道 `subscriber(Reliable)` | `subscriber()` | 只有 Latest 可传订阅策略 |
| `offer(bytes)`、`offer_for(bytes, ttl)` | `send(bytes)`、`send_for(bytes, ttl)` | 与类型化发送一样，成功只检查结果，不再解引用布尔值 |
| `offer_batch(views)`、`offer_batch_for(views, ttl)` | `send_batch(views)`、`send_batch_for(views, ttl)` | 返回成功发布的前缀条数 |
| `commit(std::move(claim))` 返回 `void` | 原调用返回 `Result<void>` | 错误归属、已移出、重复提交统一为 `BadConfig` |
| `poll(32, handler)` | `poll<32>(handler)` | 接受默认上限时直接 `poll(handler)`，LowLatency 默认 8 |
| 通用通道 `poll(64, handler)` | `poll<32, 64>(handler)` | 延续 32 条一块的空间归还频率。只写 `poll<64>` 每块最多 64 条 |
| `poll(n, fn, context)`、`PollCallback` | `poll<N>([&](const auto& m) noexcept { fn(m, context); })` | 轮询上限移到编译期，动态余量可用 `poll<1>` 收尾 |
| 可靠通道 `try_recv_checked()` | `try_recv()` | 丢旧报告、计数和跳读仅用于 Latest |
| `Config::mode` | `Channel<Mode, Schema>` 的首个参数 | 删掉重复赋值，建议用具名字段初始化 |
| `Config::high_watermark_percent` | `LatestMpmcChannel<Bytes, Watermark, Schema>` | 类型决定容量和水位，省略水位时为 90% |
| 通用 `high_watermark_percent()` | 仅在 Latest 调用 `high_watermark_percent()` | 可靠通道可用 `publication_window()` 查看字节窗口 |
| `LatestMpmcChannel<…>::ChannelType` | 直接使用 `LatestMpmcChannel<…>` | 底层实现类型已设为私有 |
| 通用和 Latest 的 `Result<bool> send(…)` | `Result<void> send(…)` | `send_for` 同步调整，成功仅检查结果本身 |
| `salias::FixedConfig` | `FixedChannel::create(name, huge)` | 普通页省略第二个参数 |
| 固定槽唯一一端的 `publisher(0)`、`subscriber(0)` | `publisher()`、`subscriber()` | 有多个参与者的一侧仍传各自的索引 |
| `C::CreateResult` | `salias::Result<C>` | 适用于固定槽和 Latest |
| 类型化发送隐式转换 | `send(T{…})` | 传入 schema 指定的准确类型 |

`Config::profile` 默认是 `Profile::Throughput`，无需为默认模式加代码。可选的
`Profile::LowLatency` 只适用于通用可靠通道。两者均由创建方选择。接收方没有额外的配置步骤。
独立的 `try_publish` 可替代同一次调用内的预留、填写和提交，背压时不会调用写入器。
手动预留与提交仍可用于延后发布。[选择与示例](../11-L7-api.md#默认吞吐模式怎么读)。

下游只需在初始化阶段解析一次端点错误。运行期间直接传递发布者和订阅者引用即可。

```cpp
auto publisher = channel->publisher();
if (!publisher) return std::unexpected(publisher.error());
auto subscriber = channel->subscriber();
if (!subscriber) return std::unexpected(subscriber.error());
return run(*publisher, *subscriber);
```

原先按模式展开的 10 个端点别名已移除。推荐用 `auto`，显式类型依下表替换。
若使用类型化通道，在端点模板中把原有 Schema 作为第二参数。

| 旧发布端 / 订阅端 | 对应的 `salias::Publisher<M>` / `salias::Subscriber<M>` 中的 M |
|---|---|
| `salias::FifoMpscPublisher` / `salias::FifoMpscSubscriber` | `salias::Mode::FifoMpsc` |
| `salias::FifoMpmcPublisher` / `salias::FifoMpmcSubscriber` | `salias::Mode::FifoMpmc` |
| `salias::OrderedMpscPublisher` / `salias::OrderedMpscSubscriber` | `salias::Mode::OrderedMpsc` |
| `salias::OrderedMpmcPublisher` / `salias::OrderedMpmcSubscriber` | `salias::Mode::OrderedMpmc` |
| `salias::LatestMpmcPublisher` / `salias::LatestMpmcSubscriber` | `salias::Mode::LatestMpmc` |

使用 `mcpp build --release`、`mcpp test` 和 `mcpp pack --release salias`。
下游通过路径依赖引用[源码或解压后的包](../../README.md)。详情见[接口说明](../11-L7-api.md)。

## 更早版本已删除的入口

以下是 v5 和 v6 的历史迁移记录。旧版功能和转发头继续保持删除。

### 通用 Channel 快捷别名（v5.0.0）

以下名称已从头文件和 `import salias;` 删除，不再产生弃用警告，而是无法解析：

| 已删除入口 | 替代入口 | 语义 |
|---|---|---|
| `salias::FifoMpscChannel` | `salias::Channel<salias::Mode::FifoMpsc>` | 类型完全同型，per-producer FIFO、单消费者语义不变 |
| `salias::FifoMpmcChannel` | `salias::Channel<salias::Mode::FifoMpmc>` | 类型完全同型，fanout 语义不变 |
| `salias::OrderedMpscChannel` | `salias::Channel<salias::Mode::OrderedMpsc>` | 类型完全同型，跨生产者全局顺序不变 |
| `salias::OrderedMpmcChannel` | `salias::Channel<salias::Mode::OrderedMpmc>` | 类型完全同型，全局顺序与 fanout 语义不变 |

可先列出命中，再按文件执行迁移：

```bash
rg -l '\bsalias::(FifoMpsc|FifoMpmc|OrderedMpsc|OrderedMpmc)Channel\b' FILES
perl -pi -e 's/\bsalias::FifoMpscChannel\b/salias::Channel<salias::Mode::FifoMpsc>/g' FILES
perl -pi -e 's/\bsalias::FifoMpmcChannel\b/salias::Channel<salias::Mode::FifoMpmc>/g' FILES
perl -pi -e 's/\bsalias::OrderedMpscChannel\b/salias::Channel<salias::Mode::OrderedMpsc>/g' FILES
perl -pi -e 's/\bsalias::OrderedMpmcChannel\b/salias::Channel<salias::Mode::OrderedMpmc>/g' FILES
```

### extras 规范入口（v6.0.0 永久删除）

以下九个规范类型没有替代入口。v6.0.0 不再提供弃用窗口，也不保留 namespace、header 或 module。

| 已删除入口 | 替代入口 |
|---|---|
| `salias::extras::LatestByKeyChannel` | 无 |
| `salias::extras::LatestByKeyPublisher` | 无 |
| `salias::extras::LatestByKeySubscriber` | 无 |
| `salias::extras::LatestByKeyMessage` | 无 |
| `salias::extras::PriorityPublisher` | 无 |
| `salias::extras::PrioritySubscriber` | 无 |
| `salias::extras::PriorityMessage` | 无 |
| `salias::extras::PriorityWaitPolicy` | 无 |
| `salias::extras::Ringbuffer` | 无 |

同时删除的 header 和打包/module 边界：

| 已删除入口 | 替代入口 |
|---|---|
| `<salias/extras/extras.hpp>` | 无 |
| `<salias/extras/latest_by_key_channel.hpp>` | 无 |
| `<salias/extras/priority_channel.hpp>` | 无 |
| `<salias/extras/ringbuffer.hpp>` | 无 |
| `import salias.extras;` | 无 |

`v5.0.0` 已删除的旧顶层 extras 名称和旧转发头也继续保持 removed：

| 已删除入口 | 替代入口 |
|---|---|
| `<salias/latest_by_key_channel.hpp>` | 无 |
| `<salias/priority_channel.hpp>` | 无 |
| `<salias/ringbuffer.hpp>` | 无 |
| `salias::LatestByKeyChannel` | 无 |
| `salias::LatestByKeyPublisher` | 无 |
| `salias::LatestByKeySubscriber` | 无 |
| `salias::LatestByKeyMessage` | 无 |
| `salias::PriorityPublisher` | 无 |
| `salias::PrioritySubscriber` | 无 |
| `salias::PriorityMessage` | 无 |
| `salias::PriorityWaitPolicy` | 无 |
| `salias::Ringbuffer` | 无 |

迁移时必须删除 namespace、include、链接和 module 引用，不能仅做文本替换。`Error::CapacityExceeded`
和 `Error::SequenceExhausted` 名称也随 LatestByKey 删除；枚举数值 10/11 保持空洞，剩余错误码数值
不变。应用应自行定义所需的错误与同步策略，不要把核心 Channel 的背压语义当作 extras 的兼容替代。

### 直接 Latest 工厂的替换

早期 `Channel<salias::Mode::LatestMpmc>` 和对应的类型化用法按本文开头的迁移表替换。
定长类型保留原业务 schema ID 和版本，重新按槽数选择容量。
