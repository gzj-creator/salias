# simple：通用 Channel 入门与语义示例

可靠示例使用通用 `Channel`，底层是每个 producer 一个 `MagicRing`。它支持变长 payload、动态订阅、
TTL、恢复和跨 producer 全局有序；代价是每帧需要变长 frame 扫描，热路径成本高于固定槽 `Fast*Ring`。
示例文件名直接使用完整的 `Mode` 值，例如 `FifoMpsc` 对应 `fifo_mpsc.cpp`。

| 示例 | 场景 | 关键语义 |
|---|---|---|
| `fifo_mpsc.cpp` | 多个 producer 写、单个 consumer 读 | 同一写者按预留顺序交付，不保证跨 producer 全局顺序 |
| `ordered_mpsc.cpp` | 多个 producer 的事件必须按全局顺序消费 | 分配全局序号，consumer 等待更早序号 |
| `fifo_mpsc_subscriber.cpp` + `fifo_mpsc_publisher.cpp` | 两个进程通过具名共享内存通信 | 一端 `create()`、另一端 `connect()`，支持变长文本 |
| `fifo_mpmc.cpp` | 一份消息同时送给多个订阅者 | 每个订阅者独立 cursor，fanout 不是竞争消费 |
| `ordered_mpmc.cpp` | 多 producer 全序，同时 fanout 给多个订阅者 | 共享全局序号，每个订阅者按相同顺序交付 |
| `latest_mpmc.cpp` | 读者只关心最新值，旧值可丢 | 定长槽覆盖，读端报告 `Lagged` |

## 单写者和多写者

单写者可靠交付可用 `Mode::FifoSpsc` 或 `FifoSpmc`，`num_producers` 设为 1。
多写者需要全局序号时用 `OrderedMpsc` 或 `OrderedMpmc`。
`LatestTopology` 支持 `Spsc`、`Spmc`、`Mpsc`、`Mpmc`。前两种使用 `publisher()`，
后两种使用 `publisher(index)`。四种拓扑均使用 `subscriber()` 获取独立的本地游标。

## FIFO MPSC：提交顺序不等于全局顺序

```bash
mcpp run --release --features examples salias_example_simple_fifo_mpsc
```

producer 0 先 claim 但暂不 commit，producer 1 随后提交，因此 consumer 先收到 producer 1 的消息。

```text
FIFO received ready producers: 2, 1
```

## Ordered MPSC：跨 producer 全局顺序

```bash
mcpp run --release --features examples salias_example_simple_ordered_mpsc
```

全局序号更晚的消息先 commit，consumer 仍会等待更早的序号，最终按 1、2 交付。

```text
Ordered received global sequence: 1, 2
```

事件溯源、审计日志、确定性回放选 Ordered；只需要单 producer 内 FIFO 时选 FIFO，吞吐更高。

## 跨进程 FIFO MPSC

在仓库根目录打开两个终端。先在终端一启动订阅端，等打印 `ready` 后再在终端二启动发布端。

```bash
mcpp run --release --features examples salias_example_simple_fifo_mpsc_subscriber -- --name demo-mpsc --count 3 --profile low-latency
mcpp run --release --features examples salias_example_simple_fifo_mpsc_publisher -- --name demo-mpsc --count 3 --message hello
```

两端 `--name` 必须一致。只有创建者设置 `--profile`，省略时为 `throughput`。订阅端未就绪时发布端会重试连接，直到超时。

## MPMC：多个订阅者各收全量

```bash
mcpp run --release --features examples salias_example_simple_fifo_mpmc
```

两个 `subscriber()` 各自持有独立 cursor，策略端和审计端都收到全部消息。需要跨 producer 全局
顺序时把 `Mode::FifoMpmc` 换成 `Mode::OrderedMpmc`，订阅端代码不变。

## OrderedMpmc：全局全序加多订阅者 fanout

```bash
mcpp run --release --features examples salias_example_simple_ordered_mpmc
```

producer 1 的全局序号更晚但先 commit，两个订阅者仍会等待 producer 0 后按相同顺序交付。
多 producer 且必须全局有序时才用这个模式；单 producer 的 SPSC/SPMC 形状使用 FIFO 即可。

## Latest：只保留最新窗口

```bash
mcpp run --release --features examples salias_example_simple_latest_mpmc
```

示例先发送 3000 条行情，读者落后超过 1024 个槽，首次读取返回 `Lagged`。
重试读到序号 2999 的行情，`lagged_messages()` 为 2999。需要可靠收全量时用 FIFO `Channel`。
