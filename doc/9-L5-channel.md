# L5 Channel

L5 以一个 per-producer magic-ring 引擎承载 FIFO、Ordered 与 LatestMpmc 策略：

- 每个 producer 独占一个 ring，生产者之间不竞争 ring tail。
- `Order::Fifo` 使用发布者本地序号，分配序号时无需操作全局计数器。
- `Order::Ordered` 使用 `global_sequence.fetch_add` 分配全局 rank。
- single consumer 持有一组 per-producer 游标。
- 普通 fanout 中每个 consumer 持有独立游标组；生产者背压使用所有消费者位置的最小值。
- `LatestMpmc` 为每个 ring 维护保留头，可靠订阅者仍会限制回收进度；达到
  配置水位时推进保留头，慢消费者在下次读取时跳到该位置。
- LatestMpmc 与 `publication_window` 互斥；其保留水位已限定 ring 中可排队的数据量。
- LatestMpmc 的消息视图是借用的：订阅者持有 `Message` 期间会 pin 对应 payload，若新写入
  将覆盖仍借用的字节则暂时回压；`release()` 或批量轮询完成后解除 pin。进程异常退出时，生产者
  在下一次覆盖该区间前按注册的 PID 与启动标识识别并清除失效 lease。
- LatestMpmc 用独立的 `retention_intent` 原子字宣布拟淘汰位置，检查 lease 成功后才发布
  保留头；失败不淘汰消息，也不消耗序列号。消费者先公布 lease，再依次核对 intent 与保留头，
  防止在检查与覆盖之间借用旧帧；这条握手路径不使用共享自旋锁。
- LatestMpmc 单帧（含帧头与对齐）不得超过保留水位；淘汰只跨完整已提交帧。与通用通道共用
  v16 控制段，连接旧布局返回 `VersionMismatch`，须重建通道并重启两端。
- LatestMpmc consumer 可显式使用 checked receive 观察 `Lagged`，并用 per-ring seek 跳到最新
  已提交帧；淘汰和主动跳过计数保存在共享 consumer cursor 中，同一端点的副本共享计数，
  独立订阅者之间互不影响。
- 具名通道使用[自适应等待](8-L4-wait.md)。发布协议与等待机制分别控制可见性和休眠。

实现见 [shared_hybrid_mpsc.hpp](../src/core/channel/shared_hybrid_mpsc.hpp)。
Ordered 只读取当前期望序号，FIFO 轮转扫描各发布环。
[固定槽](fast-ring-architecture.md)有独立的固定布局和控制段 v1。
