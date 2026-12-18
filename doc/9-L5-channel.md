# L5 Channel

`Channel` 以每个发布者独占的 `MagicRing` 承载可靠 FIFO 和 Ordered。

- 每个 producer 独占一个 ring，生产者之间不竞争 ring tail。
- `Order::Fifo` 使用发布者本地序号，分配序号时无需操作全局计数器。
- `Order::Ordered` 使用 `global_sequence.fetch_add` 分配全局 rank。
- single consumer 持有一组 per-producer 游标。
- 普通 fanout 中每个 consumer 持有独立游标组；生产者背压使用所有消费者位置的最小值。
- `FifoSpsc` 和 `FifoSpmc` 把单条环和读位置直接嵌入对象，`FifoSpsc` 直接检查一个订阅槽。
- `LowLatency` 内联检查停止标记。晚加入时先等连续提交前缀追上注册边界，再读取该位置的原子帧头。
- 具名通道使用[自适应等待](8-L4-wait.md)。发布协议与等待机制分别控制可见性和休眠。

实现见 [shared_hybrid_mpsc.hpp](../src/core/channel/shared_hybrid_mpsc.hpp)。
Ordered 只读取当前期望序号，FIFO 轮转扫描各发布环。
[固定槽](fast-ring-architecture.md)有独立的固定布局和控制段 v1。

## Latest 覆盖协议

`LatestChannel` 的读端只在本地推进游标。每个写端拥有独立的发布环。
定长消息的每个槽以奇数序号标记正在写入，以偶数序号发布完整内容。
写端在奇数标记后设置 release 屏障，读端在复制后设置 acquire 屏障并复核序号。
读写双方都以原子字访问正文，尾部不足 8 字节时也使用同样的原子粒度。

变长消息采用双映射字节环。帧包括 8 字节长度字和按 8 字节对齐的正文。
写端先公布淘汰边界，再复用空间。每次提交时交替更新两份游标快照，最后发布消息计数。
读端在复制前后分别检查保留位置和写尾距离。失步时用快照内的首帧序号和位置恢复，
主动跳读则直接定位最后一帧。[接口与示例](11-L7-api.md)
