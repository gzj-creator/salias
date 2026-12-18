# 流控、提交与背压

[共享引擎](../src/core/channel/shared_hybrid_mpsc.hpp)在端点中管理读写位置。
同一端点及其副本串行使用。容量以每个发布者的环为单位。

1. 预留按 8 字节对齐，计入帧头与可选 TTL。写者检查字节和消息数窗口。缓存空间不足才复查
   订阅者进度，复核注册代际以免把新订阅者当作已退出的进程。瞬时背压在 x86-64 上先短暂暂停
   并复读游标，仍不足才探测进程存活。
2. 同一环由一个写者操作。连续提交直接发布。较晚的预留先提交时只在环内记下完成状态，
   补齐缺口时扫描后续已完成帧，避免在提交时插入或移动动态区间表。
3. Throughput 用发布尾位置的 release / acquire 同步，读者可连续解码到这个上界。
   LowLatency 先在连续前缀末端准备停止标记，再以 release 写首帧头，读者用 acquire 读取。
   发布端也记录尾位置，供晚加入的订阅者和接替的发布者同步。
4. `poll` 按块交付，回调结束才归还这一块占用的空间。单条借用需要手动 `release`。
   可靠模式按最慢的活跃读者释放空间。Latest 的覆盖协议见[通道实现](9-L5-channel.md)。

`BackPressured` 表示空间暂时不足，`MessageTooLarge` 表示单帧无法放入。
手动预留必须由归属正确的发布端提交。放弃预留会阻塞后续交付。
仅需同步填写正文时，使用 `try_publish` 可避免漏掉手动提交。

[示例与接口](11-L7-api.md) · [可见性测试](../tests/api/commit_visibility_contract_test.cpp) ·
[批次与背压测试](../tests/channel/shared_reliable_channel_test.cpp)
