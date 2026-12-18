# 轮询与阻塞等待

`poll`、`try_recv` 和 `try_recv_copy` 不等待下一条消息。
通用 `Channel` 另有阻塞接收，使用 [AdaptiveFutex](../src/core/wait/futex_wait.hpp)。

- 前 64 次检查优先轮询。仍为空时，订阅端登记一次性通知，记下共享等待字的值，再扫描数据。
- 发送端在通知已激活时推进等待字，发现有效等待者则唤醒。接收端只在等待字仍与快照相等时等待。
  消息若正好在扫描与等待之间到达，值的变化会阻止读者错过发布。
- Linux 单次 futex 等待上限为 1 ms，非 Linux 使用短时休眠并重新扫描。这个上限只控制一次等待，
  阻塞接收本身没有超时。需要取消的循环应使用非阻塞接口。
- 内部 [SpinPause](../src/core/wait/spin_pause.hpp) 在空读时执行一次 CPU 暂停并返回外层扫描，
  不启用等待字通知。`FixedChannel` 和 `LatestChannel` 提供非阻塞接收。

[等待测试](../tests/platform/futex_wait_test.cpp) · [通道测试](../tests/api/channel_api_test.cpp)
