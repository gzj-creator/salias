# 12 · 项目结构

`salias` 采用扁平化顶层 `include/salias/` 公开头与对称的 `common / ipc / udp / both` 四域架构：

| 路径 | 职责 |
|---|---|
| [include/salias](../include/salias) | 顶层公共头文件，下游仅需 `#include <salias/salias.hpp>`（同时兼容 C++20/C++23） |
| [include/salias/detail](../include/salias/detail) | 需在用户编译单元内联的纯 C++ 热路径层（`common / ipc / udp / both`，零 OS 系统头文件） |
| [src/salias.cppm](../src/salias.cppm) | `import salias;` 模块入口，与伞头导出一致 |
| [src/common](../src/common) | 跨传输复用的平台映射、双映射 `MagicRing`、帧编解码、单调时钟与等待原语 |
| [src/ipc](../src/ipc) | 纯本机共享内存（SHM）可靠变长通道、定长槽通道与最新快照通道实现 |
| [src/udp](../src/udp) | 纯跨机 UDP Socket、SLUD v2 线速协议栈与四拓扑专用引擎实现 |
| [src/both](../src/both) | `Transport::Both` 后台线程与等待策略。SHM 和 UDP 间的搬运逻辑见[桥接引擎](../include/salias/detail/both/udp_bridge.hpp) |
| [tests](../tests) | 按 `api / common / ipc / udp / both` 对称组织的单元与契约测试 |
| [bench](../bench) | 按 `ipc / udp / both` 组织的吞吐与尾延迟基准程序 |
| [example](../example) | 按 `ipc / udp / both` 组织的单进程、多进程与跨机通信示例 |
| [checks](../checks) | 打包归档、独立模块/头文件消费者、跨标准 `.a` 混链与压力门禁脚本 |
