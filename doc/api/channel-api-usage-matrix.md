# 独立 Latest 环的接口使用与验证

表中路径相对仓库根目录。适用范围是仓库内的源码、示例和下游测试。

| 能力 | 示例或基准 | 主要验证 |
|---|---|---|
| 持久共享内存、写入中断与接管 | [发布端重启](../../README.md#发布端重启后继续使用原通道)、`bench/ipc/channel_stress.cpp --compare-lifetimes` | `tests/ipc/channel/persistent_recovery_test.cpp`、`tests/ipc/channel/shm_lifecycle_test.cpp`、`tests/both/both_transport_test.cpp` |
| 变长 FIFO 和 Ordered | `example/simple/{fifo,ordered}_mpsc.cpp` | `tests/api/channel_api_test.cpp`、`tests/channel/shared_reliable_channel_test.cpp` |
| 单发布者 `FifoSpsc`、`FifoSpmc` | `checks/modules/import.cpp` | `tests/api/profile_test.cpp`、`tests/api/public_surface_test.cpp` |
| Throughput、LowLatency、批量轮询和同步写入 | `example/simple/fifo_mpsc_subscriber.cpp`、`bench/receiver_scan.cpp` | `tests/api/profile_test.cpp`、`tests/api/poll_storage_contract_test.cpp` |
| Schema 和类型化扇出 | `example/simple/fifo_mpmc.cpp` | `tests/api/schema_helper_test.cpp`、`checks/modules/import.cpp` |
| 固定槽四拓扑 | `example/concurrency/`、`bench/fixed_channel_poll_compare.cpp` | `tests/api/fixed_channel_test.cpp`、`tests/ring/fast*_test.cpp` |
| Latest 定长与变长只读订阅 | `example/simple/latest_mpmc.cpp`、`bench/latest_ring_bench.cpp` | `tests/ring/latest_ring_test.cpp`、`tests/api/latest_channel_test.cpp`、`tests/api/latest_subscription_test.cpp`、`tests/channel/shared_latest_channel_test.cpp` |
| 预留归属、过期和乱序提交 | `example/simple/ordered_mpmc.cpp` | `tests/api/claim_api_v4_test.cpp`、`tests/api/commit_visibility_contract_test.cpp` |
| 控制段与旧版本拒绝 | `checks/consumer/main.cpp` | `tests/api/named_control_image_test.cpp`、`tests/api/asymmetric_fence_test.cpp` |
| 已删除的名称、签名和头文件 | [迁移表](../migration/channel-api-convergence.md) | `tests/api/public_surface_test.cpp`、`tests/api/removed_api_contract_test.cpp`、`tools/check_channel_api.py` |

外部应用使用 mcpp 路径依赖，通过头文件或模块访问相同的公共接口。
详见[接口基线](channel-api-freeze.md)和[最小消费项目](../../checks/consumer/mcpp.toml)。
