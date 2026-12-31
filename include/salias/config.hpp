/**
 * @file include/salias/config.hpp
 * @brief salias 公共 API 的通道配置、传输后端枚举与 IPC / UDP / Both 参数结构体。
 * @details 位于 L7 公共外观层，定义用户创建 IPC、UDP 与 Both（SHM + UDP）通道所需的全部可调参数。
 *          具名 IPC 与 Both 通道共用 ShmOptions。
 */
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

/// salias 公共 API 命名空间，聚合 L7 用户可见的通道、发布者、订阅者与消息类型。
namespace salias {

/**
 * @brief 通道传输协议模式枚举。
 * @details FIFO/Ordered 模式按投递顺序与消费者拓扑组合；多订阅者模式将每条消息广播给各订阅者，
 *          不是由多个订阅者竞争消费。
 *          - FIFO：生产者侧按 claim 顺序提交，适合日志类场景。
 *          - Ordered：进一步保证跨生产者的全局有序，适合事件溯源。
 *          模式一经创建不可变更。
 */
enum class Mode {
    FifoMpsc = 0,
    FifoMpmc = 1,
    OrderedMpsc = 2,
    OrderedMpmc = 3,
    // 值 4 已随旧窗口协议退役。
    FifoSpsc = 5,
    FifoSpmc = 6,
};

/// 编译期传输后端选择。默认 Ipc 保持现有全部三通道签名与热路径 100% 兼容。
enum class Transport : std::uint8_t {
    Ipc = 0,   ///< 纯本机共享内存（零网络代码、零符号与热路径变化）。
    Udp = 1,   ///< 纯跨机 UDP（底层采用专用 UdpFixedRing / UdpVarRing 滑窗）。
    Both = 2,  ///< 混合模式：本机具名 SHM（本机进程可直接用 Ipc::connect 挂载）+ 远端 UDP 同步收发。
};

/**
 * @brief None 使用系统普通页，显式大页使用 Linux hugetlbfs，无法满足时创建失败。
 */
enum class HugePage { None, Size2MB, Size1GB };

/// 具名控制段和数据段的访问范围。所有者始终可读写。
enum class ShmPermissions : std::uint8_t {
    OwnerOnly,
    GroupReadOnly,
    GroupReadWrite,
    PublicReadOnly,
    PublicReadWrite,
};

enum class OnExisting : std::uint8_t { Exclusive, RecreateIfStale };

/// Scoped 随创建方最后一个句柄释放。Persistent 保留至显式 unlink 或系统清理。
enum class ShmLifetime : std::uint8_t { Scoped, Persistent };

struct ShmOptions {
    ShmPermissions permissions = ShmPermissions::OwnerOnly;
    /// RecreateIfStale 可回收已失效的 Scoped 实例，永不覆盖就绪的 Persistent 实例。
    OnExisting on_existing = OnExisting::Exclusive;
    ShmLifetime lifetime = ShmLifetime::Scoped;
};

namespace detail {
enum class ShmBridgeSlot : std::uint32_t { None, Egress, Ingress };
}  // namespace detail

/// 可靠通道由创建者选择发布协议，连接方从共享控制段或握手包读取。
enum class Profile : std::uint8_t {
    Throughput,  ///< 按已提交尾位置成批读取/MTU 合并打包发送，吞吐最高。
    LowLatency,  ///< 零等待立即推进单帧/紧轮询收包，单跳延迟最低。
};

/// UDP 多订阅者（SPMC / MPMC）网络扇出策略。
enum class UdpFanout : std::uint8_t {
    Unicast = 0,       ///< SPSC / MPSC 单播点对点。
    Multicast = 1,     ///< SPMC / MPMC L2/L3 硬件组播（物理机房首选，O(1) 发包）。
    MultiUnicast = 2,  ///< SPMC / MPMC 云 VPC 无组播环境的共享 iovec sendmmsg 多单播 + 精准单播补包。
};

/// Transport::Both 模式下 SHM <-> UDP 桥接引擎的驱动方式。
enum class BothDriveMode : std::uint8_t {
    DedicatedThread = 0,  ///< 后台独立可绑核 I/O 泵线程（默认最强性能：业务写线程零 syscall 抖动）。
    Inline = 1,           ///< 单核协作式（无后台线程，由 progress() 内联调用同一 step()）。
    ExternalBridge = 2,   ///< 通用 Channel 仅创建 SHM，由独立桥挂载。FixedChannel 不支持。
};

/// 后台 I/O 泵线程的空闲等待策略。
enum class IoWaitPolicy : std::uint8_t {
    AdaptiveSpin = 0,  ///< 短暂忙轮询后礼让/微睡（兼顾微秒级响应与空载 CPU 占用）。
    BusySpin = 1,      ///< 独占核 100% 紧轮询（极致低延迟）。
    Sleep = 2,         ///< 短暂自旋后每次休眠 200 µs。
    Futex = Sleep,     ///< 兼容旧名称，行为与 Sleep 相同。
};

/// Transport::Both 模式下本机 SHM 与远端 UDP 的背压耦合策略。
enum class BothBackpressurePolicy : std::uint8_t {
    StrictReliable = 0,  ///< 桥接遇到背压时保序重试。原始字节出站的默认 SHM 窗口受本机 UDP 环限制。
    LocalPriority = 1,   ///< 桥接目标无法接收时跳过该帧并累加 dropped_remote_messages()。
};

/// 本机 SHM 与远端网络之间的数据桥接方向。
enum class BridgeDirection : std::uint8_t {
    LocalToRemote = 0,  ///< 本机 SHM -> 远端网络（出站转发）。
    RemoteToLocal = 1,  ///< 远端网络 -> 本机 SHM（入站灌入）。
};

/// IPv4 地址与 UDP 端口描述（port = 0 表示由操作系统分配临时端口）。
struct EndpointAddress {
    std::string address = "127.0.0.1";
    std::uint16_t port = 0;

    friend bool operator==(const EndpointAddress&, const EndpointAddress&) = default;
};

/// 创建具名 SHM 通道所需的参数。排序和订阅拓扑只由 Channel 的 Mode 决定。
struct Config {
    std::string name;                  ///< 通道名称，作为共享内存命名控制块的键，必须非空。
    std::size_t capacity = 1u << 20;   ///< 可靠通道每环字节数，须为 2 的幂且按系统页对齐。
    std::uint32_t num_producers = 1;   ///< 生产者数量，用于预分配 per-producer 提交槽位。
    std::uint32_t num_consumers = 1;   ///< 消费者数量；SPMC/MPMC 模式下决定扇出订阅槽数。
    HugePage huge = HugePage::None;    ///< 大页策略；显式大页要求 capacity 同时为所选大页大小的整数倍。
    // 每个环的在途字节数，包含帧头、可选 TTL 和对齐。0 使用协议默认值。
    // LowLatency 默认 min(256 KiB, capacity - 8)，显式窗口须留出 8 字节的停止标记。
    std::size_t publication_window = 0;
    // 每个 producer ring 的消息数窗口，0 表示不限制。可靠模式按最慢订阅者进度背压。
    std::size_t publication_window_messages = 0;
    Profile profile = Profile::Throughput;
    ShmOptions shm_options{};
};

/// UDP 协议栈与内核 Socket 的高级微调参数（默认 0/预设值表示由 Profile 与平台自适应）。
struct UdpTuningOptions {
    std::uint32_t mux_capacity = 64;             ///< share_socket 开放寻址路由表初始容量（自动向上取 2 的幂）。
    std::uint32_t busy_poll_us = 50;             ///< busy_poll 开启时的内核 SO_BUSY_POLL 微秒预算。
    std::size_t socket_sndbuf_bytes = 0;         ///< 0 默认 4 MiB 自适应回退，非 0 优先按指定字节请求 SO_SNDBUF。
    std::size_t socket_rcvbuf_bytes = 0;         ///< 0 默认 4 MiB 自适应回退，非 0 优先按指定字节请求 SO_RCVBUF。
    std::uint16_t coalesce_batch_packets = 0;    ///< Throughput 自动冲刷攒批满 MTU 包数（0 默认 16 包，1 单包即刷）。
    std::uint16_t send_batch_packets = 0;        ///< 单次逻辑发包批上限（0 按 Profile 默认：LowLatency 16，Throughput 64）。
    std::uint16_t recv_batch_packets = 0;        ///< 单次 recvmmsg 收包批上限（0 按 Profile 默认：LowLatency 16，Throughput 64）。
    std::uint16_t max_mmsg_vlen = 0;             ///< 单次 sendmmsg 内核向量上限（0 自适应，上限受系统 IOV_MAX 封顶）。
    std::uint8_t sm_window_divisor = 4;          ///< 稀疏 SM 回传窗口分母（1..64，每消费 1/N 窗口回传一次 SM）。
    std::uint32_t control_poll_interval_us = 100;  ///< 自动批刷时控制面轮询最小微秒间隔。
    std::uint16_t control_poll_batch_limit = 16;   ///< 自动批刷时强制轮询控制面的最大连续批次数。
    std::chrono::microseconds initial_rtt{500};    ///< 握手前初始 SRTT 估计值。
    std::chrono::microseconds min_pto{400};        ///< 尾包探测（Tail-Loss PTO）最小超时下限。
    std::chrono::milliseconds multicast_discovery_interval{50};  ///< 组播就绪后周期发现新成员的 HELLO 间隔。
};

/// 创建或连接跨机 UDP 通道所需的参数。
struct UdpConfig {
    std::uint32_t channel_id = 0;                ///< 非零通道标识，收发两端须一致。
    std::uint16_t producer_id = 0;               ///< UDP 发布者或 Both 出站桥的流索引 [0, num_producers)。
    std::uint16_t num_producers = 1;             ///< MPSC/MPMC 生产者总数。
    std::uint16_t num_consumers = 1;             ///< SPMC/MPMC 远端消费者容量上限（1..64）。
    UdpFanout fanout = UdpFanout::Unicast;       ///< 单播、硬件组播或共享 iovec 多单播。
    EndpointAddress local{};                     ///< 本端绑定地址与端口。
    EndpointAddress peer{};                      ///< 对端单播地址，或 SPMC/MPMC 组播组地址。
    EndpointAddress control_local{"", 0};        ///< 组播发送端可选独立控制接收地址（空则复用 local）。
    std::string multicast_interface{};           ///< 组播绑定网卡 IPv4（空表示系统默认接口）。
    std::uint8_t multicast_ttl = 1;              ///< IP 组播 TTL。
    bool multicast_loop = true;                  ///< 是否启用同机组播环回。
    std::vector<EndpointAddress> unicast_peers{};  ///< MultiUnicast 模式下的静态或初始远端订阅者列表。

    std::size_t ring_bytes = 1u << 20;           ///< 变长环滑窗字节数（2 的幂，会自动向上页对齐）。
    std::uint16_t mtu_bytes = 0;                 ///< 0 启动时探测并允许握手调低，96..9216 显式限制 UDP 载荷（含头和 CRC）。
    Profile profile = Profile::Throughput;       ///< Throughput 合包，批末调 progress()。LowLatency 逐条刷网。
    bool busy_poll = false;                      ///< Linux SO_BUSY_POLL 忙轮询开关。
    bool enable_crc32c = false;                  ///< 是否附加并校验 32 位硬件 CRC32C 尾校验码。
    bool port_sharding = false;                  ///< MPMC 多端口 RSS 硬件分流（peer.port + producer_id % num_rx_queues）。
    std::uint16_t num_rx_queues = 1;             ///< port_sharding 开启时的接收端口队列数。
    std::chrono::microseconds nak_delay{50};     ///< 乱序容忍等待 / 组播 NAK 随机退避上限（0 表示立即发 NAK）。
    std::chrono::milliseconds handshake_timeout{1000};   ///< 严格出站桥等待兼容接收端的期限。
    std::chrono::milliseconds slow_consumer_timeout{0};  ///< SPMC/MPMC 慢远端熔断阈值（0 表示不驱逐）。

    bool share_socket = false;                   ///< 同进程同本地地址端口的多 channel_id 通道共享单 Socket 收发。
    UdpTuningOptions tuning{};                   ///< 高级 Socket 与 SLUD 协议微调参数。
};

/// 独立旁路桥接器（ChannelBridge::attach）的配置参数。
struct BridgeConfig {
    UdpConfig udp{};                                              ///< 远端 UDP 传输配置。
    BridgeDirection direction = BridgeDirection::LocalToRemote;   ///< 桥接数据方向（默认本机 SHM -> 远端网络）。
    BothDriveMode drive_mode = BothDriveMode::DedicatedThread;    ///< 驱动模式（支持 DedicatedThread / Inline）。
    IoWaitPolicy io_wait = IoWaitPolicy::AdaptiveSpin;            ///< DedicatedThread 空闲等待策略。
    BothBackpressurePolicy backpressure = BothBackpressurePolicy::StrictReliable;  ///< 背压耦合策略。
    int io_thread_cpu = -1;                                       ///< DedicatedThread 模式下后台 I/O 泵线程绑核编号（-1 不绑核）。
    std::uint32_t spin_budget_us = 50;                            ///< AdaptiveSpin 纯用户态 PAUSE 自旋驻留微秒预算。
    std::uint32_t idle_sleep_us = 0;                              ///< 自旋耗尽后休眠/poll 步长（微秒；0 按策略默认：AdaptiveSpin 50，Sleep 200）。
    std::uint16_t bridge_batch_size = 64;                         ///< 桥接器单步最大搬运帧数（0 视为默认 64）。
    std::uint16_t ingress_lane_batch = 16;                        ///< 多生产者入站桥单流连续排空配额（0 视为默认 16）。
};

/// 创建或连接混合模式（本机具名 SHM + 远端 UDP）通道所需的参数。
struct BothConfig {
    Config shm{};                                                 ///< 原生具名 SHM 配置（本机进程可直接用 Ipc::connect(shm.name) 挂载）。
    UdpConfig udp{};                                              ///< 远端 UDP 传输配置。
    BothDriveMode drive_mode = BothDriveMode::DedicatedThread;
    IoWaitPolicy io_wait = IoWaitPolicy::AdaptiveSpin;
    BothBackpressurePolicy backpressure = BothBackpressurePolicy::StrictReliable;
    int io_thread_cpu = -1;                                       ///< DedicatedThread 模式下后台 I/O 泵线程绑核编号（-1 不绑核）。
    BridgeDirection direction = BridgeDirection::LocalToRemote;   ///< 桥接数据方向（默认本机 SHM -> 远端网络）。
    std::uint32_t spin_budget_us = 50;                            ///< AdaptiveSpin 纯用户态 PAUSE 自旋驻留微秒预算。
    std::uint32_t idle_sleep_us = 0;                              ///< 自旋耗尽后休眠/poll 步长（微秒；0 按策略默认：AdaptiveSpin 50，Sleep 200）。
    std::uint16_t bridge_batch_size = 64;                         ///< 桥接器单步最大搬运帧数（0 视为默认 64）。
    std::uint16_t ingress_lane_batch = 16;                        ///< 多生产者入站桥单流连续排空配额（0 视为默认 16）。
};

}  // namespace salias
