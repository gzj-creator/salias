/**
 * @file tools/aeron_compare/salias_ipc_compare.cpp
 * @brief salias IPC 跨进程通信延迟与吞吐基准对比工具的主程序。
 * @details 本文件位于 L7 salias 公共 API 之上，是一个独立的 benchmark 程序：
 *   通过 fork() 创建多个 producer（生产者）与 consumer（消费者）子进程，
 *   以 mmap 匿名共享内存作为跨进程的运行态/统计共享区，驱动 salias 具名
 *   channel（FifoMpsc / FifoMpmc / OrderedMpsc / OrderedMpmc）进行
 *   压测，并采集吞吐(msg/s)、带宽(MiB/s)与延迟分位(p50/p99/p999/max)。
 *   关键不变式：producer/consumer 子进程在就绪后必须等待父进程通过共享
 *   atomic 的 start 标志统一发令；背压(BackPressured)时 producer 自旋退避
 *   重试而非直接失败；延迟采样要求 payload 容纳 8 字节时间戳。
 */
#include <sched.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <iostream>
#include <limits>
#include <utility>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "tools/number_option.hpp"
#include "tools/poll_options.hpp"
#include "tools/profile_options.hpp"
#include "tools/aeron_compare/latency_histogram.hpp"
#include "tools/aeron_compare/latency_pacing.hpp"
#include "tools/aeron_compare/poll_deadline.hpp"
#include "salias/salias.hpp"

// ============================================================================
// Instrumentation Level Control (Phase 1 - S.2.2)
// ============================================================================
#ifndef INSTRUMENTATION_LEVEL
#define INSTRUMENTATION_LEVEL 0
#endif

namespace instrumentation {
[[maybe_unused]] constexpr int kLevel = INSTRUMENTATION_LEVEL;
[[maybe_unused]] constexpr bool kEnabled = (kLevel > 0);
[[maybe_unused]] constexpr bool kCountSuccess = (kLevel >= 1);
[[maybe_unused]] constexpr bool kCountBackpressure = (kLevel >= 2);
[[maybe_unused]] constexpr bool kCountPollDetail = (kLevel >= 3);
[[maybe_unused]] constexpr bool kEnableTiming = (kLevel >= 4);
}  // namespace instrumentation

/// 匿名命名空间：本文件内部使用的工具函数、类型与基准驱动逻辑，
/// 仅在本编译单元可见，避免符号外泄。
namespace {

/// 单次运行允许的最大 worker（producer+consumer）数量上限。
inline constexpr std::uint32_t kMaxWorkers = 64;
/// 1 GiB 的字节数，用作 huge1g 页场景下的默认 capacity。
inline constexpr std::size_t kHuge1GiB = std::size_t{1024} * 1024 * 1024;
/// 延迟直方图工具命名空间别名，简化调用。
namespace latency = salias::tools::latency;

/**
 * @brief 命令行参数解析后的配置集合。
 * @details 承载场景选择、进程拓扑、payload/capacity、批量大小、流控窗口、
 *   CPU 亲和性、延迟采样率等全部压测参数。由 parse_options() 填充后，
 *   传递给各 worker 子进程与 run_case_typed()。所有字段为值类型，可被 fork
 *   后的子进程通过写时复制直接继承。
 */
struct Options {
    std::string scenario = "fifo";  ///< fifo / ordered / fixed
    std::string page = "normal";            ///< 内存页类型：normal / huge2m / huge1g
    std::uint64_t messages = 200'000;       ///< 每个 producer 发布的消息总数
    std::uint32_t producers = 4;            ///< producer 数量
    std::uint32_t consumers = 1;            ///< consumer 数量
    std::size_t payload = 64;               ///< 单条消息 payload 字节数
    std::size_t capacity = 1u << 22;        ///< 通用通道每环容量（字节）
    std::size_t batch_size = 1;  ///< 批量发布每批消息数，1 表示逐条 claim
    std::size_t publication_window = 0;     ///< 流控窗口大小，0 表示使用引擎默认值
    bool capacity_set = false;              ///< 标记 capacity 是否由用户显式指定
    std::string profile = "throughput";
    std::uint32_t poll_chunk = 0;
    std::uint32_t poll_limit = 0;          ///< consumer 单次 poll 最多处理的消息数
    std::string name;                       ///< 具名 channel 的唯一标识
    int cpu_base = -1;                      ///< CPU 亲和性起始核号，-1 表示不绑定
    std::uint32_t cpu_stride = 1;           ///< 相邻 worker 间的 CPU 核号间隔
    std::uint64_t latency_sample_rate = 0;  ///< 延迟采样周期，0 表示关闭采样
    std::uint64_t rate = 0;  ///< Per-producer open-loop rate; zero retains saturation mode.
    std::string latency_origin = "claim";  ///< claim / attempt / planned.
    std::string verify = "none";  ///< none 只核计数；full 校验全部 payload、顺序和重复。
    std::string diagnostic = "off";  ///< off / counters / timed；仅供单发布者吞吐诊断。
    std::string publish_path;  ///< claim / callback / send。
    bool producers_set = false;             ///< 标记 producers 是否由用户显式指定
};

/// timed 模式每 1000 个成功消息采样一次，把 steady_clock 读取开销摊薄到可忽略。
[[maybe_unused]] constexpr std::uint64_t kDiagnosticTimingStride = 1000;

/// 诊断共享区随 SharedRunState 一起 mmap；不修改产品通道布局。
struct alignas(64) DiagnosticCounters {
#if INSTRUMENTATION_LEVEL >= 1
    // L1: success counters only.
    alignas(64) std::uint64_t claim_success = 0;
    alignas(64) std::array<std::uint64_t, kMaxWorkers> poll_success{};
    alignas(64) std::array<std::uint64_t, kMaxWorkers> poll_total_messages{};
#endif

#if INSTRUMENTATION_LEVEL >= 2
    // L2: backpressure counters.
    alignas(64) std::uint64_t claim_backpressure = 0;
    alignas(64) std::uint64_t claim_yield_cycles = 0;
#endif

#if INSTRUMENTATION_LEVEL >= 3
    // L3: empty-poll detail.
    alignas(64) std::array<std::uint64_t, kMaxWorkers> poll_empty{};
#endif

#if INSTRUMENTATION_LEVEL >= 4
    // L4: sampled claim timing.
    alignas(64) std::uint64_t claim_total_ns = 0;
    alignas(64) std::uint64_t claim_timing_samples = 0;
#endif
};
static_assert(alignof(DiagnosticCounters) == 64);
static_assert(sizeof(DiagnosticCounters) % 64 == 0);

/**
 * @brief 跨进程共享的运行态与统计区，经匿名 mmap 映射在父子进程间共享。
 * @details 通过 std::atomic_ref 对其中的标志字段进行跨进程原子访问，
 *   实现就绪同步、发令、失败传播与结果回收。所有 hot 字段均以 64 字节
 *   对齐并填充（padding），确保不同字段落在不同 cache line 上，避免
 *   producer 与 consumer 之间的伪共享（false sharing）。
 *   线程/进程模型：父进程创建映射，fork 后各子进程继承同一物理页；
 *   同步字段通过 atomic_ref + acquire/release 内存序保证可见性；诊断字段由
 *   各 worker 独占写入，父进程在 waitpid 回收全部子进程后读取。
 */
struct alignas(64) SharedRunState {
    std::array<std::uint64_t, kMaxWorkers> end_ns{};
    std::uint64_t start_ns = 0;
    std::uint32_t ready = 0;  ///< 已就绪的 worker 计数，由各子进程 fetch_add 自增
    /// ready 的填充，使其独占一个 cache line，避免与 start 伪共享。
    std::byte ready_pad[64 - sizeof(std::uint32_t)]{};
    alignas(64) std::uint32_t start = 0;  ///< 发令标志：父进程在所有 worker 就绪后置 1
    /// start 的填充，独占 cache line。
    std::byte start_pad[64 - sizeof(std::uint32_t)]{};
    alignas(64) std::uint32_t failed = 0;  ///< 全局失败标志，任一子进程出错时置 1
    /// failed 的填充，独占 cache line。
    std::byte failed_pad[64 - sizeof(std::uint32_t)]{};
    /// 每个 consumer 实际消费的消息数（按下标索引）。
    alignas(64) std::array<std::uint64_t, kMaxWorkers> consumed{};
    /// 每个 consumer 采集到的延迟样本数。
    alignas(64) std::array<std::uint64_t, kMaxWorkers> latency_samples{};
    /// 每个 consumer 观测到的最大延迟（纳秒）。
    alignas(64) std::array<std::uint64_t, kMaxWorkers> latency_max_ns{};
    /// 每个 consumer 的延迟直方图桶数组，用于分位数计算与跨 consumer 合并。
    alignas(64)
        std::array<std::array<std::uint64_t, latency::kBucketCount>, kMaxWorkers> latency_buckets{};
    /// 每个 consumer 完成全文校验的消息数；关闭 full 校验时保持为 0。
    alignas(64) std::array<std::uint64_t, kMaxWorkers> verified_messages{};
    /// 诊断计数随 sizeof(SharedRunState) 一并映射到匿名共享内存。
    DiagnosticCounters diagnostic{};
};

/// 编译期断言：共享态以 64 字节对齐，保证首字段 cache line 对齐前提。
static_assert(alignof(SharedRunState) == 64);
// mmap/munmap 均使用 sizeof(SharedRunState)，诊断区必须完整包含且保持对齐。
static_assert(offsetof(SharedRunState, diagnostic) % alignof(DiagnosticCounters) == 0);
static_assert(offsetof(SharedRunState, diagnostic) + sizeof(DiagnosticCounters) <=
              sizeof(SharedRunState));

// 解析 salias IPC 对比工具的命令行参数。
/**
 * @brief 解析命令行参数，填充并返回 Options。
 * @param argc 参数个数。
 * @param argv 参数字符串数组。
 * @return 解析得到的 Options。
 * @throw 遇到未知参数、缺失值或非法取值时，输出错误并以 exit(2) 终止，
 *   不抛 C++ 异常（直接 std::exit）。
 */
Options parse_options(int argc, char** argv) {
    Options options;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        /// 取出当前参数的下一个值，缺失则报错并退出。
        auto require_value = [&](const char* name) -> std::string {
            if (i + 1 >= argc) {
                std::cerr << "missing value for " << name << '\n';
                std::exit(2);
            }
            return argv[++i];
        };

        if (arg == "--scenario") {
            options.scenario = require_value("--scenario");
        } else if (arg == "--messages") {
            salias::tools::parse_number(arg, require_value(arg.c_str()), options.messages);
        } else if (arg == "--producers") {
            salias::tools::parse_number(arg, require_value(arg.c_str()), options.producers);
            options.producers_set = true;
        } else if (arg == "--consumers") {
            salias::tools::parse_number(arg, require_value(arg.c_str()), options.consumers);
        } else if (arg == "--payload") {
            salias::tools::parse_number(arg, require_value(arg.c_str()), options.payload);
        } else if (arg == "--capacity") {
            salias::tools::parse_number(arg, require_value(arg.c_str()), options.capacity);
            options.capacity_set = true;
        } else if (arg == "--batch-size") {
            salias::tools::parse_number(arg, require_value(arg.c_str()), options.batch_size);
        } else if (arg == "--publication-window") {
            salias::tools::parse_number(arg, require_value(arg.c_str()), options.publication_window);
        } else if (arg == "--profile") {
            options.profile = require_value("--profile");
        } else if (arg == "--poll-chunk") {
            salias::tools::parse_number(arg, require_value("--poll-chunk"), options.poll_chunk);
            if (!options.poll_chunk) throw std::invalid_argument("poll-chunk must be positive");
        } else if (arg == "--poll-limit") {
            salias::tools::parse_number(arg, require_value(arg.c_str()), options.poll_limit);
            if (!options.poll_limit) throw std::invalid_argument("poll-limit must be positive");
        } else if (arg == "--page") {
            options.page = require_value("--page");
        } else if (arg == "--name") {
            options.name = require_value("--name");
        } else if (arg == "--cpu-base") {
            salias::tools::parse_number(arg, require_value(arg.c_str()), options.cpu_base);
        } else if (arg == "--cpu-stride") {
            salias::tools::parse_number(arg, require_value(arg.c_str()), options.cpu_stride);
        } else if (arg == "--latency-sample-rate") {
            salias::tools::parse_number(arg, require_value(arg.c_str()), options.latency_sample_rate);
        } else if (arg == "--rate") {
            salias::tools::parse_number(arg, require_value(arg.c_str()), options.rate);
        } else if (arg == "--latency-origin") {
            options.latency_origin = require_value("--latency-origin");
        } else if (arg == "--verify") {
            options.verify = require_value("--verify");
        } else if (arg == "--diagnostic") {
            options.diagnostic = require_value("--diagnostic");
        } else if (arg == "--publish-path") {
            options.publish_path = require_value("--publish-path");
        } else if (arg == "--help") {
            std::cout << "usage: salias_ipc_compare --scenario fifo|ordered|fixed "
                         "[--messages N] [--producers N] [--consumers N] [--payload N] "
                         "[--capacity N] [--batch-size N] [--poll-limit N] "
                         "[--profile throughput|low-latency] [--poll-chunk N] [--publication-window N] "
                         "[--page normal|huge2m|huge1g] "
                         "[--name NAME] [--cpu-base N] [--cpu-stride N] "
                         "[--latency-sample-rate N] [--rate N] "
                         "[--latency-origin claim|attempt|planned] "
                         "[--verify none|full] "
                         "[--diagnostic off|counters|timed] [--publish-path claim|callback|send]\n";
            std::exit(0);
        } else {
            std::cerr << "unknown argument: " << arg << '\n';
            std::exit(2);
        }
    }

    if (options.scenario == "fixed") {
        if (!options.producers_set) options.producers = 1;
        if (options.publish_path.empty()) options.publish_path = "callback";
        if (options.producers > 2 || options.consumers > 2 ||
            (options.payload != 64 && options.payload != 256) || options.capacity_set ||
            options.publication_window || options.profile != "throughput" ||
            options.publish_path != "callback" || options.batch_size != 1 ||
            (options.poll_limit && options.poll_limit != 64) ||
            (options.poll_chunk && options.poll_chunk != 32)) {
            throw std::invalid_argument("fixed: 1/2 producers and consumers, 64/256 B, "
                                        "callback and poll<32,64>, static capacity");
        }
        options.capacity = options.producers == 1 ? (1u << 20) : (1u << 18);
    } else if (options.scenario == "fifo" || options.scenario == "ordered") {
        if (options.publish_path.empty()) options.publish_path = "claim";
    } else {
        throw std::invalid_argument("unknown scenario: " + options.scenario);
    }

    if (options.page != "normal" && options.page != "huge2m" && options.page != "huge1g") {
        std::cerr << "unknown page: " << options.page << '\n';
        std::exit(2);
    }
    if (options.verify != "none" && options.verify != "full") {
        std::cerr << "unknown verify mode: " << options.verify << '\n';
        std::exit(2);
    }
    // huge1g 页要求容量按 1 GiB 对齐，未显式指定 capacity 时取整为 1 GiB。
    if (options.scenario != "fixed" && !options.capacity_set && options.page == "huge1g") {
        options.capacity = kHuge1GiB;
    }

    const bool low_latency = salias::tools::parse_profile(options.profile) == salias::Profile::LowLatency;
    if (!options.poll_limit) options.poll_limit = low_latency ? 8 : 64;
    if (!options.poll_chunk) options.poll_chunk = low_latency ? 8 : 32;
    salias::tools::dispatch_poll(options.poll_limit, options.poll_chunk,
                                 []<std::uint32_t, std::uint32_t>() {});
    const auto workers = static_cast<std::uint64_t>(options.producers) + options.consumers;
    if (options.cpu_base < -1 || options.producers == 0 || options.producers > 16 ||
        options.consumers == 0 || options.consumers > 8 ||
        workers > kMaxWorkers ||
        options.messages == 0 || options.messages >= (std::uint64_t{1} << 48) ||
        options.payload < 8 || options.payload > UINT32_MAX ||
        options.batch_size > std::numeric_limits<std::size_t>::max() / options.payload ||
        (options.cpu_base >= 0 && options.cpu_base + (workers - 1) * options.cpu_stride >= CPU_SETSIZE) ||
        options.batch_size == 0 || options.poll_limit == 0 || options.cpu_stride == 0) {
        std::cerr << "invalid producers/consumers/payload/batch-size/poll-limit/cpu-stride\n";
        std::exit(2);
    }
    if (options.verify == "full" && (options.payload < 16 || options.payload % 8 != 0)) {
        std::cerr << "full verification requires payload >= 16 and divisible by 8 bytes\n";
        std::exit(2);
    }
    if (options.publish_path != "claim" && options.publish_path != "send" &&
        options.publish_path != "callback") {
        std::cerr << "unknown publish path: " << options.publish_path << '\n';
        std::exit(2);
    }
    if (options.publish_path != "claim" &&
        (options.batch_size != 1 || options.diagnostic != "off")) {
        std::cerr << "send and callback require batch1 and diagnostic off\n";
        std::exit(2);
    }
    if ((options.diagnostic != "off" && options.diagnostic != "counters" &&
         options.diagnostic != "timed") ||
        (options.diagnostic != "off" &&
         (options.producers != 1 || options.batch_size != 1 || options.rate != 0 ||
          options.latency_sample_rate != 0))) {
        std::cerr << "diagnostic requires off|counters|timed, 1 producer, batch1, no rate/sampling\n";
        std::exit(2);
    }
    // 采样需在 payload 前 8 字节写入时间戳，故要求 payload 至少 16 字节
    // （时间戳 8 字节 + marker 8 字节）。
    if (options.latency_sample_rate != 0 && options.payload < 2 * sizeof(std::uint64_t)) {
        std::cerr << "latency sampling requires payload >= 16 bytes\n";
        std::exit(2);
    }
    // 未指定 channel 名称时，用 PID+场景名生成唯一标识，避免多实例冲突。
    if (options.name.empty()) {
        options.name = "salias-ipc-" + std::to_string(::getpid()) + "-" + options.scenario;
    }
    if ((options.latency_origin != "claim" && options.latency_origin != "attempt" &&
         options.latency_origin != "planned") ||
        (options.latency_origin == "planned" && options.rate == 0) ||
        (options.batch_size != 1 && (options.rate != 0 || options.latency_origin != "claim")) ||
        options.rate > 1'000'000'000ull) {
        throw std::invalid_argument("invalid pacing/latency origin; paced runs require batch-size 1");
    }
#if INSTRUMENTATION_LEVEL == 0
    // L0 must remain a true no-instrumentation build even if a caller requests counters.
    options.diagnostic = "off";
#endif
    return options;
}

/// @brief 判断是否启用了 CPU 亲和性绑定（cpu_base >= 0 即启用）。
bool pinning_enabled(const Options& options) noexcept { return options.cpu_base >= 0; }

/**
 * @brief 计算指定 worker 的目标 CPU 核号。
 * @param options 配置。
 * @param worker_index worker 在全局序列中的下标。
 * @return 目标 CPU 核号。
 */
int worker_cpu(const Options& options, std::uint32_t worker_index) noexcept {
    return options.cpu_base + static_cast<int>(worker_index * options.cpu_stride);
}

/**
 * @brief 若启用 CPU 亲和性，则将当前进程绑定到对应核。
 * @param options 配置。
 * @param worker_index worker 下标。
 * @throw std::runtime_error sched_setaffinity 失败时抛出。
 */
void pin_worker_if_requested(const Options& options, std::uint32_t worker_index) {
    if (!pinning_enabled(options)) {
        return;
    }
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(worker_cpu(options, worker_index), &set);
    if (::sched_setaffinity(0, sizeof(set), &set) != 0) {
        throw std::runtime_error("failed to pin salias IPC worker");
    }
}

/**
 * @brief 将页类型字符串映射为 salias::HugePage 枚举。
 * @param page 页类型字符串：normal / huge2m / huge1g。
 * @return 对应的 HugePage 枚举值。
 */
salias::HugePage huge_page_for(const std::string& page) noexcept {
    if (page == "huge2m") {
        return salias::HugePage::Size2MB;
    }
    if (page == "huge1g") {
        return salias::HugePage::Size1GB;
    }
    return salias::HugePage::None;
}

/**
 * @brief 根据选项构建具名 channel 的 salias::Config。
 * @param options 已解析的选项。
 * @return 填充好的 Config，包含名称、容量、huge page、拓扑与模式。
 * @details 模式选择逻辑：consumers==1 时使用 MPSC 变体（单消费者多生产者），
 *   否则使用 Fanout 变体（多消费者扇出）；scenario 决定 fifo 或 ordered。
 */
salias::Config make_named_config(const Options& options) {
    salias::Config config;
    config.name = options.name;
    config.capacity = options.capacity;
    config.huge = huge_page_for(options.page);
    config.num_producers = options.producers;
    config.num_consumers = options.consumers;
    config.publication_window = options.publication_window;
    config.profile = salias::tools::parse_profile(options.profile);
    return config;
}

/**
 * @brief 创建匿名 mmap 共享内存并就地构造 SharedRunState。
 * @return 共享态引用，父子进程通过 fork 继承同一物理页。
 * @throw std::runtime_error mmap 失败时抛出。
 * @note 使用 MAP_SHARED | MAP_ANONYMOUS，fork 后父子进程共享同一映射页，
 *   通过 atomic_ref 实现跨进程原子同步。
 */
SharedRunState& create_shared_state() {
    void* mapping = ::mmap(nullptr, sizeof(SharedRunState), PROT_READ | PROT_WRITE,
                           MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (mapping == MAP_FAILED) {
        throw std::runtime_error("failed to mmap shared run state");
    }
    // 在映射首地址就地构造（placement new），不分配新内存。
    auto* state = new (mapping) SharedRunState();
    return *state;
}

/**
 * @brief 析构共享态并解除 mmap 映射。
 * @param state 共享态引用。
 * @note 显式调用析构函数释放非平凡成员资源，再 munmap 归还映射页。
 */
void destroy_shared_state(SharedRunState& state) noexcept {
    state.~SharedRunState();
    static_cast<void>(::munmap(&state, sizeof(SharedRunState)));
}

/**
 * @brief 将全局失败标志置 1（release 语义发布），通知其他 worker 终止。
 * @param state 共享态引用。
 */
void mark_failed(SharedRunState& state) noexcept {
    // release：确保本进程之前的写入对其他读取 failed 的进程可见。
    std::atomic_ref<std::uint32_t>(state.failed).store(1, std::memory_order_release);
}

/**
 * @brief 读取全局失败标志（acquire 语义获取）。
 * @param state 共享态引用。
 * @return 是否已有任一 worker 标记失败。
 */
bool has_failed(SharedRunState& state) noexcept {
    // acquire：与 mark_failed 的 release 配对，看到 failed==1 即看到其之前的写入。
    return std::atomic_ref<std::uint32_t>(state.failed).load(std::memory_order_acquire) != 0;
}

/**
 * @brief 判断给定序列号是否应进行延迟采样。
 * @param options 配置（含采样周期）。
 * @param sequence 当前消息的全局序列号。
 * @return 采样开启且 sequence 为采样周期的整数倍时返回 true。
 */
bool should_sample(const Options& options, std::uint64_t sequence) noexcept {
    return options.latency_sample_rate != 0 && sequence % options.latency_sample_rate == 0;
}

/**
 * @brief 将发送时间戳、producer/sequence 与可选全文模式写入 payload。
 * @param payload 目标负载 span。
 * @param producer_index producer 下标。
 * @param sequence producer 内单调序号。
 * @param send_time_ns 发送时刻的单调时间戳（纳秒），0 表示不采样。
 * @param latency_enabled 是否启用延迟采样（决定是否写时间戳）。
 * @param verify_full_payload 是否填写可逐字节校验的确定性模式。
 * @details 兼容模式保持原有布局：采样时前 8 字节为时间戳，其后为 marker；
 *   否则 marker 位于起始位置。全文模式固定前 16 字节为时间戳和 marker，
 *   其余 64-bit word 由 producer/sequence 确定，供 consumer 全量复核。
 */
void write_payload(std::span<std::byte> payload, std::uint32_t producer_index,
                   std::uint64_t sequence, std::uint64_t send_time_ns, bool latency_enabled,
                   bool verify_full_payload) noexcept {
    const std::uint64_t marker =
        (static_cast<std::uint64_t>(producer_index) << 48) | sequence;
    if (verify_full_payload) {
        auto* words = reinterpret_cast<std::uint64_t*>(payload.data());
        words[0] = send_time_ns;
        words[1] = marker;
        const auto pattern =
            sequence ^ (static_cast<std::uint64_t>(producer_index) * 0x9E3779B97F4A7C15ull);
        for (std::size_t index = 2; index < payload.size() / sizeof(std::uint64_t); ++index) {
            words[index] = pattern + index;
        }
        return;
    }
    // 启用采样时 marker 偏移在时间戳之后，否则置于 payload 起始。
    const std::size_t marker_offset = latency_enabled ? sizeof(send_time_ns) : 0;
    if (latency_enabled && payload.size() >= sizeof(send_time_ns)) {
        std::memcpy(payload.data(), &send_time_ns, sizeof(send_time_ns));
    }
    if (payload.size() >= marker_offset + sizeof(marker)) {
        std::memcpy(payload.data() + marker_offset, &marker, sizeof(marker));
    }
}

/**
 * @brief 校验全文模式 payload 的字节、身份、序号和重复。
 * @return 内容与期望的 producer/sequence 完全一致时返回 true。
 */
bool validate_full_payload(std::span<const std::byte> payload, std::uint32_t expected_producer,
                           std::uint64_t expected_sequence, std::uint64_t sample_rate) noexcept {
    if (payload.size() < 16 || payload.size() % sizeof(std::uint64_t) != 0) {
        return false;
    }
    const auto* words = reinterpret_cast<const std::uint64_t*>(payload.data());
    const std::uint64_t marker = words[1];
    const auto producer = static_cast<std::uint32_t>(marker >> 48);
    const std::uint64_t sequence = marker & ((std::uint64_t{1} << 48) - 1);
    if (producer != expected_producer || sequence != expected_sequence) {
        return false;
    }
    const bool sampled = sample_rate != 0 && sequence % sample_rate == 0;
    if ((words[0] != 0) != sampled) {
        return false;
    }
    const auto pattern =
        sequence ^ (static_cast<std::uint64_t>(producer) * 0x9E3779B97F4A7C15ull);
    for (std::size_t index = 2; index < payload.size() / sizeof(std::uint64_t); ++index) {
        if (words[index] != pattern + index) {
            return false;
        }
    }
    return true;
}

/**
 * @brief 子进程就绪并自旋等待父进程发令的过程。
 * @param state 共享态引用。
 * @details 先 fetch_add 自增 ready（release），然后自旋 load start（acquire）
 *   直到父进程置 1。等待期间若检测到 failed 则提前返回。yield 让出 CPU
 *   避免空转占用核。
 */
void ready_and_wait_for_start(SharedRunState& state) noexcept {
    // release：发布本进程的 ready 自增，确保父进程 acquire 时看到。
    std::atomic_ref<std::uint32_t>(state.ready).fetch_add(1, std::memory_order_release);
    // acquire：与父进程 store(start, release) 配对，看到 start==1 即可开始压测。
    while (std::atomic_ref<std::uint32_t>(state.start).load(std::memory_order_acquire) == 0) {
        if (has_failed(state)) {
            return;
        }
        std::this_thread::yield();
    }
}

/**
 * @brief 通过 send 路径发布一条消息，用于 claim 包装层的配对诊断。
 * @details send 路径仅复用 benchmark 的 payload 写入语义；背压时与 claim 路径
 *   一样 yield 重试。该路径不改变产品默认 API。
 */
template <salias::Mode M>
bool send_until_committed(salias::Publisher<M>& publisher, std::size_t payload_len,
                           std::uint32_t producer_index, std::uint64_t sequence,
                           std::uint64_t send_time_ns,
                           bool latency_enabled, bool full, SharedRunState& state,
                           std::vector<std::byte>& storage) {
    write_payload(std::span<std::byte>(storage.data(), payload_len), producer_index, sequence,
                  send_time_ns, latency_enabled, full);
    for (;;) {
        if (has_failed(state)) {
            return false;
        }
        auto offered = publisher.send(
            std::span<const std::byte>(storage.data(), payload_len));
        if (offered) {
            return true;
        }
        if (offered.error() != salias::Error::BackPressured) {
            mark_failed(state);
            return false;
        }
        std::this_thread::yield();
    }
}

/**
 * @brief 逐条 claim-写-commit，直到该消息成功发布或检测到失败。
 * @tparam M salias 模式枚举。
 * @param publisher 生产者句柄。
 * @param payload_len payload 字节数。
 * @param marker 写入 payload 的标记值。
 * @param sequence 当前消息序列号（用于决定是否采样）。
 * @param options 全局配置。
 * @param state 共享态。
 * @return 成功 commit 返回 true；任一进程失败或非背压错误返回 false。
 * @details 遇到 BackPressured（流控背压）时不视为失败，yield 退避后重试，
 *   实现流控窗口下的自适应发布。非背压错误则标记全局失败。
 */
template <salias::Mode M, bool Timed>
bool claim_once_timed(salias::Publisher<M>& publisher, std::size_t payload_len,
                      std::uint32_t producer_index, std::uint64_t sequence,
                      const Options& options,
                      SharedRunState& state, std::uint64_t planned_ns) noexcept {
    const bool sampled = should_sample(options, sequence);
    const std::uint64_t origin_ns = !sampled || options.latency_origin == "claim" ? 0 :
        options.latency_origin == "planned" ? planned_ns : latency::monotonic_now_ns();
    for (;;) {
        if (has_failed(state)) {
            return false;
        }
#if INSTRUMENTATION_LEVEL >= 4
        std::chrono::steady_clock::time_point claim_start{};
        if constexpr (Timed && instrumentation::kEnableTiming) {
            claim_start = std::chrono::steady_clock::now();
        }
#endif
        auto claim_result = publisher.try_claim(payload_len);
#if INSTRUMENTATION_LEVEL >= 4
        if constexpr (Timed && instrumentation::kEnableTiming) {
            const auto elapsed_ns = static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - claim_start).count());
            state.diagnostic.claim_total_ns += elapsed_ns;
            ++state.diagnostic.claim_timing_samples;
        }
#endif
        if (claim_result) {
            auto claim = std::move(claim_result).value();
            const std::uint64_t send_time_ns =
                sampled ? (origin_ns != 0 ? origin_ns : latency::monotonic_now_ns()) : 0;
            write_payload(claim.payload(), producer_index, sequence, send_time_ns,
                          options.latency_sample_rate != 0, options.verify == "full");
            if (!publisher.commit(std::move(claim))) { mark_failed(state); return false; }
            return true;
        }
        if (claim_result.error() != salias::Error::BackPressured) {
            mark_failed(state);
            return false;
        }
        std::this_thread::yield();
    }
}

/**
 * @brief 逐条 claim-写-commit；L0 实例保持与原始发布循环相同的代码形状。
 */
template <bool Diagnostic, bool Timed, salias::Mode M>
bool claim_until_committed(salias::Publisher<M>& publisher, std::size_t payload_len,
                           std::uint32_t producer_index, std::uint64_t sequence,
                           const Options& options,
                           SharedRunState& state, std::uint64_t planned_ns) noexcept {
    if constexpr (!Diagnostic) {
        // L0 保留原 benchmark 的静态发布方法签名和循环结构，避免诊断实参影响调用点布局。
        return claim_once_timed<M, false>(publisher, payload_len, producer_index, sequence, options, state,
                                          planned_ns);
    } else {
        const bool sampled = should_sample(options, sequence);
        const std::uint64_t origin_ns = !sampled || options.latency_origin == "claim" ? 0 :
            options.latency_origin == "planned" ? planned_ns : latency::monotonic_now_ns();
        for (;;) {
            if (has_failed(state)) {
                return false;
            }
#if INSTRUMENTATION_LEVEL >= 4
            const bool time_this_claim = Timed && instrumentation::kEnableTiming &&
                sequence % kDiagnosticTimingStride == 0;
            std::chrono::steady_clock::time_point claim_start{};
            if constexpr (Timed && instrumentation::kEnableTiming) {
                if (time_this_claim) {
                    claim_start = std::chrono::steady_clock::now();
                }
            }
#endif
            auto claim_result = publisher.try_claim(payload_len);
#if INSTRUMENTATION_LEVEL >= 4
            std::uint64_t claim_ns = 0;
            if constexpr (Timed && instrumentation::kEnableTiming) {
                if (time_this_claim) {
                    claim_ns = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - claim_start).count());
                }
            }
#endif
            const bool claim_succeeded = claim_result.has_value();
            static_cast<void>(claim_succeeded);
            if (claim_result.has_value()) {
#if INSTRUMENTATION_LEVEL >= 1
                if constexpr (Diagnostic && instrumentation::kCountSuccess) {
                    ++state.diagnostic.claim_success;
                }
#endif
#if INSTRUMENTATION_LEVEL >= 4
                if constexpr (Timed && instrumentation::kEnableTiming) {
                    if (time_this_claim) {
                        state.diagnostic.claim_total_ns += claim_ns;
                        ++state.diagnostic.claim_timing_samples;
                    }
                }
#endif
                auto claim = std::move(claim_result).value();
                const std::uint64_t send_time_ns =
                    sampled ? (origin_ns != 0 ? origin_ns : latency::monotonic_now_ns()) : 0;
                write_payload(claim.payload(), producer_index, sequence, send_time_ns,
                              options.latency_sample_rate != 0, options.verify == "full");
                if (!publisher.commit(std::move(claim))) { mark_failed(state); return false; }
                return true;
            }
            if (claim_result.error() != salias::Error::BackPressured) {
                mark_failed(state);
                return false;
            }
#if INSTRUMENTATION_LEVEL >= 2
            if constexpr (Diagnostic && instrumentation::kCountBackpressure) {
                ++state.diagnostic.claim_backpressure;
                ++state.diagnostic.claim_yield_cycles;
            }
#endif
            std::this_thread::yield();
        }
    }
}

/**
 * @brief 批量 send_batch 发布，直到本 producer 的全部消息发布完毕或失败。
 * @tparam M salias 模式枚举。
 * @param publisher 生产者句柄。
 * @param options 全局配置。
 * @param producer_index 本 producer 下标（编码进 marker 高 16 位）。
 * @param state 共享态。
 * @return 全部消息发布成功返回 true；失败返回 false。
 * @details 批量路径预分配一整批 payload 连续缓冲，逐条填充后再一次性
 *   send，摊薄每条消息的发布开销。尾部不足一批时取剩余消息数。
 *   背压同样 yield 退避重试。
 */
template <salias::Mode M>
bool send_batch_until_committed(salias::Publisher<M>& publisher, const Options& options,
                                 std::uint32_t producer_index, SharedRunState& state) {
    // 预分配连续的批量 payload 缓冲与指向各消息的 span 数组。
    std::vector<std::byte> payload_storage(options.batch_size * options.payload);
    std::vector<std::span<const std::byte>> payloads(options.batch_size);
    for (std::size_t i = 0; i < options.batch_size; ++i) {
        payloads[i] =
            std::span<const std::byte>(payload_storage.data() + i * options.payload, options.payload);
    }

    std::uint64_t published = 0;
    while (published < options.messages) {
        if (has_failed(state)) {
            return false;
        }
        // 尾批可能不足 batch_size，取剩余消息数与批次大小的较小值。
        const std::size_t requested = static_cast<std::size_t>(std::min<std::uint64_t>(
            static_cast<std::uint64_t>(options.batch_size), options.messages - published));
        for (std::size_t i = 0; i < requested; ++i) {
            const std::uint64_t sequence = published + i;
            const std::uint64_t send_time_ns =
                should_sample(options, sequence) ? latency::monotonic_now_ns() : 0;
            write_payload(
                std::span<std::byte>(payload_storage.data() + i * options.payload, options.payload),
                producer_index, sequence, send_time_ns, options.latency_sample_rate != 0,
                options.verify == "full");
        }

        auto offered = publisher.send_batch(
            std::span<const std::span<const std::byte>>(payloads.data(), requested));
        if (offered) {
            const std::size_t count = offered.value();
            if (count > 0) {
                published += count;
                continue;
            }
        } else if (offered.error() != salias::Error::BackPressured) {
            mark_failed(state);
            return false;
        }
        std::this_thread::yield();
    }
    return true;
}

// 同一套进程、计时、校验和轮询上限覆盖两个公开数据面。类型选择在建表前完成。
template <class C>
concept Fixed = requires { C::capacity_slots(); };

template <class C, bool Diagnostic = false>
[[noreturn]] void run_consumer_child(const Options& options, std::uint32_t consumer_index,
                                     SharedRunState& state) noexcept {
    try {
        pin_worker_if_requested(options, consumer_index);
        auto connected = C::connect(options.name);
        if (!connected) {
            mark_failed(state);
            _exit(20);
        }
        auto subscriber = [&] {
            if constexpr (requires { connected->subscriber(consumer_index); }) {
                return connected->subscriber(consumer_index).value();
            } else {
                return connected->subscriber().value();
            }
        }();
        ready_and_wait_for_start(state);
        if (has_failed(state)) {
            _exit(21);
        }

        // 本 consumer 应消费的消息总数 = producer 数 × 每 producer 消息数。
        const std::uint64_t expected = static_cast<std::uint64_t>(options.producers) * options.messages;
        std::uint64_t consumed = 0;
        std::uint64_t verified = 0;
        std::uint64_t sample_count = 0;
        std::uint64_t max_latency_ns = 0;
        std::array<std::uint64_t, kMaxWorkers> expected_sequences{};
        auto* const latency_buckets = state.latency_buckets[consumer_index].data();
        /// poll 回调：全文模式逐字节校验；启用采样时从 payload 提取时间戳计算延迟。
        // 在循环外解析校验方式。两端的每条消息都只执行数据校验。
        const bool full = options.verify == "full";
        auto handler = [&] [[gnu::always_inline]] (const auto& message) noexcept {
            const auto payload = [&] {
                if constexpr (Fixed<C>) return std::as_bytes(std::span{message});
                else return message.payload;
            }();
            if (full) {
                const std::uint64_t marker = [&]() {
                    std::uint64_t value = 0;
                    if (payload.size() >= 16) {
                        std::memcpy(&value, payload.data() + 8, sizeof(value));
                    }
                    return value;
                }();
                const auto producer = static_cast<std::uint32_t>(marker >> 48);
                if (producer >= options.producers || payload.size() != options.payload ||
                    expected_sequences[producer] >= options.messages ||
                    !validate_full_payload(payload, producer, expected_sequences[producer],
                                           options.latency_sample_rate)) {
                    mark_failed(state);
                    _exit(24);
                }
                ++expected_sequences[producer];
                ++verified;
            }
            ++consumed;
#if INSTRUMENTATION_LEVEL >= 1
            if constexpr (Diagnostic && instrumentation::kCountSuccess) {
                ++state.diagnostic.poll_total_messages[consumer_index];
            }
#endif
            // 关闭采样或 payload 过短无法读取时间戳，跳过延迟统计。
            if (options.latency_sample_rate == 0 || payload.size() < sizeof(std::uint64_t)) {
                return;
            }
            std::uint64_t send_time_ns = 0;
            std::memcpy(&send_time_ns, payload.data(), sizeof(send_time_ns));
            // send_time_ns==0 表示该消息不在采样序列上，跳过。
            if (send_time_ns == 0) {
                return;
            }
            const std::uint64_t receive_time_ns = latency::monotonic_now_ns();
            // 单调时钟倒挂保护，避免无符号下溢。
            if (receive_time_ns < send_time_ns) {
                return;
            }
            const std::uint64_t elapsed_ns = receive_time_ns - send_time_ns;
            latency::record(latency_buckets, elapsed_ns);
            ++sample_count;
            max_latency_ns = std::max(max_latency_ns, elapsed_ns);
        };
        // 每 4096 次轮询检查 60 秒超时，防止 consumer 卡死导致基准永不结束。
        salias::tools::PollDeadline<> deadline(std::chrono::seconds(60));
        auto drain = [&]<std::uint32_t Chunk, std::uint32_t Limit>() {
            while (consumed < expected) {
                if (has_failed(state) || deadline.expired()) {
                    mark_failed(state);
                    _exit(22);
                }
                // poll_limit 限制单次 poll 处理上限，平衡延迟与吞吐。
                const auto poll_result = subscriber.template poll<Chunk, Limit>(handler);
                static_cast<void>(poll_result);
#if INSTRUMENTATION_LEVEL >= 1
                if constexpr (Diagnostic && instrumentation::kCountSuccess) {
                    if (poll_result > 0) {
                        ++state.diagnostic.poll_success[consumer_index];
                    }
                }
#endif
#if INSTRUMENTATION_LEVEL >= 3
                if constexpr (Diagnostic && instrumentation::kCountPollDetail) {
                    if (poll_result == 0) {
                        ++state.diagnostic.poll_empty[consumer_index];
                    }
                }
#endif
            }
        };
        if constexpr (Fixed<C>) {
            drain.template operator()<32, 64>();
        } else {
            salias::tools::dispatch_poll(options.poll_limit, options.poll_chunk, drain);
        }
        state.end_ns[consumer_index] = latency::monotonic_now_ns();
        state.latency_samples[consumer_index] = sample_count;
        state.latency_max_ns[consumer_index] = max_latency_ns;
        state.verified_messages[consumer_index] = verified;
        // 以 release 语义发布本 consumer 的消费计数，供父进程 acquire 读取核验。
        std::atomic_ref<std::uint64_t>(state.consumed[consumer_index])
            .store(consumed, std::memory_order_release);
        _exit(0);
    } catch (...) {
        mark_failed(state);
        _exit(23);
    }
}

// 使用 try_publish 填充预留区。固定通道从 schema 取得消息长度。
template <class C, class Publisher>
bool publish_callback(Publisher& publisher, const Options& options, SharedRunState& state,
                      std::uint32_t producer, std::uint64_t sequence,
                      std::uint64_t planned_ns) noexcept {
    const bool sampled = should_sample(options, sequence);
    const auto origin = !sampled || options.latency_origin == "claim" ? 0 :
        options.latency_origin == "planned" ? planned_ns : latency::monotonic_now_ns();
    auto write = [&](std::span<std::byte> out) noexcept {
        const auto stamp = sampled ? (origin ? origin : latency::monotonic_now_ns()) : 0;
        write_payload(out, producer, sequence, stamp, options.latency_sample_rate != 0,
                      options.verify == "full");
    };
    while (!has_failed(state)) {
        auto result = [&] {
            if constexpr (Fixed<C>) return publisher.try_publish(write);
            else return publisher.try_publish(options.payload, write);
        }();
        if (result) return true;
        if (result.error() != salias::Error::BackPressured) {
            mark_failed(state);
            return false;
        }
        std::this_thread::yield();
    }
    return false;
}

template <class C, bool Diagnostic = false, bool Timed = false>
[[noreturn]] void run_producer_child(const Options& options, std::uint32_t index,
                                    SharedRunState& state) noexcept {
    try {
        pin_worker_if_requested(options, options.consumers + index);
        auto channel = C::connect(options.name);
        if (!channel) {
            mark_failed(state);
            _exit(30);
        }
        auto publisher = [&] {
            if constexpr (requires { channel->publisher(index); }) {
                return channel->publisher(index).value();
            } else {
                return channel->publisher().value();
            }
        }();
        std::vector<std::byte> storage;
        if (options.publish_path == "send") storage.resize(options.payload);
        ready_and_wait_for_start(state);
        if (has_failed(state)) _exit(31);

        auto stream = [&](auto publish) {
            for (std::uint64_t i = 0; i < options.messages; ++i) {
                const auto plan = options.rate == 0 ? 0 : latency::planned_arrival_ns(
                    state.start_ns, i, options.rate, index, options.producers);
                if (options.rate != 0) latency::wait_for_arrival(plan);
                if (!publish(i, plan)) _exit(32);
            }
        };
        auto callback = [&](auto i, auto plan) {
            return publish_callback<C>(publisher, options, state, index, i, plan);
        };
        if constexpr (Fixed<C>) {
            stream(callback);
        } else if (options.batch_size != 1) {
            if (!send_batch_until_committed(publisher, options, index, state)) _exit(32);
        } else if (options.publish_path == "claim") {
            stream([&](auto i, auto plan) {
              return claim_until_committed<Diagnostic, Timed>(
                  publisher, options.payload, index, i, options, state, plan);
            });
        } else if (options.publish_path == "callback") {
            stream(callback);
        } else {
            stream([&](auto i, auto plan) {
              const auto stamp = !should_sample(options, i) ? 0 :
                  options.latency_origin == "planned" ? plan : latency::monotonic_now_ns();
              return send_until_committed(publisher, options.payload, index, i, stamp,
                                          options.latency_sample_rate != 0, options.verify == "full",
                                          state, storage);
            });
        }
        _exit(0);
    } catch (...) {
        mark_failed(state);
        _exit(33);
    }
}

template <class C>
pid_t fork_consumer(const Options& options, std::uint32_t index, SharedRunState& state) {
    const pid_t pid = ::fork();
    if (pid < 0) throw std::runtime_error("fork consumer failed");
    if (pid == 0) {
        if constexpr (instrumentation::kEnabled && !Fixed<C>) {
            if (options.diagnostic != "off") run_consumer_child<C, true>(options, index, state);
        }
        run_consumer_child<C>(options, index, state);
    }
    return pid;
}

template <class C>
pid_t fork_producer(const Options& options, std::uint32_t index, SharedRunState& state) {
    const pid_t pid = ::fork();
    if (pid < 0) throw std::runtime_error("fork producer failed");
    if (pid == 0) {
        if constexpr (instrumentation::kEnabled && !Fixed<C>) {
            if (options.diagnostic == "timed") run_producer_child<C, true, true>(options, index, state);
            if (options.diagnostic == "counters") run_producer_child<C, true>(options, index, state);
        }
        run_producer_child<C>(options, index, state);
    }
    return pid;
}

/**
 * @brief 单次基准运行的结果集合，包含吞吐量与延迟统计。
 * @details 由 run_case_typed() 填充后交由 print_result() 输出。LatencySummary
 *   以指定名称设计（designated initializers）构造，字段顺序无关。
 */
struct Result {
    using LatencySummary = latency::Summary;

    std::uint32_t producers = 0;                  ///< 本次运行的 producer 数
    std::uint32_t consumers = 0;                  ///< 本次运行的 consumer 数
    std::uint64_t published = 0;  ///< 应发布消息总数（producer 数 × messages）
    std::uint64_t delivered = 0;                  ///< 实际投递消息总数
    std::uint64_t verified = 0;                   ///< 全文校验通过的消息总数
    std::size_t payload = 0;                      ///< 单条 payload 字节数
    std::size_t window = 0;
    std::size_t capacity = 0;                     ///< ring 容量
    std::uint32_t poll_limit = 0;                 ///< consumer 单次 poll 上限
    double seconds = 0.0;                         ///< 基准运行耗时（秒）
    std::vector<LatencySummary> consumer_latency; ///< 各 consumer 的延迟摘要
    LatencySummary aggregate_latency;             ///< 跨 consumer 合并后的聚合延迟摘要
    DiagnosticCounters diagnostic{};
};

// 所有参与者就绪后统一发令，以最晚一名订阅者完成接收为终点。
template <class C>
Result run_case_typed(const Options& options) {
    auto owner_result = [&] {
        if constexpr (Fixed<C>) return C::create(options.name, huge_page_for(options.page));
        else return C::create(make_named_config(options));
    }();
    if (!owner_result) {
        throw std::runtime_error("failed to create named salias IPC channel");
    }
    const auto window = [&]() -> std::size_t {
        if constexpr (Fixed<C>) return C::payload_size() * C::capacity_slots();
        else return owner_result->publication_window();
    }();
    SharedRunState& state = create_shared_state();

    std::vector<pid_t> children;
    children.reserve(options.producers + options.consumers);
    try {
        // 先 fork 全部 consumer 再 fork producer，consumer 先就绪避免发布丢失。
        for (std::uint32_t consumer = 0; consumer < options.consumers; ++consumer) {
            children.push_back(fork_consumer<C>(options, consumer, state));
        }
        for (std::uint32_t producer = 0; producer < options.producers; ++producer) {
            children.push_back(fork_producer<C>(options, producer, state));
        }

        // 等待全部子进程就绪（ready == producer+consumer 总数），再统一发令。
        const auto ready_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        const std::uint32_t expected_ready = options.producers + options.consumers;
        while (std::atomic_ref<std::uint32_t>(state.ready).load(std::memory_order_acquire) !=
               expected_ready) {
            if (has_failed(state) || std::chrono::steady_clock::now() >= ready_deadline) {
                throw std::runtime_error("child failed before benchmark start");
            }
            std::this_thread::yield();
        }

        // 所有子进程就绪，记录起始时刻后发令。
        const auto begin = latency::monotonic_now_ns();
        if (!begin) throw std::runtime_error("cannot read start time");
        state.start_ns = begin + (options.rate == 0 ? 0 : 10'000'000);
        // release：发布 start=1，子进程 acquire 看到后立即开始压测。
        std::atomic_ref<std::uint32_t>(state.start).store(1, std::memory_order_release);

        // 阻塞等待全部子进程退出，任一非正常退出则标记全局失败。
        for (auto& child : children) {
            int status = 0;
            if (::waitpid(child, &status, 0) != child) {
                mark_failed(state);
                throw std::runtime_error("waitpid failed");
            }
            child = -1;
            if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
                mark_failed(state);
            }
        }
        std::uint64_t end = 0;

        if (has_failed(state)) {
            throw std::runtime_error("salias IPC child failed");
        }

        // 每个 consumer 应消费的消息数 = producer 数 × 每 producer 消息数。
        const std::uint64_t expected_per_consumer =
            static_cast<std::uint64_t>(options.producers) * options.messages;
        std::uint64_t delivered = 0;
        std::uint64_t verified = 0;
        std::vector<Result::LatencySummary> consumer_latency;
        consumer_latency.reserve(options.consumers);
        std::array<std::uint64_t, latency::kBucketCount> aggregate_buckets{};
        std::uint64_t aggregate_samples = 0;
        std::uint64_t aggregate_max_ns = 0;
        for (std::uint32_t consumer = 0; consumer < options.consumers; ++consumer) {
            // acquire：与子进程 store(consumed, release) 配对，读取最终消费计数。
            const auto value =
                std::atomic_ref<std::uint64_t>(state.consumed[consumer]).load(std::memory_order_acquire);
            // 投递量校验：每个 consumer 必须恰好消费 expected_per_consumer 条。
            if (value != expected_per_consumer) {
                throw std::runtime_error("salias IPC delivery mismatch");
            }
            if (state.end_ns[consumer] <= begin) throw std::runtime_error("invalid delivery time");
            end = std::max(end, state.end_ns[consumer]);
            delivered += value;
            const std::uint64_t verified_value = state.verified_messages[consumer];
            if (options.verify == "full" && verified_value != expected_per_consumer) {
                throw std::runtime_error("salias IPC full-payload verification mismatch");
            }
            verified += verified_value;
            const std::uint64_t samples = state.latency_samples[consumer];
            const auto stride = options.latency_sample_rate;
            const auto target = stride ? (1 + (options.messages - 1) / stride) * options.producers : 0;
            if (samples != target) throw std::runtime_error("latency sample count mismatch");
            const std::uint64_t max_ns = state.latency_max_ns[consumer];
            consumer_latency.push_back(
                latency::summarize(state.latency_buckets[consumer].data(), samples, max_ns));
            // 将各 consumer 的直方图合并到聚合桶，用于计算整体延迟分位。
            latency::merge(aggregate_buckets.data(), state.latency_buckets[consumer].data());
            aggregate_samples += samples;
            aggregate_max_ns = std::max(aggregate_max_ns, max_ns);
        }

        const Result::LatencySummary aggregate_latency =
            latency::summarize(aggregate_buckets.data(), aggregate_samples, aggregate_max_ns);

        const DiagnosticCounters diagnostic = state.diagnostic;
        destroy_shared_state(state);
        return Result{.producers = options.producers,
            .consumers = options.consumers,
            .published = static_cast<std::uint64_t>(options.producers) * options.messages,
            .delivered = delivered,
            .verified = verified,
            .payload = options.payload,
            .window = window,
            .capacity = options.capacity,
            .poll_limit = options.poll_limit,
            .seconds = static_cast<double>(end - begin) / 1'000'000'000.0,
            .consumer_latency = std::move(consumer_latency),
            .aggregate_latency = aggregate_latency,
            .diagnostic = diagnostic};
    } catch (...) {
        // 异常路径：标记失败，向存活子进程发 SIGTERM 并回收，避免僵尸进程。
        mark_failed(state);
        for (const pid_t child : children) {
            if (child <= 0) continue;
            static_cast<void>(::kill(child, SIGTERM));
            int status = 0;
            static_cast<void>(::waitpid(child, &status, 0));
        }
        destroy_shared_state(state);
        throw;
    }
}

// 与 Fast Ring 独立测试使用相同的有效负载预算和拓扑。
template <std::size_t Bytes>
Result fixed_case(const Options& options) {
    using Body = std::array<std::uint64_t, Bytes / sizeof(std::uint64_t)>;
    using Schema = salias::Schema<Body, 0x53414C4941530000ull + Bytes, 1>;
    using T = salias::FixedTopology;
    constexpr auto one = (1u << 20) / Bytes;
    constexpr auto two = (1u << 18) / Bytes;
    if (options.producers == 1) {
        return options.consumers == 1
                   ? run_case_typed<salias::FixedChannel<T::Spsc, Schema, one>>(options)
                   : run_case_typed<salias::FixedChannel<T::Spmc, Schema, one>>(options);
    }
    return options.consumers == 1
               ? run_case_typed<salias::FixedChannel<T::Mpsc, Schema, two>>(options)
               : run_case_typed<salias::FixedChannel<T::Mpmc, Schema, two>>(options);
}

Result run_case(const Options& options) {
    using enum salias::Mode;
    if (options.scenario == "fixed") {
        return options.payload == 64 ? fixed_case<64>(options) : fixed_case<256>(options);
    }
    if (options.scenario == "fifo") {
        return options.consumers == 1 ? run_case_typed<salias::Channel<FifoMpsc>>(options)
                                      : run_case_typed<salias::Channel<FifoMpmc>>(options);
    }
    return options.consumers == 1 ? run_case_typed<salias::Channel<OrderedMpsc>>(options)
                                  : run_case_typed<salias::Channel<OrderedMpmc>>(options);
}

/**
 * @brief 将基准结果以 key=value 机器可解析格式输出到 stdout。
 * @param options 全局配置（用于输出场景、页类型、CPU 配置等元信息）。
 * @param result 本次运行的 Result。
 * @details 先逐 consumer 输出 LATENCY 行，再输出一行汇总 RESULT 行，包含
 *   吞吐（publish/delivery msg/s）、带宽（MiB/s）与聚合延迟分位数。
 *   字段命名以 salias-ipc 前缀标识，便于与 Aeron 对照工具的输出统一解析。
 */
void print_result(const Options& options, const Result& result) {
    const double publish_rate = static_cast<double>(result.published) / result.seconds;
    const double delivery_rate = static_cast<double>(result.delivered) / result.seconds;
    // 带宽 = 投递速率 × payload 字节数，换算为 MiB/s。
    const double mib_per_second =
        delivery_rate * static_cast<double>(result.payload) / (1024.0 * 1024.0);
    for (std::size_t consumer = 0; consumer < result.consumer_latency.size(); ++consumer) {
        const auto& summary = result.consumer_latency[consumer];
        std::cout << "LATENCY library=salias-ipc" << " scenario=" << options.scenario
                  << " consumer=" << consumer << " samples=" << summary.samples
                  << " p50_ns=" << summary.p50_ns << " p99_ns=" << summary.p99_ns
                  << " p999_ns=" << summary.p999_ns << " max_ns=" << summary.max_ns << '\n';
    }
    std::cout << "RESULT library=salias-ipc" << " scenario=" << options.scenario
              << " page=" << options.page << " pinning=" << (pinning_enabled(options) ? "on" : "off")
              << " cpu_base=" << options.cpu_base << " cpu_stride=" << options.cpu_stride
              << " producers=" << result.producers << " consumers=" << result.consumers
              << " payload=" << result.payload << " capacity=" << result.capacity
              << " batch_size=" << options.batch_size
              << " publish_path=" << options.publish_path
              << " profile=" << (options.scenario == "fixed" ? "fixed" : options.profile) << " poll_chunk=" << options.poll_chunk
              << " requested_window=" << options.publication_window
              << " publication_window=" << result.window
              << " poll_limit=" << result.poll_limit
              << " published=" << result.published << " delivered=" << result.delivered
              << " verification=" << options.verify << " verified=" << result.verified
              << " seconds=" << result.seconds << " publish_msg_per_sec=" << publish_rate
              << " delivery_msg_per_sec=" << delivery_rate
              << " delivery_mib_per_sec=" << mib_per_second
              << " latency_sample_rate=" << options.latency_sample_rate
              << " rate_per_producer=" << options.rate
              << " latency_origin=" << options.latency_origin
              << " latency_samples=" << result.aggregate_latency.samples
              << " latency_p50_ns=" << result.aggregate_latency.p50_ns
              << " latency_p99_ns=" << result.aggregate_latency.p99_ns
              << " latency_p999_ns=" << result.aggregate_latency.p999_ns
              << " latency_max_ns=" << result.aggregate_latency.max_ns << '\n';
    if (options.diagnostic != "off") {
        std::cout << "diagnostic_mode=" << options.diagnostic << '\n';
#if INSTRUMENTATION_LEVEL >= 1
        std::cout << "diagnostic_claim_success=" << result.diagnostic.claim_success << '\n';
#else
        std::cout << "diagnostic_claim_success=0\n";
#endif
#if INSTRUMENTATION_LEVEL >= 2
        std::cout << "diagnostic_claim_backpressure=" << result.diagnostic.claim_backpressure << '\n'
                  << "diagnostic_claim_yield_cycles=" << result.diagnostic.claim_yield_cycles << '\n';
#else
        std::cout << "diagnostic_claim_backpressure=0\n"
                  << "diagnostic_claim_yield_cycles=0\n";
#endif
#if INSTRUMENTATION_LEVEL >= 4
        std::cout << "diagnostic_claim_total_ns=" << result.diagnostic.claim_total_ns << '\n';
        // Keep the historical key while exposing the design-document name too.
        std::cout << "diagnostic_claim_timing_samples="
                  << result.diagnostic.claim_timing_samples << '\n'
                  << "diagnostic_claim_timed_samples="
                  << result.diagnostic.claim_timing_samples << '\n'
                  << "diagnostic_claim_avg_ns="
                  << (result.diagnostic.claim_timing_samples == 0 ? 0.0 :
                      static_cast<double>(result.diagnostic.claim_total_ns) /
                      static_cast<double>(result.diagnostic.claim_timing_samples)) << '\n';
#else
        std::cout << "diagnostic_claim_total_ns=0\n";
#endif
        for (std::uint32_t i = 0; i < options.consumers; ++i) {
#if INSTRUMENTATION_LEVEL >= 1
            std::cout << "diagnostic_consumer" << i << "_poll_success="
                      << result.diagnostic.poll_success[i] << '\n'
                      << "diagnostic_consumer" << i << "_poll_total_messages="
                      << result.diagnostic.poll_total_messages[i] << '\n';
#else
            std::cout << "diagnostic_consumer" << i << "_poll_success=0\n"
                      << "diagnostic_consumer" << i << "_poll_total_messages=0\n";
#endif
#if INSTRUMENTATION_LEVEL >= 3
            std::cout << "diagnostic_consumer" << i << "_poll_empty="
                      << result.diagnostic.poll_empty[i] << '\n';
#else
            std::cout << "diagnostic_consumer" << i << "_poll_empty=0\n";
#endif
#if INSTRUMENTATION_LEVEL >= 1
            const auto poll_success = result.diagnostic.poll_success[i];
            const auto poll_messages = result.diagnostic.poll_total_messages[i];
#else
            constexpr std::uint64_t poll_success = 0;
            constexpr std::uint64_t poll_messages = 0;
#endif
            std::cout << "diagnostic_consumer" << i << "_avg_batch="
                      << (poll_success == 0 ? 0.0 :
                          static_cast<double>(poll_messages) /
                          static_cast<double>(poll_success)) << '\n';
        }
    }
}

}  // namespace

/**
 * @brief 程序入口：解析参数、运行基准、输出结果。
 * @param argc 参数个数。
 * @param argv 参数数组。
 * @return 0 成功，1 运行出错，2 参数非法。
 */
int main(int argc, char** argv) {
    try {
        const Options options = parse_options(argc, argv);
        print_result(options, run_case(options));
    } catch (const std::invalid_argument& error) {
        std::cerr << "ERROR " << error.what() << '\n';
        return 2;
    } catch (const std::exception& error) {
        std::cerr << "ERROR " << error.what() << '\n';
        return 1;
    }
    return 0;
}
