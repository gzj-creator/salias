/**
 * @file src/core/channel/shared_hybrid_mpsc.hpp
 * @brief 跨进程共享内存版的混合 MPSC channel：每生产者独立 ring，共享内存中的原子位置字。
 * @details 控制字和环形缓冲均映射于 MAP_SHARED 共享内存，
 *          经 std::atomic_ref 以 acquire/release 内存序跨进程读写，实现无锁通信。
 *          每个 producer 拥有独立的 MagicRing(L1 ring 双映射环形寻址)与独立的
 *          visible_producer_pos；consumer 轮询所有 ring。帧编解码由 L2 frame 层
 *          定义，等待策略经模板注入。
 *
 *          订阅者只访问已提交的连续前缀。吞吐模式以尾位置发布，低延迟模式以
 *          原子帧头发布并在末端保留空帧头。流控窗口限制生产者领先消费者的在途字节数，
 *          实现背压。线程/进程模型：每个 producer 独占一个 ring 与其 Tx；
 *          consumer 独占 Rx；热点位置字各居独立缓存行(128B 对齐)避免 false sharing。
 */
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include "salias/detail/common/expected.hpp"
#include <limits>
#include <optional>
#include <span>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "salias/detail/common/channel_error.hpp"
#include "salias/error.hpp"
#include "ipc/hybrid_detail.hpp"
#include "ipc/reservation.hpp"
#include "ipc/shm_lifecycle.hpp"
#include "salias/detail/common/channel_message.hpp"
#include "common/frame/codec.hpp"
#include "common/frame/header.hpp"
#include "common/frame/sequence.hpp"
#include "ipc/asymmetric_fence.hpp"
#include "common/platform/monotonic_clock.hpp"
#include "common/ring/magic_ring.hpp"
#include "common/wait/spin_pause.hpp"
#include "common/wait/futex_wait.hpp"
#include "common/wait/wait_strategy.hpp"

/// 通道层在环形缓冲之上封装收发端和等待策略。
namespace salias::channel {

namespace consumer_registration {
inline constexpr std::uint64_t kPhaseMask = 0x7;
inline constexpr std::uint64_t kFree = 0;
inline constexpr std::uint64_t kPreparing = 1;
inline constexpr std::uint64_t kInitializing = 2;
inline constexpr std::uint64_t kActive = 3;
inline constexpr std::uint64_t kReleasing = 4;
inline constexpr std::uint64_t kReclaiming = 5;
inline constexpr std::uint64_t kPidShift = 3;
inline constexpr std::uint64_t kGenerationShift = 35;
inline constexpr std::uint64_t kGenerationMask = (std::uint64_t{1} << 29) - 1;

inline constexpr std::uint64_t make_token(std::uint64_t generation, std::uint32_t pid,
                                          std::uint64_t phase) noexcept {
    return ((generation & kGenerationMask) << kGenerationShift) |
           (static_cast<std::uint64_t>(pid) << kPidShift) | phase;
}

inline constexpr std::uint64_t generation(std::uint64_t token) noexcept {
    return (token >> kGenerationShift) & kGenerationMask;
}

inline constexpr std::uint32_t process_id(std::uint64_t token) noexcept {
    return static_cast<std::uint32_t>((token >> kPidShift) &
                                      std::numeric_limits<std::uint32_t>::max());
}

// kPreparing 尚未发布启动标识，不能沿用上一代的值。探测前后都要核对令牌，
// 避免把已经换手的注册门当成原来退出的进程。
inline bool retry_abandoned_gate(std::atomic_ref<std::uint64_t> gate,
                                 std::atomic_ref<std::uint64_t> start,
                                 std::uint64_t token, std::uint64_t pid_namespace) noexcept {
    if (!token) return true;
    const auto owner_start = (token & kPhaseMask) == kPreparing
                                 ? 0 : start.load(std::memory_order_acquire);
    if (gate.load(std::memory_order_acquire) != token) return true;
    if (shm_detail::is_registered_process_alive(process_id(token), owner_start, pid_namespace)) {
        return false;
    }
    (void)gate.compare_exchange_strong(token, 0, std::memory_order_acq_rel,
                                       std::memory_order_relaxed);
    return true;
}
}  // namespace consumer_registration

/**
 * @brief 跨进程共享内存混合 MPSC channel。
 * @details 模板参数 Ordering 选择 Ordered(全局单调)或 Fifo(每环内 FIFO)序；
 *          Wait 注入等待策略(默认 SpinPause)。内存布局由外部建表方提供，本类仅持有
 *          指向共享内存各字段的裸指针与 per-producer MagicRing。线程安全：Tx 与 Rx
 *          分别由各自线程独占使用，不可跨线程共享；底层位置字以原子操作保证可见性。
 * @tparam Ordering 投递顺序策略，默认 Ordered。
 * @tparam Wait 等待策略类型，需满足 wait::WaitStrategy 概念，默认 SpinPause。
 * @tparam SingleProducer 内联单条发布环及其读位置，FIFO 扫描上限编译期固定为 1。
 * @tparam SingleConsumer 单订阅槽，直接读取该槽的进度。
 */
template <Order Ordering = Order::Ordered, wait::WaitStrategy Wait = wait::SpinPause,
          bool SingleProducer = false, bool SingleConsumer = false>
class SharedHybridMpscChannel {
public:
    enum class WaitTicketState { Armed, Consumed, Invalid };
    /**
     * @brief 指向共享内存中全局控制字的指针集合(非拥有)。
     * @details 所有指针由建表/连接方从命名共享内存控制块复制得到，指向 MAP_SHARED 区域。
     *          global_seq 与 consumer_sequences 仅 Ordered 模式使用；wait_word 供等待策略。
     *          publication_window 为常量配置(创建时确定)，运行期只读。
     */
    struct SharedControl {
        std::uint64_t* global_seq = nullptr;  ///< 全局序列号(Ordered 模式共享)，共享内存中原子字。
        std::vector<std::uint64_t*>
            consumer_sequences;  ///< 各 consumer 的期望序列号(Ordered)，共享内存原子字。
        std::uint32_t* wait_word = nullptr;          ///< 等待策略唤醒事件计数字。
        std::uint32_t* notification_enabled = nullptr;  ///< sticky Adaptive 通知开关。
        std::uint64_t* registration_gate = nullptr;  ///< 注册边界快照期间阻止新 claim。
        std::uint64_t* gate_process_start = nullptr;  ///< 持久通道允许存活写者回收遗留的注册门。
        /// claim 屏障协议：创建端写入、运行期只读。kSeqCst 时每次 claim 付两次完整屏障；
        /// kMembarrier 时 claim 只留编译器屏障，注册端在 gate 与 claim_active 之间执行 heavy fence。
        platform::fence::ClaimFenceProtocol claim_fence_protocol =
            platform::fence::ClaimFenceProtocol::kSeqCst;
        std::uint32_t* num_producers = nullptr;      ///< producer 总数(只读)。
        std::uint32_t* num_consumers = nullptr;      ///< consumer 总数(只读)。
        bool (*is_process_alive)(std::uint32_t,
                                 std::uint64_t) noexcept = nullptr;  ///< 背压时检查订阅进程存活。
        bool (*is_process_alive_in_ns)(std::uint32_t, std::uint64_t,
                                       std::uint64_t) noexcept = nullptr;  ///< 带 PID 命名空间的存活探测。
        std::uint64_t pid_namespace = 0;  ///< 实例所属 PID 命名空间标识。
        const std::uint32_t* ready_word = nullptr;  ///< 共享控制段阶段字；非 1 表示已退役。
        bool (*is_creator_alive)(const void*) noexcept = nullptr;  ///< 阻塞空等低频探测创建者存活。
        const void* creator_context = nullptr;
        // 发布流控窗口（字节，0 表示满环）。常量配置，创建/连接时从命名控制块复制得到。
        std::uint64_t publication_window = 0;
        // 每个 producer ring 的消息数窗口；0 表示不启用。
        std::uint64_t publication_window_messages = 0;
        bool publish_in_header = false;  ///< 只有可靠通道可以通过原子帧头发布。
        std::uint32_t fixed_size = 0;
    };

    /**
     * @brief 单个 consumer 在共享内存中的进度字(非拥有指针)。
     * @details position 是消费者已消费到的字节位置(用于生产者回收空间)；
     *          sequence 是消费者期望的下一序列号。两者均以 release-store 更新。
     */
    struct ConsumerSharedState {
        std::uint64_t* position = nullptr;  ///< consumer 消费进度(字节位置，单调递增)。
        std::uint64_t* sequence = nullptr;  ///< consumer 期望的下一序列号。
        std::uint64_t* message_sequence = nullptr;  ///< consumer 已消费消息数(per producer)。
        std::uint32_t* process_id = nullptr;        ///< 注册该 consumer 的进程 ID。
        std::uint64_t* process_start = nullptr;     ///< 进程启动标识，用于识别 PID 复用。
        std::uint64_t* registration_state = nullptr;  ///< 注册代际与阶段。
        std::uint64_t* notification_ticket = nullptr;  ///< Adaptive one-shot token。
        std::uint64_t* cursor_generation = nullptr;   ///< 游标所属注册代际。
    };

    /**
     * @brief 单个 producer 在共享内存中的进度字与其各 consumer 视图(非拥有指针)。
     * @details visible_producer_pos 是该 producer 已发布(可见)的尾位置，consumer 以
     *          acquire 观察它。local_sequence 为 Fifo 模式下该 producer 的本地序列号。
     *          consumers 向量列出所有 consumer 对该 producer ring 的进度字，用于背压计算。
     */
    struct ProducerSharedState {
        std::uint64_t* visible_producer_pos = nullptr;  ///< producer 已发布尾位置(release 更新)。
        std::uint64_t* local_sequence = nullptr;        ///< Fifo 模式下 producer 本地序列号。
        std::uint64_t* reservation_position = nullptr;  ///< 已成功 claim 的写尾位置。
        std::uint64_t* reservation_sequence = nullptr;  ///< reservation_position 对应的下一序列号。
        std::uint32_t* claim_active = nullptr;          ///< claim reservation 临界区标志。
        shm_detail::WriterSlot* owner = nullptr;
        std::uint32_t* recovery_required = nullptr;
        std::uint64_t* reservation_message_sequence = nullptr;  ///< producer 已预留消息数。
        hybrid_detail::ReservationLog* reservations = nullptr;  ///< 仅持久通道使用。
        std::conditional_t<SingleConsumer, std::array<ConsumerSharedState, 2>,
                           std::vector<ConsumerSharedState>> consumers{};
    };

    using SendResult = salias::detail::Expected<void, channel::PublishError>;

    class Tx;
    class Rx;

    /**
     * @brief 以外部拥有的共享内存控制字与每 producer 一个 MagicRing 构造 channel。
     * @param rings 每个 producer 对应的 MagicRing(已映射好共享内存双映射环形缓冲)。
     * @param producer_states 每个 producer 的共享进度字指针集合(非拥有)。
     * @param control 全局共享控制字指针集合(非拥有)。
     * @param wait 等待策略实例，用于 consumer 阻塞/唤醒。
     * @note 发布进度在取得独占发布槽时读取。分配失败由公共 create/connect 转换。
     */
    // Wrap externally owned MAP_SHARED control words and one magic ring per producer.
    SharedHybridMpscChannel(std::vector<ring::MagicRing> rings,
                            std::vector<ProducerSharedState> producer_states, SharedControl control,
                            Wait wait = Wait{})
    : producer_rings_(), control_(std::move(control)), wait_(std::move(wait)) {
        if constexpr (requires(Wait& strategy, std::uint32_t* enabled) {
                        strategy.bind(enabled);
        }) {
            wait_.bind(control_.notification_enabled);
        }
        if constexpr (!SingleProducer) producer_rings_.resize(rings.size());
        for (std::size_t i = 0; i < producer_rings_.size(); ++i) {
            producer_rings_[i] = ProducerRing{
                .ring = std::move(rings[i]),
                .shared = std::move(producer_states[i]),
            };
        }
    }

    /// 移动构造(noexcept，默认实现)。
    SharedHybridMpscChannel(SharedHybridMpscChannel&&) noexcept = default;
    /// 移动赋值(noexcept，默认实现)。
    SharedHybridMpscChannel& operator=(SharedHybridMpscChannel&&) noexcept = default;
    /// 禁止拷贝：持有共享内存裸指针与 MagicRing，拷贝会导致双重所有权。
    SharedHybridMpscChannel(const SharedHybridMpscChannel&) = delete;
    /// 禁止拷贝赋值。
    SharedHybridMpscChannel& operator=(const SharedHybridMpscChannel&) = delete;

    /**
     * @brief 返回当前 consumer 总数。
     * @return consumer 数量；control_.num_consumers 为空时返回 0。
     * @note 以 acquire 读取共享内存中的计数，确保看到建表方的写入。
     */
    std::uint32_t consumer_count() const noexcept {
        if (control_.num_consumers == nullptr) {
            return 0;
        }
        return std::atomic_ref<std::uint32_t>(*control_.num_consumers).load(std::memory_order_acquire);
    }

    /// 创建指定 producer 的发送句柄 Tx(轻量，不持有资源)。
    Tx tx(std::uint32_t producer_id) noexcept { return Tx(*this, producer_id); }
    /// 创建指定 consumer 的接收句柄 Rx(默认 consumer_id 为 0)。
    Rx rx(std::uint32_t consumer_id = 0) { return Rx(*this, consumer_id); }
    Rx rx(std::uint32_t consumer_id, std::uint64_t registration_token) {
        return Rx(*this, consumer_id, registration_token);
    }

    // Multi-producer Ordered alone needs cross-lane sequence arbitration.
    std::uint64_t* order_word() const noexcept {
        if constexpr (Ordering == Order::Ordered) {
            if (producer_rings_.size() > 1) return control_.global_seq;
        }
        return nullptr;
    }

    // Called under the registration gate after the claim barrier. Live writers
    // may commit concurrently, but only a proven dead writer can lose its slot.
    bool recover_abandoned() noexcept {
        bool ok = true;
        bool changed = false;
        auto* order = order_word();
        if (order) {
            // A lane switch and its sequence advance must agree, even across wrap.
            using Log = hybrid_detail::ReservationLog;
            std::uint64_t total = 0;
            for (unsigned i = 0; i < producer_rings_.size(); ++i) {
                total += producer_rings_[i].shared.reservations->read(order, i).messages;
            }
            if ((total & Log::sequence_mask) != (load_or(order, 0) >> Log::kLanes)) return false;
        }
        for (std::uint32_t id = 0; id < producer_rings_.size(); ++id) {
            auto& lane = producer_rings_[id];
            auto& shared = lane.shared;
            if (!shared.reservations || !shared.owner) continue;
            if (!shared.owner->needs_recovery_scan(control_.pid_namespace)) {
                if (std::atomic_ref(*shared.recovery_required).load(std::memory_order_acquire)) ok = false;
                continue;
            }
            auto claim = shared.owner->acquire(control_.pid_namespace);
            if (!claim) {
                if (claim.error() != Error::NoPublisherSlots) ok = false;
                continue;
            }
            if (!claim->takeover) {
                shared.owner->release(claim->token);
                continue;
            }
            std::uint64_t floor = 0;
            for (const auto& reader : shared.consumers) {
                if (!reader.registration_state) continue;
                const auto state = load_or(reader.registration_state, 0);
                if ((state & consumer_registration::kPhaseMask) == consumer_registration::kActive) {
                    floor = std::max(floor, load_or(reader.position, 0));
                }
            }
            const bool repaired = hybrid_detail::repair_reservations(
                lane.ring, *shared.reservations, id, order, *shared.visible_producer_pos, floor,
                effective_capacity(lane.ring.capacity()), control_.publish_in_header, control_.fixed_size);
            std::atomic_ref(*shared.recovery_required).store(repaired ? 0u : 1u, std::memory_order_release);
            shared.owner->release(claim->token, !repaired);
            ok &= repaired;
            changed |= repaired;
        }
        if (changed && control_.wait_word && wait_.needs_wake()) {
            std::atomic_ref(*control_.wait_word).fetch_add(1, std::memory_order_seq_cst);
            wait_.wake(control_.wait_word);
        }
        return ok;
    }

    /// 调用方已持有注册门并完成屏障。活写者留给下一轮检查，死亡写者只清理同一代的 claim。
    bool try_quiesce_claims() const noexcept {
        for (const auto& ring : producer_rings_) {
            const auto& producer = ring.shared;
            if (!producer.claim_active) return false;
            auto active = std::atomic_ref(*producer.claim_active);
            auto stale = active.load(std::memory_order_seq_cst);
            if (!stale) continue;
            if (!producer.owner || !producer.recovery_required) return false;
            const auto abandoned = producer.owner->abandoned_token(control_.pid_namespace);
            if (!abandoned) return false;
            // 正常交还发布槽前已清除 claim_active。探测期间可能已经交还或切换代次。
            if (!active.load(std::memory_order_seq_cst)) continue;
            if (producer.owner->current_token() != *abandoned) return false;
            // Scoped 保持原来的保守行为。持久通道可从已选中的预留游标反复恢复。
            if (!producer.reservations) {
                std::atomic_ref(*producer.recovery_required).store(1, std::memory_order_release);
            }
            if (!active.compare_exchange_strong(stale, 0, std::memory_order_acq_rel)) return false;
        }
        return true;
    }

    /// Try to activate sticky notifications and arm the current registration's one-shot ticket.
    /// The registration gate is acquired with a single CAS.  If another registration operation is
    /// active, or a producer is in its claim critical section, the caller uses its bounded polling
    /// fallback for this receive attempt.
    std::optional<bool> try_arm_wait_notification(std::uint32_t consumer_id,
                                                   std::uint64_t registration_token) noexcept {
        if (consumer_id >= consumer_count() || !has_consumer(consumer_id, registration_token) ||
            producer_rings_.empty() || registration_token == 0) {
            return std::nullopt;
        }

        if (!wait_.needs_wake()) {
            if constexpr (requires(Wait& strategy) { strategy.activate(); }) {
                if (control_.registration_gate == nullptr) {
                    return false;
                }
                const auto gate_token = consumer_registration::make_token(
                    consumer_registration::generation(registration_token),
                    consumer_registration::process_id(registration_token),
                    consumer_registration::kPreparing);
                auto gate = std::atomic_ref<std::uint64_t>(*control_.registration_gate);
                std::uint64_t expected_gate = 0;
                if (!gate.compare_exchange_strong(expected_gate, gate_token, std::memory_order_seq_cst,
                                                  std::memory_order_acquire)) {
                    return false;
                }

                // 非对称屏障协议下，写 gate 与读 claim_active 之间必须有一次完整屏障；
                // 本路径只在 sticky 通知激活之前执行，属于冷路径。屏障失败时释放 gate 并
                // 退回有界轮询，绝不在缺失屏障的情况下读取 claim_active。
                if (control_.claim_fence_protocol ==
                        platform::fence::ClaimFenceProtocol::kMembarrier &&
                    !platform::fence::heavy_fence()) {
                    auto owned_gate = gate_token;
                    static_cast<void>(gate.compare_exchange_strong(owned_gate, 0,
                                                                   std::memory_order_seq_cst,
                                                                   std::memory_order_relaxed));
                    return false;
                }

                const bool claims_idle = try_quiesce_claims();
                bool post_activate_fenced = true;
                if (claims_idle) {
                    static_cast<void>(wait_.activate());
                    if (control_.claim_fence_protocol ==
                        platform::fence::ClaimFenceProtocol::kMembarrier) {
                        post_activate_fenced = platform::fence::heavy_fence();
                    }
                }
                auto owned_gate = gate_token;
                static_cast<void>(gate.compare_exchange_strong(owned_gate, 0, std::memory_order_seq_cst,
                                                               std::memory_order_relaxed));
                if (!claims_idle || !post_activate_fenced || !wait_.needs_wake()) {
                    return false;
                }
            } else {
                return false;
            }
        }

        auto& consumer = producer_rings_.front().shared.consumers[consumer_id];
        if (consumer.notification_ticket == nullptr ||
            !has_consumer(consumer_id, registration_token)) {
            return std::nullopt;
        }
        auto ticket = std::atomic_ref<std::uint64_t>(*consumer.notification_ticket);
        std::uint64_t expected_ticket = 0;
        const bool armed =
            ticket.compare_exchange_strong(expected_ticket, registration_token,
                                           std::memory_order_seq_cst, std::memory_order_acquire) ||
            expected_ticket == registration_token;
        if (!armed) {
            return std::nullopt;
        }
        // Registration can be released immediately after the CAS above.  Revalidate the complete
        // token before reporting success; otherwise a dying consumer could leave its old-generation
        // ticket in the slot and prevent the next registration from arming.  The cleanup CAS is
        // token-specific, so it cannot clear a ticket belonging to a reused slot generation.
        if (!has_consumer(consumer_id, registration_token)) {
            auto owned_ticket = registration_token;
            static_cast<void>(ticket.compare_exchange_strong(owned_ticket, 0,
                                                              std::memory_order_seq_cst,
                                                              std::memory_order_relaxed));
            return std::nullopt;
        }
        return true;
    }

    WaitTicketState wait_ticket_state(std::uint32_t consumer_id,
                                      std::uint64_t registration_token) const noexcept {
        if (consumer_id >= consumer_count() || !has_consumer(consumer_id, registration_token) ||
            producer_rings_.empty() || consumer_id >= producer_rings_.front().shared.consumers.size()) {
            return WaitTicketState::Invalid;
        }
        auto* ticket_word =
            producer_rings_.front().shared.consumers[consumer_id].notification_ticket;
        if (ticket_word == nullptr) {
            return WaitTicketState::Invalid;
        }
        const auto token = std::atomic_ref<std::uint64_t>(*ticket_word).load(std::memory_order_seq_cst);
        if (token == registration_token) {
            return WaitTicketState::Armed;
        }
        return token == 0 ? WaitTicketState::Consumed : WaitTicketState::Invalid;
    }

    void clear_wait_notification(std::uint32_t consumer_id,
                                 std::uint64_t registration_token) noexcept {
        if (consumer_id >= consumer_count() || producer_rings_.empty() ||
            consumer_id >= producer_rings_.front().shared.consumers.size()) {
            return;
        }
        auto* ticket_word =
            producer_rings_.front().shared.consumers[consumer_id].notification_ticket;
        if (ticket_word == nullptr) {
            return;
        }
        auto expected = registration_token;
        static_cast<void>(std::atomic_ref<std::uint64_t>(*ticket_word).compare_exchange_strong(
            expected, 0, std::memory_order_seq_cst, std::memory_order_relaxed));
    }

private:
    /// 构造期读取共享字：指针非空时以 acquire 读取，否则返回 fallback。
    static std::uint64_t load_or(const std::uint64_t* word, std::uint64_t fallback) noexcept {
        return word == nullptr ? fallback
                               : std::atomic_ref<std::uint64_t>(*const_cast<std::uint64_t*>(word))
                                     .load(std::memory_order_acquire);
    }

    /**
     * @brief 单个 producer 的 ring、共享进度字与本地序列号缓存。
     * @details 把共享内存指针(ProducerSharedState)与本地拷贝(local_sequence)聚合，
     *          避免热路径反复跨核读共享内存。ring 为已映射的双映射环形缓冲。
     */
    struct ProducerRing {
        ring::MagicRing ring;        ///< 该 producer 的双映射环形缓冲(L1 ring 层)。
        ProducerSharedState shared;  ///< 指向共享内存中该 producer 进度字的指针集合。
        std::uint64_t local_sequence = 0;  ///< Fifo 模式下的本地序列号缓存(单调递增)。
        std::uint64_t message_sequence = 0;  ///< 已预留消息数(per producer)，独立于排序序列号。
    };

    class ClaimReservationGuard {
    public:
        /**
         * @brief 进入 claim 临界区：置位 claim_active 并复查 registration_gate。
         * @param control 通道共享控制字。
         * @param producer 本 producer 的共享进度字。
         * @param asymmetric 是否使用非对称屏障（本进程已注册为前提，由 Tx 在构造时决定）。
         * @note 两个分支满足同一条 Dekker 不变式：每次 claim 要么读到 gate 已置位并放弃，
         *       要么注册端能看到 claim_active 已置位并等待。非对称分支把第二条完整屏障
         *       换成编译器屏障，代价转移到注册端的 membarrier。
         */
        ClaimReservationGuard(const SharedControl& control,
                              const ProducerSharedState& producer,
                              bool asymmetric = false) noexcept
            : gate_(control.registration_gate),
              active_(producer.claim_active),
              asymmetric_(asymmetric) {
            if (gate_ != nullptr &&
                std::atomic_ref<std::uint64_t>(*gate_).load(std::memory_order_seq_cst) != 0) {
                return;
            }
            if (active_ == nullptr) {
                acquired_ = true;
                return;
            }
            if (asymmetric) {
                // light side：置位只需 relaxed store；编译器屏障阻止把它挪到 gate 读之后。
                // 跨核完整屏障由注册端的 heavy fence 提供（见 platform::fence::heavy_fence）。
                std::atomic_ref<std::uint32_t>(*active_).store(1, std::memory_order_relaxed);
                platform::fence::light_fence();
                owns_active_ = true;
                acquired_ = gate_ == nullptr ||
                            std::atomic_ref<std::uint64_t>(*gate_).load(std::memory_order_relaxed) == 0;
                if (!acquired_) {
                    // 注册端已经建立屏障并可能正在观察本临界区，必须用 release 清除，
                    // 让它看到 reservation 写入（它随后以 acquire 读 claim_active）。
                    std::atomic_ref<std::uint32_t>(*active_).store(0, std::memory_order_release);
                    owns_active_ = false;
                }
                return;
            }
            std::atomic_ref<std::uint32_t>(*active_).store(1, std::memory_order_seq_cst);
            owns_active_ = true;
            acquired_ = gate_ == nullptr ||
                        std::atomic_ref<std::uint64_t>(*gate_).load(std::memory_order_seq_cst) == 0;
            if (!acquired_) {
                std::atomic_ref<std::uint32_t>(*active_).store(0, std::memory_order_seq_cst);
                owns_active_ = false;
            }
        }

        ~ClaimReservationGuard() noexcept {
            if (!owns_active_) {
                return;
            }
            // 非对称路径用 release 清除：注册端以 acquire 读 claim_active，
            // 因此 reservation 写入对该注册端可见，同时不产生硬件屏障。
            // 注意必须写成提前返回而不是条件表达式：GCC 会把 release/seq_cst 的三目分支
            // 合并成单条 xchg（更强的实现合法但会让热路径重新付掉一次屏障）。
            if (asymmetric_) {
                std::atomic_ref<std::uint32_t>(*active_).store(0, std::memory_order_release);
                return;
            }
            std::atomic_ref<std::uint32_t>(*active_).store(0, std::memory_order_seq_cst);
        }

        ClaimReservationGuard(const ClaimReservationGuard&) = delete;
        ClaimReservationGuard& operator=(const ClaimReservationGuard&) = delete;

        bool acquired() const noexcept { return acquired_; }

    private:
        std::uint64_t* gate_ = nullptr;
        std::uint32_t* active_ = nullptr;
        bool asymmetric_ = false;
        bool owns_active_ = false;
        bool acquired_ = false;
    };

    /// 判定 producer_id 是否有效(在 producer_rings_ 范围内)。
    bool has_producer(std::uint32_t producer_id) const noexcept {
        return producer_id < producer_rings_.size();
    }

    bool has_consumer(std::uint32_t consumer_id, std::uint64_t registration_token) const noexcept {
        if (consumer_id >= consumer_count() || producer_rings_.empty() ||
            consumer_id >= producer_rings_.front().shared.consumers.size()) {
            return false;
        }
        const auto* registration =
            producer_rings_.front().shared.consumers[consumer_id].registration_state;
        if (registration == nullptr) {
            return registration_token == 0;
        }
        return (registration_token & consumer_registration::kPhaseMask) ==
                   consumer_registration::kActive &&
               std::atomic_ref<std::uint64_t>(*const_cast<std::uint64_t*>(registration))
                       .load(std::memory_order_acquire) == registration_token;
    }

    // 返回流控闸门用的有效容量：窗口为 0 时即环容量，否则取 min(环容量, 窗口)。
    // 只限制生产者领先消费者的在途字节数，不改变环的寻址与回绕（那仍用真实 capacity）。
    std::size_t effective_capacity(std::size_t ring_capacity) const noexcept {
        if (control_.publication_window == 0) {
            return ring_capacity;
        }
        const auto window = static_cast<std::size_t>(control_.publication_window);
        return window < ring_capacity ? window : ring_capacity;
    }

    // 只在缓存不足时扫描可靠读者。字节和条数窗口使用同一套代际检查和退出探测。
    // 没有活跃读者或注册代际不稳定时保守返回 0，不能据此回收未确认的消息。
    std::uint64_t minimum_progress(const ProducerRing& producer,
                                   std::uint64_t* ConsumerSharedState::*cursor,
                                   std::uint64_t tail, std::size_t window,
                                   std::size_t need) const noexcept {
        constexpr auto inactive = std::numeric_limits<std::uint64_t>::max();
        const auto progress_of = [&](const ConsumerSharedState& reader) -> std::uint64_t {
            auto* registration = reader.registration_state;
            auto* value = reader.*cursor;
            if (registration == nullptr) {
                if (!value) return 0;
                return std::atomic_ref(*value).load(std::memory_order_acquire);
            }
            const auto state = std::atomic_ref(*registration).load(std::memory_order_acquire);
            if ((state & consumer_registration::kPhaseMask) != consumer_registration::kActive) return inactive;
            if (!value || !reader.cursor_generation ||
                consumer_registration::generation(state) !=
                    std::atomic_ref(*reader.cursor_generation).load(std::memory_order_acquire)) {
                return 0;
            }

            const auto progress = std::atomic_ref(*value);
            auto head = progress.load(std::memory_order_acquire);
            bool alive = true;
            const bool has_alive_probe =
                (control_.is_process_alive_in_ns != nullptr) || (control_.is_process_alive != nullptr);
            if (!hybrid_detail::has_capacity(window, tail, head, need) && has_alive_probe &&
                reader.process_id && reader.process_start) [[unlikely]] {
#if defined(__x86_64__)
                // 读者可能正在批末归还空间。只复查一次，避免为瞬时背压读取 /proc。
                // 见 doc/benchmarks/2026-12-16 中的小窗口对照。
                for (unsigned i = 0; i < 32; ++i) wait::cpu_relax();
                head = progress.load(std::memory_order_acquire);
#endif
                if (!hybrid_detail::has_capacity(window, tail, head, need)) {
                    const auto pid = std::atomic_ref(*reader.process_id).load(std::memory_order_relaxed);
                    const auto start = std::atomic_ref(*reader.process_start).load(std::memory_order_relaxed);
                    alive = control_.is_process_alive_in_ns != nullptr
                                ? control_.is_process_alive_in_ns(pid, start, control_.pid_namespace)
                                : control_.is_process_alive(pid, start);
                    // 存活探测本身可能很慢，返回前采纳期间已经确认的进度。
                    if (alive) head = progress.load(std::memory_order_acquire);
                }
            }
            // 即使探测到退出，也要防止把复用同一槽位的新订阅者一起跳过。
            if (std::atomic_ref(*registration).load(std::memory_order_acquire) != state) return 0;
            return alive ? head : inactive;
        };
        if constexpr (SingleConsumer) {
            auto head = progress_of(producer.shared.consumers.front());
            // SPSC 只有 Both 出站通道使用第二个读游标。
            const auto& bridge = producer.shared.consumers[1];
            if (bridge.registration_state) head = std::min(head, progress_of(bridge));
            return head == inactive ? 0 : head;
        } else {
            auto minimum = inactive;
            for (const auto& reader : producer.shared.consumers) {
                minimum = std::min(minimum, progress_of(reader));
            }
            return minimum == inactive ? 0 : minimum;
        }
    }

    std::uint64_t minimum_consumer_position(const ProducerRing& producer, std::uint64_t tail,
                                            std::size_t need) const noexcept {
        return minimum_progress(producer, &ConsumerSharedState::position, tail,
                                effective_capacity(producer.ring.capacity()), need);
    }

    std::uint64_t minimum_consumer_message_sequence(const ProducerRing& producer) const noexcept {
        return minimum_progress(producer, &ConsumerSharedState::message_sequence,
                                producer.message_sequence, control_.publication_window_messages, 1);
    }

    /**
     * @brief 尝试从指定 producer ring 的位置读取一条已提交且序列号匹配的消息。
     * @param producer_id 目标 producer 索引。
     * @param position 当前读位置(字节位置，单调递增)。
     * @param target_sequence 期望的序列号(用于校验帧序与防止读到回绕的旧帧)。
     * @param visible_bound 该 producer 的可见上界(visible_producer_pos)。
     * @return 解析成功的消息；无可读帧时返回 nullopt。
     * @note 校验链：位置未越界 → 序列号低位匹配(防回绕) → 帧长合法且不越过可见上界。
     *       吞吐模式由调用方 acquire 尾位置，低延迟模式在此处 acquire 帧头。
     */
    template <bool FixedPayloadSize = false>
    std::optional<salias::Message> try_read_from_ring(std::uint32_t producer_id, std::uint64_t position,
                                                    std::uint64_t target_sequence,
                                                    std::uint64_t visible_bound,
                                                    std::uint32_t fixed_payload_size = 0) noexcept {
        auto& producer = producer_rings_[producer_id];
        // 读位置已达可见上界，无可读帧。
        if (position >= visible_bound) {
            return std::nullopt;
        }

        const bool in_header = control_.publish_in_header;
        const auto header = in_header
            ? hybrid_detail::AtomicHeader(*hybrid_detail::header_at(producer.ring, position))
                  .load(std::memory_order_acquire)
            : hybrid_detail::load_header_plain(producer.ring, position);
        const std::uint32_t payload_len = [&] {
            if constexpr (FixedPayloadSize) {
                return fixed_payload_size;
            } else {
                return static_cast<std::uint32_t>(header);
            }
        }();
        const std::uint32_t meta = static_cast<std::uint32_t>(header >> 32u);
        // 序列号低位不匹配：该位置上的帧是上一圈回绕留下的旧帧，跳过。
        if ((meta & frame::FLAG_COMMITTED) == 0 ||
            frame::sequence_low_from_meta(meta) != frame::sequence_low(target_sequence)) {
            return std::nullopt;
        }

        const bool has_expiry = (meta & frame::FLAG_HAS_EXPIRY) != 0;
        const std::size_t frame_size = frame::frame_len(payload_len, has_expiry);
        const std::uint64_t next_position = position + frame_size;
        if (frame_size > producer.ring.capacity() || frame_size > visible_bound - position) {
            return std::nullopt;
        }

        return salias::Message{
            .payload = producer.ring.slice(
                position + frame::kHeaderSize + (has_expiry ? sizeof(std::uint64_t) : 0), payload_len),
            .position = position,
            .next_position = next_position,
            .meta = meta,
            .sequence = target_sequence,
            .producer_id = producer_id,
            .expires_at_monotonic_ns =
                has_expiry && !(meta & frame::FLAG_PADDING)
                    ? hybrid_detail::load_expiry_plain(producer.ring, position) : 0,
        };
    }

    // 单生产者在对象内直接持有 ring。size() 恒为 1，扫描和轮转取模在编译期消去。
    std::conditional_t<SingleProducer, std::array<ProducerRing, 1>, std::vector<ProducerRing>>
        producer_rings_;
    SharedControl control_;                     ///< 全局共享控制字指针集合(非拥有)。
    Wait wait_;  ///< 等待策略实例，供 consumer 阻塞/唤醒。

public:
    /**
     * @brief producer 发送端句柄，持有对 channel 与 producer_id 的引用。
     * @details 线程模型：一个 Tx 实例由单个 producer 线程独占使用。提供单帧 claim/commit
     *          与批量 claim_batch/commit_batch 两套两阶段接口，以及一步式 send。
     *          producer_pos_ 缓存本 producer 的预留尾位置，published_pos_ 缓存已发布
     *          的最高尾位置；二者构造时从共享位置恢复，之后由
     *          单写者本地递增，避免每条 claim 都 acquire-load 消费者正在观察的
     *          visible_producer_pos cache line。cached_consumer_pos_ 缓存最慢消费者
     *          位置，仅在容量快判失败时跨核刷新。
     */
    class Tx {
    public:
        /// claim_batch 的返回类型：成功返回 BatchClaim，失败返回 PublishError。
        using BatchClaimResult = salias::detail::Expected<channel::BatchClaim, channel::PublishError>;

        /**
         * @brief 构造发送端句柄。
         * @param channel 所属 channel 引用。
         * @param producer_id 本句柄对应的 producer 索引。
         */
        explicit Tx(SharedHybridMpscChannel& channel, std::uint32_t producer_id) noexcept
            : channel_(&channel), producer_id_(producer_id) {
            if (!channel.has_producer(producer_id)) {
                return;
            }
            // 通道允许非对称屏障时，把本进程注册为 membarrier 接收方（每进程一次）；
            // 注册失败或平台不支持时，本进程的全部 Publisher 退回 seq_cst 路径，
            // 与通道协议仍然兼容（注册端照常执行 heavy fence）。
            if (channel.control_.claim_fence_protocol ==
                platform::fence::ClaimFenceProtocol::kMembarrier) {
                asymmetric_claim_fence_ = platform::fence::register_publisher_process() ==
                                          platform::fence::RegistrationStatus::kRegistered;
            }
            auto& shared = channel.producer_rings_[producer_id].shared;
            auto& producer = channel.producer_rings_[producer_id];
            published_pos_ = load_or(shared.visible_producer_pos, 0);
            // 端点申请时只同步一次。写者独占本环，其他 lane 的预留不会改变本环选择位。
            if (shared.reservations) {
                order_ = channel.order_word();
                const auto snapshot = shared.reservations->snapshot(order_, producer_id);
                predicted_ = snapshot.selector;
                bank_ = snapshot.bank;
                producer_pos_ = snapshot.cursor.position;
                producer.message_sequence = snapshot.cursor.messages;
            } else {
                producer_pos_ = load_or(shared.reservation_position, published_pos_);
                producer.local_sequence = load_or(shared.local_sequence, 0);
                producer.message_sequence = load_or(shared.reservation_message_sequence, 0);
            }
            if (channel.control_.publication_window_messages != 0) {
                cached_consumer_message_sequence_ = channel.minimum_consumer_message_sequence(producer);
            }
        }

        /// 未提交的预留仍占用对应序号，禁止把此环移交给新发布者。
        bool all_committed() const noexcept { return producer_pos_ == published_pos_; }

        /**
         * @brief 申请一帧的可写负载空间(claim 阶段，不提交)。
         * @param payload_len 负载字节数。
         * @return 成功返回 Claim(含可写 slice、起始位置、序列号等)；失败返回 PublishError。
         * @retval BackPressured 流控窗口不足，需稍后重试。
         * @retval MessageTooLarge 配置非法或帧长超过环容量。
         * @note 流控：先用缓存的消费者位置判断空间，缓存过期时才跨核刷新最小消费者位置。
         *       claim 不发布数据。只有连续提交的前缀才可见。
         */
        [[gnu::always_inline]] channel::ClaimResult claim(
            std::uint32_t payload_len, std::uint64_t expires_at_monotonic_ns = 0,
            bool has_expiry = false) noexcept {
            if (channel_ == nullptr || !channel_->has_producer(producer_id_) ||
                (Ordering == Order::Ordered && channel_->control_.global_seq == nullptr)) {
                return salias::detail::unexpected(channel::PublishError::MessageTooLarge);
            }

            auto& producer = channel_->producer_rings_[producer_id_];
            if (producer.shared.visible_producer_pos == nullptr || producer.shared.consumers.empty() ||
                (Ordering == Order::Fifo && producer.shared.local_sequence == nullptr)) {
                return salias::detail::unexpected(channel::PublishError::MessageTooLarge);
            }
            ClaimReservationGuard reservation_guard(channel_->control_, producer.shared,
                                                    asymmetric_claim_fence_);
            if (!reservation_guard.acquired()) [[unlikely]] {
                check_stalled_gate();
                return salias::detail::unexpected(channel::PublishError::BackPressured);
            }

            const std::size_t need = frame::frame_len(payload_len, has_expiry);
            if (need > channel_->effective_capacity(producer.ring.capacity())) {
                return salias::detail::unexpected(channel::PublishError::MessageTooLarge);
            }

            // 单写者本地游标是当前可写入起点；无需每条消息重读共享 visible position。
            const std::uint64_t tail = producer_pos_;
            const std::size_t effective_cap = channel_->effective_capacity(producer.ring.capacity());
            // 先用缓存的消费者位置判空间(快路径，避免跨核 load)。
            if (!hybrid_detail::has_capacity(effective_cap, tail, cached_consumer_pos_, need)) {
                // 缓存过期，跨核刷新最小消费者位置后再判一次(慢路径)。
                // 新订阅从预留尾开始，可能位于尚未提交的缺口之后。不得越过最早缺口回绕。
                cached_consumer_pos_ =
                    std::min(published_pos_, channel_->minimum_consumer_position(producer, tail, need));
                if (!hybrid_detail::has_capacity(effective_cap, tail, cached_consumer_pos_, need)) {
                    return salias::detail::unexpected(channel::PublishError::BackPressured);
                }
            }
            const auto message_window = channel_->control_.publication_window_messages;
            if (message_window != 0) {
                if (producer.message_sequence < cached_consumer_message_sequence_ ||
                    producer.message_sequence - cached_consumer_message_sequence_ >= message_window) {
                    cached_consumer_message_sequence_ =
                        channel_->minimum_consumer_message_sequence(producer);
                    if (producer.message_sequence < cached_consumer_message_sequence_ ||
                        producer.message_sequence - cached_consumer_message_sequence_ >= message_window) {
                        return salias::detail::unexpected(channel::PublishError::BackPressured);
                    }
                }
            }

            const auto sequence = reserve(producer, need, payload_len, 1, has_expiry);
            const auto meta = hybrid_detail::meta_for_sequence(sequence, false) |
                              (has_expiry ? frame::FLAG_HAS_EXPIRY : 0u);
            return channel::Claim{
                .payload = producer.ring.slice_mut(
                    tail + frame::kHeaderSize + (has_expiry ? sizeof(std::uint64_t) : 0), payload_len),
                .start_pos = tail,
                .payload_len = payload_len,
                .meta = meta,
                .sequence = sequence,
                .producer_id = producer_id_,
                .expires_at_monotonic_ns = expires_at_monotonic_ns,
            };
        }

        /**
         * @brief 批量申请等长帧的可写区域(claim 阶段)。
         * @param payload_len 每帧负载字节数(所有帧等长，便于整除对齐)。
         * @param max_frames 调用方期望的最大帧数上限。
         * @return 成功返回 BatchClaim(含连续可写 region、帧数、基序列号等)；失败返回 PublishError。
         * @retval BackPressured 流控窗口不足以放下任何一帧。
         * @note 所有帧等长，整批一次预留连续序号。首帧提交后才允许订阅者读取整批。
         */
        BatchClaimResult claim_batch(std::uint32_t payload_len, std::uint32_t max_frames,
                                     std::uint64_t expires_at_monotonic_ns = 0,
                                     bool has_expiry = false) noexcept {
            if (channel_ == nullptr || !channel_->has_producer(producer_id_) ||
                (Ordering == Order::Ordered && channel_->control_.global_seq == nullptr) ||
                max_frames == 0) {
                return salias::detail::unexpected(channel::PublishError::MessageTooLarge);
            }

            auto& producer = channel_->producer_rings_[producer_id_];
            if (producer.shared.visible_producer_pos == nullptr || producer.shared.consumers.empty() ||
                (Ordering == Order::Fifo && producer.shared.local_sequence == nullptr)) {
                return salias::detail::unexpected(channel::PublishError::MessageTooLarge);
            }
            ClaimReservationGuard reservation_guard(channel_->control_, producer.shared,
                                                    asymmetric_claim_fence_);
            if (!reservation_guard.acquired()) [[unlikely]] {
                check_stalled_gate();
                return salias::detail::unexpected(channel::PublishError::BackPressured);
            }

            const std::size_t per = frame::frame_len(payload_len, has_expiry);
            if (per > channel_->effective_capacity(producer.ring.capacity()) ||
                !std::in_range<std::uint32_t>(per)) {
                return salias::detail::unexpected(channel::PublishError::MessageTooLarge);
            }

            const std::uint64_t tail = producer_pos_;
            std::uint32_t fit = 0;
            const std::size_t effective_cap = channel_->effective_capacity(producer.ring.capacity());
            // 快路径：用缓存消费者位置计算可容纳帧数。
            fit = hybrid_detail::batch_fit(effective_cap, tail, cached_consumer_pos_, per, max_frames);
            if (fit == 0) {
                // 慢路径：跨核刷新最小消费者位置后重算。
                // 新订阅从预留尾开始，可能位于尚未提交的缺口之后。不得越过最早缺口回绕。
                cached_consumer_pos_ =
                    std::min(published_pos_, channel_->minimum_consumer_position(producer, tail, per));
                fit =
                    hybrid_detail::batch_fit(effective_cap, tail, cached_consumer_pos_, per, max_frames);
                if (fit == 0) {
                    return salias::detail::unexpected(channel::PublishError::BackPressured);
                }
            }
            const auto message_window = channel_->control_.publication_window_messages;
            if (message_window != 0) {
                auto fit_messages = [&]() -> std::uint32_t {
                    if (producer.message_sequence < cached_consumer_message_sequence_) {
                        return 0;
                    }
                    const auto queued = producer.message_sequence - cached_consumer_message_sequence_;
                    if (queued >= message_window) {
                        return 0;
                    }
                    return static_cast<std::uint32_t>(
                        std::min<std::uint64_t>(fit, message_window - queued));
                };
                auto allowed = fit_messages();
                if (allowed == 0) {
                    cached_consumer_message_sequence_ =
                        channel_->minimum_consumer_message_sequence(producer);
                    allowed = fit_messages();
                }
                if (allowed == 0) {
                    return salias::detail::unexpected(channel::PublishError::BackPressured);
                }
                fit = allowed;
            }

            const std::uint64_t span_bytes = static_cast<std::uint64_t>(per) * fit;
            const auto base_sequence = reserve(producer, span_bytes, payload_len, fit, has_expiry);
            return channel::BatchClaim{
                .region = producer.ring.slice_mut(tail, static_cast<std::size_t>(span_bytes)),
                .start_pos = tail,
                .frame_len = static_cast<std::uint32_t>(per),
                .frame_count = fit,
                .payload_len = payload_len,
                .base_sequence = base_sequence,
                .producer_id = producer_id_,
                .has_expiry = has_expiry,
                .expires_at_monotonic_ns = expires_at_monotonic_ns,
            };
        }

        /// 提交单帧。TTL 在开放帧头之前写完。
        [[gnu::always_inline]] void commit(const channel::Claim& claim) noexcept {
            if (!channel_->has_producer(producer_id_)) return;
            auto& producer = channel_->producer_rings_[producer_id_];
            const bool expiry = (claim.meta & frame::FLAG_HAS_EXPIRY) != 0;
            if (expiry) {
                hybrid_detail::store_expiry_plain(producer.ring, claim.start_pos,
                                                  claim.expires_at_monotonic_ns);
            }
            const auto end = claim.start_pos + frame::frame_len(claim.payload_len, expiry);
            commit_span(producer, claim.start_pos, end, claim.payload_len, claim.meta);
        }

        /// 先写批内其余帧。首帧与连续水位的更新规则和单条提交相同。
        void commit_batch(const channel::BatchClaim& batch) noexcept {
            if (!channel_->has_producer(producer_id_) || !batch.frame_count) return;
            auto& producer = channel_->producer_rings_[producer_id_];
            const std::uint32_t expiry = batch.has_expiry ? frame::FLAG_HAS_EXPIRY : 0u;
            auto position = batch.start_pos;
            if (batch.has_expiry) {
                hybrid_detail::store_expiry_plain(producer.ring, position, batch.expires_at_monotonic_ns);
            }
            for (std::uint32_t i = 1; i < batch.frame_count; ++i) {
                position += batch.frame_len;
                if (batch.has_expiry) {
                    hybrid_detail::store_expiry_plain(producer.ring, position, batch.expires_at_monotonic_ns);
                }
                hybrid_detail::store_header_plain(
                    producer.ring, position, batch.payload_len,
                    hybrid_detail::meta_for_sequence(batch.base_sequence + i, true) | expiry);
            }
            commit_span(producer, batch.start_pos, position + batch.frame_len, batch.payload_len,
                        hybrid_detail::meta_for_sequence(batch.base_sequence, false) | expiry);
        }

        /**
         * @brief 一步式发送：claim → memcpy → commit。
         * @param payload 待发送的负载字节。
         * @return 成功返回空结果，预留失败时原样返回发布错误。
         */
        SendResult send(std::span<const std::byte> payload, std::uint64_t expires_at_monotonic_ns = 0,
                        bool has_expiry = false) noexcept {
            if (payload.size() > std::numeric_limits<std::uint32_t>::max()) {
                return salias::detail::unexpected(channel::PublishError::MessageTooLarge);
            }
            auto claim_result =
                claim(static_cast<std::uint32_t>(payload.size()), expires_at_monotonic_ns, has_expiry);
            if (!claim_result) {
                return salias::detail::unexpected(claim_result.error());
            }
            if (!payload.empty()) {
                std::memcpy(claim_result.value().payload.data(), payload.data(), payload.size());
            }
            commit(claim_result.value());
            return {};
        }

    private:
        SharedHybridMpscChannel* channel_;  ///< 所属 channel(非拥有)。
        std::uint32_t producer_id_;         ///< 本句柄的 producer 索引。
        /// 单写者本地发布位置；构造时从共享 visible position 恢复，claim 后递增。
        std::uint64_t producer_pos_ = 0;
        /// 已对消费者发布的连续末端。乱序 commit 不会把它推过空洞。
        std::uint64_t published_pos_ = 0;
        /// 缓存的最慢消费者位置；claim 快路径用它判空间，避免每次跨核 load。
        std::uint64_t cached_consumer_pos_ = 0;
        std::uint64_t cached_consumer_message_sequence_ = 0;
        /// 本进程已注册为 membarrier 接收方且通道协议允许时置 true：claim 只付编译器屏障。
        bool asymmetric_claim_fence_ = false;

        std::uint64_t predicted_ = 0;
        unsigned bank_ = 0;
        std::uint64_t* order_ = nullptr;
        std::uint64_t stalled_gate_ = 0;
        std::uint64_t next_gate_probe_ns_ = 0;

        // 接管者也可能中途退出。只有反复遇到同一个注册门才检查其进程身份。
        // 本次申请仍返回背压，下次重试必须重新走完整的预留屏障。
        [[gnu::noinline]] void check_stalled_gate() noexcept {
            auto& control = channel_->control_;
            if (!control.gate_process_start || !control.registration_gate) return;
            const auto gate = std::atomic_ref(*control.registration_gate);
            const auto token = gate.load(std::memory_order_acquire);
            if (!token) return;
            const auto now = platform::monotonic_now_ns();
            if (!now) return;
            if (token != stalled_gate_) {
                stalled_gate_ = token;
                next_gate_probe_ns_ = *now + 1'000'000;
                return;
            }
            if (*now < next_gate_probe_ns_) return;
            next_gate_probe_ns_ = *now + 5'000'000;
            consumer_registration::retry_abandoned_gate(
                gate, std::atomic_ref(*control.gate_process_start), token, control.pid_namespace);
        }

        [[gnu::always_inline]] std::uint64_t reserve(ProducerRing& producer, std::uint64_t bytes,
                                                    std::uint32_t length, std::uint32_t count,
                                                    bool expiry) noexcept {
            const auto tail = producer_pos_;
            producer_pos_ += bytes;
            producer.message_sequence += count;
            if (auto* log = producer.shared.reservations) {
                const auto flags = (expiry ? frame::FLAG_HAS_EXPIRY : 0u) |
                                   (count > 1 ? hybrid_detail::ReservationLog::kPendingBatch : 0u);
                bank_ ^= 1u;
                return log->reserve(Ordering == Order::Ordered ? order_ : nullptr, producer_id_, bank_,
                                    {producer_pos_, producer.message_sequence},
                                    hybrid_detail::header_at(producer.ring, tail), length, count, flags,
                                    predicted_);
            }
            hybrid_detail::prepare_reservation(producer.ring, tail, published_pos_);
            std::uint64_t sequence = 0;
            if constexpr (Ordering == Order::Ordered) {
                sequence = std::atomic_ref(*channel_->control_.global_seq)
                               .fetch_add(count, std::memory_order_relaxed);
            } else {
                sequence = producer.local_sequence;
                producer.local_sequence += count;
                std::atomic_ref(*producer.shared.local_sequence)
                    .store(producer.local_sequence, std::memory_order_relaxed);
            }
            publish_reservation(producer, producer_pos_, sequence + count, producer.message_sequence);
            return sequence;
        }

        static void publish_reservation(ProducerRing& producer, std::uint64_t position,
                                        std::uint64_t sequence,
                                        std::uint64_t message_sequence) noexcept {
            if (producer.shared.reservation_position == nullptr ||
                producer.shared.reservation_sequence == nullptr) {
                return;
            }
            std::atomic_ref<std::uint64_t>(*producer.shared.reservation_position)
                .store(position, std::memory_order_relaxed);
            std::atomic_ref<std::uint64_t>(*producer.shared.reservation_sequence)
                .store(sequence, std::memory_order_relaxed);
            if (producer.shared.reservation_message_sequence != nullptr) {
                std::atomic_ref<std::uint64_t>(*producer.shared.reservation_message_sequence)
                    .store(message_sequence, std::memory_order_relaxed);
            }
        }

        [[gnu::always_inline]] void commit_span(ProducerRing& producer, std::uint64_t start,
                                               std::uint64_t end, std::uint32_t length,
                                               std::uint32_t meta) noexcept {
            meta |= frame::FLAG_COMMITTED;
            if (start != published_pos_) [[unlikely]] {
                if (start > published_pos_) {
                    hybrid_detail::AtomicHeader(*hybrid_detail::header_at(producer.ring, start))
                        .store(hybrid_detail::pack_header(length, meta), std::memory_order_release);
                }
                return;
            }
            end = hybrid_detail::committed_prefix_end(producer.ring, end, producer_pos_);
            if (channel_->control_.publish_in_header) {
                // 持久环内下一条未完成的预留已经有可轮询的帧头。清零会破坏其恢复信息。
                if (end == producer_pos_ || !producer.shared.reservations) {
                    hybrid_detail::initialize_stop(producer.ring, end);
                }
            }
            // A takeover must also see the complete payload of an out-of-order
            // commit, even if the process died before advancing the visible tail.
            hybrid_detail::AtomicHeader(*hybrid_detail::header_at(producer.ring, start))
                .store(hybrid_detail::pack_header(length, meta), std::memory_order_release);
            published_pos_ = end;
            // 新订阅从预留尾位置开始。低延迟也要保留这次发布，供新订阅和发布槽移交同步。
            std::atomic_ref(*producer.shared.visible_producer_pos).store(end, std::memory_order_release);
            wake_consumer(producer);
        }

        /// @brief 发布水位后推进 epoch；仅成功消费注册票据时执行第二次 epoch 更新和 wake。
        void wake_consumer(ProducerRing& producer) noexcept {
            if (channel_->control_.wait_word == nullptr) {
                return;
            }
            if (channel_->control_.claim_fence_protocol !=
                platform::fence::ClaimFenceProtocol::kMembarrier) {
                std::atomic_thread_fence(std::memory_order_seq_cst);
            }
            if (!channel_->wait_.needs_wake()) {
                return;
            }
            auto epoch = std::atomic_ref<std::uint32_t>(*channel_->control_.wait_word);
            epoch.fetch_add(1, std::memory_order_seq_cst);
            if constexpr (requires(Wait& strategy) { strategy.activate(); }) {
                bool consumed_ticket = false;
                for (const auto& consumer : producer.shared.consumers) {
                    if (consumer.notification_ticket == nullptr || consumer.registration_state == nullptr) {
                        continue;
                    }
                    const auto registration =
                        std::atomic_ref<std::uint64_t>(*consumer.registration_state)
                            .load(std::memory_order_seq_cst);
                    if ((registration & consumer_registration::kPhaseMask) !=
                        consumer_registration::kActive) {
                        continue;
                    }
                    auto ticket = std::atomic_ref<std::uint64_t>(*consumer.notification_ticket);
                    const auto observed_ticket = ticket.load(std::memory_order_seq_cst);
                    if (observed_ticket == 0 || observed_ticket != registration) {
                        continue;
                    }
                    auto expected = registration;
                    if (ticket.compare_exchange_strong(expected, 0, std::memory_order_seq_cst,
                                                       std::memory_order_relaxed)) {
                        consumed_ticket = true;
                    }
                }
                if (consumed_ticket) {
                    epoch.fetch_add(1, std::memory_order_seq_cst);
                    channel_->wait_.wake(channel_->control_.wait_word);
                }
            }
        }
    };

    /**
     * @brief consumer 接收端句柄，持有对 channel 与 consumer_id 的引用及本地进度缓存。
     * @details 线程模型：一个 Rx 实例由单个 consumer 线程独占使用。轮询所有 producer ring，
     *          以缓存的可见位置减少跨核 load。提供单条 try_recv/recv 与批量 try_recv_run
     *          两套接口。批量消费时进度暂存本地，由 flush_progress() 统一回写共享内存，
     *          将"每消息 2 次共享 release-store"收敛为"每批次每环 2 次"。
     */
    class Rx {
    public:
        using ReceiveResult = salias::detail::Expected<std::optional<salias::Message>, ReceiveError>;
        using WaitTicketState = typename SharedHybridMpscChannel::WaitTicketState;

        /**
         * @brief 构造接收端句柄，从共享内存 acquire-load 各进度字初始化本地缓存。
         * @param channel 所属 channel 引用。
         * @param consumer_id 本句柄对应的 consumer 索引。
         * @note 初始化时读取共享内存中的 consumer 位置与序列号，实现 reconnect 后续传。
         *       flushed_positions_ 初值等于 read_positions_，表示初始无未刷新进度。
         */
        explicit Rx(SharedHybridMpscChannel& channel, std::uint32_t consumer_id,
                    std::uint64_t registration_token = 0)
            : channel_(&channel),
              consumer_id_(consumer_id),
              registration_token_(registration_token),
              read_positions_(make_positions(channel.producer_rings_.size())),
              next_sequences_(make_positions(channel.producer_rings_.size())),
              read_message_sequences_(make_positions(channel.producer_rings_.size())),
              cached_visible_pos_(make_positions(channel.producer_rings_.size())),
              flushed_positions_(make_positions(channel.producer_rings_.size())) {
            if (!channel.has_consumer(consumer_id, registration_token)) {
                return;
            }
            // Ordered 模式：从全局 consumer_sequences 取回期望序列号。
            if constexpr (Ordering == Order::Ordered) {
                if (consumer_id < channel.control_.consumer_sequences.size()) {
                    expected_sequence_ = load_or(channel.control_.consumer_sequences[consumer_id], 0);
                }
            }
            // 逐 producer 取回本地读位置与序列号缓存，与共享内存对齐。
            for (std::size_t producer_id = 0; producer_id < channel.producer_rings_.size();
                 ++producer_id) {
                const auto& consumers = channel.producer_rings_[producer_id].shared.consumers;
                if (consumer_id >= consumers.size()) {
                    continue;
                }
                read_positions_[producer_id] = load_or(consumers[consumer_id].position, 0);
                next_sequences_[producer_id] = load_or(consumers[consumer_id].sequence, 0);
                read_message_sequences_[producer_id] = load_or(consumers[consumer_id].message_sequence, 0);
            }
            flushed_positions_ = read_positions_;
        }

        Rx(const Rx&) = delete;
        Rx& operator=(const Rx&) = delete;
        Rx(Rx&&) = delete;
        Rx& operator=(Rx&&) = delete;

        void on_ordered_stall(void* context, void (*probe)(void*) noexcept) noexcept {
            recovery_context_ = context;
            recovery_probe_ = probe;
        }

        /**
         * @brief 尝试非阻塞接收一条消息(轮询所有 producer ring)。
         * @return 可读消息；无消息时返回 nullopt。
         * @note 轮询从上次命中的 ring 的下一个开始(轮转公平)，避免饥饿。
         *       可见位置缓存：仅当本地读位置追平缓存可见位时才跨核刷新，稳态批量消费时
         *       把跨核 load 从"每消息"降到"每批次每环一次"。
         */
        std::optional<salias::Message> try_recv() noexcept { return try_recv_payload<false>(0); }

        // Inline 出站桥查询超时时只探测帧头。过期帧也需要由下一次步进回收。
        bool has_readable_message() noexcept {
            if (!channel_->has_consumer(consumer_id_, registration_token_)) return false;
            for (std::uint32_t id = 0; id < channel_->producer_rings_.size(); ++id) {
                const auto sequence = Ordering == Order::Ordered ? expected_sequence_ : next_sequences_[id];
                if (channel_->try_read_from_ring(id, read_positions_[id], sequence, readable_bound(id))) {
                    return true;
                }
            }
            return false;
        }

        template <bool FixedPayloadSize>
        std::optional<salias::Message> try_recv_payload(std::uint32_t fixed_payload_size) noexcept {
            if (channel_ == nullptr || !channel_->has_consumer(consumer_id_, registration_token_) ||
                channel_->producer_rings_.empty() ||
                (Ordering == Order::Ordered &&
                 (consumer_id_ >= channel_->control_.consumer_sequences.size() ||
                  channel_->control_.consumer_sequences[consumer_id_] == nullptr))) {
                return std::nullopt;
            }

            const std::size_t count = channel_->producer_rings_.size();
            const bool no_pending_at_entry = !has_pending_progress();
            std::optional<std::uint64_t> now;
            bool skipped_record = false;
            for (;;) {
                for (std::size_t scanned = 0; scanned < count; ++scanned) {
                    const std::uint32_t producer_id =
                        static_cast<std::uint32_t>((last_hit_ring_ + scanned) % count);

                    const auto bound = readable_bound(producer_id);
                    if (read_positions_[producer_id] >= bound) continue;

                    const std::uint64_t target_sequence =
                        Ordering == Order::Ordered ? expected_sequence_ : next_sequences_[producer_id];
                    auto message = channel_->template try_read_from_ring<FixedPayloadSize>(
                        producer_id, read_positions_[producer_id], target_sequence,
                        bound, fixed_payload_size);
                    if (!message) {
                        continue;
                    }
                    if (skip_record(*message, now)) {
                        consume(*message);
                        if (no_pending_at_entry) {
                            flush_progress();
                        }
                        skipped_record = true;
                        break;
                    }
                    last_hit_ring_ = static_cast<std::uint32_t>((producer_id + 1) % count);
                    return message;
                }
                if (!skipped_record) {
                    if (no_pending_at_entry && has_pending_progress()) {
                        flush_progress();
                    }
                    if constexpr (Ordering == Order::Ordered) sample_stall();
                    return std::nullopt;
                }
                skipped_record = false;
            }
        }

        ReceiveResult try_recv_checked() noexcept { return try_recv_checked_payload<false>(0); }

        template <bool FixedPayloadSize>
        ReceiveResult try_recv_checked_payload(std::uint32_t fixed_payload_size) noexcept {
            if (channel_ == nullptr || !channel_->has_consumer(consumer_id_, registration_token_)) {
                return salias::detail::unexpected(ReceiveError::BadConfig);
            }
            return try_recv_payload<FixedPayloadSize>(fixed_payload_size);
        }

        std::uint64_t expired_messages() const noexcept { return expired_messages_; }

        std::size_t poll_lanes() const noexcept { return channel_->producer_rings_.size(); }

        auto* registration_word() const noexcept {
            return channel_->producer_rings_.front().shared.consumers[consumer_id_].registration_state;
        }

        // 只有连续提交前缀追上注册位置后，帧头才能安全地作为空轮询标记。
        void bind_poll_lane(std::size_t id, auto& lane) noexcept {
            auto& producer = channel_->producer_rings_[id];
            lane.base = producer.ring.slice_mut(0, producer.ring.capacity()).data();
            lane.mask = producer.ring.mask();
            lane.position = &read_positions_[id];
            lane.bound = &cached_visible_pos_[id];
            static_cast<void>(readable_bound(id));
        }

        /// 获取一块消息，回调结束前仅发布过期前缀。FIFO 同环连续读，Ordered 可跨环。
        std::uint32_t try_recv_run(salias::Message* out, std::uint32_t cap) noexcept {
            if (out == nullptr || cap == 0 || channel_ == nullptr ||
                !channel_->has_consumer(consumer_id_, registration_token_) ||
                channel_->producer_rings_.empty() ||
                (Ordering == Order::Ordered &&
                 (consumer_id_ >= channel_->control_.consumer_sequences.size() ||
                  channel_->control_.consumer_sequences[consumer_id_] == nullptr))) {
                return 0;
            }

            if constexpr (Ordering == Order::Ordered) {
                return read_ordered_batch(out, cap);
            }
            const std::size_t count = channel_->producer_rings_.size();
            const bool no_pending_at_entry = !has_pending_progress();
            std::optional<std::uint64_t> now;
            for (std::size_t scanned = 0; scanned < count; ++scanned) {
                const auto producer_id = static_cast<std::uint32_t>((last_hit_ring_ + scanned) % count);
                const auto visible_bound = readable_bound(producer_id);
                if (read_positions_[producer_id] >= visible_bound) continue;
                std::uint32_t produced = 0;
                // 同环 FIFO 批量读取只在批末回写本地游标，省去逐帧 consume 校验。
                // 共享进度仍由调用方在回调完成后 flush，不能提前回收 payload。
                auto position = read_positions_[producer_id];
                auto sequence = next_sequences_[producer_id];
                const auto initial_message_sequence = read_message_sequences_[producer_id];
                std::uint64_t advanced = 0;
                std::uint64_t skipped_prefix = 0;
                while (produced < cap) {
                    auto message =
                        channel_->try_read_from_ring(producer_id, position, sequence, visible_bound);
                    if (!message.has_value()) {
                        break;
                    }
                    const auto frame_position = position;
                    const auto frame_sequence = sequence;
                    if (message->next_position < visible_bound) {
                        hybrid_detail::prefetch_header(channel_->producer_rings_[producer_id].ring,
                                                       message->next_position);
                    }
                    position = message->next_position;
                    ++sequence;
                    ++advanced;
                    if (skip_record(*message, now)) {
                        if (produced == 0) {
                            ++skipped_prefix;
                        }
                        continue;
                    }
                    if (produced == 0 && skipped_prefix > 0 && no_pending_at_entry) {
                        publish_fifo_prefix_progress(producer_id, frame_position, frame_sequence,
                                                     initial_message_sequence + skipped_prefix);
                    }
                    out[produced++] = *message;
                }
                if (advanced > 0) {
                    read_positions_[producer_id] = position;
                    next_sequences_[producer_id] = sequence;
                    read_message_sequences_[producer_id] += advanced;
                }
                if (produced > 0) {
                    last_hit_ring_ = static_cast<std::uint32_t>((producer_id + 1) % count);
#if defined(__x86_64__)
                    // 只在吞吐协议追平一批时退避。低延迟用帧头发布，没有批末可见尾。
                    pause_after_flush_ = produced > 1 && position == visible_bound &&
                                         channel_->control_.publication_window >= 65536;
#endif
                    return produced;
                }
            }
            if (no_pending_at_entry && has_pending_progress()) {
                flush_progress();
            }
            return 0;
        }

        /**
         * @brief 阻塞接收一条消息：循环 try_recv，空时经等待策略阻塞。
         * @return 收到的消息。
         * @note 无 wait_word 时退化为纯自旋；否则 acquire-load wait_word 作为期望值，
         *       交由等待策略等待(避免虚假唤醒导致的 busy-loop)。
         */
        salias::Message recv() noexcept { return recv_payload<false>(0); }

        /// Try activation and arm this registration's one-shot notification ticket.  nullopt means
        /// the endpoint identity is invalid; false means the nonblocking activation gate was busy.
        std::optional<bool> try_arm_wait_notification() noexcept {
            return channel_ == nullptr
                       ? std::nullopt
                       : channel_->try_arm_wait_notification(consumer_id_, registration_token_);
        }

        typename SharedHybridMpscChannel::WaitTicketState wait_ticket_state() const noexcept {
            return channel_ == nullptr
                       ? SharedHybridMpscChannel::WaitTicketState::Invalid
                       : channel_->wait_ticket_state(consumer_id_, registration_token_);
        }

        void clear_wait_notification() noexcept {
            if (channel_ != nullptr) {
                channel_->clear_wait_notification(consumer_id_, registration_token_);
            }
        }

        template <bool FixedPayloadSize>
        salias::Message recv_payload(std::uint32_t fixed_payload_size,
                                     const std::atomic<Error>* terminal = nullptr,
                                     Error* exit_error = nullptr) noexcept {
            auto set_error = [&](Error err) noexcept {
                if (exit_error != nullptr) *exit_error = err;
            };
            set_error(Error::Ok);
            std::uint32_t spin_attempts = 0;
            std::uint32_t wait_rounds = 0;
            bool creator_dead = false;
            for (;;) {
                if (channel_ == nullptr) {
                    set_error(Error::BadConfig);
                    return {};
                }

                const auto control_retired = [&]() noexcept {
                    return channel_->control_.ready_word != nullptr &&
                           std::atomic_ref<std::uint32_t>(
                               *const_cast<std::uint32_t*>(channel_->control_.ready_word))
                                   .load(std::memory_order_acquire) != 1u;
                };

                bool notification_armed = false;
                bool notifications_active = channel_->wait_.needs_wake();
                if constexpr (requires(Wait& strategy) { strategy.activate(); }) {
                    // Blocking receive uses a one-shot wake protocol for each wait ticket.
                    // The first 64 checks stay on the cheap polling path; after that, arm before taking the
                    // epoch snapshot so a publication racing the following scan either becomes visible or
                    // consumes this ticket and wakes the compare-wait below.
                    if (spin_attempts >= 64) {
                        const auto armed = try_arm_wait_notification();
                        if (!armed) {
                            set_error(control_retired() ? Error::SessionLost : Error::BadConfig);
                            return {};
                        }
                        notification_armed = *armed;
                        notifications_active = channel_->wait_.needs_wake();
                    }
                }

                struct TicketCleanup {
                    Rx* rx;
                    bool armed;
                    ~TicketCleanup() noexcept {
                        if (armed) {
                            rx->clear_wait_notification();
                        }
                    }
                } ticket_cleanup{this, notification_armed};

                // Snapshot after arming and before the complete data scan. If publication races the
                // scan, the compare-wait observes the changed epoch; if it precedes the snapshot, the
                // scan sees the newly visible water mark.
                std::uint32_t expected = 0;
                if (channel_->control_.wait_word != nullptr) {
                    expected = std::atomic_ref<std::uint32_t>(*channel_->control_.wait_word)
                                   .load(std::memory_order_acquire);
                }
                // 在最后一次扫描前读取桥状态与通道退役标记，优先交付已写入的消息。等待策略最多 1 ms 后复查。
                const bool stopped = terminal && terminal->load(std::memory_order_acquire) != Error::Ok;
                const bool retired = control_retired();
                if (auto message = try_recv_payload<FixedPayloadSize>(fixed_payload_size);
                    message.has_value()) {
                    return *message;
                }
                if (retired || creator_dead) {
                    set_error(Error::SessionLost);
                    return {};
                }
                if (stopped) {
                    set_error(terminal->load(std::memory_order_acquire));
                    return {};
                }

                if (channel_->control_.wait_word == nullptr) {
                    wait::cpu_relax();
                    if (spin_attempts < 64) {
                        ++spin_attempts;
                    }
                    continue;
                }

                if (spin_attempts < 64) {
                    wait::cpu_relax();
                    ++spin_attempts;
                    continue;
                }

                // 低频复查创建者存活：即使旧段仍显示 Ready，创建者死亡时也能结束阻塞等待。
                auto maybe_probe_creator = [&]() noexcept {
                    if (++wait_rounds >= 16u) {
                        wait_rounds = 0;
                        if (channel_->control_.is_creator_alive != nullptr &&
                            !channel_->control_.is_creator_alive(channel_->control_.creator_context)) {
                            creator_dead = true;
                        }
                        if constexpr (Ordering == Order::Ordered) probe_stall();
                    }
                };

                if constexpr (requires(Wait& strategy) { strategy.activate(); }) {
                    if (!notifications_active) {
                        for (std::uint32_t attempt = 0; attempt < 64; ++attempt) {
                            wait::cpu_relax();
                        }
                        std::this_thread::yield();
                        maybe_probe_creator();
                        continue;
                    }
                    if (notification_armed) {
                        const auto ticket = wait_ticket_state();
                        if (ticket == WaitTicketState::Invalid) {
                            set_error(control_retired() ? Error::SessionLost : Error::BadConfig);
                            return {};
                        }
                        if (ticket == WaitTicketState::Consumed) {
                            maybe_probe_creator();
                            continue;
                        }
                    }
                    // A busy activation gate takes this bounded fallback for this pass. A registered
                    // ticket instead lets the producer issue FUTEX_WAKE after consuming the ticket.
                    // AdaptiveFutex bounds either path to a one millisecond rescan.
                    channel_->wait_.wait(channel_->control_.wait_word, expected);
                } else if (!channel_->wait_.needs_wake()) {
                    // Polling strategies deliberately omit producer-side notification. Keep their empty
                    // receive bounded without waiting on a word the producer does not update.
                    for (std::uint32_t attempt = 0; attempt < 64; ++attempt) {
                        wait::cpu_relax();
                    }
                } else {
                    channel_->wait_.wait(channel_->control_.wait_word, expected);
                }

                maybe_probe_creator();
            }
        }

        /**
         * @brief 确认消费一条消息并立即把进度 release-store 回共享内存。
         * @param message 已消费的消息(含 producer_id、next_position、sequence)。
         * @note release 更新消费者位置与序列号，使生产者能回收环空间。
         *       Ordered 模式额外更新全局 consumer_sequences；Fifo 模式更新各环 sequence。
         *       本方法是"每消息回写"语义，批量场景请用 consume + flush_progress。
         */
        void release(const salias::Message& message) noexcept {
            if (channel_ == nullptr || !channel_->has_consumer(consumer_id_, registration_token_) ||
                message.producer_id >= channel_->producer_rings_.size()) {
                return;
            }
            if (message.position != read_positions_[message.producer_id] ||
                message.next_position <= message.position) {
                return;
            }

            auto& producer = channel_->producer_rings_[message.producer_id];
            if (consumer_id_ >= producer.shared.consumers.size()) {
                return;
            }
            auto& consumer = producer.shared.consumers[consumer_id_];
            if (consumer.position == nullptr || consumer.sequence == nullptr) {
                return;
            }

            read_positions_[message.producer_id] = message.next_position;
            ++read_message_sequences_[message.producer_id];
            // release 回写消费位置，生产者据此回收环空间。
            std::atomic_ref<std::uint64_t>(*consumer.position)
                .store(message.next_position, std::memory_order_release);
            flushed_positions_[message.producer_id] = message.next_position;
            if (consumer.message_sequence != nullptr) {
                std::atomic_ref<std::uint64_t>(*consumer.message_sequence)
                    .store(read_message_sequences_[message.producer_id], std::memory_order_release);
            }
            if constexpr (Ordering == Order::Ordered) {
                expected_sequence_ = message.sequence + 1;
                // Ordered 模式额外更新全局 consumer_sequences 与该 consumer 的 sequence。
                std::atomic_ref<std::uint64_t>(*channel_->control_.consumer_sequences[consumer_id_])
                    .store(expected_sequence_, std::memory_order_release);
                std::atomic_ref<std::uint64_t>(*consumer.sequence)
                    .store(expected_sequence_, std::memory_order_release);
            } else {
                next_sequences_[message.producer_id] = message.sequence + 1;
                std::atomic_ref<std::uint64_t>(*consumer.sequence)
                    .store(next_sequences_[message.producer_id], std::memory_order_release);
            }
        }

        /**
         * @brief 只更新本地消费进度，不写共享槽(批量热路径用)。
         * @param message 已消费的消息。
         * @note 配合 flush_progress() 使用，将共享内存回写从"每消息"收敛为"每批次每环"。
         */
        void consume(const salias::Message& message) noexcept {
            if (channel_ == nullptr || !channel_->has_consumer(consumer_id_, registration_token_) ||
                message.producer_id >= channel_->producer_rings_.size()) {
                return;
            }
            if (message.position != read_positions_[message.producer_id] ||
                message.next_position <= message.position) {
                return;
            }
            read_positions_[message.producer_id] = message.next_position;
            ++read_message_sequences_[message.producer_id];
            if constexpr (Ordering == Order::Ordered) {
                expected_sequence_ = message.sequence + 1;
            } else {
                next_sequences_[message.producer_id] = message.sequence + 1;
            }
        }

        /**
         * @brief 把本地消费进度 release-store 到共享内存(批量回写)。
         * @note 仅对自上次 flush 后有推进的环写入(read != flushed)，避免重复脏化生产者
         *       会读的缓存行。Ordered 模式同时回写全局 consumer_sequences 与各 consumer
         *       的 position/sequence；Fifo 模式回写 position 与 sequence。
         */
        void flush_progress() noexcept {
            if (channel_ == nullptr || !channel_->has_consumer(consumer_id_, registration_token_)) {
                return;
            }
            const std::size_t count = channel_->producer_rings_.size();
            for (std::size_t producer_id = 0; producer_id < count; ++producer_id) {
                // 该环自上次 flush 后无推进，跳过以避免无谓的共享内存写。
                if (read_positions_[producer_id] == flushed_positions_[producer_id]) {
                    continue;
                }
                auto& producer = channel_->producer_rings_[producer_id];
                if (consumer_id_ >= producer.shared.consumers.size()) {
                    continue;
                }
                auto& consumer = producer.shared.consumers[consumer_id_];
                if (consumer.position == nullptr || consumer.sequence == nullptr) {
                    continue;
                }
                std::atomic_ref<std::uint64_t>(*consumer.position)
                    .store(read_positions_[producer_id], std::memory_order_release);
                if (consumer.message_sequence != nullptr) {
                    std::atomic_ref<std::uint64_t>(*consumer.message_sequence)
                        .store(read_message_sequences_[producer_id], std::memory_order_release);
                }
                if constexpr (Ordering == Order::Ordered) {
                    if (consumer_id_ < channel_->control_.consumer_sequences.size() &&
                        channel_->control_.consumer_sequences[consumer_id_] != nullptr) {
                        std::atomic_ref<std::uint64_t>(*channel_->control_.consumer_sequences[consumer_id_])
                            .store(expected_sequence_, std::memory_order_release);
                    }
                    std::atomic_ref<std::uint64_t>(*consumer.sequence)
                        .store(expected_sequence_, std::memory_order_release);
                } else {
                    std::atomic_ref<std::uint64_t>(*consumer.sequence)
                        .store(next_sequences_[producer_id], std::memory_order_release);
                }
                flushed_positions_[producer_id] = read_positions_[producer_id];
            }
#if defined(__x86_64__)
            if constexpr (Ordering == Order::Fifo) {
                // 先归还空间，再减少对刚追平的共享尾位置的争用。见 doc/benchmarks/2026-12-16。
                if (std::exchange(pause_after_flush_, false)) {
                    for (unsigned i = 0; i < 24; ++i) wait::cpu_relax();
                }
            }
#endif
        }

    private:
        // 晚加入时，预留尾可能位于未提交的缺口之后。等连续前缀追上注册位置，
        // 才能保证当前位置已有帧头或停止标记。随后低延迟读者只轮询帧头。
        std::uint64_t readable_bound(std::uint32_t id) noexcept {
            const auto position = read_positions_[id];
            auto& cached = cached_visible_pos_[id];
            if (position < cached) return cached;
            auto* visible = channel_->producer_rings_[id].shared.visible_producer_pos;
            if (visible == nullptr) return 0;
            cached = std::atomic_ref(*visible).load(std::memory_order_acquire);
            if (channel_->control_.publish_in_header && position <= cached) {
                cached = std::numeric_limits<std::uint64_t>::max();
            }
            return cached;
        }

        // 每次匹配后先在同环尝试下一条。扫描一圈仍无匹配序号即返回，不等待补齐缺口。
        std::uint32_t read_ordered_batch(salias::Message* out, std::uint32_t cap) noexcept {
            const auto count = static_cast<std::uint32_t>(channel_->producer_rings_.size());
            const bool can_flush_skipped = !has_pending_progress();
            std::optional<std::uint64_t> now;
            std::uint32_t produced = 0;
            auto id = last_hit_ring_;
            std::uint32_t scanned = 0;
            while (produced < cap && scanned < count) {
                const auto bound = readable_bound(id);
                auto message = channel_->try_read_from_ring(id, read_positions_[id], expected_sequence_,
                                                            bound);
                if (!message) {
                    if (++id == count) id = 0;
                    ++scanned;
                    continue;
                }
                scanned = 0;
                read_positions_[id] = message->next_position;
                ++read_message_sequences_[id];
                ++expected_sequence_;
                if (skip_record(*message, now)) {
                    if (!produced && can_flush_skipped) flush_progress();
                } else {
                    out[produced++] = *message;
                }
            }
            last_hit_ring_ = id;
            if (!produced) sample_stall();
            return produced;
        }

        // Empty scans are cheap and never wait for a writer. Check for an
        // outstanding global reservation only periodically. No process probes
        // on an idle channel or while the subscriber keeps making progress.
        void sample_stall() noexcept {
            if ((++empty_scans_ & 1023u) == 0) [[unlikely]] probe_stall();
        }

        [[gnu::noinline]] void probe_stall() noexcept {
            if (!recovery_probe_) return;
            using Log = hybrid_detail::ReservationLog;
            const auto order = load_or(channel_->control_.global_seq, 0);
            if ((order >> Log::kLanes) == (expected_sequence_ & Log::sequence_mask)) return;
            const auto now = platform::monotonic_now_ns();
            if (!now || *now < next_probe_ns_) return;
            next_probe_ns_ = *now + 5'000'000;
            if (last_probe_sequence_ == expected_sequence_) recovery_probe_(recovery_context_);
            last_probe_sequence_ = expected_sequence_;
        }

        // 发布到首条存活帧起点，释放其前面的过期字节，但不越过当前借用 payload。
        void publish_fifo_prefix_progress(std::uint32_t producer_id, std::uint64_t position,
                                          std::uint64_t sequence,
                                          std::uint64_t message_sequence) noexcept {
            if (channel_ == nullptr || producer_id >= channel_->producer_rings_.size() ||
                consumer_id_ >= channel_->producer_rings_[producer_id].shared.consumers.size()) {
                return;
            }
            auto& consumer = channel_->producer_rings_[producer_id].shared.consumers[consumer_id_];
            if (consumer.position == nullptr || consumer.sequence == nullptr) {
                return;
            }
            std::atomic_ref<std::uint64_t>(*consumer.position).store(position, std::memory_order_release);
            std::atomic_ref<std::uint64_t>(*consumer.sequence).store(sequence, std::memory_order_release);
            if (consumer.message_sequence != nullptr) {
                std::atomic_ref<std::uint64_t>(*consumer.message_sequence)
                    .store(message_sequence, std::memory_order_release);
            }
            flushed_positions_[producer_id] = position;
        }

        bool has_pending_progress() const noexcept {
            for (std::size_t index = 0; index < read_positions_.size(); ++index) {
                if (read_positions_[index] != flushed_positions_[index]) {
                    return true;
                }
            }
            return false;
        }

        bool skip_record(const salias::Message& message,
                         std::optional<std::uint64_t>& now_ns) noexcept {
            if (!(message.meta & (frame::FLAG_HAS_EXPIRY | frame::FLAG_PADDING))) return false;
            if (message.meta & frame::FLAG_PADDING) return true;
            if (!now_ns) now_ns = platform::monotonic_now_ns().value_or(0);
            if (message.expires_at_monotonic_ns > *now_ns) return false;
            note_expired();
            return true;
        }

        void note_expired() noexcept {
            if (expired_messages_ != std::numeric_limits<std::uint64_t>::max()) {
                ++expired_messages_;
            }
        }

        SharedHybridMpscChannel* channel_;      ///< 所属 channel(非拥有)。
        std::uint32_t consumer_id_ = 0;         ///< 本句柄的 consumer 索引。
        std::uint64_t registration_token_ = 0;  ///< 订阅槽的代际令牌。
        [[maybe_unused]] bool pause_after_flush_ = false;
        std::uint32_t last_hit_ring_ = 0;  ///< 上次命中的 producer ring，用于轮转扫描。
        using Positions = std::conditional_t<SingleProducer, std::array<std::uint64_t, 1>,
                                             std::vector<std::uint64_t>>;
        static Positions make_positions(std::size_t count) {
            if constexpr (SingleProducer) {
                return {};
            } else {
                return Positions(count);
            }
        }

        Positions read_positions_;  ///< 各 producer ring 的本地读位置(字节)。
        Positions next_sequences_;  ///< 各 producer ring 的期望序列号(Fifo 模式)。
        Positions read_message_sequences_;  ///< 各 producer ring 已消费消息数。
        Positions cached_visible_pos_;  ///< 各 producer ring 的可见位置缓存。
        Positions flushed_positions_;  ///< 各环已回写共享内存的位置，用于 flush 去重。
        std::uint64_t expired_messages_ = 0;  ///< 此端点本地已跳过的过期帧计数。

        std::uint64_t expected_sequence_ = 0;  ///< Ordered 模式下全局期望的下一序列号。
        void* recovery_context_ = nullptr;
        void (*recovery_probe_)(void*) noexcept = nullptr;
        std::uint64_t last_probe_sequence_ = std::numeric_limits<std::uint64_t>::max();
        std::uint64_t next_probe_ns_ = 0;
        std::uint32_t empty_scans_ = 0;
    };
};

}  // namespace salias::channel
