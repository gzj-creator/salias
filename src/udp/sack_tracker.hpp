/**
 * @file src/udp/sack_tracker.hpp
 * @brief RTT 自适应估计、乱序容忍 NAK 定时器与随机退避组播 NAK 抑制器。
 * @details - RttEstimator：由握手 HELLO -> READY 实测初始化 SRTT，避免高 RTT 链路过早虚假重传；
 *          - NakController：跟踪首个缺口 [missing_pos, missing_len)，在单播下支持微秒级乱序容忍窗口，
 *            在 SPMC/MPMC 组播下使用无系统调用的 xorshift64* 随机退避 [0, nak_delay] + 同缺口监听抑制，
 *            将 M 个订阅者的重传风暴压制为 1 次。
 */
#pragma once

#include <algorithm>
#include <cstdint>

namespace salias::udp {

class RttEstimator {
public:
    static constexpr std::uint64_t kMinRttNs = 50'000ull;         // 50 us
    static constexpr std::uint64_t kDefaultRttNs = 500'000ull;    // 500 us
    static constexpr std::uint64_t kMaxRttNs = 200'000'000ull;    // 200 ms

    void configure(std::uint64_t initial_rtt_ns, std::uint64_t min_pto_ns) noexcept {
        if (!initialized_ && initial_rtt_ns > 0) {
            srtt_ns_ = std::clamp(initial_rtt_ns, kMinRttNs, kMaxRttNs);
            rttvar_ns_ = srtt_ns_ / 2u;
        }
        if (min_pto_ns > 0) {
            min_pto_ns_ = std::clamp(min_pto_ns, kMinRttNs, kMaxRttNs);
        }
    }

    void observe_sample_ns(std::uint64_t sample_ns) noexcept {
        if (sample_ns == 0) sample_ns = kMinRttNs;
        sample_ns = std::clamp(sample_ns, kMinRttNs, kMaxRttNs);
        if (!initialized_) {
            srtt_ns_ = sample_ns;
            rttvar_ns_ = sample_ns / 2u;
            initialized_ = true;
            return;
        }
        const std::uint64_t err = (sample_ns > srtt_ns_) ? (sample_ns - srtt_ns_) : (srtt_ns_ - sample_ns);
        rttvar_ns_ = (3u * rttvar_ns_ + err) / 4u;
        srtt_ns_ = (7u * srtt_ns_ + sample_ns) / 8u;
    }

    [[nodiscard]] std::uint64_t srtt_ns() const noexcept { return srtt_ns_; }

    /// 尾包探测（Tail-Loss PTO）超时：防止突发末尾单包丢失后无后续包触发乱序 NAK
    [[nodiscard]] std::uint64_t pto_ns() const noexcept {
        const std::uint64_t base = srtt_ns_ + std::max<std::uint64_t>(4u * rttvar_ns_, min_pto_ns_ / 2u);
        return std::clamp<std::uint64_t>(base, min_pto_ns_, kMaxRttNs);
    }

    [[nodiscard]] std::uint64_t handshake_retry_ns() const noexcept {
        return std::clamp<std::uint64_t>(pto_ns() * 2u, 2'000'000ull, 50'000'000ull);
    }

private:
    std::uint64_t srtt_ns_ = kDefaultRttNs;
    std::uint64_t rttvar_ns_ = kDefaultRttNs / 2u;
    std::uint64_t min_pto_ns_ = 400'000ull;
    bool initialized_ = false;
};

class NakController {
public:
    explicit NakController(std::uint64_t seed = 0x9E37'79B9'7F4A'7C15ull) noexcept
        : rng_state_(seed != 0 ? seed : 0x9E37'79B9'7F4A'7C15ull) {}

    void reset() noexcept {
        active_ = false;
        missing_pos_ = 0;
        missing_len_ = 0;
        deadline_ns_ = 0;
        fired_end_ = 0;
        cooldown_until_ns_ = 0;
    }

    /// 更新当前观测到的首个缺口；当缺口已消除（missing_len == 0）时立即取消定时器。
    void update_gap(std::uint64_t missing_pos, std::uint32_t missing_len, std::uint64_t now_ns,
                    std::uint64_t base_delay_ns, bool randomize_backoff) noexcept {
        if (missing_len == 0) {
            reset();
            return;
        }
        if (!active_ || missing_pos != missing_pos_) {
            active_ = true;
            missing_pos_ = missing_pos;
            missing_len_ = missing_len;
            const std::uint64_t fresh = now_ns + compute_delay(base_delay_ns, randomize_backoff);
            if (now_ns < cooldown_until_ns_ && missing_pos < fired_end_ &&
                missing_pos + missing_len <= fired_end_) {
                deadline_ns_ = std::max(fresh, cooldown_until_ns_);
            } else {
                deadline_ns_ = fresh;
            }
            return;
        }
        // 同一 missing_pos 缺口若观测到更大或更精确长度则同步更新
        missing_len_ = missing_len;
        if (now_ns < cooldown_until_ns_ && missing_pos_ + missing_len_ > fired_end_) {
            deadline_ns_ = std::min(deadline_ns_,
                                    now_ns + compute_delay(base_delay_ns, randomize_backoff));
        }
    }

    /// 组播 NAK 抑制：收到其他订阅者发出的覆盖同一缺口的 NAK 或发送端重传包时推迟自身 NAK
    void suppress(std::uint64_t peer_missing_pos, std::uint32_t peer_missing_len,
                  std::uint64_t now_ns, std::uint64_t cooldown_ns,
                  bool randomize_backoff) noexcept {
        if (!active_) return;
        if (peer_missing_pos <= missing_pos_ &&
            peer_missing_pos + peer_missing_len > missing_pos_) {
            deadline_ns_ = now_ns + cooldown_ns + compute_delay(cooldown_ns / 2u, randomize_backoff);
        }
    }

    /// 检查当前时刻是否应发射 NAK；若触发则自动设置下一轮重发退避。
    [[nodiscard]] bool should_fire(std::uint64_t now_ns, std::uint64_t retry_cooldown_ns,
                                   bool randomize_backoff) noexcept {
        if (!active_ || missing_len_ == 0 || now_ns < deadline_ns_) return false;
        const std::uint64_t backoff =
            std::max<std::uint64_t>(retry_cooldown_ns, 400'000ull) +
            (randomize_backoff ? compute_delay(retry_cooldown_ns / 2u, true) : 0ull);
        fired_end_ = missing_pos_ + missing_len_;
        cooldown_until_ns_ = now_ns + backoff;
        deadline_ns_ = cooldown_until_ns_;
        return true;
    }

    [[nodiscard]] bool active() const noexcept { return active_; }
    [[nodiscard]] std::uint64_t deadline_ns() const noexcept { return deadline_ns_; }
    [[nodiscard]] std::uint64_t missing_pos() const noexcept { return missing_pos_; }
    [[nodiscard]] std::uint32_t missing_len() const noexcept { return missing_len_; }

private:
    std::uint64_t next_rand() noexcept {
        std::uint64_t x = rng_state_;
        x ^= x >> 12u;
        x ^= x << 25u;
        x ^= x >> 27u;
        rng_state_ = x;
        return x * 0x2545'F491'4F6C'DD1Dull;
    }

    std::uint64_t compute_delay(std::uint64_t max_delay_ns, bool randomize) noexcept {
        if (max_delay_ns == 0) return 0;
        if (!randomize) return max_delay_ns;
        return next_rand() % (max_delay_ns + 1u);
    }

    std::uint64_t rng_state_;
    std::uint64_t missing_pos_ = 0;
    std::uint64_t deadline_ns_ = 0;
    std::uint64_t fired_end_ = 0;
    std::uint64_t cooldown_until_ns_ = 0;
    std::uint32_t missing_len_ = 0;
    bool active_ = false;
};

}  // namespace salias::udp
