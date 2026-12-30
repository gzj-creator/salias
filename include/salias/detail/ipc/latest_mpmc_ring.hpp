#pragma once

#include <optional>

#include "salias/detail/ipc/latest_spmc_ring.hpp"

namespace salias::ring {
namespace latest_detail {

// 两种格式共用轮转和统计。首次失步后先留在当前 lane 取回最新帧，随后轮转避免热写者饿死其他 lane。
template <class Lane, std::size_t ProducerCount>
class MultiLatest {
    static constexpr bool kRaw = Lane::identity.payload == 0;
    static constexpr auto kStride = Lane::required_storage_size();
    static_assert(ProducerCount > 0 && ProducerCount <= (SIZE_MAX - kCacheLine) / kStride);
    static_assert(kStride % kCacheLine == 0);
    static constexpr Identity identity{kRaw ? 0x53414C564D504D32ull : 0x53414C4D504D4331ull,
        1,
        Lane::identity.payload,
        Lane::identity.capacity,
        0,
        ProducerCount};
    using Lanes = std::array<std::optional<Lane>, ProducerCount>;

public:
    using Producer = typename Lane::Producer;
    static constexpr std::size_t required_storage_size() noexcept {
        return kCacheLine + kStride * ProducerCount;
    }
    static constexpr std::size_t producer_count() noexcept { return ProducerCount; }
    static Result<MultiLatest> create(Bytes storage, std::span<const Bytes> data = {}) noexcept {
        return open<true>(storage, data);
    }
    static Result<MultiLatest> attach(ReadBytes storage,
                                      std::span<const ReadBytes> data = {}) noexcept {
        return open<false>(storage, data);
    }
    static Result<MultiLatest> attach_writable(Bytes storage,
                                               std::span<const Bytes> data = {}) noexcept {
        return open<false>(storage, data);
    }

    class Consumer {
    public:
        explicit Consumer(const Lanes& lanes) noexcept
            : Consumer(lanes, std::make_index_sequence<ProducerCount>{}) {}
        Result<std::size_t> try_read_copy(Bytes dest) noexcept {
            for (std::size_t i = 0; i < ProducerCount; ++i) {
                auto& lane = lanes_[next_];
                auto read = lane.try_read_copy(dest);
                if (!read && read.error() == FastRingError::Lagged && !retrying_lag_) {
                    retrying_lag_ = true;
                    return read;
                }
                retrying_lag_ = false;
                next_ = (next_ + 1) % ProducerCount;
                if (read || read.error() != FastRingError::Empty) return read;
            }
            return salias::detail::unexpected(FastRingError::Empty);
        }
        std::uint64_t lagged_messages() const noexcept {
            std::uint64_t total = 0;
            for (const auto& lane : lanes_) total += lane.lagged_messages();
            return total;
        }
        std::uint64_t skipped_messages() const noexcept {
            std::uint64_t total = 0;
            for (const auto& lane : lanes_) total += lane.skipped_messages();
            return total;
        }
        std::uint64_t skip_to_latest() noexcept {
            retrying_lag_ = false;
            std::uint64_t total = 0;
            for (auto& lane : lanes_) total += lane.skip_to_latest();
            return total;
        }
        Result<std::uint64_t> skip_to_latest(std::size_t index) noexcept {
            if (index >= ProducerCount) return salias::detail::unexpected(FastRingError::InvalidArgument);
            if (index == next_) retrying_lag_ = false;
            return lanes_[index].skip_to_latest();
        }
        Result<std::uint64_t> lagged_messages(std::size_t index) const noexcept {
            if (index >= ProducerCount) return salias::detail::unexpected(FastRingError::InvalidArgument);
            return lanes_[index].lagged_messages();
        }

    private:
        template <std::size_t... Index>
        Consumer(const Lanes& lanes, std::index_sequence<Index...>) noexcept
            : lanes_{lanes[Index]->consumer()...} {}
        std::array<typename Lane::Consumer, ProducerCount> lanes_;
        std::size_t next_ = 0;
        bool retrying_lag_ = false;
    };

    Result<Producer> producer(std::size_t index) const
        noexcept(noexcept(std::declval<const Lane&>().producer())) {
        if (index >= ProducerCount || !writable_)
          return salias::detail::unexpected(FastRingError::InvalidArgument);
        return lanes_[index]->producer();
    }
    Result<Producer> open_producer(std::size_t index, bool takeover) const
        noexcept(noexcept(std::declval<const Lane&>().open_producer(takeover))) {
        if (index >= ProducerCount || !writable_)
          return salias::detail::unexpected(FastRingError::InvalidArgument);
        return lanes_[index]->open_producer(takeover);
    }
    Consumer consumer() const noexcept { return Consumer(lanes_); }

private:
    explicit MultiLatest(bool writable) noexcept : writable_(writable) {}
    template <bool Create, class Storage>
    static Result<MultiLatest> open(Storage storage, std::span<const Storage> data) noexcept {
        auto ok = validate(storage, required_storage_size(), identity, Create);
        if (!ok) return salias::detail::unexpected(ok.error());
        if (data.size() != (kRaw ? ProducerCount : 0))
          return salias::detail::unexpected(FastRingError::InvalidArgument);
        constexpr bool writable = std::same_as<Storage, Bytes>;
        if constexpr (Create) {
            // 先校验所有 lane，后续某条 lane 无效时整个存储区仍可重试创建。
            for (std::size_t i = 0; i < ProducerCount; ++i) {
                auto part = storage.subspan(kCacheLine + i * kStride, kStride);
                auto valid = validate(part, kStride, Lane::identity, true);
                if (!valid) return salias::detail::unexpected(valid.error());
                if constexpr (kRaw) {
                    if (!Lane::valid_data(data[i])) return salias::detail::unexpected(FastRingError::InvalidArgument);
                }
            }
        }
        MultiLatest ring(writable);
        for (std::size_t i = 0; i < ProducerCount; ++i) {
            auto part = storage.subspan(kCacheLine + i * kStride, kStride);
            const auto open_lane = [&](auto... body) {
                if constexpr (Create)
                  return Lane::create(part, body...);
                else if constexpr (writable)
                  return Lane::attach_writable(part, body...);
                else
                  return Lane::attach(part, body...);
            };
            auto lane = [&] {
                if constexpr (kRaw)
                  return open_lane(data[i]);
                else
                  return open_lane();
            }();
            if (!lane) return salias::detail::unexpected(lane.error());
            ring.lanes_[i] = *lane;
        }
        if constexpr (Create) initialize(storage, identity);
        return ring;
    }
    Lanes lanes_;
    bool writable_;
};
}  // namespace latest_detail

template <std::size_t PayloadSize, std::size_t CapacitySlotCount, std::size_t ProducerCount>
using LatestMpmcRing =
    latest_detail::MultiLatest<LatestSpmcRing<PayloadSize, CapacitySlotCount>, ProducerCount>;
}  // namespace salias::ring
