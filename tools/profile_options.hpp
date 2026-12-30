#pragma once

#include <cstdint>
#include <stdexcept>
#include <string_view>

#include "salias/channel.hpp"

namespace salias::tools {

inline Profile parse_profile(std::string_view profile) {
    if (profile == "throughput") return Profile::Throughput;
    if (profile == "low-latency") return Profile::LowLatency;
    throw std::invalid_argument("--profile must be throughput or low-latency");
}

template <class Run>
auto dispatch_channel(std::string_view mode, std::uint32_t consumers, Run run) {
    if (mode == "fifo") {
        return consumers == 1 ? run.template operator()<Channel<Mode::FifoMpsc>>()
                              : run.template operator()<Channel<Mode::FifoMpmc>>();
    }
    if (mode == "ordered") {
        return consumers == 1 ? run.template operator()<Channel<Mode::OrderedMpsc>>()
                              : run.template operator()<Channel<Mode::OrderedMpmc>>();
    }
    throw std::invalid_argument("mode must be fifo or ordered");
}

}  // namespace salias::tools
