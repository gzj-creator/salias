#pragma once

#include <cstdint>
#include <stdexcept>

namespace salias::tools {

template <class Run>
void dispatch_limit(std::uint32_t limit, Run run) {
    switch (limit) {
        case 1:
            return run.template operator()<1>();
        case 2:
            return run.template operator()<2>();
        case 4:
            return run.template operator()<4>();
        case 8:
            return run.template operator()<8>();
        case 16:
            return run.template operator()<16>();
        case 32:
            return run.template operator()<32>();
        case 64:
            return run.template operator()<64>();
        case 128:
            return run.template operator()<128>();
        case 256:
            return run.template operator()<256>();
        default:
            throw std::invalid_argument("--poll-limit must be 1, 2, 4, 8, 16, 32, 64, 128 or 256");
    }
}

// 在进入基准循环之前选择实例，计时期间不做运行时参数分派。
template <class Run>
void dispatch_poll(std::uint32_t limit, std::uint32_t chunk, Run run) {
    auto select_chunk = [&]<std::uint32_t Limit>() {
        switch (chunk) {
            case 1:
                return run.template operator()<1, Limit>();
            case 8:
                return run.template operator()<8, Limit>();
            case 16:
                return run.template operator()<16, Limit>();
            case 32:
                return run.template operator()<32, Limit>();
            case 64:
                return run.template operator()<64, Limit>();
            default:
                throw std::invalid_argument("--poll-chunk must be 1, 8, 16, 32 or 64");
        }
    };
    dispatch_limit(limit, select_chunk);
}

}  // namespace salias::tools
