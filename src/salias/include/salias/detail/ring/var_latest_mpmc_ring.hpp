#pragma once

#include "salias/detail/ring/latest_mpmc_ring.hpp"
#include "salias/detail/ring/var_latest_spmc_ring.hpp"

namespace salias::ring {
template <std::size_t CapacityBytes, std::size_t ProducerCount>
using VarLatestMpmcRing =
    latest_detail::MultiLatest<VarLatestSpmcRing<CapacityBytes>, ProducerCount>;
}  // namespace salias::ring
