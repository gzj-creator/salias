#include "salias/config.hpp"

template <class Config>
concept HasFixedSize = requires(Config config) { config.fixed_size; };

template <class Config>
concept HasRecordSize = requires(Config config) { config.record_size; };

template <class Config>
concept HasRuntimeMode = requires(Config config) { config.mode; };

template <class Config>
concept HasRuntimeWatermark = requires(Config config) { config.high_watermark_percent; };

static_assert(!HasRuntimeWatermark<salias::Config>);
static_assert(!HasRuntimeMode<salias::Config>);
static_assert(!HasFixedSize<salias::Config>);
static_assert(!HasRecordSize<salias::Config>);

int main() {}
