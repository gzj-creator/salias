#include <array>
#include "salias/salias.hpp"

#include "checks/modules/typed_schema.hpp"

template <salias::Mode M>
bool publish_from_header(const salias::Config& config) {
    auto connected = salias::Channel<M>::connect(config.name);
    if (!connected) {
        return false;
    }
    auto publisher = connected->publisher();
    if (!publisher) return false;
    const std::array payload{std::byte{1}, std::byte{2}, std::byte{3}, std::byte{4}};
    const auto offered = publisher->send(payload);
    return offered.has_value();
}

bool publish_latest_from_header(std::string_view name) {
    using Channel = salias::LatestChannel<salias::LatestTopology::Spmc, salias::RawPayloadSchema, 16384>;
    auto connected = Channel::connect(name, salias::OpenMode::ReadWrite);
    if (!connected) {
        return false;
    }
    auto publisher = connected->publisher();
    if (!publisher) return false;
    const std::array payload{std::byte{1}, std::byte{2}, std::byte{3}, std::byte{4}};
    const auto offered = publisher->send(payload);
    return offered.has_value();
}

bool header_publish(salias::Mode mode, const salias::Config& config) {
    switch (mode) {
        case salias::Mode::FifoMpsc:
            return publish_from_header<salias::Mode::FifoMpsc>(config);
        case salias::Mode::FifoMpmc:
            return publish_from_header<salias::Mode::FifoMpmc>(config);
        case salias::Mode::OrderedMpsc:
            return publish_from_header<salias::Mode::OrderedMpsc>(config);
        case salias::Mode::OrderedMpmc:
            return publish_from_header<salias::Mode::OrderedMpmc>(config);
        case salias::Mode::FifoSpsc:
            return publish_from_header<salias::Mode::FifoSpsc>(config);
        case salias::Mode::FifoSpmc:
            return publish_from_header<salias::Mode::FifoSpmc>(config);
    }
    return false;
}

bool header_typed_publish(std::string_view name, const salias_mcpp::TypedPayload& payload) {
    using Channel = salias::Channel<salias::Mode::FifoMpsc, salias_mcpp::TypedPayloadSchema>;
    auto connected = Channel::connect(name);
    if (!connected) {
        return false;
    }
    auto publisher = connected->publisher();
    if (!publisher) return false;
    auto offered = publisher->send(payload);
    return offered.has_value();
}
