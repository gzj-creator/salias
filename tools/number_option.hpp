#pragma once

#include <charconv>
#include <stdexcept>
#include <string>
#include <string_view>

namespace salias::tools {

// 按目标类型直接解析，避免把超范围的消息数、窗口或 CPU 编号截断成另一组有效参数。
template <class Integer>
bool try_parse_number(std::string_view value, Integer& result) noexcept {
    if (value.empty()) return false;
    const auto end = value.data() + value.size();
    const auto parsed = std::from_chars(value.data(), end, result);
    return parsed.ec == std::errc{} && parsed.ptr == end;
}

template <class Integer>
void parse_number(std::string_view flag, std::string_view value, Integer& result) {
    if (!try_parse_number(value, result)) {
        throw std::invalid_argument("invalid value for " + std::string(flag));
    }
}

}  // namespace salias::tools
