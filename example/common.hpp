/**
 * @file example/common.hpp
 * @brief 示例程序共享的工具与类型定义。
 * @details 本头文件为 example/ 目录下各示例（如 mpsc_publisher、mpsc_subscriber）
 *          提供公共基础设施：命令行参数解析、salias 公共 API 的便利封装
 *          （带重试的连接、带背压重试的发布、轮询消费循环）。
 *          它位于分层架构的 L7 salias 公共 API 之上，仅依赖
 *          salias::Channel / Publisher / Subscriber 等 L7 接口，
 *          不直接触碰底层 mmap / ring / frame 等机制。
 *          所有类型位于 namespace salias_example 中，仅供示例代码使用，
 *          非库对外 API 的一部分。
 */
#pragma once

#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <iostream>
#include "salias/salias.hpp"
#include <span>
#include <string>
#include <string_view>
#include <thread>

/// 示例程序专用命名空间，封装命令行解析与 salias API 的便利封装，
/// 与库本身的 namespace salias 隔离，避免污染公共 API。
namespace salias_example {

/**
 * @brief 命令行解析后的运行期选项。
 * @details 汇总各示例程序的公共可配置项。不同示例通过
 *          ParseSpec 选择性启用部分字段。
 *          @a name 用于标识共享内存 channel 的具名键（跨进程寻址）；
 *          @a capacity 为 ring 的容量（字节数）。@a profile 由创建者选定，连接者自动读取。
 */
struct Options {
    std::string name;
    std::uint64_t count = 10;
    std::size_t capacity = 1u << 20;
    std::string message;
    salias::Profile profile = salias::Profile::Throughput;
};

/**
 * @brief 描述当前示例程序接受哪些命令行选项。
 * @details 用于在 print_usage 与 parse_args 中按需开启
 *          --capacity / --message 选项，
 *          使同一套解析逻辑可复用于发布端与订阅端等不同角色。
 */
struct ParseSpec {
    bool allow_capacity = false;
    bool allow_message = false;
};

/// 命令行解析结果状态：Ok 正常、Help 请求帮助、Error 解析失败。
enum class ParseStatus { Ok, Help, Error };

/**
 * @brief 将 salias::Error 枚举转为人类可读的 C 字符串。
 * @param error 待转换的错误码。
 * @return 指向字符串字面量的指针，生命周期为程序全程
 *         （noexcept、无内存分配）。
 * @note 用于在示例的 stderr 输出中打印错误名，便于诊断。
 */
inline const char* error_name(salias::Error error) noexcept {
    switch (error) {
        case salias::Error::Ok:
            return "Ok";
        case salias::Error::NotFound:
            return "NotFound";
        case salias::Error::VersionMismatch:
            return "VersionMismatch";
        case salias::Error::BackPressured:
            return "BackPressured";
        case salias::Error::MessageTooLarge:
            return "MessageTooLarge";
        case salias::Error::Lagged:
            return "Lagged";
        case salias::Error::PlatformFail:
            return "PlatformFail";
        case salias::Error::BadConfig:
            return "BadConfig";
        case salias::Error::NoPublisherSlots:
            return "NoPublisherSlots";
        case salias::Error::NoSubscriberSlots:
            return "NoSubscriberSlots";
        case salias::Error::PayloadSizeMismatch:
            return "PayloadSizeMismatch";
        case salias::Error::SchemaMismatch:
            return "SchemaMismatch";
        case salias::Error::OutOfMemory:
            return "OutOfMemory";
        case salias::Error::TimedOut:
            return "TimedOut";
        case salias::Error::SessionLost:
            return "SessionLost";
        case salias::Error::ChecksumMismatch:
            return "ChecksumMismatch";
        case salias::Error::AlreadyExists:
            return "AlreadyExists";
        case salias::Error::PermissionDenied:
            return "PermissionDenied";
        case salias::Error::RecoveryRequired:
            return "RecoveryRequired";
    }
    return "Unknown";
}

/**
 * @brief 将字符串解析为无符号整数。
 * @tparam UInt 目标无符号整数类型（如 std::uint64_t、std::size_t）。
 * @param text 待解析的文本视图，必须全部为数字字符。
 * @param out [out] 解析成功时写入结果；失败时不修改。
 * @retval true 整串均为合法数字且无溢出。
 * @retval false 含非法字符、溢出或整串未完全消费。
 * @note 使用 std::from_chars（无内存分配、无异常、无 locale 依赖），
 *       性能优于 strtoul。
 */
template <class UInt>
bool parse_unsigned(std::string_view text, UInt& out) noexcept {
    UInt value{};
    const char* const first = text.data();
    const char* const last = text.data() + text.size();
    const auto [ptr, ec] = std::from_chars(first, last, value);
    if (ec != std::errc{} || ptr != last) {
        return false;
    }
    out = value;
    return true;
}

/**
 * @brief 为需要取值的命令行选项读取下一个 argv 元素。
 * @param index [in,out] 当前 argv 游标，成功时自增指向已消费的值。
 * @param argc argv 元素总数。
 * @param argv 原始参数数组。
 * @param option 选项名（仅用于错误提示）。
 * @param value [out] 成功时写入该选项的取值。
 * @param err 错误信息的输出流。
 * @retval true 已成功读取取值。
 * @retval false 该选项缺少取值（已到达 argv 末尾）。
 */
inline bool require_value(int& index, int argc, char** argv, std::string_view option,
                          std::string_view& value, std::ostream& err) {
    if (index + 1 >= argc) {
        err << "missing value for " << option << '\n';
        return false;
    }
    value = argv[++index];
    return true;
}

/**
 * @brief 打印用法说明。
 * @param out 输出流。
 * @param program 程序名（通常取 argv[0]）。
 * @param spec 控制是否展示 --capacity / --message 可选项。
 */
inline void print_usage(std::ostream& out, const char* program, ParseSpec spec) {
    out << "usage: " << program << " [--name NAME] [--count N]";
    if (spec.allow_capacity) {
        out << " [--capacity BYTES] [--profile throughput|low-latency]";
    }
    if (spec.allow_message) {
        out << " [--message TEXT]";
    }
    out << '\n';
}

/**
 * @brief 解析命令行参数到 Options。
 * @param argc argv 元素总数。
 * @param argv 原始参数数组。
 * @param options [out] 解析结果写入此结构体。
 * @param spec 声明本示例接受哪些选项。
 * @param err 错误信息输出流。
 * @retval ParseStatus::Ok 全部参数解析成功。
 * @retval ParseStatus::Help 调用方请求 --help / -h。
 * @retval ParseStatus::Error 遇到未知参数、缺值或非法取值。
 * @note 遇到首个错误即返回，不做错误恢复。
 */
inline ParseStatus parse_args(int argc, char** argv, Options& options, ParseSpec spec,
                              std::ostream& err) {
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        std::string_view value;
        if (arg == "--help" || arg == "-h") {
            return ParseStatus::Help;
        }
        if (arg == "--name") {
            if (!require_value(i, argc, argv, arg, value, err)) {
                return ParseStatus::Error;
            }
            options.name = value;
        } else if (arg == "--count") {
            // count 必须 > 0：发送/接收 0 条消息的示例无意义
            if (!require_value(i, argc, argv, arg, value, err) || !parse_unsigned(value, options.count) ||
                options.count == 0) {
                err << "invalid --count value\n";
                return ParseStatus::Error;
            }
        } else if (arg == "--capacity" && spec.allow_capacity) {
            // capacity 必须 > 0：ring 容量为 0 无意义且会导致下游断言失败
            if (!require_value(i, argc, argv, arg, value, err) ||
                !parse_unsigned(value, options.capacity) || options.capacity == 0) {
                err << "invalid --capacity value\n";
                return ParseStatus::Error;
            }
        } else if (arg == "--message" && spec.allow_message) {
            if (!require_value(i, argc, argv, arg, value, err)) {
                return ParseStatus::Error;
            }
            options.message = value;
        } else if (arg == "--profile" && spec.allow_capacity) {
            if (!require_value(i, argc, argv, arg, value, err)) {
                return ParseStatus::Error;
            }
            if (value == "throughput") {
                options.profile = salias::Profile::Throughput;
            } else if (value == "low-latency") {
                options.profile = salias::Profile::LowLatency;
            } else {
                err << "invalid --profile value\n";
                return ParseStatus::Error;
            }
        } else {
            err << "unknown argument: " << arg << '\n';
            return ParseStatus::Error;
        }
    }
    return ParseStatus::Ok;
}

/**
 * @brief 以轮询重试方式连接具名 channel。
 * @tparam Channel 包含排序与拓扑的通道类型。
 * @param name channel 的具名键，对应共享内存中的寻址键。
 * @param timeout 最长等待时长，默认 5 秒。典型场景是订阅端先 create、
 *                发布端稍后 connect，二者启动顺序不保证，故需重试。
 * @return 成功返回 channel 句柄；失败返回最后一次错误码。
 * @retval salias::Error::NotFound 超时仍未找到对应 channel（创建端尚未就绪）。
 * @retval 其它非 NotFound 错误 立即返回，不再重试。
 * @note 仅对 NotFound（创建端尚未就绪）进行重试，其它错误立即向上传播。
 *       重试间调用 std::this_thread::yield() 让出 CPU，避免空转占用核心。
 */
template <class Channel>
salias::Result<Channel> connect_with_retry(
    std::string_view name, std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    salias::Error last_error = salias::Error::NotFound;
    while (std::chrono::steady_clock::now() < deadline) {
        auto connected = Channel::connect(name);
        if (connected) {
            return connected;
        }
        last_error = connected.error();
        if (last_error != salias::Error::NotFound) {
            // 非 NotFound 错误（如版本不匹配、平台失败）不可重试解决，立即返回
            return std::unexpected(last_error);
        }
        // 创建端尚未就绪，短暂让出 CPU 后再试
        std::this_thread::yield();
    }
    return std::unexpected(last_error);
}

/// 仅在有背压时重试。写入器只在成功预留后执行一次，返回即提交。
template <class Publisher>
salias::Result<void> publish_text(Publisher& publisher, std::string_view text) {
    for (;;) {
        auto result = publisher.try_publish(text.size(), [&](std::span<std::byte> bytes) noexcept {
          if (!text.empty()) {
            std::memcpy(bytes.data(), text.data(), text.size());
            }
        });
        if (result || result.error() != salias::Error::BackPressured) {
            return result;
        }
        std::this_thread::yield();
    }
}

/// 接近目标条数时每次只读一条，避免多确认消息。
template <class Subscriber>
void receive_messages(Subscriber& subscriber, std::uint64_t count, const char* label) {
    std::uint64_t received = 0;
    auto print = [&](const salias::Message& message) noexcept {
        std::cout << label << " received[" << ++received << "]: ";
        std::cout.write(reinterpret_cast<const char*>(message.payload.data()),
                        static_cast<std::streamsize>(message.payload.size()));
        std::cout << '\n';
    };
    while (received < count) {
        const auto polled = count - received >= 32 ? subscriber.poll(print)
                                                   : subscriber.template poll<1>(print);
        if (polled == 0) std::this_thread::yield();
    }
}

}  // namespace salias_example
