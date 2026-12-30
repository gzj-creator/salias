/**
 * @file include/salias/error.hpp
 * @brief salias 公共 API 的错误码枚举与结果类型别名。
 * @details 位于 L7 公共外观层，定义所有公共接口返回的统一错误语义。
 *          Result<T> 基于固定 ABI 的纯 C++20 salias::detail::Expected<T, Error> 实现，
 *          在 C++20 与 C++23 下具备完全一致的内存布局、平凡性与寄存器返回约定，
 *          支持 C++23 编译的 libsalias.a/.so 被 C++20 下游工程直接 #include 混链。
 */
#pragma once

#include "salias/detail/common/expected.hpp"

/// salias 公共 API 命名空间，聚合 L7 用户可见的通道、发布者、订阅者与消息类型。
namespace salias {

/**
 * @brief salias 公共接口的错误码枚举。
 * @details 枚举值必须保持稳定，因为共享内存命名控制块中可能持久化版本/兼容性标记。
 *          Ok 表示成功；其余值对应各类可恢复失败场景。
 */
enum class Error {
    Ok = 0,           ///< 成功，无错误。
    NotFound,         ///< 找不到指定名称的通道（connect 时通道尚未创建）。
    VersionMismatch,  ///< 共享元数据版本不匹配，创建者与连接者协议版本不一致。
    BackPressured,    ///< 生产者遭遇背压：环形缓冲或字节/消息数流控窗口已满。
    MessageTooLarge,  ///< 对齐后的单帧超过有效窗口或保留容量。
    Lagged,           ///< LatestChannel 订阅端观测到丢旧，已推进到可读窗口。
    PlatformFail,       ///< 平台层失败（mmap/memfd_create/huge page/socket 等系统调用出错）。
    BadConfig,          ///< 配置非法（name/endpoint 为空、容量或端点数量不合法等）。
    OutOfMemory,        ///< 创建或连接通道时的动态内存分配失败。
    NoSubscriberSlots,  ///< 所有订阅槽均被活动端点占用。
    // 10/11 在 v6.0.0 随 LatestByKey 永久移除；保留空洞以维持既有枚举值稳定。
    PayloadSizeMismatch = 12,  ///< 类型化接收时 payload 大小与 sizeof(T) 不一致。
    SchemaMismatch = 13,       ///< 连接端的消息 schema 与共享通道 schema 不一致。
    NoPublisherSlots = 14,     ///< 所有发布槽均已占用。
    TimedOut = 15,             ///< 网络建连握手或等待远端就绪超时。
    SessionLost = 16,          ///< 远端会话重置、对端重启或慢消费者熔断驱逐。
    ChecksumMismatch = 17,     ///< 开启 CRC32C 校验时检测到线上载荷损坏。
    AlreadyExists = 18,        ///< 名称已被占用。
    PermissionDenied = 19,     ///< 共享段权限或所有权不允许本次操作。
    RecoveryRequired = 20,     ///< 身份无法确认或写入中断，需协调重建。
};

// 公共 API 使用的显式结果类型；C++20 与 C++23 下无条件采用固定 ABI 的 detail::Expected。
template <class T>
using Result = detail::Expected<T, Error>;

using detail::BadExpectedAccess;
using detail::Unexpected;
using detail::unexpected;

}  // namespace salias
