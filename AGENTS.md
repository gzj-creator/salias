# Salias Repository Rules & Engineering Invariants

本文件定义 Salias 仓库的长期工程约束与编码铁律，供所有开发者与 AI 代理持久遵循。

## 1. 异常与错误处理原则（Runtime No-Exception & Startup Fail-Fast）

1. **运行期与用户接口严禁异常（Zero Runtime Exceptions）**：
   - **运行期路径**（包括数据面收发热路径、后台 IO/Bridge 线程、通道控制面运行期操作）**严禁抛出或逃逸任何 C++ 异常**；库内不编写业务 `throw`，所有可恢复/预期错误统一通过 `salias::Result<T>`（`salias::detail::Expected<T, salias::Error>`）显式传播。
   - **暴露给用户的公开接口绝不抛异常**：`Channel`、`FixedChannel`、`LatestChannel`、`Publisher`、`Subscriber`、`UdpEgressBridge`、`UdpIngressBridge` 等公开 API 必须标记 `noexcept` 且确保无异常逃逸到用户侧；公开头文件（`include/salias/**/*.hpp`）内的边界 `try / catch` 须用 `#if defined(__cpp_exceptions)` 保护。
   - **内部实现正常使用标准库，边界消化异常**：内部允许使用 `std::vector`、`std::string`、`std::make_shared`、`std::jthread` 等标准库设施（无需重复造自定义 `Nothrow*` 容器/线程封装轮子），但在模块/API 边界内部必须通过 `try / catch` 将 `std::bad_alloc`、`std::system_error` 等转换为 `Error::OutOfMemory` / `Error::PlatformFail`。
   - **热路径零分配**：`try_claim`、`commit`、`send`、`send_batch`、`try_publish`、`poll`、`try_recv` 等数据面热路径严禁动态堆内存分配。
2. **启动前阶段允许抛出/终止以 Fail-Fast（Startup Fail-Fast Judgment）**：
   - 切忌不区分阶段地机械套用规则，需结合调用时机自主判断：**在进入正式运行期之前的启动准备阶段**（如 CLI/测试/基准程序的命令行参数解析、环境校验、Worker 启动期 `fork`/`prctl`/CPU 绑核 `pin`、一次性启动自检等），**允许直接抛出异常或立即终止以 Fail-Fast**，无需为了传递启动期致命错误而强行将启动辅助函数层层改造成错误码返回链路。
   - 一旦初始化完成、进入运行期循环或处于 `libsalias` 对外公开接口内，则严格执行运行期零异常铁律。

## 2. 公开头文件纯净度与 C++20 ABI 契约（C++20 Header Purity）

- 库内部源码（`src/`）使用 C++23 编译，但所有公开头文件（`include/salias/**/*.hpp`）必须保持 **100% 标准 C++20 兼容**（由 `checks/cxx20_abi_link.sh` 门禁守护）。
- 公开头文件中严禁包含 OS 底层网络/系统头（如 `<sys/socket.h>`、`<netinet/in.h>`、`<pthread.h>`）或 `src/` 私有头。

## 3. 参数化设计原则（Parameterization over Hardcoded Constants）

- 避免在库实现中写死影响性能、容量或系统上限的魔法常数：
  - **热路径策略参数**（对指令数与内联敏感）：优先使用编译期模板参数/特化（如 `poll<Chunk, Limit>`、`WaitPolicy`）。
  - **控制面与资源预算参数**（创建期/运行期配置）：统一放入对应的配置结构体（`Config`、`UdpConfig`、`BothConfig`、`BridgeConfig`）暴露给调用方，提供合理默认值；与内核限制相关的上限（如 `IOV_MAX`）在初始化期通过 `sysconf(_SC_IOV_MAX)` 等系统接口动态探测，而非写死常量。

## 4. 提交前必过验证门禁（Verification Gates）

修改代码或公开接口后，必须确保以下门禁全部通过：
- `mcpp build --strict --features examples,benchmarks,ipc`
- `mcpp test --strict`
- `bash checks/cxx20_abi_link.sh`
- `python3 tools/check_mcpp.py`
- `python3 tools/check_channel_api.py`（公开 API 行号或签名发生预期演进时，需同步维护 `doc/api/channel-api-manifest.json` 与 `doc/api/channel-api-freeze.json`）
