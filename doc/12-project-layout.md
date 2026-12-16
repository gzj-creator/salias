# salias v7 项目布局

| 路径 | 用途 |
|---|---|
| [mcpp.toml](../mcpp.toml)、[build.mcpp](../build.mcpp) | 库、测试依赖、示例、压测和 Linux IPC 对照目标 |
| [src/salias/include/salias](../src/salias/include/salias) | 公共头文件，应用只需包含 `<salias/salias.hpp>` |
| [src/salias.cppm](../src/salias.cppm) | `import salias;`，与伞头导出相同的 20 个公共名称 |
| [src/salias/src](../src/salias/src) | 通用和固定槽通道的创建、连接、布局校验和生命周期管理 |
| [src/core/channel](../src/core/channel) | 变长环的预留、提交、接收、背压、订阅注册与 Latest 保留策略 |
| [src/core](../src/core) | 平台映射、双映射环、帧编解码和等待策略 |
| [salias/detail](../src/salias/include/salias/detail) | 公共模板依赖的固定槽环、消息结构和轮询存储，属于实现细节 |
| [tests](../tests) | mcpp 自动发现的 API、通道、帧、平台、环和工具测试 |
| [checks](../checks) | 下游依赖、模块、打包、压力和命令行检查 |
| [example](../example) | 通用、Latest、跨进程和固定槽示例 |
| [bench](../bench) | 压力测试、热路径、固定槽与接收扫描对照 |
| [tools/aeron_compare](../tools/aeron_compare) | Linux 同机 IPC 配对测试，Aeron 由独立的 mcpp 包构建 |

构建产物位于 `target/`。默认仅构建库。示例、通用压测和 IPC 工具对应
`examples`、`benchmarks`、`ipc` 三个可选 feature。运行命令见[首页](../README.md)。

[通道设计](3-layered-architecture-overview.md) · [公共 API](11-L7-api.md) ·
[跨版本迁移](migration/channel-api-convergence.md) · [性能对照](v7-integration.md)
