# v7 实现与验证

[架构总览](3-layered-architecture-overview.md)说明通用、Latest、固定槽三条路径。
库使用 C++23 与 mcpp，支持头文件和模块。默认构建不引入基准工具。

| 验证范围 | 仓库根目录命令 |
|---|---|
| 构建、测试、打包、示例与压力场景 | `bash checks/verify.sh` |
| Linux 跨进程校验和 Aeron 冒烟 | `bash checks/verify.sh --ipc` |
| Release、内存与线程检查 | 分别运行 `mcpp test --profile release`、`mcpp test --profile asan`、`mcpp test --profile tsan` |
| 公共接口、已删入口与版本 | `python3 tools/check_channel_api.py` |
| 独立头文件和模块消费 | `python3 tools/check_mcpp.py` |

[性能报告](v7-integration.md)记录本次虚拟机测量的条件。需要确定部署上限时，在目标物理机
固定绑核与窗口，先检查计时开销，再分别测饱和吞吐、定速延迟、慢订阅者和背压。
[复现命令](../tools/aeron_compare/README.md)列出不同数据路径的测量方式。
