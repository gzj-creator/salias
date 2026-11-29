# v6.2.1 验收摘要

基线为 `v6.2.0`。以下结果来自发布前的验收记录。

| Linux 检查 | CTest 通过 | GTest 通过 / 跳过 |
| --- | ---: | ---: |
| Release | 30/30 | 275 / 2 |
| Debug ASan/UBSan | 29/29 | 274 / 3 |

- 进程内引擎的测试覆盖迁至公开 Channel API 和共享引擎测试，覆盖跨生产者序列号空洞、发布窗口、连续批次序列号、槽位复用和唤醒策略。批次连续序列号由 `OrderedMpsc` 用例直接检查。
- `Message`、`Claim` 和 `BatchClaim` 的布局通过对比。公共头的标准库依赖对比无差异。[标准库头基线](workstreams/W4-std-headers-baseline.json)。
- 共享内存对象名、大页路径、映射尺寸及控制段默认值通过检查。Linux 跳过项与基线一致。
- 共享内存辅助函数提取后的冻结检查有 234 项反汇编和布局一致。冻结函数体及数据成员有 235 项一致。mcpp 离线 Release 构建与两项导入测试通过。
- 截至发布，两处泄漏修复、跨版本互连复核和正式 ABBA 性能验收待完成。

反汇编和吞吐对比工具分别在 [tools/disasm_check](../../../tools/disasm_check) 和 [bench](../../../bench)。CTest 日志、反汇编输出及机器快照可从清理前的 Git 归档恢复。
