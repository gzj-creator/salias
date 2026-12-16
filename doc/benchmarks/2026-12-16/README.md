# 2026-12-16 同机 IPC 对照数据

[结果与选型](../../v7-integration.md) · [迁移表](../../migration/channel-api-convergence.md)

Linux 7.0.0-44-generic，VMware 12 vCPU，客体识别为 Intel Core i7-14700K。
mcpp 2026.12.13.2，GCC 16.2.0，Release，原生指令集，Aeron 1.52.0。
运行时以 `v6.2.1` 的 `b4ed95d` 为父提交，尚未打新标签，所以环境中的 Git 描述为
`v6.2.1-dirty`。四拓扑数据中的 `source_sha256` 和复测的 `inputs.json` 对应 v7 发布源码。

## 数据清单

- [topologies.csv](topologies.csv) 汇总 24 组吞吐配对。[topologies.zip](topologies.zip) 含三份原始目录，
  各有 16 次预热、128 次正式运行、逐轮输出、环境、运行脚本、汇总和 SHA-256。
  每份正式交付 2,880,000,000 次，逐字节验证并校验发布者、顺序、重复和计数。
- [profiles.csv](profiles.csv) 包含每组的中位数、最小值、最大值、合计 CPU 时间、PSS 和背压率。
  [profiles.zip](profiles.zip) 保存两套各 320 次的运行记录、源码与二进制哈希、计时开销。
  每套发布 1,561,600,000 条，交付 2,137,600,000 条，校验错误为 0。
- [diagnostics.zip](diagnostics.zip) 保存开发期的小窗口进度复读、吞吐模式批末暂停和固定槽版本对照。
  `probe-progress.jsonl` 与 `relax-recheck.jsonl` 是开发快照试验，轮次 0 为预热。
  `fixed-release.jsonl` 使用 [fixed_channel_poll_compare.cpp](../../../bench/fixed_channel_poll_compare.cpp)
  在同一进程的 CPU 4、5 分别运行发布和接收线程。两版只适配头文件引用、端点与轮询签名。
  64 B，批量 1、8、32、64，每格 1 次预热和 12 次正式测量，每次校验 1000 万条。

## 四拓扑测量

在仓库根目录运行。需要用户级 systemd 和 cgroup v2。协调进程和驱动使用 CPU 6，
工作进程使用 CPU 7 至 10。每个工作进程单独绑核。每轮每个发布者发送 1000 万条。
三条路径各自按 ABBA 顺序和 Aeron 配对。每轮重建通道和进程，统计所有写者的合计发布速率。

```bash
out="$(mktemp -d)"
for engine in fixed fast fifo; do
  CPUS=6-10 bash tools/aeron_compare/run_topologies.sh \
    --salias-engine "$engine" --output "$out/$engine" \
    --kinds throughput --rounds 8 --cooldown 0.25
  (cd "$out/$engine" && sha256sum --quiet -c SHA256SUMS)
done
```

`fixed` 为公开 FixedChannel 同步写入，`fast` 直接访问底层环，`fifo` 为通用通道预留发布。
固定槽在一个写者时每环容纳 1 MiB 正文，两个写者时各容纳 256 KiB，另有槽元数据。
通用 FIFO 每环 1 MiB，Aeron term 为 1 MiB，有多个 term，默认发布窗口为 512 KiB。
各实现的总映射量和最大积压不同。此矩阵使用各自的默认窗口。小窗口影响另由下述测试隔离。

## 版本与协议测量

[compare.py](compare.py) 从 Git 读取 v6.2.1 源码，从 [12 月 14 日归档](../2026-12-14/ipc-profiles.zip)
读取并核验负载程序，将收发端调用适配到两版 API。运行需要逻辑 CPU 1 至 11。
每个程序先预热，固定随机种子轮换程序顺序，相邻两轮顺序相反。每格 8 轮。
`paired-v7` 逐轮启动前检查主机负载。此后仅固定槽头文件调整了回调释放顺序。
`paired-check` 用发布源码重建，全部测量程序的 SHA-256 与首组一致。
主机繁忙使第 159 次之后的复测中断，按原顺序续跑其余 161 次，保留所有数据。
续跑部分未等待主机空闲，记录中 `prior_load` 为空。第二套仅供复核，两套结果分别汇总。

```bash
out="$(mktemp -d)"
python3 doc/benchmarks/2026-12-16/compare.py "$out/smoke" --smoke
python3 doc/benchmarks/2026-12-16/compare.py "$out/full"
```

每环容量或 term 为 4 MiB。标签 `v621` 为基线，`t`、`l` 分别为两种协议的手动预留，
`tc`、`lc` 改用同步回调，`a` 为 Aeron。混合正文走复制发送，64、256、1024、4096 B
比例为 80%、15%、4%、1%。`rtt_single` 是单条读取，`rtt_claim` 是上限 8 的轮询。
单次往返平均耗时为 `wall_ns / n`，吞吐为 `published * 1000 / wall_ns` 百万条/秒。
各轮分别计算后取中位数。CPU 时间合计两端和驱动，背压率为背压次数除以总尝试次数。
这里不做逐条打点，记录中的零采样字段不能作为分位数。

## 校验归档

```bash
cd doc/benchmarks/2026-12-16
sha256sum --check SHA256SUMS
out="$(mktemp -d)"
unzip -q topologies.zip -d "$out"
for engine in fixed fast fifo; do
  (cd "$out/$engine" && sha256sum --quiet -c SHA256SUMS)
done
unzip -tq profiles.zip
unzip -tq diagnostics.zip
```
