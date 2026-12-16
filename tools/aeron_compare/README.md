# salias 与 Aeron 同机 IPC 对照

[2026-12-16 结果与边界](../../doc/v7-integration.md) · [数据与复现](../../doc/benchmarks/2026-12-16/README.md) ·
[v6.0.0 历史对照](../../doc/benchmarks/2026-11-02-v6-aeron/README.md)

在 Linux 仓库根目录运行。库、工作进程、Aeron 1.52.0 的 C 客户端和驱动都由 mcpp 构建。
依赖来自仓库中的源码归档。普通应用只需要 salias 库。工具还使用 Python 3.11+、GNU tar 和 taskset。

## 快速验证

```bash
bash checks/verify.sh --ipc
python3 -m unittest discover -s tools/aeron_compare
```

前者验证下游、打包、示例、压力场景、参数边界、跨进程交付与校验计数。
后者以测试数据检查统计工具和调度顺序，缺失历史二进制时跳过对应项目。

## 四拓扑配对

需要用户级 systemd、cgroup v2 和至少 5 个连续的可用逻辑 CPU。
以下例子给驱动和协调进程分配 CPU 0，工作进程从 CPU 1 开始。可通过 `CPUS` 调整。

```bash
out="$(mktemp -d)"
for engine in fixed fast fifo; do
  CPUS=0-4 bash tools/aeron_compare/run_topologies.sh \
    --salias-engine "$engine" --output "$out/$engine" \
    --kinds throughput --rounds 8 --cooldown 0.25
  (cd "$out/$engine" && sha256sum --quiet -c SHA256SUMS)
done
```

| 参数 | salias 入口 | 用来回答的问题 |
|---|---|---|
| `fixed` | 公开 FixedChannel 的 `try_publish` 和 `poll<32, 64>` | 应用使用固定槽接口能达到多少吞吐 |
| `fast` | 直接访问四种固定槽环 | 底层环本身的吞吐上限 |
| `fifo` | 通用 Channel、Throughput、手动预留 | 需要变长消息和动态订阅时的表现 |

三种入口各自与 Aeron 配对，分别报告自己的基线。默认覆盖 1P1S、2P1S、1P2S、2P2S 和
64/256 B，每个发布者每轮 1000 万条。多读者各自接收全量。每轮重建通道和进程，
先预热一轮，随后按 ABBA 顺序切换先运行的引擎。脚本默认逐字节校验、检查每个写者序号、
重复和交付数。每个输出目录须为空，`results.jsonl` 是逐轮记录，`summary.json` 提供中位数和范围。

可将 `--kinds throughput` 改为 `--kinds latency`，分别按首次发送尝试、计划发送时刻计算端到端延迟。
每轮按最慢订阅者汇总，再跨轮取中位数。先用下面的自检确认读钟成本，再判断能否解释分位数。

```bash
mcpp run --release --features ipc salias_hft_acceptance -- --self-test
bash tools/aeron_compare/run_topologies.sh --help
```

历史固定槽门槛由 `verify_fixed_ring_gates.py` 检查。完整矩阵要求每组 20 轮、6 组、
ABBA、独立驱动核、相同测量配置和全文校验。只跑吞吐的结果不能用于延迟验收。

## 按场景比较通用通道

```bash
SALIAS_PAGES=normal SALIAS_PROFILE=low-latency SALIAS_PUBLISH=callback \
  SALIAS_PUBLICATION_WINDOW=8192 MPSC_PRODUCERS=2 MPSC_CONSUMERS=1 \
  MPSC_MESSAGES=200000 ROUNDS=5 WARMUP_ROUNDS=1 \
  bash tools/aeron_compare/run_release_compare.sh
```

`SALIAS_PROFILE` 取 `throughput` 或 `low-latency`。`SALIAS_PUBLISH` 取 `claim`、`callback` 或
`send`。要单独控制块大小和总量，设置 `SALIAS_POLL_CHUNK` 与 `POLL_LIMIT`。
Aeron 的窗口与轮询上限默认跟随上述设置，可用 `AERON_PUBLICATION_WINDOW` 和
`FRAGMENT_LIMIT` 单独指定。大页需提前提供对应的系统资源。
独立工作进程的容量和批量对照见 [run_final_benchmark.sh](../final_bench/run_final_benchmark.sh)。
历史诊断与已退役的试验分支见[归档](../../doc/archive/performance/README.md)。
