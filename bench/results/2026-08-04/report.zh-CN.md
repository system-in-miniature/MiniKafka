# MiniKafka 基准报告

> 单机 Python 教学内核的方法论结果，不代表 Apache Kafka 或生产 Broker 容量。

## 关键结果

| 对照 | 本机 Median | 相对结果 |
|---|---:|---:|
| Batch 1 条 | 13,985 msg/s | 1.00 倍 |
| Batch 1,024 条 | 219,266 msg/s | 15.68 倍 |
| RF=1 + Leader Ack | 189,454 msg/s | 1.00 倍 |
| RF=2 + Follower Fetch/Write + `acks=all` | 122,665 msg/s | 0.65 倍 |
| 100,000 条 Consumer Catch-up | 52,388 msg/s | — |

1/4/8 分区聚合吞吐分别为 196,106、193,122、198,067 msg/s；单进程 asyncio
Harness 没有表现出 CPU 并行扩展。每个点使用一次预热和五次正式运行，原始样本、
MAD、环境与完整英文表格保存在同目录 `benchmarks.json` 和 `report.md`。

这些结果不包含 Kafka Wire Protocol、网络 Broker、CPU Pinning 或受控 Page Cache。
