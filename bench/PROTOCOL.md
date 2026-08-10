# MiniKafka benchmark protocol

> Methodology evidence for an educational implementation. Absolute values only
> record this machine; the primary output is relative comparison within the
> same implementation and harness, not production Kafka performance.

## Environment disclosure

Every result JSON embeds the CPU model and full `lscpu` output, logical CPU count, `/proc/meminfo` total memory, kernel/platform and WSL2 detection, Python version, and this disclaimer: power source, CPU governor, host load, and thermal state are unknown and uncontrolled.

## Measurement method

- Every point runs one untimed warmup and five measured rounds.
- Throughput reports median plus spread, where spread is median absolute deviation (MAD); raw samples and min/max remain in JSON.
- Latency helpers use linearly interpolated p50/p95/p99. The requested MiniKafka experiments are throughput measurements.
- A 64-byte deterministic value is used. Producer points time send, batching, log append, and acknowledgement; setup/close are excluded.
- Batch-size points use 4,096 messages and explicit groups of 1/16/128/1,024 records because MiniKafka's accumulator threshold is byte-based.
- Consumer catch-up prewrites one immutable 100,000-message, one-partition log, then each warmup/measured consumer starts at offset zero with a new group and polls to the exact tail.
- Replication compares RF=1 + leader ack against RF=2 + real follower fetch/write + `acks=all`, 8,192 messages at 128 records per batch. It therefore measures the cost of replication plus the stronger acknowledgement contract.
- Partition aggregation uses 16,384 messages, 128 records per partition batch, RF=1, and 1/4/8 partitions.
- Each point is bounded below two minutes on the disclosed machine; `run_all.sh` is intended to finish below fifteen minutes.

## Correctness and artifacts

The harness verifies the final record count per partition and the exact 100,000-message consumer count. It writes `bench/results/<date>/benchmarks.json` and `report.md`. Rerun from the repository root with `bash bench/run_all.sh --date YYYY-MM-DD`.

> [Chinese edition](PROTOCOL.zh-CN.md)
