# MiniKafka benchmark report

> Methodology evidence for an educational implementation. Absolute values only
> record this machine; conclusions emphasize relative comparisons within the
> same harness, not production Kafka performance.

## Environment

- CPU: 12th Gen Intel(R) Core(TM) i7-12700H
- Kernel: 6.18.33.2-microsoft-standard-WSL2
- Python: 3.12.2
- Power state: unknown; governor, host load, thermal state, and AC/battery state were not controlled

## Producer throughput vs batch size

| Messages per batch | Median msg/s | MAD spread | Relative to batch=1 |
|---:|---:|---:|---:|
| 1 | 13,985 | ±106 | 1.00x |
| 16 | 105,004 | ±4,960 | 7.51x |
| 128 | 185,940 | ±732 | 13.30x |
| 1024 | 219,266 | ±7,963 | 15.68x |

## 100,000-message consumer catch-up

| Messages | Median msg/s | MAD spread |
|---:|---:|---:|
| 100,000 | 52,388 | ±1,358 |

## Replication factor cost

RF=1 uses leader acknowledgement. RF=2 uses a real follower fetch/write and `acks=all`; the ratio therefore includes both replication I/O and the stronger acknowledgement contract.

| RF | Ack | Median msg/s | MAD spread | Relative to RF=1 |
|---:|:---|---:|---:|---:|
| 1 | leader | 189,454 | ±2,902 | 1.00x |
| 2 | all | 122,665 | ±2,420 | 0.65x |

## Partition aggregate throughput

The direct Python implementation schedules per-partition flushes with asyncio; this is aggregate partition concurrency, not CPU-parallel broker execution.

| Partitions | Median msg/s | MAD spread | Relative to 1 partition |
|---:|---:|---:|---:|
| 1 | 196,106 | ±15,098 | 1.00x |
| 4 | 193,122 | ±6,660 | 0.98x |
| 8 | 198,067 | ±2,330 | 1.01x |

## Limitations

- Single-machine filesystem and Python event loop; no Kafka wire protocol, network broker, page-cache control, CPU pinning, or power-state control.
- Batch size is expressed as records by explicitly flushing record groups; the implementation accumulator itself uses estimated bytes.
- Raw five-round samples and the full `lscpu` snapshot are preserved in `benchmarks.json`.
