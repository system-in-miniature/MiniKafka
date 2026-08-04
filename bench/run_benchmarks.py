from __future__ import annotations

import argparse
import asyncio
import json
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from bench.support import environment_snapshot, summarize_throughput
from minikafka.config import MiniKafkaConfig
from minikafka.core.cluster import BrokerCluster
from minikafka.core.metadata import TopicPartition
from minikafka.replication.model import AckMode

WARMUP_ROUNDS = 1
MEASURED_ROUNDS = 5
PAYLOAD = b"m" * 64
RECORD_ESTIMATED_BYTES = 39 + len(PAYLOAD)
SCOPE_WARNING = "教学实现的方法论基准，不与生产系统对比绝对值"


async def _flush_with_replication(producer: Any, cluster: BrokerCluster) -> None:
    pending = asyncio.create_task(producer.flush())
    while not pending.done():
        await cluster.replicate_all_once()
        await asyncio.sleep(0)
    await pending


async def _produce_once(
    *,
    message_count: int,
    batch_messages: int,
    partitions: int,
    replication_factor: int,
) -> float:
    with tempfile.TemporaryDirectory(prefix="minikafka-bench-") as data_dir:
        brokers = (1, 2) if replication_factor == 2 else (1,)
        config = MiniKafkaConfig(
            data_dir=Path(data_dir),
            broker_ids=brokers,
            min_insync_replicas=replication_factor,
            segment_max_bytes=64 << 20,
        )
        async with BrokerCluster.open(config) as cluster:
            await cluster.create_topic("bench", partitions, replication_factor)
            producer = cluster.producer(
                batch_size=batch_messages * RECORD_ESTIMATED_BYTES,
                max_buffer_bytes=16 << 20,
                acks=(AckMode.ALL if replication_factor == 2 else AckMode.LEADER),
            )
            chunk_messages = batch_messages * partitions
            started = time.perf_counter()
            for start in range(0, message_count, chunk_messages):
                futures = [
                    producer.send(
                        "bench",
                        value=PAYLOAD,
                        partition=index % partitions,
                    )
                    for index in range(start, min(start + chunk_messages, message_count))
                ]
                if replication_factor == 2:
                    await _flush_with_replication(producer, cluster)
                else:
                    await producer.flush()
                await asyncio.gather(*futures)
            elapsed = time.perf_counter() - started
            for partition in range(partitions):
                expected = len(range(partition, message_count, partitions))
                actual = cluster.leader_log(TopicPartition("bench", partition)).leo
                if actual != expected:
                    raise RuntimeError(
                        f"partition {partition} contains {actual} messages, expected {expected}"
                    )
            return message_count / elapsed


async def _throughput_point(**kwargs: int) -> dict[str, Any]:
    samples: list[float] = []
    for round_index in range(WARMUP_ROUNDS + MEASURED_ROUNDS):
        rate = await _produce_once(**kwargs)
        if round_index >= WARMUP_ROUNDS:
            samples.append(rate)
    summary = summarize_throughput(samples)
    return {
        "median_msg_s": summary["median"],
        "spread_mad_msg_s": summary["spread_mad"],
        "min_msg_s": summary["min"],
        "max_msg_s": summary["max"],
        "samples_msg_s": summary["samples"],
    }


async def _consumer_catchup() -> dict[str, Any]:
    message_count = 100_000
    with tempfile.TemporaryDirectory(prefix="minikafka-consumer-bench-") as data_dir:
        config = MiniKafkaConfig(
            data_dir=Path(data_dir),
            segment_max_bytes=64 << 20,
        )
        async with BrokerCluster.open(config) as cluster:
            await cluster.create_topic("catchup", 1, 1)
            producer = cluster.producer(
                batch_size=1024 * RECORD_ESTIMATED_BYTES,
                max_buffer_bytes=16 << 20,
            )
            for start in range(0, message_count, 1024):
                futures = [
                    producer.send("catchup", value=PAYLOAD, partition=0)
                    for _ in range(start, min(start + 1024, message_count))
                ]
                await producer.flush()
                await asyncio.gather(*futures)

            tp = TopicPartition("catchup", 0)
            samples: list[float] = []
            for round_index in range(WARMUP_ROUNDS + MEASURED_ROUNDS):
                consumer = cluster.consumer(
                    group_id=f"catchup-{round_index}", auto_offset_reset="earliest"
                )
                consumer.assign((tp,))
                consumed = 0
                started = time.perf_counter()
                while consumed < message_count:
                    records = await consumer.poll(min(4096, message_count - consumed))
                    if not records:
                        raise RuntimeError(
                            f"consumer stopped at {consumed}/{message_count} messages"
                        )
                    consumed += len(records)
                elapsed = time.perf_counter() - started
                await consumer.close()
                if round_index >= WARMUP_ROUNDS:
                    samples.append(consumed / elapsed)
            summary = summarize_throughput(samples)
            return {
                "messages": message_count,
                "median_msg_s": summary["median"],
                "spread_mad_msg_s": summary["spread_mad"],
                "min_msg_s": summary["min"],
                "max_msg_s": summary["max"],
                "samples_msg_s": summary["samples"],
            }


async def run_all() -> dict[str, Any]:
    batch_results = []
    for batch_messages in (1, 16, 128, 1024):
        result = await _throughput_point(
            message_count=4096,
            batch_messages=batch_messages,
            partitions=1,
            replication_factor=1,
        )
        batch_results.append({"batch_messages": batch_messages, **result})

    replication_results = []
    for replication_factor in (1, 2):
        result = await _throughput_point(
            message_count=8192,
            batch_messages=128,
            partitions=1,
            replication_factor=replication_factor,
        )
        replication_results.append(
            {
                "replication_factor": replication_factor,
                "ack_mode": "leader" if replication_factor == 1 else "all",
                **result,
            }
        )

    partition_results = []
    for partitions in (1, 4, 8):
        result = await _throughput_point(
            message_count=16_384,
            batch_messages=128,
            partitions=partitions,
            replication_factor=1,
        )
        partition_results.append({"partitions": partitions, **result})

    return {
        "schema_version": 1,
        "benchmark": "MiniKafka educational-methodology benchmark",
        "scope_warning": SCOPE_WARNING,
        "generated_at": datetime.now(UTC).isoformat(),
        "git_commit": _git_commit(),
        "protocol": {
            "warmup_rounds": WARMUP_ROUNDS,
            "measured_rounds": MEASURED_ROUNDS,
            "throughput_spread": "median absolute deviation (MAD)",
            "payload_bytes": len(PAYLOAD),
        },
        "environment": environment_snapshot(),
        "experiments": {
            "producer_batch_size": batch_results,
            "consumer_catchup": await _consumer_catchup(),
            "replication_factor": replication_results,
            "partition_parallelism": partition_results,
        },
    }


def _fmt(value: float) -> str:
    return f"{value:,.0f}"


def _git_commit() -> str:
    import subprocess

    try:
        return subprocess.run(
            ("git", "rev-parse", "HEAD"),
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unavailable"


def render_report(payload: dict[str, Any]) -> str:
    experiments = payload["experiments"]
    environment = payload["environment"]
    lines = [
        "# MiniKafka benchmark report",
        "",
        f"> {SCOPE_WARNING}。绝对数字仅记录本机表现，核心结论是同一 harness 下的相对对比。",
        "",
        "## Environment",
        "",
        f"- CPU: {environment['cpu_model']}",
        f"- Kernel: {environment['kernel']}",
        f"- Python: {environment.get('python_version', 'unavailable')}",
        f"- Power state: {environment.get('power_state', 'unknown')}",
        "",
        "## Producer throughput vs batch size",
        "",
        "| Messages per batch | Median msg/s | MAD spread | Relative to batch=1 |",
        "|---:|---:|---:|---:|",
    ]
    batch = experiments["producer_batch_size"]
    batch_baseline = batch[0]["median_msg_s"]
    for row in batch:
        lines.append(
            f"| {row['batch_messages']} | {_fmt(row['median_msg_s'])} | ±{_fmt(row['spread_mad_msg_s'])} | {row['median_msg_s'] / batch_baseline:.2f}x |"
        )

    catchup = experiments["consumer_catchup"]
    lines.extend(
        [
            "",
            "## 100,000-message consumer catch-up",
            "",
            "| Messages | Median msg/s | MAD spread |",
            "|---:|---:|---:|",
            f"| {catchup['messages']:,} | {_fmt(catchup['median_msg_s'])} | ±{_fmt(catchup['spread_mad_msg_s'])} |",
            "",
            "## Replication factor cost",
            "",
            "RF=1 uses leader acknowledgement. RF=2 uses a real follower fetch/write and `acks=all`; the ratio therefore includes both replication I/O and the stronger acknowledgement contract.",
            "",
            "| RF | Ack | Median msg/s | MAD spread | Relative to RF=1 |",
            "|---:|:---|---:|---:|---:|",
        ]
    )
    replication = experiments["replication_factor"]
    replication_baseline = replication[0]["median_msg_s"]
    for row in replication:
        lines.append(
            f"| {row['replication_factor']} | {row.get('ack_mode', 'unknown')} | {_fmt(row['median_msg_s'])} | ±{_fmt(row['spread_mad_msg_s'])} | {row['median_msg_s'] / replication_baseline:.2f}x |"
        )

    lines.extend(
        [
            "",
            "## Partition aggregate throughput",
            "",
            "The direct Python implementation schedules per-partition flushes with asyncio; this is aggregate partition concurrency, not CPU-parallel broker execution.",
            "",
            "| Partitions | Median msg/s | MAD spread | Relative to 1 partition |",
            "|---:|---:|---:|---:|",
        ]
    )
    partitions = experiments["partition_parallelism"]
    partition_baseline = partitions[0]["median_msg_s"]
    for row in partitions:
        lines.append(
            f"| {row['partitions']} | {_fmt(row['median_msg_s'])} | ±{_fmt(row['spread_mad_msg_s'])} | {row['median_msg_s'] / partition_baseline:.2f}x |"
        )
    lines.extend(
        [
            "",
            "## Limitations",
            "",
            "- Single-machine filesystem and Python event loop; no Kafka wire protocol, network broker, page-cache control, CPU pinning, or power-state control.",
            "- Batch size is expressed as records by explicitly flushing record groups; the implementation accumulator itself uses estimated bytes.",
            "- Raw five-round samples and the full `lscpu` snapshot are preserved in `benchmarks.json`.",
            "",
        ]
    )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default=datetime.now().astimezone().date().isoformat())
    args = parser.parse_args()
    output_dir = Path(__file__).parent / "results" / args.date
    output_dir.mkdir(parents=True, exist_ok=True)
    payload = asyncio.run(run_all())
    (output_dir / "benchmarks.json").write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (output_dir / "report.md").write_text(render_report(payload), encoding="utf-8")
    print(output_dir)


if __name__ == "__main__":
    main()
