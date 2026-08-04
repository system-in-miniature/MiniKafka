from __future__ import annotations

from bench.run_benchmarks import render_report


def test_report_contains_all_requested_comparisons_and_scope_warning() -> None:
    payload = {
        "environment": {"cpu_model": "test-cpu", "kernel": "test-kernel"},
        "experiments": {
            "producer_batch_size": [{"batch_messages": 1, "median_msg_s": 10.0, "spread_mad_msg_s": 1.0}],
            "consumer_catchup": {"messages": 100_000, "median_msg_s": 20.0, "spread_mad_msg_s": 2.0},
            "replication_factor": [{"replication_factor": 1, "median_msg_s": 30.0, "spread_mad_msg_s": 3.0}],
            "partition_parallelism": [{"partitions": 1, "median_msg_s": 40.0, "spread_mad_msg_s": 4.0}],
        },
    }

    report = render_report(payload)

    assert "教学实现的方法论基准，不与生产系统对比绝对值" in report
    assert "Producer throughput vs batch size" in report
    assert "100,000-message consumer catch-up" in report
    assert "Replication factor cost" in report
    assert "Partition aggregate throughput" in report
