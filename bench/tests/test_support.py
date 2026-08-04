from __future__ import annotations

from bench.support import percentile, summarize_latency, summarize_throughput


def test_percentile_uses_linear_interpolation() -> None:
    assert percentile([1.0, 2.0, 3.0, 4.0, 5.0], 0.95) == 4.8


def test_latency_summary_keeps_raw_samples_and_percentiles() -> None:
    summary = summarize_latency([1.0, 2.0, 3.0, 4.0, 5.0])

    assert summary["median"] == 3.0
    assert summary["p50"] == 3.0
    assert summary["p95"] == 4.8
    assert summary["p99"] == 4.96
    assert summary["samples"] == [1.0, 2.0, 3.0, 4.0, 5.0]


def test_throughput_summary_reports_median_and_mad_spread() -> None:
    summary = summarize_throughput([10.0, 11.0, 12.0, 20.0, 100.0])

    assert summary["median"] == 12.0
    assert summary["spread_mad"] == 2.0
    assert summary["min"] == 10.0
    assert summary["max"] == 100.0
