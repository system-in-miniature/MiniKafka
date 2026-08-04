from __future__ import annotations

import os
import platform
import statistics
import subprocess
import sys
from collections.abc import Sequence
from typing import Any


def percentile(samples: Sequence[float], quantile: float) -> float:
    if not samples:
        raise ValueError("samples cannot be empty")
    if not 0.0 <= quantile <= 1.0:
        raise ValueError("quantile must be between zero and one")
    ordered = sorted(float(sample) for sample in samples)
    position = (len(ordered) - 1) * quantile
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] + (ordered[upper] - ordered[lower]) * fraction


def summarize_latency(samples: Sequence[float]) -> dict[str, Any]:
    values = [float(sample) for sample in samples]
    return {
        "median": statistics.median(values),
        "p50": percentile(values, 0.50),
        "p95": percentile(values, 0.95),
        "p99": percentile(values, 0.99),
        "min": min(values),
        "max": max(values),
        "samples": values,
    }


def summarize_throughput(samples: Sequence[float]) -> dict[str, Any]:
    values = [float(sample) for sample in samples]
    median = statistics.median(values)
    return {
        "median": median,
        "spread_mad": statistics.median(abs(value - median) for value in values),
        "min": min(values),
        "max": max(values),
        "samples": values,
    }


def _command_output(*args: str) -> str:
    try:
        return subprocess.run(
            args,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unavailable"


def environment_snapshot() -> dict[str, Any]:
    lscpu = _command_output("lscpu")
    cpu_model = "unavailable"
    for line in lscpu.splitlines():
        if line.lower().startswith("model name:"):
            cpu_model = line.split(":", 1)[1].strip()
            break
    memory_total_kib = None
    try:
        with open("/proc/meminfo", encoding="utf-8") as meminfo:
            for line in meminfo:
                if line.startswith("MemTotal:"):
                    memory_total_kib = int(line.split()[1])
                    break
    except OSError:
        pass
    kernel = platform.release()
    return {
        "cpu_model": cpu_model,
        "logical_cpu_count": os.cpu_count(),
        "memory_total_kib": memory_total_kib,
        "kernel": kernel,
        "platform": platform.platform(),
        "wsl2": "microsoft-standard-wsl2" in kernel.lower(),
        "python_version": sys.version.split()[0],
        "power_state": "unknown; governor, host load, thermal state, and AC/battery state were not controlled",
        "lscpu": lscpu,
    }
