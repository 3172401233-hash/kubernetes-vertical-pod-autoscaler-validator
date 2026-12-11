"""Statistical helpers and SLO evaluation."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Sequence

from .config import (
    CONVERGENCE_DEADLINE_MS,
    MAX_CAPACITY_DROP_RATIO,
    MAX_P99_INCREASE_RATIO,
    MIN_THROUGHPUT_RATIO,
)


def percentile(values: Sequence[float | int], percent: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = math.ceil(percent / 100.0 * len(ordered)) - 1
    rank = max(0, min(len(ordered) - 1, rank))
    return float(ordered[rank])


def latency_summary(values: Sequence[float | int]) -> dict[str, float]:
    if not values:
        return {"count": 0, "mean_ms": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
    return {
        "count": len(values),
        "mean_ms": round(sum(values) / len(values), 3),
        "p50_ms": round(percentile(values, 50), 3),
        "p95_ms": round(percentile(values, 95), 3),
        "p99_ms": round(percentile(values, 99), 3),
        "max_ms": round(max(values), 3),
    }


def throughput(count: int, duration_ms: float) -> float:
    duration_seconds = max(duration_ms / 1_000.0, 1e-9)
    return round(count / duration_seconds, 3)


@dataclass(frozen=True)
class Check:
    name: str
    passed: bool
    observed: str | float | int
    target: str
    details: dict[str, object] | None = None

    def to_dict(self) -> dict[str, object]:
        result: dict[str, object] = {
            "name": self.name,
            "pass": self.passed,
            "observed": self.observed,
            "target": self.target,
        }
        if self.details:
            result["details"] = self.details
        return result


def evaluate_slo(
    *,
    convergence_ms: float | None,
    min_available_ratio: float,
    baseline_throughput: float,
    chaos_throughput: float,
    baseline_p99_ms: float,
    chaos_p99_ms: float,
    invariant_violations: int,
    memory_within_budget: bool,
    unaffected_healthy: bool,
) -> list[Check]:
    throughput_ratio = chaos_throughput / max(baseline_throughput, 1e-9)
    p99_ratio = chaos_p99_ms / max(baseline_p99_ms, 1e-9)
    capacity_drop = 1.0 - min_available_ratio
    convergence_passed = convergence_ms is not None and convergence_ms <= CONVERGENCE_DEADLINE_MS

    return [
        Check(
            "convergence_within_5s",
            convergence_passed,
            None if convergence_ms is None else round(convergence_ms, 1),
            f"<= {CONVERGENCE_DEADLINE_MS} ms",
        ),
        Check(
            "migration_capacity_drop_at_most_10pct",
            capacity_drop <= MAX_CAPACITY_DROP_RATIO + 1e-9,
            round(capacity_drop, 6),
            f"<= {MAX_CAPACITY_DROP_RATIO:.0%}",
            {"min_available_ratio": round(min_available_ratio, 6)},
        ),
        Check(
            "scheduling_throughput_at_least_80pct",
            throughput_ratio >= MIN_THROUGHPUT_RATIO - 1e-9,
            round(throughput_ratio, 4),
            f">= {MIN_THROUGHPUT_RATIO:.0%} of baseline",
            {"baseline_rps": baseline_throughput, "chaos_rps": chaos_throughput},
        ),
        Check(
            "p99_scheduling_increase_at_most_15pct",
            p99_ratio <= 1.0 + MAX_P99_INCREASE_RATIO + 1e-9,
            round(p99_ratio, 4),
            f"<= {1.0 + MAX_P99_INCREASE_RATIO:.0%} of baseline",
            {"baseline_p99_ms": baseline_p99_ms, "chaos_p99_ms": chaos_p99_ms},
        ),
        Check("no_invariant_violations", invariant_violations == 0, invariant_violations, "0"),
        Check("memory_caps_enforced", memory_within_budget, memory_within_budget, "all collections within caps"),
        Check("unaffected_workloads_keep_running", unaffected_healthy, unaffected_healthy, "all health checks healthy"),
    ]
