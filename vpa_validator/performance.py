"""Deterministic scheduling throughput/P99 queue profile."""

from __future__ import annotations

import random
from dataclasses import dataclass

from .metrics import latency_summary, throughput


@dataclass(frozen=True)
class SchedulingBenchmarkResult:
    seed: int
    mode: str
    jobs: int
    workers: int
    duration_ms: float
    throughput_per_s: float
    latency: dict[str, float]
    contention_overhead_ms: tuple[float, float]

    def to_dict(self) -> dict[str, object]:
        return {
            "seed": self.seed,
            "mode": self.mode,
            "jobs": self.jobs,
            "workers": self.workers,
            "duration_ms": round(self.duration_ms, 3),
            "throughput_per_s": self.throughput_per_s,
            "latency": self.latency,
            "contention_overhead_ms": list(self.contention_overhead_ms),
            "model": "deterministic-worker-queue-profile",
        }


def run_scheduling_benchmark(
    seed: int,
    *,
    chaos: bool = False,
    jobs: int = 480,
    workers: int = 12,
    arrival_span_ms: int = 1_200,
) -> SchedulingBenchmarkResult:
    """Simulate scheduler workers with seeded service and contention times."""
    rng = random.Random(seed if not chaos else seed + 10_000)
    arrivals = sorted(rng.randrange(0, arrival_span_ms + 1) for _ in range(jobs))
    worker_free_at = [0] * workers
    latencies: list[float] = []

    overhead_range = (1.0, 3.0) if chaos else (0.0, 0.0)
    for arrival in arrivals:
        worker = min(range(workers), key=lambda index: worker_free_at[index])
        start = max(arrival, worker_free_at[worker])
        service_ms = 55.0 + rng.random() * 35.0
        if chaos:
            service_ms += overhead_range[0] + rng.random() * (overhead_range[1] - overhead_range[0])
        finish = start + service_ms
        worker_free_at[worker] = finish
        latencies.append(finish - arrival)

    duration_ms = max(worker_free_at)
    return SchedulingBenchmarkResult(
        seed=seed,
        mode="chaos" if chaos else "baseline",
        jobs=jobs,
        workers=workers,
        duration_ms=round(duration_ms, 3),
        throughput_per_s=throughput(jobs, duration_ms),
        latency=latency_summary(latencies),
        contention_overhead_ms=overhead_range,
    )
