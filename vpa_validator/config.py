"""Configuration and acceptance thresholds."""

from __future__ import annotations

from dataclasses import dataclass, field


CONVERGENCE_DEADLINE_MS = 5_000
MAX_CAPACITY_DROP_RATIO = 0.10
MIN_THROUGHPUT_RATIO = 0.80
MAX_P99_INCREASE_RATIO = 0.15


@dataclass(frozen=True)
class ValidatorConfig:
    seed: int = 81725
    tick_ms: int = 25
    evaluate_ms: int = 100
    prewarm_ms: int = 1_500
    incident_ms: int = 2_200
    settle_ms: int = 3_200
    convergence_hold_ms: int = 400
    stability_window_ms: int = 500
    recommendation_cooldown_ms: int = 700
    retry_backoff_ms: int = 180
    max_operation_attempts: int = 3
    max_concurrent_migrations: int = 2
    resize_prepare_ms: int = 70
    resize_commit_ms: int = 30
    schedule_latency_base_ms: int = 55
    schedule_latency_jitter_ms: int = 35
    pod_warm_ms: int = 240
    termination_grace_ms: int = 120
    metric_window_ms: int = 1_000
    metric_interval_ms: int = 100
    history_max_per_workload: int = 240
    memory_limits: dict[str, dict[str, int]] = field(
        default_factory=lambda: {
            "recommendations": {"max_entries": 128, "max_bytes": 8 * 1024 * 1024},
            "pod_resources": {"max_entries": 512, "max_bytes": 16 * 1024 * 1024},
            "wait_queue": {"max_entries": 64, "max_bytes": 1024 * 1024},
            "metric_history": {"max_entries": 20_000, "max_bytes": 32 * 1024 * 1024},
            "recent_events": {"max_entries": 500, "max_bytes": 4 * 1024 * 1024},
        }
    )

    @property
    def convergence_deadline_ms(self) -> int:
        return CONVERGENCE_DEADLINE_MS
