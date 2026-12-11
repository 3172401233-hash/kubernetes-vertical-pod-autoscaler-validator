"""Top-level deterministic acceptance report."""

from __future__ import annotations

from typing import Any

from .events import TraceRecorder
from .metrics import Check
from .scenario import run_legacy_reproduction, run_safe_chaos, run_soak


def run_acceptance(seed: int = 81725, trace: TraceRecorder | None = None) -> dict[str, Any]:
    chaos = run_safe_chaos(seed=seed, trace=trace)
    legacy = run_legacy_reproduction()
    soak = run_soak(seed=seed)

    extra_checks = [
        Check(
            name="legacy_incident_reproduces_all_failure_classes",
            passed=bool(legacy["reproduced"]),
            observed={
                "stale_capacity_overwrites": legacy["stale_capacity_overwrites"],
                "conflicting_lower_bound_submissions": legacy["conflicting_lower_bound_submissions"],
                "partial_resize_events": legacy["partial_resize_events"],
                "unprotected_evictions": legacy["unprotected_evictions"],
                "oscillation_commits": legacy["oscillation_commits"],
                "violation_codes": legacy["violation_codes"],
            },
            target="stale writes, CAS conflicts, partial resize, eviction gap, oscillation",
        ),
        Check(
            name="soak_remains_bounded_and_converged",
            passed=bool(soak["success"]),
            observed={
                "duration_ms": soak["duration_ms"],
                "metric_samples": soak["counts"]["metric_samples"],
                "operations": soak["counts"]["operations"],
                "invariant_violations": len(soak["invariants"]["violations"]),
                "converged": soak["converged"],
            },
            target="all memory caps, zero invariants, final convergence",
        ),
    ]

    checks = list(chaos["checks"]) + [check.to_dict() for check in extra_checks]
    success = all(bool(check["pass"]) for check in checks)
    return {
        "success": success,
        "seed": seed,
        "generator": "kubernetes-vertical-pod-autoscaler-validator",
        "version": "1.0.0",
        "checks": {check["name"]: check for check in checks},
        "chaos": chaos,
        "legacy": legacy,
        "soak": soak,
    }
