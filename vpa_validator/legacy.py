"""Deterministic legacy controller that reproduces the reported races."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from .cluster import World
from .config import ValidatorConfig
from .events import TraceRecorder
from .invariants import InvariantMonitor
from .models import Bounds, Recommendation, WorkloadSpec
from .quantities import Resources


@dataclass
class LegacyIncidentReport:
    reproduced: bool
    stale_capacity_overwrites: int
    conflicting_lower_bound_submissions: int
    partial_resize_events: int
    unprotected_evictions: int
    oscillation_commits: int
    replacement_pods_created: int
    invariant_violations: int
    violation_codes: list[str] = field(default_factory=list)
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _build_legacy_world(seed: int = 81726) -> tuple[World, InvariantMonitor, WorkloadSpec]:
    config = ValidatorConfig(seed=seed)
    trace = TraceRecorder(None, recent_limit=256)
    world = World(config, trace)
    monitor = InvariantMonitor(world)

    world.add_node("node-old", Resources(8_000, 32_768), epoch=1, system_reserved=Resources(800, 1_024))
    world.add_node("node-new", Resources(16_000, 65_536), epoch=1, system_reserved=Resources(1_200, 2_048))
    spec = WorkloadSpec(
        workload_id="checkout",
        namespace="shop",
        replicas=2,
        container_names=("api", "worker"),
        initial_requests={"api": Resources(800, 1_024), "worker": Resources(400, 512)},
        bounds={
            "api": Bounds(
                Resources(100, 128), Resources(8_000, 8_192)
            ),
            "worker": Bounds(
                Resources(50, 64), Resources(4_000, 4_096)
            ),
        },
        update_mode="Auto",
        priority=10,
    )
    world.add_workload(spec)
    for index, node_id in enumerate(("node-old", "node-new")):
        pod = world.create_pod(
            spec,
            pod_id=f"checkout-{index}",
            node_id=node_id,
            targets=spec.initial_requests,
            revision=1,
            container_revision=1,
            phase="Running",
        )
        world.start_pod(pod)
        pod.serving = True
    return world, monitor, spec


def run_legacy_race() -> LegacyIncidentReport:
    world, monitor, spec = _build_legacy_world()
    clock = world.clock
    state: dict[str, Any] = {
        "stale": 0,
        "bounds": 0,
        "partial": 0,
        "evictions": 0,
        "oscillations": 0,
        "replacements": 0,
        "last_revision": 1,
    }
    legacy_recs: dict[str, Recommendation] = {}
    partial_details: list[dict[str, Any]] = []

    def commit_legacy(
        at_ms: int,
        controller: str,
        epoch: int,
        capacity_epoch: int,
        observation_epoch: int,
        targets: dict[str, Resources],
        reason: str,
    ) -> Recommendation:
        state["last_revision"] += 1
        recommendation = Recommendation(
            workload_id=spec.workload_id,
            revision=state["last_revision"],
            authority_epoch=epoch,
            targets=targets,
            controller_id=controller,
            metric_window_id=f"legacy-window-{at_ms}",
            observation_epoch=observation_epoch,
            capacity_epoch=capacity_epoch,
            base_revision=state["last_revision"] - 1,
            committed_at_ms=at_ms,
            reason=reason,
        )
        legacy_recs[spec.workload_id] = recommendation
        world.trace.record(
            "legacy_last_write_commit",
            at_ms=at_ms,
            controller=controller,
            revision=recommendation.revision,
            authority_epoch=epoch,
            capacity_epoch=capacity_epoch,
            observation_epoch=observation_epoch,
            targets={name: value.to_dict() for name, value in targets.items()},
        )
        return recommendation

    def schedule_at(at_ms: int, callback: Any) -> None:
        clock.schedule_at(at_ms, callback)

    def node_capacity_change() -> None:
        world.node("node-old").update_capacity(Resources(24_000, 98_304), epoch=2, at_ms=100)
        state["stale"] += 1
        world.trace.record("node_capacity_epoch_bumped", node="node-old", epoch=2)

    def stale_recommendation() -> None:
        commit_legacy(
            150,
            "old-vpa-leader",
            epoch=6,
            capacity_epoch=1,
            observation_epoch=19,
            targets={"api": Resources(500, 768), "worker": Resources(250, 384)},
            reason="delayed-lag-metric",
        )

    def controller_lower_bounds() -> None:
        commit_legacy(
            200,
            "vpa-controller-a",
            epoch=8,
            capacity_epoch=2,
            observation_epoch=21,
            targets={"api": Resources(1_200, 1_536), "worker": Resources(600, 768)},
            reason="lower-bound-a",
        )
        state["bounds"] += 1

    def stale_controller_lower_bound() -> None:
        commit_legacy(
            250,
            "vpa-controller-b-stale",
            epoch=7,
            capacity_epoch=1,
            observation_epoch=20,
            targets={"api": Resources(700, 768), "worker": Resources(300, 512)},
            reason="different-lower-bound-b",
        )
        state["bounds"] += 1

    def partial_resize() -> None:
        pod = world.pods["checkout-0"]
        targets = {"api": Resources(900, 1_280), "worker": Resources(450, 640)}
        try:
            world.apply_sequential_resize(pod, targets, fail_container="worker", revision=7)
        except Exception as exc:
            state["partial"] += 1
            detail = {
                "pod_id": pod.pod_id,
                "error": str(exc),
                "container_requests": {
                    name: container.request.to_dict() for name, container in pod.containers.items()
                },
                "container_revisions": {
                    name: container.revision for name, container in pod.containers.items()
                },
            }
            partial_details.append(detail)
            world.trace.record("legacy_partial_resize", **detail)

    def unprotected_eviction() -> None:
        pod = world.pods["checkout-1"]
        world.begin_termination(pod)
        state["evictions"] += 1
        world.trace.record("legacy_evict_without_replacement", pod_id=pod.pod_id)
        clock.schedule(120, lambda: world.remove_pod("checkout-1"))

    def oscillation_cycle(cycle: int) -> None:
        low = cycle % 2 == 0
        targets = (
            {"api": Resources(450, 640), "worker": Resources(220, 384)}
            if low
            else {"api": Resources(2_100, 2_816), "worker": Resources(900, 1_024)}
        )
        commit_legacy(
            700 + cycle * 110,
            "high-frequency-recommender",
            epoch=8,
            capacity_epoch=2,
            observation_epoch=30 + cycle,
            targets=targets,
            reason="oscillating-lag-metric",
        )
        state["oscillations"] += 1

        serving = [pod for pod in world.pods.values() if pod.workload_id == spec.workload_id and pod.serving]
        if serving:
            old_pod = serving[0]
            world.begin_termination(old_pod)
            state["evictions"] += 1
            old_id = old_pod.pod_id
            clock.schedule(90, lambda pod_id=old_id: world.remove_pod(pod_id))

        replacement = world.create_pod(
            spec,
            pod_id=f"legacy-rebuild-{cycle:02d}",
            node_id=None,
            targets=targets,
            revision=state["last_revision"],
            container_revision=state["last_revision"],
            phase="Pending",
        )
        state["replacements"] += 1
        clock.schedule(80, lambda pod=replacement: world.place_pod(pod, "node-new", latency_ms=120))
        def make_serving(pod: Any = replacement) -> None:
            world.start_pod(pod)
            pod.serving = True

        clock.schedule(260, make_serving)

    schedule_at(100, node_capacity_change)
    schedule_at(150, stale_recommendation)
    schedule_at(200, controller_lower_bounds)
    schedule_at(250, stale_controller_lower_bound)
    schedule_at(350, partial_resize)
    schedule_at(500, unprotected_eviction)
    for cycle in range(8):
        schedule_at(700 + cycle * 110, lambda cycle=cycle: oscillation_cycle(cycle))

    world.run_for(1_800)
    monitor.check_all()
    violation_codes = sorted({violation.code for violation in monitor.violations})
    reproduced = (
        state["stale"] >= 1
        and state["bounds"] >= 2
        and state["partial"] >= 1
        and state["evictions"] >= 2
        and state["oscillations"] >= 6
        and any(code in violation_codes for code in ("partial_container_update", "missing_available_replica"))
    )
    return LegacyIncidentReport(
        reproduced=reproduced,
        stale_capacity_overwrites=state["stale"],
        conflicting_lower_bound_submissions=state["bounds"],
        partial_resize_events=state["partial"],
        unprotected_evictions=state["evictions"],
        oscillation_commits=state["oscillations"],
        replacement_pods_created=state["replacements"],
        invariant_violations=len(monitor.violations),
        violation_codes=violation_codes,
        details={
            "partial_resize": partial_details,
            "monitor_occurrences": monitor.occurrences,
            "monitor_checks": monitor.checks,
            "final_recommendation": legacy_recs[spec.workload_id].to_dict(),
            "monitor_violations": [violation.to_dict() for violation in monitor.violations[:20]],
        },
    )
