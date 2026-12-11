"""Deterministic incident scenarios and end-to-end validation runs."""

from __future__ import annotations

from collections import Counter
from typing import Any

from .authority import RecommendationAuthority
from .config import ValidatorConfig
from .controller import SafeVPAController
from .events import TraceRecorder
from .invariants import InvariantMonitor
from .legacy import run_legacy_race
from .metrics import evaluate_slo, latency_summary
from .performance import run_scheduling_benchmark
from .cluster import World
from .models import (
    Bounds,
    MetricSample,
    PodPhase,
    RecommendationProposal,
    WorkloadSpec,
)
from .quantities import Resources

NODE_COUNT = 8


def _bounds(cpu_min: int, mem_min: int, cpu_max: int, mem_max: int) -> Bounds:
    return Bounds(Resources(cpu_min, mem_min), Resources(cpu_max, mem_max))


MANAGED_DEFINITIONS: list[dict[str, Any]] = [
    {
        "id": "checkout",
        "containers": ("api", "worker"),
        "initial": {"api": (800, 1024), "worker": (400, 512)},
        "bounds": {"api": (100, 128, 6_000, 8_192), "worker": (50, 64, 3_000, 4_096)},
        "mode": "Recreate",
        "priority": 10,
        "metrics": None,
    },
    {
        "id": "cart",
        "containers": ("api",),
        "initial": {"api": (600, 768)},
        "bounds": {"api": (100, 128, 4_000, 4_096)},
        "mode": "Auto",
        "priority": 20,
        "metrics": {"api": (1_200, 1_024)},
    },
    {
        "id": "payment",
        "containers": ("api",),
        "initial": {"api": (700, 1_024)},
        "bounds": {"api": (100, 128, 5_000, 8_192)},
        "mode": "Auto",
        "priority": 15,
        "metrics": {"api": (1_500, 1_800)},
    },
    {
        "id": "order",
        "containers": ("api",),
        "initial": {"api": (500, 768)},
        "bounds": {"api": (100, 128, 4_000, 4_096)},
        "mode": "Recreate",
        "priority": 20,
        "metrics": {"api": (1_100, 1_400)},
    },
    {
        "id": "inventory",
        "containers": ("api",),
        "initial": {"api": (900, 1_536)},
        "bounds": {"api": (100, 256, 6_000, 8_192)},
        "mode": "Auto",
        "priority": 30,
        "metrics": {"api": (1_600, 2_600)},
    },
    {
        "id": "search",
        "containers": ("api",),
        "initial": {"api": (1_200, 2_048)},
        "bounds": {"api": (200, 256, 8_000, 12_288)},
        "mode": "Auto",
        "priority": 30,
        "metrics": {"api": (2_400, 4_000)},
    },
    {
        "id": "profile",
        "containers": ("api",),
        "initial": {"api": (350, 512)},
        "bounds": {"api": (50, 64, 3_000, 4_096)},
        "mode": "Auto",
        "priority": 40,
        "metrics": {"api": (700, 900)},
    },
    {
        "id": "notification",
        "containers": ("api",),
        "initial": {"api": (250, 384)},
        "bounds": {"api": (50, 64, 2_500, 3_072)},
        "mode": "Auto",
        "priority": 40,
        "metrics": {"api": (500, 640)},
    },
    {
        "id": "gateway",
        "containers": ("api",),
        "initial": {"api": (1_000, 1_024)},
        "bounds": {"api": (200, 128, 6_000, 6_144)},
        "mode": "Auto",
        "priority": 25,
        "metrics": {"api": (1_800, 1_600)},
    },
    {
        "id": "ledger",
        "containers": ("api",),
        "initial": {"api": (600, 2_048)},
        "bounds": {"api": (100, 256, 4_000, 12_288)},
        "mode": "Auto",
        "priority": 15,
        "metrics": {"api": (1_000, 3_000)},
    },
    {
        "id": "catalog",
        "containers": ("api",),
        "initial": {"api": (450, 768)},
        "bounds": {"api": (50, 128, 3_500, 4_096)},
        "mode": "Auto",
        "priority": 35,
        "metrics": {"api": (900, 1_200)},
    },
    {
        "id": "report",
        "containers": ("api",),
        "initial": {"api": (800, 2_048)},
        "bounds": {"api": (100, 256, 5_000, 12_288)},
        "mode": "Auto",
        "priority": 45,
        "metrics": {"api": (1_400, 3_200)},
    },
]

UNAFECTED_DEFINITIONS = [
    ("billing-legacy", (500, 1_024)),
    ("analytics-legacy", (700, 2_048)),
    ("edge-cache", (1_200, 4_096)),
    ("monitoring-agent", (200, 256)),
]


def build_demo_cluster(
    config: ValidatorConfig | None = None, trace: TraceRecorder | None = None
) -> tuple[World, RecommendationAuthority, SafeVPAController, InvariantMonitor, dict[str, WorkloadSpec]]:
    config = config or ValidatorConfig()
    trace = trace or TraceRecorder(None)
    world = World(config, trace)
    authority = RecommendationAuthority(config)
    world.authority = authority

    for node_index in range(NODE_COUNT):
        world.add_node(
            f"node-{node_index}",
            Resources(64_000, 262_144),
            epoch=1,
            system_reserved=Resources(4_000, 8_192),
        )

    specs: dict[str, WorkloadSpec] = {}
    for workload_index, definition in enumerate(MANAGED_DEFINITIONS):
        initial = {
            name: Resources(cpu, memory)
            for name, (cpu, memory) in definition["initial"].items()
        }
        bounds = {
            name: _bounds(*values)
            for name, values in definition["bounds"].items()
        }
        spec = WorkloadSpec(
            workload_id=definition["id"],
            namespace="production",
            replicas=2,
            container_names=definition["containers"],
            initial_requests=initial,
            bounds=bounds,
            update_mode=definition["mode"],
            managed=True,
            priority=definition["priority"],
        )
        specs[spec.workload_id] = spec
        world.add_workload(spec)
        for replica in range(spec.replicas):
            node_id = f"node-{(workload_index * 2 + replica) % NODE_COUNT}"
            pod = world.create_pod(
                spec,
                pod_id=f"{spec.workload_id}-{replica}",
                generation=1,
                node_id=node_id,
                targets=initial,
                revision=1,
                container_revision=1,
                phase=PodPhase.RUNNING,
            )
            world.start_pod(pod)
            pod.serving = True
        authority.bootstrap(spec, initial, at_ms=0)

    for workload_index, (workload_id, (cpu, memory)) in enumerate(UNAFECTED_DEFINITIONS):
        initial = {"main": Resources(cpu, memory)}
        bounds = {"main": _bounds(max(50, cpu // 4), max(64, memory // 4), cpu * 8, memory * 4)}
        spec = WorkloadSpec(
            workload_id=workload_id,
            namespace="stable",
            replicas=2,
            container_names=("main",),
            initial_requests=initial,
            bounds=bounds,
            update_mode="Off",
            managed=False,
            priority=200,
        )
        specs[workload_id] = spec
        world.add_workload(spec, unaffected=True)
        for replica in range(spec.replicas):
            node_id = f"node-{(12 + workload_index * 2 + replica) % NODE_COUNT}"
            pod = world.create_pod(
                spec,
                pod_id=f"{workload_id}-{replica}",
                generation=1,
                node_id=node_id,
                targets=initial,
                revision=1,
                container_revision=1,
                phase=PodPhase.RUNNING,
            )
            world.start_pod(pod)
            pod.serving = True
        authority.bootstrap(spec, initial, at_ms=0)

    monitor = InvariantMonitor(world)
    controller = SafeVPAController(world, authority, config)
    return world, authority, controller, monitor, specs


def _sample(
    workload_id: str,
    container: str,
    at_ms: int,
    usage: tuple[int, int],
    cycle: int,
    source_epoch: int = 21,
) -> MetricSample:
    return MetricSample(
        workload_id=workload_id,
        container=container,
        at_ms=at_ms,
        cpu_usage_milli=usage[0],
        memory_usage_mib=usage[1],
        window_id=f"metric-window-{cycle // 10}",
        source_epoch=source_epoch,
    )


def run_safe_chaos(seed: int = 81725, trace: TraceRecorder | None = None) -> dict[str, Any]:
    config = ValidatorConfig(seed=seed)
    trace = trace or TraceRecorder(None)
    world, authority, controller, monitor, specs = build_demo_cluster(config, trace)
    controller.start()
    world.run_for(config.prewarm_ms)

    incident_start = world.now_ms()
    trace.record("incident_started", incident_start_ms=incident_start, seed=seed)
    world.faults.resize_commit_failures["cart"] = 1
    world.faults.scheduling_failures["order"] = 1
    proposal_results: list[dict[str, Any]] = []

    def at(offset_ms: int, callback: Any) -> None:
        world.clock.schedule(offset_ms, callback)

    def bump_node_capacity() -> None:
        node = world.node("node-0")
        node.update_capacity(Resources(96_000, 393_216), epoch=2, at_ms=world.now_ms())
        authority.note_capacity_epoch(2)
        trace.record("node_capacity_updated", node_id="node-0", epoch=2)
        world.set_capacity_baseline()

    def checkout_sample(cycle: int) -> None:
        alternating_high = cycle % 2 == 1
        api_usage = (1_800, 2_048) if alternating_high else (300, 512)
        worker_usage = (800, 1_024) if alternating_high else (150, 256)
        now = world.now_ms()
        world.add_metric(_sample("checkout", "api", now, api_usage, cycle))
        world.add_metric(_sample("checkout", "worker", now, worker_usage, cycle))

    def static_metrics(definition: dict[str, Any], cycle: int) -> None:
        now = world.now_ms()
        for container_name, usage in definition["metrics"].items():
            world.add_metric(_sample(definition["id"], container_name, now, usage, cycle))

    def stale_leader_proposal() -> None:
        spec = specs["checkout"]
        proposal = RecommendationProposal(
            proposal_id=controller.new_proposal_id(),
            workload_id="checkout",
            controller_id="old-vpa-leader",
            leader_epoch=7,
            base_revision=1,
            targets={"api": Resources(500, 768), "worker": Resources(250, 384)},
            metric_window_id="old-lag-window",
            observation_epoch=19,
            capacity_epoch=1,
            submitted_at_ms=world.now_ms(),
            reason="stale-delayed-recommendation",
        )
        result = controller.submit_proposal(proposal, spec)
        proposal_results.append(result.to_dict())

    def controller_a_lower_bound() -> None:
        spec = specs["checkout"]
        proposal = RecommendationProposal(
            proposal_id=controller.new_proposal_id(),
            workload_id="checkout",
            controller_id="vpa-controller-a",
            leader_epoch=authority.leader_epoch,
            base_revision=1,
            targets={"api": Resources(1_024, 1_536), "worker": Resources(512, 768)},
            metric_window_id="current-window-a",
            observation_epoch=21,
            capacity_epoch=2,
            submitted_at_ms=world.now_ms(),
            reason="current-controller-lower-bound-a",
            lower_bounds={"api": Resources(800, 1_024), "worker": Resources(400, 512)},
        )
        result = controller.submit_proposal(proposal, spec)
        proposal_results.append(result.to_dict())

    def controller_b_conflicting_lower_bound() -> None:
        spec = specs["checkout"]
        proposal = RecommendationProposal(
            proposal_id=controller.new_proposal_id(),
            workload_id="checkout",
            controller_id="vpa-controller-b-standby",
            leader_epoch=authority.leader_epoch,
            base_revision=1,
            targets={"api": Resources(640, 768), "worker": Resources(320, 512)},
            metric_window_id="current-window-b",
            observation_epoch=21,
            capacity_epoch=2,
            submitted_at_ms=world.now_ms(),
            reason="different-lower-bound-b",
            lower_bounds={"api": Resources(500, 768), "worker": Resources(250, 384)},
        )
        result = controller.submit_proposal(proposal, spec)
        proposal_results.append(result.to_dict())

    at(0, bump_node_capacity)
    for cycle in range(22):
        at(50 + cycle * config.metric_interval_ms, lambda cycle=cycle: checkout_sample(cycle))
    for definition in MANAGED_DEFINITIONS:
        if definition["metrics"] is None:
            continue
        for cycle in range(10):
            at(300 + cycle * config.metric_interval_ms, lambda definition=definition, cycle=cycle: static_metrics(definition, cycle))
    at(120, stale_leader_proposal)
    at(180, controller_a_lower_bound)
    at(220, controller_b_conflicting_lower_bound)
    for workload_id in [item[0] for item in UNAFECTED_DEFINITIONS]:
        at(1_000, lambda workload_id=workload_id: world.record_health(workload_id, True, "periodic-health"))

    observation_ms = config.incident_ms + config.settle_ms
    step_ms = config.tick_ms
    elapsed = 0
    convergence_ms: float | None = None
    stable_since: int | None = None
    while elapsed < observation_ms:
        world.run_for(step_ms)
        elapsed += step_ms
        world.sample_capacity(reason="convergence-sample")
        if controller.is_converged():
            if stable_since is None:
                stable_since = world.now_ms()
            if convergence_ms is None and world.now_ms() - stable_since >= config.convergence_hold_ms:
                convergence_ms = stable_since - incident_start
        else:
            stable_since = None

    world.run_for(500)
    monitor.check_all()

    capacity_samples = [sample for sample in world.capacity_samples if sample["at_ms"] >= incident_start]
    min_available_ratio = min(sample["min_available_ratio"] for sample in capacity_samples)
    baseline_benchmark = run_scheduling_benchmark(config.seed, chaos=False)
    chaos_benchmark = run_scheduling_benchmark(config.seed, chaos=True)
    checks = evaluate_slo(
        convergence_ms=convergence_ms,
        min_available_ratio=min_available_ratio,
        baseline_throughput=baseline_benchmark.throughput_per_s,
        chaos_throughput=chaos_benchmark.throughput_per_s,
        baseline_p99_ms=baseline_benchmark.latency["p99_ms"],
        chaos_p99_ms=chaos_benchmark.latency["p99_ms"],
        invariant_violations=len(monitor.violations),
        memory_within_budget=all(
            world.memory_budget()[name]["within_budget"]
            for name in ("recommendations", "pod_resources", "wait_queue", "metric_history", "nodes")
        ),
        unaffected_healthy=all(
            item["healthy"]
            and all(item["requests"])
            and item["applied_revisions"] == [1]
            for item in controller.unaffected_report().values()
        ),
    )
    memory_budget = world.memory_budget()
    unaffected = controller.unaffected_report()
    operation_statuses = Counter(operation["status"] for operation in controller.recent_operations)
    rejection_codes = Counter(
        decision.code for decision in authority.recent_decisions() if not decision.accepted
    )
    accepted_proposals = authority.committed_count - len(specs)

    return {
        "name": "safe-vpa-incident-chaos",
        "seed": seed,
        "success": all(check.passed for check in checks) and monitor.clean,
        "incident_start_ms": incident_start,
        "convergence_ms": convergence_ms,
        "checks": [check.to_dict() for check in checks],
        "slo": {
            "capacity": {
                "min_available_ratio": round(min_available_ratio, 6),
                "capacity_drop_ratio": round(1.0 - min_available_ratio, 6),
                "samples": capacity_samples,
            },
            "scheduling_model": {
                "baseline": baseline_benchmark.to_dict(),
                "chaos": chaos_benchmark.to_dict(),
                "throughput_ratio": round(
                    chaos_benchmark.throughput_per_s / baseline_benchmark.throughput_per_s, 4
                ),
                "p99_ratio": round(
                    chaos_benchmark.latency["p99_ms"] / baseline_benchmark.latency["p99_ms"], 4
                ),
            },
            "observed_migration_scheduling": latency_summary(
                [record["latency_ms"] for record in world.scheduling_records]
            ),
        },
        "invariants": monitor.report(),
        "memory": memory_budget,
        "unaffected": unaffected,
        "counts": {
            "workloads": len(specs),
            "managed_workloads": len(MANAGED_DEFINITIONS),
            "unaffected_workloads": len(UNAFECTED_DEFINITIONS),
            "recommendation_commits_total": authority.committed_count,
            "proposal_rejections": authority.rejected_count,
            "accepted_after_bootstrap": accepted_proposals,
            "rejection_codes": dict(rejection_codes),
            "operations_total": len(controller.recent_operations),
            "operation_statuses": dict(operation_statuses),
            "metric_samples": world.history.total_entries(),
            "trace_events": trace.sequence,
            "trace_counts": dict(trace.counts),
            "capacity_samples": len(capacity_samples),
            "scheduling_records": len(world.scheduling_records),
            "health_checks": len(world.health_checks),
        },
        "proposal_results": proposal_results,
        "operations": list(controller.recent_operations),
        "authority_memory": authority.memory_budget(),
        "controller_diagnostics": controller.diagnostics(),
    }


def run_soak(seed: int = 81725, duration_ms: int = 30_000) -> dict[str, Any]:
    config = ValidatorConfig(
        seed=seed + 7,
        tick_ms=25,
        evaluate_ms=100,
        stability_window_ms=300,
        recommendation_cooldown_ms=300,
        max_concurrent_migrations=3,
    )
    trace = TraceRecorder(None, recent_limit=256)
    world = World(config, trace)
    authority = RecommendationAuthority(config)
    world.authority = authority
    for node_index in range(6):
        world.add_node(
            f"soak-node-{node_index}",
            Resources(64_000, 262_144),
            epoch=1,
            system_reserved=Resources(4_000, 8_192),
        )

    soak_specs: list[WorkloadSpec] = []
    for workload_index in range(24):
        workload_id = f"soak-wl-{workload_index:02d}"
        container_names = ("main", "side") if workload_index % 3 == 0 else ("main",)
        initial = {
            name: Resources(300 + (workload_index * 7 + index * 100) % 900, 256 + (workload_index * 13 + index * 128) % 2_048)
            for index, name in enumerate(container_names)
        }
        bounds = {
            name: _bounds(50, 64, 6_000, 8_192)
            for name in container_names
        }
        spec = WorkloadSpec(
            workload_id=workload_id,
            namespace="soak",
            replicas=2,
            container_names=container_names,
            initial_requests=initial,
            bounds=bounds,
            update_mode="Recreate" if workload_index % 4 == 0 else "Auto",
            managed=True,
            priority=100 + workload_index,
        )
        soak_specs.append(spec)
        world.add_workload(spec)
        for replica in range(2):
            node_id = f"soak-node-{(workload_index + replica) % 6}"
            pod = world.create_pod(
                spec,
                pod_id=f"{workload_id}-{replica}",
                node_id=node_id,
                targets=initial,
                revision=1,
                container_revision=1,
                phase=PodPhase.RUNNING,
            )
            world.start_pod(pod)
            pod.serving = True
        authority.bootstrap(spec, initial, at_ms=0)

    monitor = InvariantMonitor(world)
    controller = SafeVPAController(world, authority, config)
    controller.start()
    world.run_for(500)
    feed_end = world.now_ms() + duration_ms - 5_000
    cycle = 0

    def feed_metrics() -> None:
        nonlocal cycle
        now = world.now_ms()
        for workload_index, spec in enumerate(soak_specs):
            for container_index, container_name in enumerate(spec.container_names):
                cpu_usage = 200 + (cycle * 37 + workload_index * 101 + container_index * 53) % 1_800
                memory_usage = 256 + (cycle * 53 + workload_index * 17 + container_index * 97) % 3_000
                world.add_metric(
                    MetricSample(
                        workload_id=spec.workload_id,
                        container=container_name,
                        at_ms=now,
                        cpu_usage_milli=cpu_usage,
                        memory_usage_mib=memory_usage,
                        window_id=f"soak-window-{cycle // 10}",
                        source_epoch=40 + cycle // 10,
                    )
                )
        cycle += 1
        if world.now_ms() < feed_end:
            world.clock.schedule(50, feed_metrics)

    world.clock.schedule(100, feed_metrics)
    world.run_for(duration_ms)
    world.run_for(5_000)
    monitor.check_all()
    memory = world.memory_budget()
    memory_within = all(
        memory[name]["within_budget"]
        for name in ("recommendations", "pod_resources", "wait_queue", "metric_history", "nodes")
    )
    converged = controller.is_converged()
    return {
        "name": "bounded-memory-soak",
        "seed": seed + 7,
        "success": monitor.clean and memory_within and converged,
        "duration_ms": world.now_ms(),
        "converged": converged,
        "invariants": monitor.report(),
        "memory": memory,
        "controller": controller.memory_budget(),
        "controller_diagnostics": controller.diagnostics(),
        "node_states": [node.to_dict() for node in world.all_nodes()],
        "trace_recent_all": list(trace.recent),
        "counts": {
            "workloads": len(soak_specs),
            "metric_cycles": cycle,
            "metric_samples": world.history.total_entries(),
            "operations": len(controller.recent_operations),
            "operation_statuses": dict(Counter(op["status"] for op in controller.recent_operations)),
            "trace_events": trace.sequence,
            "trace_counts": dict(trace.counts),
        },
        "recent_trace": trace.recent_events(40),
    }


def run_legacy_reproduction() -> dict[str, Any]:
    return run_legacy_race().to_dict()
