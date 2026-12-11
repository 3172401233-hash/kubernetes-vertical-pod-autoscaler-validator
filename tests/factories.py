"""Shared deterministic test factories."""

from __future__ import annotations

from types import SimpleNamespace

from vpa_validator.authority import RecommendationAuthority
from vpa_validator.cluster import World
from vpa_validator.config import ValidatorConfig
from vpa_validator.controller import SafeVPAController
from vpa_validator.events import TraceRecorder
from vpa_validator.invariants import InvariantMonitor
from vpa_validator.models import Bounds, PodPhase, RecommendationProposal, WorkloadSpec
from vpa_validator.quantities import Resources


def make_spec(
    workload_id: str = "wl",
    *,
    replicas: int = 1,
    container_names: tuple[str, ...] = ("api",),
    initial: dict[str, Resources] | None = None,
    bounds: dict[str, Bounds] | None = None,
    update_mode: str = "Auto",
    priority: int = 100,
) -> WorkloadSpec:
    initial = initial or {name: Resources(500, 512) for name in container_names}
    bounds = bounds or {
        name: Bounds(Resources(50, 64), Resources(20_000, 20_000))
        for name in container_names
    }
    return WorkloadSpec(
        workload_id=workload_id,
        namespace="test",
        replicas=replicas,
        container_names=container_names,
        initial_requests=initial,
        bounds=bounds,
        update_mode=update_mode,
        managed=True,
        priority=priority,
    )


def make_cluster(
    *,
    spec: WorkloadSpec | None = None,
    seed: int = 1,
    node_count: int = 2,
    node_cpu: int = 100_000,
    node_memory: int = 100_000,
    attach_monitor: bool = True,
    **config_overrides: object,
) -> SimpleNamespace:
    config_kwargs: dict[str, object] = {
        "seed": seed,
        "tick_ms": 25,
        "evaluate_ms": 100,
        "stability_window_ms": 250,
        "recommendation_cooldown_ms": 200,
        "retry_backoff_ms": 50,
    }
    config_kwargs.update(config_overrides)
    config = ValidatorConfig(**config_kwargs)  # type: ignore[arg-type]
    trace = TraceRecorder(None, recent_limit=256)
    world = World(config, trace)
    authority = RecommendationAuthority(config)
    world.authority = authority

    for node_index in range(node_count):
        world.add_node(
            f"node-{node_index}",
            Resources(node_cpu, node_memory),
            epoch=1,
            system_reserved=Resources(1_000, 1_024),
        )

    spec = spec or make_spec()
    world.add_workload(spec)
    for replica in range(spec.replicas):
        pod = world.create_pod(
            spec,
            pod_id=f"{spec.workload_id}-pod-{replica}",
            generation=1,
            node_id=f"node-{replica % node_count}",
            targets=spec.initial_requests,
            revision=1,
            container_revision=1,
            phase=PodPhase.RUNNING,
        )
        world.start_pod(pod)
        pod.serving = True
    authority.bootstrap(spec, spec.initial_requests, at_ms=0)

    monitor = InvariantMonitor(world) if attach_monitor else None
    controller = SafeVPAController(world, authority, config)
    return SimpleNamespace(
        config=config,
        trace=trace,
        world=world,
        authority=authority,
        controller=controller,
        monitor=monitor,
        spec=spec,
    )


def make_proposal(
    cluster: SimpleNamespace,
    targets: dict[str, Resources],
    *,
    controller_id: str = "test-controller",
    leader_epoch: int | None = None,
    base_revision: int | None = None,
    observation_epoch: int = 20,
    capacity_epoch: int = 1,
    reason: str = "test",
) -> RecommendationProposal:
    authority = cluster.authority
    current = authority.current(cluster.spec.workload_id)
    return RecommendationProposal(
        proposal_id=cluster.controller.new_proposal_id(),
        workload_id=cluster.spec.workload_id,
        controller_id=controller_id,
        leader_epoch=authority.leader_epoch if leader_epoch is None else leader_epoch,
        base_revision=current.revision if base_revision is None else base_revision,
        targets=targets,
        metric_window_id="test-window",
        observation_epoch=observation_epoch,
        capacity_epoch=capacity_epoch,
        submitted_at_ms=cluster.world.now_ms(),
        reason=reason,
    )
