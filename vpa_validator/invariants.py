"""Runtime invariant monitor evaluated after every virtual event."""

from __future__ import annotations

from typing import Any

from .models import PodPhase, Violation


class InvariantMonitor:
    def __init__(self, world: Any, max_violations: int = 500) -> None:
        self.world = world
        self.max_violations = max_violations
        self.violations: list[Violation] = []
        self.occurrences = 0
        self.checks = 0
        self._seen: set[tuple[str, str | None, str]] = set()
        world.clock.add_listener(self._on_clock_event)

    def _on_clock_event(self, _at_ms: int) -> None:
        self.check_all()

    def add_violation(
        self, code: str, message: str, workload_id: str | None = None, details: dict[str, Any] | None = None
    ) -> None:
        key = (code, workload_id, message)
        self.occurrences += 1
        if key in self._seen:
            return
        self._seen.add(key)
        if len(self.violations) < self.max_violations:
            self.violations.append(
                Violation(code, message, self.world.now_ms(), workload_id, details or {})
            )

    def check_all(self) -> list[Violation]:
        self.checks += 1
        world = self.world

        for workload_id, spec in world.workloads.items():
            recommendation = world.authority.current(workload_id) if world.authority else None
            if recommendation is None:
                self.add_violation(
                    "missing_recommendation",
                    f"workload {workload_id} has no committed recommendation",
                    workload_id,
                )
            else:
                if recommendation.authority_epoch != world.authority.leader_epoch:
                    self.add_violation(
                        "stale_authority_epoch",
                        f"recommendation {recommendation.revision} has authority epoch "
                        f"{recommendation.authority_epoch} != {world.authority.leader_epoch}",
                        workload_id,
                        {"recommendation": recommendation.to_dict()},
                    )
                for container_name in spec.container_names:
                    target = recommendation.targets[container_name]
                    bound = spec.bounds[container_name]
                    if not bound.minimum.fits(target) or not target.fits(bound.maximum):
                        self.add_violation(
                            "recommendation_out_of_bounds",
                            f"{container_name} target {target} outside {bound.to_dict()}",
                            workload_id,
                        )

            pods = [pod for pod in world.pods.values() if pod.workload_id == workload_id]
            for pod in pods:
                container_revisions = {container.revision for container in pod.containers.values()}
                if len(container_revisions) > 1:
                    self.add_violation(
                        "partial_container_update",
                        f"pod {pod.pod_id} has mixed container revisions {sorted(container_revisions)}",
                        workload_id,
                        {"pod": pod.to_dict()},
                    )
                if pod.node_id is None and pod.phase not in (PodPhase.PENDING, PodPhase.TERMINATED):
                    self.add_violation(
                        "pod_without_node",
                        f"pod {pod.pod_id} in phase {pod.phase.value} has no node",
                        workload_id,
                    )

            serving = [
                pod
                for pod in pods
                if pod.serving and pod.ready and pod.phase == PodPhase.RUNNING
            ]
            if len(serving) < spec.replicas:
                self.add_violation(
                    "missing_available_replica",
                    f"workload {workload_id} has {len(serving)} serving pods, need {spec.replicas}",
                    workload_id,
                    {"serving_pods": [pod.pod_id for pod in serving]},
                )

        for node in world.all_nodes():
            if node.allocated.cpu_milli > node.allocatable.cpu_milli:
                self.add_violation(
                    "node_cpu_overcommit",
                    f"node {node.node_id} allocated CPU {node.allocated.cpu_milli} > "
                    f"allocatable {node.allocatable.cpu_milli}",
                    details=node.to_dict(),
                )
            if node.allocated.memory_mib > node.allocatable.memory_mib:
                self.add_violation(
                    "node_memory_overcommit",
                    f"node {node.node_id} allocated memory {node.allocated.memory_mib} > "
                    f"allocatable {node.allocatable.memory_mib}",
                    details=node.to_dict(),
                )

        return self.violations

    @property
    def clean(self) -> bool:
        return not self.violations

    def report(self) -> dict[str, Any]:
        return {
            "clean": self.clean,
            "checks": self.checks,
            "occurrences": self.occurrences,
            "violations": [violation.to_dict() for violation in self.violations],
        }
