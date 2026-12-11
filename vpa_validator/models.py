"""Immutable-ish domain records for the VPA consistency simulation."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from .quantities import Resources, resources_by_name


class PodPhase(str, Enum):
    PENDING = "Pending"
    SCHEDULING = "Scheduling"
    RUNNING = "Running"
    TERMINATING = "Terminating"
    TERMINATED = "Terminated"


class ContainerState(str, Enum):
    PENDING = "Pending"
    RUNNING = "Running"
    FAILED = "Failed"
    TERMINATED = "Terminated"


class OperationKind(str, Enum):
    IN_PLACE_RESIZE = "in_place_resize"
    RECREATE_MIGRATION = "recreate_migration"
    EVICTION_MIGRATION = "eviction_migration"


class OperationStatus(str, Enum):
    QUEUED = "queued"
    PREPARING = "preparing"
    SCHEDULING = "scheduling"
    WARMING = "warming"
    COMMITTING = "committing"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"
    CANCELLED = "cancelled"


@dataclass(frozen=True)
class Bounds:
    minimum: Resources
    maximum: Resources

    def __post_init__(self) -> None:
        if not self.minimum.fits(self.maximum):
            raise ValueError("resource minimum must be <= maximum")

    def clamp(self, value: Resources) -> Resources:
        return value.clamp(self.minimum, self.maximum)

    def to_dict(self) -> dict[str, dict[str, int]]:
        return {"min": self.minimum.to_dict(), "max": self.maximum.to_dict()}


@dataclass(frozen=True)
class WorkloadSpec:
    workload_id: str
    namespace: str
    replicas: int
    container_names: tuple[str, ...]
    initial_requests: dict[str, Resources]
    bounds: dict[str, Bounds]
    update_mode: str = "Auto"
    managed: bool = True
    priority: int = 100

    def __post_init__(self) -> None:
        if self.replicas < 1:
            raise ValueError("workload replicas must be positive")
        if set(self.container_names) != set(self.initial_requests):
            raise ValueError("initial requests must cover every container")
        if set(self.container_names) != set(self.bounds):
            raise ValueError("bounds must cover every container")

    def initial_total(self) -> Resources:
        return Resources.sum(self.initial_requests[name] for name in self.container_names) * self.replicas

    def to_dict(self) -> dict[str, Any]:
        return {
            "workload_id": self.workload_id,
            "namespace": self.namespace,
            "replicas": self.replicas,
            "container_names": list(self.container_names),
            "initial_requests": resources_by_name(self.initial_requests),
            "bounds": {name: bound.to_dict() for name, bound in self.bounds.items()},
            "update_mode": self.update_mode,
            "managed": self.managed,
            "priority": self.priority,
        }


@dataclass
class MetricSample:
    workload_id: str
    container: str
    at_ms: int
    cpu_usage_milli: int
    memory_usage_mib: int
    window_id: str
    source_epoch: int
    sequence: int = 0

    @property
    def usage(self) -> Resources:
        return Resources(self.cpu_usage_milli, self.memory_usage_mib)

    def to_dict(self) -> dict[str, Any]:
        return {
            "sequence": self.sequence,
            "workload_id": self.workload_id,
            "container": self.container,
            "at_ms": self.at_ms,
            "cpu_usage_milli": self.cpu_usage_milli,
            "memory_usage_mib": self.memory_usage_mib,
            "window_id": self.window_id,
            "source_epoch": self.source_epoch,
        }


@dataclass(frozen=True)
class Recommendation:
    workload_id: str
    revision: int
    authority_epoch: int
    targets: dict[str, Resources]
    controller_id: str
    metric_window_id: str
    observation_epoch: int
    capacity_epoch: int
    base_revision: int
    committed_at_ms: int
    reason: str = "reconcile"

    def fingerprint(self) -> str:
        parts = [self.workload_id, str(self.revision), str(self.authority_epoch)]
        for name in sorted(self.targets):
            value = self.targets[name]
            parts.append(f"{name}:{value.cpu_milli}:{value.memory_mib}")
        return "|".join(parts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "workload_id": self.workload_id,
            "revision": self.revision,
            "authority_epoch": self.authority_epoch,
            "targets": resources_by_name(self.targets),
            "controller_id": self.controller_id,
            "metric_window_id": self.metric_window_id,
            "observation_epoch": self.observation_epoch,
            "capacity_epoch": self.capacity_epoch,
            "base_revision": self.base_revision,
            "committed_at_ms": self.committed_at_ms,
            "reason": self.reason,
            "fingerprint": self.fingerprint(),
        }


@dataclass
class RecommendationProposal:
    proposal_id: str
    workload_id: str
    controller_id: str
    leader_epoch: int
    base_revision: int
    targets: dict[str, Resources]
    metric_window_id: str
    observation_epoch: int
    capacity_epoch: int
    submitted_at_ms: int
    reason: str = "controller-proposal"
    lower_bounds: dict[str, Resources] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "proposal_id": self.proposal_id,
            "workload_id": self.workload_id,
            "controller_id": self.controller_id,
            "leader_epoch": self.leader_epoch,
            "base_revision": self.base_revision,
            "targets": resources_by_name(self.targets),
            "metric_window_id": self.metric_window_id,
            "observation_epoch": self.observation_epoch,
            "capacity_epoch": self.capacity_epoch,
            "submitted_at_ms": self.submitted_at_ms,
            "reason": self.reason,
            "lower_bounds": resources_by_name(self.lower_bounds),
        }


@dataclass
class ContainerRuntime:
    name: str
    request: Resources
    state: ContainerState = ContainerState.PENDING
    restart_count: int = 0
    revision: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "request": self.request.to_dict(),
            "state": self.state.value,
            "restart_count": self.restart_count,
            "revision": self.revision,
        }


@dataclass
class Pod:
    pod_id: str
    workload_id: str
    pod_generation: int
    containers: dict[str, ContainerRuntime]
    created_at_ms: int
    node_id: str | None = None
    phase: PodPhase = PodPhase.PENDING
    scheduled_at_ms: int | None = None
    ready_at_ms: int | None = None
    terminated_at_ms: int | None = None
    ready: bool = False
    serving: bool = False
    applied_revision: int = 0
    desired_revision: int = 0
    operation_id: str | None = None
    replacement_for: str | None = None
    fault_attempt: int = 0
    reserved_requests: Resources | None = None

    @property
    def requests(self) -> dict[str, Resources]:
        return {name: container.request for name, container in self.containers.items()}

    def total_requests(self) -> Resources:
        return Resources.sum(container.request for container in self.containers.values())

    def set_all_requests(self, targets: dict[str, Resources]) -> None:
        for name, target in targets.items():
            if name not in self.containers:
                raise KeyError(f"pod {self.pod_id} has no container {name}")
            self.containers[name].request = target

    def requests_match(self, targets: dict[str, Resources]) -> bool:
        return all(
            name in self.containers and self.containers[name].request == target
            for name, target in targets.items()
        ) and set(targets) == set(self.containers)

    def is_active(self) -> bool:
        return self.phase not in (PodPhase.TERMINATING, PodPhase.TERMINATED)

    def to_dict(self) -> dict[str, Any]:
        return {
            "pod_id": self.pod_id,
            "workload_id": self.workload_id,
            "pod_generation": self.pod_generation,
            "node_id": self.node_id,
            "phase": self.phase.value,
            "created_at_ms": self.created_at_ms,
            "scheduled_at_ms": self.scheduled_at_ms,
            "ready_at_ms": self.ready_at_ms,
            "terminated_at_ms": self.terminated_at_ms,
            "ready": self.ready,
            "serving": self.serving,
            "applied_revision": self.applied_revision,
            "desired_revision": self.desired_revision,
            "operation_id": self.operation_id,
            "replacement_for": self.replacement_for,
            "reserved_requests": self.reserved_requests.to_dict() if self.reserved_requests else None,
            "containers": [container.to_dict() for container in self.containers.values()],
            "total_requests": self.total_requests().to_dict(),
        }


@dataclass
class Node:
    node_id: str
    capacity: Resources
    system_reserved: Resources
    epoch: int
    updated_at_ms: int
    allocated: Resources = field(default_factory=Resources)

    @property
    def allocatable(self) -> Resources:
        return self.capacity - self.system_reserved

    def available(self) -> Resources:
        return self.allocatable - self.allocated

    def can_fit(self, request: Resources) -> bool:
        return request.fits(self.available())

    def reserve(self, request: Resources) -> None:
        if not request.fits(self.available()):
            raise ValueError(
                f"node {self.node_id}: reservation {request} exceeds available {self.available()}"
            )
        self.allocated += request

    def release(self, request: Resources) -> None:
        self.allocated -= request
        if self.allocated.cpu_milli < 0 or self.allocated.memory_mib < 0:
            raise RuntimeError(f"node {self.node_id}: released more than allocated")

    def apply_delta(self, cpu_delta_milli: int, memory_delta_mib: int) -> None:
        new_cpu = self.allocated.cpu_milli + cpu_delta_milli
        new_memory = self.allocated.memory_mib + memory_delta_mib
        if new_cpu < 0 or new_memory < 0:
            raise RuntimeError(f"node {self.node_id}: signed allocation delta exceeds reservation")
        self.allocated = Resources(new_cpu, new_memory)

    def update_capacity(self, capacity: Resources, epoch: int, at_ms: int) -> None:
        if epoch <= self.epoch:
            raise ValueError(f"node {self.node_id}: stale capacity epoch {epoch} <= {self.epoch}")
        self.capacity = capacity
        self.epoch = epoch
        self.updated_at_ms = at_ms

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "capacity": self.capacity.to_dict(),
            "system_reserved": self.system_reserved.to_dict(),
            "allocatable": self.allocatable.to_dict(),
            "allocated": self.allocated.to_dict(),
            "available": self.available().to_dict(),
            "epoch": self.epoch,
            "updated_at_ms": self.updated_at_ms,
        }


@dataclass
class QueueEntry:
    workload_id: str
    revision: int
    enqueued_at_ms: int
    priority: int
    reason: str
    attempts: int = 0
    coalesced: int = 0

    def queue_priority(self) -> tuple[int, int, int]:
        return (self.priority, self.enqueued_at_ms, self.workload_id.__hash__() % 1_000_000)


@dataclass
class Operation:
    operation_id: str
    workload_id: str
    revision: int
    kind: OperationKind
    created_at_ms: int
    status: OperationStatus = OperationStatus.QUEUED
    pod_id: str | None = None
    replacement_pod_id: str | None = None
    node_id: str | None = None
    attempts: int = 0
    error: str | None = None
    updated_at_ms: int = 0
    timeline: list[dict[str, Any]] = field(default_factory=list)

    def add_event(self, at_ms: int, event: str, **details: Any) -> None:
        self.status = OperationStatus(event) if event in {status.value for status in OperationStatus} else self.status
        self.updated_at_ms = at_ms
        self.timeline.append({"at_ms": at_ms, "event": event, **details})
        if len(self.timeline) > 24:
            self.timeline = self.timeline[-24:]

    def to_dict(self) -> dict[str, Any]:
        return {
            "operation_id": self.operation_id,
            "workload_id": self.workload_id,
            "revision": self.revision,
            "kind": self.kind.value,
            "created_at_ms": self.created_at_ms,
            "status": self.status.value,
            "pod_id": self.pod_id,
            "replacement_pod_id": self.replacement_pod_id,
            "node_id": self.node_id,
            "attempts": self.attempts,
            "error": self.error,
            "updated_at_ms": self.updated_at_ms,
            "timeline": self.timeline,
        }


@dataclass(frozen=True)
class Violation:
    code: str
    message: str
    at_ms: int
    workload_id: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "at_ms": self.at_ms,
            "workload_id": self.workload_id,
            "details": self.details,
        }
