"""In-process Kubernetes-like cluster state and atomic resource operations."""

from __future__ import annotations

import random
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from .bounded import BoundedDict, BoundedHistory, BoundedOrderedQueue
from .clock import VirtualClock
from .config import ValidatorConfig
from .errors import ResizeTransactionError, SchedulingError
from .events import TraceRecorder
from .models import (
    ContainerRuntime,
    ContainerState,
    Node,
    Pod,
    PodPhase,
    WorkloadSpec,
)
from .quantities import Resources


@dataclass
class FaultPlan:
    resize_commit_failures: dict[str, int] = field(default_factory=dict)
    scheduling_failures: dict[str, int] = field(default_factory=dict)
    sequential_container_failures: dict[str, str] = field(default_factory=dict)

    def consume(self, kind: str, key: str) -> bool:
        table = getattr(self, kind)
        remaining = table.get(key, 0)
        if remaining > 0:
            table[key] = remaining - 1
            return True
        return False


@dataclass
class ResizeTransaction:
    pod: Pod
    targets: dict[str, Resources]
    delta: tuple[int, int]
    node: Node
    operation_id: str
    prepared_at_ms: int

    def commit(self, fault: bool = False) -> None:
        if fault:
            raise ResizeTransactionError(
                f"resize transaction {self.operation_id} failed at kubelet batch commit"
            )
        cpu_delta, memory_delta = self.delta
        positive_delta = Resources(max(0, cpu_delta), max(0, memory_delta))
        if not positive_delta.fits(self.node.available()):
            raise ResizeTransactionError(
                f"resize transaction {self.operation_id}: capacity changed before commit"
            )
        self.node.apply_delta(cpu_delta, memory_delta)
        self.pod.set_all_requests(self.targets)
        self.pod.reserved_requests = Resources.sum(self.targets[name] for name in self.targets)

    def rollback(self) -> None:
        # The transaction never mutates Pod requests or node accounting until
        # commit; rollback is therefore a no-op state transition plus audit.
        return None


class World:
    def __init__(self, config: ValidatorConfig, trace: TraceRecorder) -> None:
        self.config = config
        self.clock = VirtualClock()
        trace.clock = self.clock
        self.trace = trace
        self.rng = random.Random(config.seed)
        limits = config.memory_limits
        self.nodes = BoundedDict[Node]("nodes", 64, 16 * 1024 * 1024)
        self.pods = BoundedDict[Pod]("pod_resources", limits["pod_resources"]["max_entries"], limits["pod_resources"]["max_bytes"])
        self.history = BoundedHistory(
            "metric_history",
            limits["metric_history"]["max_entries"],
            limits["metric_history"]["max_bytes"],
            config.history_max_per_workload,
        )
        self.queue = BoundedOrderedQueue(
            "wait_queue", limits["wait_queue"]["max_entries"], limits["wait_queue"]["max_bytes"]
        )
        self.workloads: dict[str, WorkloadSpec] = {}
        self.unaffected_ids: set[str] = set()
        self.faults = FaultPlan()
        self.counters: dict[str, int] = {}
        self.capacity_samples: deque[dict[str, Any]] = deque(maxlen=4_096)
        self.scheduling_records: deque[dict[str, Any]] = deque(maxlen=4_096)
        self.health_checks: deque[dict[str, Any]] = deque(maxlen=4_096)
        self.capacity_baseline: Resources | None = None
        self.monitor: Any = None
        self.authority: Any = None

    def now_ms(self) -> int:
        return self.clock.now_ms

    def new_id(self, prefix: str) -> str:
        self.counters[prefix] = self.counters.get(prefix, 0) + 1
        return f"{prefix}-{self.counters[prefix]:04d}"

    def add_workload(self, spec: WorkloadSpec, *, unaffected: bool = False) -> None:
        self.workloads[spec.workload_id] = spec
        if unaffected or not spec.managed:
            self.unaffected_ids.add(spec.workload_id)

    def add_node(self, node_id: str, capacity: Resources, epoch: int = 1, system_reserved: Resources | None = None) -> Node:
        node = Node(
            node_id=node_id,
            capacity=capacity,
            system_reserved=system_reserved or Resources(1_500, 2_048),
            epoch=epoch,
            updated_at_ms=self.now_ms(),
        )
        self.nodes[node_id] = node
        return node

    def node(self, node_id: str) -> Node:
        return self.nodes[node_id]

    def all_nodes(self) -> list[Node]:
        return list(self.nodes.values())

    def add_metric(self, sample: Any) -> None:
        if sample.sequence == 0:
            self.counters["metric"] = self.counters.get("metric", 0) + 1
            sample.sequence = self.counters["metric"]
        self.history.add(sample.workload_id, sample, sample.sequence)

    def create_pod(
        self,
        workload: WorkloadSpec,
        *,
        pod_id: str | None = None,
        generation: int = 1,
        node_id: str | None = None,
        targets: dict[str, Resources] | None = None,
        revision: int = 0,
        container_revision: int = 0,
        phase: PodPhase = PodPhase.PENDING,
    ) -> Pod:
        targets = targets or workload.initial_requests
        pod_id = pod_id or self.new_id("pod")
        containers = {
            name: ContainerRuntime(
                name=name,
                request=targets[name],
                    state=ContainerState.PENDING,
                revision=container_revision,
            )
            for name in workload.container_names
        }
        pod = Pod(
            pod_id=pod_id,
            workload_id=workload.workload_id,
            pod_generation=generation,
            containers=containers,
            created_at_ms=self.now_ms(),
            node_id=node_id,
            phase=phase,
            applied_revision=revision,
            desired_revision=revision,
        )
        self.pods[pod_id] = pod
        if node_id is not None:
            self.node(node_id).reserve(pod.total_requests())
            pod.reserved_requests = pod.total_requests()
        return pod

    def start_pod(self, pod: Pod, *, ready: bool = True) -> None:
        pod.phase = PodPhase.RUNNING
        for container in pod.containers.values():
            container.state = ContainerState.RUNNING
        if ready:
            pod.ready = True
            pod.ready_at_ms = self.now_ms()

    def place_pod(self, pod: Pod, node_id: str, latency_ms: int | None = None) -> int:
        node = self.node(node_id)
        if pod.node_id is None:
            node.reserve(pod.total_requests())
            pod.node_id = node_id
            pod.reserved_requests = pod.total_requests()
        pod.phase = PodPhase.SCHEDULING
        pod.scheduled_at_ms = self.now_ms()
        if latency_ms is None:
            latency_ms = self.config.schedule_latency_base_ms + self.rng.randrange(self.config.schedule_latency_jitter_ms)
        self.scheduling_records.append(
            {
                "pod_id": pod.pod_id,
                "workload_id": pod.workload_id,
                "at_ms": self.now_ms(),
                "latency_ms": latency_ms,
                "node_id": node_id,
            }
        )
        return latency_ms

    def fail_scheduling(self, pod: Pod, reason: str) -> None:
        if pod.node_id is not None and pod.phase in (PodPhase.PENDING, PodPhase.SCHEDULING):
            self.node(pod.node_id).release(pod.total_requests())
        pod.phase = PodPhase.PENDING
        pod.node_id = None
        pod.ready = False
        self.trace.record("scheduling_failed", pod_id=pod.pod_id, workload_id=pod.workload_id, reason=reason)

    def remove_pod(self, pod_id: str) -> Pod | None:
        pod = self.pods.get(pod_id)
        if pod is None:
            return None
        if pod.node_id is not None:
            node = self.nodes.get(pod.node_id)
            if node is not None:
                node.release(pod.reserved_requests or pod.total_requests())
        pod.phase = PodPhase.TERMINATED
        pod.terminated_at_ms = self.now_ms()
        for container in pod.containers.values():
            container.state = ContainerState.TERMINATED
        return self.pods.pop(pod_id)

    def begin_termination(self, pod: Pod, *, release_now: bool = False) -> None:
        pod.phase = PodPhase.TERMINATING
        pod.serving = False
        pod.terminated_at_ms = self.now_ms()
        if release_now and pod.node_id is not None:
            self.node(pod.node_id).release(pod.total_requests())

    def prepare_resize(
        self, pod: Pod, targets: dict[str, Resources], operation_id: str
    ) -> ResizeTransaction:
        if not pod.requests_match(pod.requests):
            raise RuntimeError("pod container request map is inconsistent")
        new_total = Resources.sum(targets[name] for name in pod.containers)
        old_total = pod.total_requests()
        delta = (
            new_total.cpu_milli - old_total.cpu_milli,
            new_total.memory_mib - old_total.memory_mib,
        )
        node = self.node(pod.node_id) if pod.node_id is not None else None
        if node is None:
            raise ResizeTransactionError(f"pod {pod.pod_id} has no node")
        positive_delta = Resources(max(0, delta[0]), max(0, delta[1]))
        if positive_delta != Resources() and not positive_delta.fits(node.available()):
            raise ResizeTransactionError(
                f"pod {pod.pod_id}: resize delta {delta} does not fit available {node.available()}"
            )
        return ResizeTransaction(pod, dict(targets), delta, node, operation_id, self.now_ms())

    def apply_sequential_resize(
        self,
        pod: Pod,
        targets: dict[str, Resources],
        fail_container: str | None = None,
        revision: int = 1,
    ) -> None:
        """Legacy unsafe path: mutate containers independently without rollback."""
        from .models import ContainerState

        for name, target in targets.items():
            if fail_container is not None and name == fail_container:
                pod.containers[name].state = ContainerState.FAILED
                raise ResizeTransactionError(
                    f"legacy sequential resize failed before updating container {name}"
                )
            pod.containers[name].request = target
            pod.containers[name].revision = revision

    def set_capacity_baseline(self) -> Resources:
        total = Resources.sum(node.available() for node in self.all_nodes())
        self.capacity_baseline = total
        self.sample_capacity(reason="capacity-baseline")
        return total

    def sample_capacity(self, reason: str = "tick") -> dict[str, Any]:
        allocatable = Resources.sum(node.allocatable for node in self.all_nodes())
        allocated = Resources.sum(node.allocated for node in self.all_nodes())
        available = allocatable - allocated
        baseline = self.capacity_baseline or available
        cpu_ratio = available.cpu_milli / max(1, baseline.cpu_milli)
        memory_ratio = available.memory_mib / max(1, baseline.memory_mib)
        sample = {
            "at_ms": self.now_ms(),
            "reason": reason,
            "allocatable": allocatable.to_dict(),
            "allocated": allocated.to_dict(),
            "available": available.to_dict(),
            "baseline_available": baseline.to_dict(),
            "cpu_available_ratio": round(cpu_ratio, 6),
            "memory_available_ratio": round(memory_ratio, 6),
            "min_available_ratio": round(min(cpu_ratio, memory_ratio), 6),
            "capacity_drop_ratio": round(1.0 - min(cpu_ratio, memory_ratio), 6),
        }
        self.capacity_samples.append(sample)
        return sample

    def record_health(self, workload_id: str, healthy: bool, detail: str = "") -> None:
        self.health_checks.append(
            {"at_ms": self.now_ms(), "workload_id": workload_id, "healthy": healthy, "detail": detail}
        )

    def memory_budget(self) -> dict[str, Any]:
        return {
            "recommendations": self.authority.memory_budget() if self.authority is not None else None,
            "pod_resources": self.pods.budget(),
            "wait_queue": self.queue.budget(),
            "metric_history": self.history.budget(),
            "nodes": self.nodes.budget(),
            "capacity_samples": {"entries": len(self.capacity_samples), "max_entries": self.capacity_samples.maxlen},
            "scheduling_records": {"entries": len(self.scheduling_records), "max_entries": self.scheduling_records.maxlen},
            "health_checks": {"entries": len(self.health_checks), "max_entries": self.health_checks.maxlen},
        }

    def run_for(self, duration_ms: int) -> None:
        self.clock.run_for(duration_ms)
