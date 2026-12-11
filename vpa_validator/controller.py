"""Safe VPA reconciliation and atomic migration orchestration."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Any

from .authority import RecommendationAuthority, ProposalResult
from .cluster import ResizeTransaction, World
from .config import ValidatorConfig
from .errors import ResizeTransactionError
from .models import (
    Operation,
    OperationKind,
    OperationStatus,
    PodPhase,
    QueueEntry,
    RecommendationProposal,
    WorkloadSpec,
)
from .quantities import Resources


@dataclass
class CandidateState:
    fingerprint: str | None = None
    first_seen_ms: int = 0
    last_seen_ms: int = 0


class SafeVPAController:
    def __init__(self, world: World, authority: RecommendationAuthority, config: ValidatorConfig) -> None:
        self.world = world
        self.authority = authority
        self.config = config
        self.active_operations: dict[str, Operation] = {}
        self.workload_locks: set[str] = set()
        self.recent_operations: deque[dict[str, Any]] = deque(maxlen=128)
        self.transactions: dict[str, ResizeTransaction] = {}
        self.candidates: dict[str, CandidateState] = {}
        self.retry_not_before: dict[str, int] = {}
        self.last_evaluation_ms = -10**9
        self.started = False
        self.operation_sequence = 0
        self.proposal_sequence = 0
        self.convergence_events: list[dict[str, Any]] = []

    def start(self) -> None:
        if self.started:
            return
        self.started = True
        self.world.clock.schedule(self.config.tick_ms, self._tick)

    def _tick(self) -> None:
        now = self.world.now_ms()
        self.pump_queue()
        if now - self.last_evaluation_ms >= self.config.evaluate_ms:
            self.last_evaluation_ms = now
            self.evaluate_recommendations()
        self.world.clock.schedule(self.config.tick_ms, self._tick)

    def submit_proposal(self, proposal: RecommendationProposal, spec: WorkloadSpec) -> ProposalResult:
        result = self.authority.try_submit(proposal, spec)
        if result.accepted and result.recommendation is not None:
            recommendation = result.recommendation
            entry = QueueEntry(
                workload_id=recommendation.workload_id,
                revision=recommendation.revision,
                enqueued_at_ms=self.world.now_ms(),
                priority=spec.priority,
                reason=proposal.reason,
            )
            self.world.queue.push(
                recommendation.workload_id, entry, lambda item: item.queue_priority()
            )
            self.world.trace.record(
                "recommendation_committed",
                workload_id=recommendation.workload_id,
                revision=recommendation.revision,
                controller_id=recommendation.controller_id,
                targets={name: value.to_dict() for name, value in recommendation.targets.items()},
                proposal_id=proposal.proposal_id,
            )
        else:
            self.world.trace.record(
                "proposal_rejected",
                workload_id=proposal.workload_id,
                proposal_id=proposal.proposal_id,
                controller_id=proposal.controller_id,
                code=result.code,
                message=result.message,
            )
        return result

    def new_proposal_id(self) -> str:
        self.proposal_sequence += 1
        return f"proposal-{self.proposal_sequence:04d}"

    def evaluate_recommendations(self) -> None:
        now = self.world.now_ms()
        for workload_id, spec in self.world.workloads.items():
            if not spec.managed:
                continue
            samples = self.world.history.get(workload_id)
            window = [sample for sample in samples if now - sample.at_ms <= self.config.metric_window_ms]
            if not window:
                continue

            targets: dict[str, Resources] = {}
            for container_name in spec.container_names:
                container_samples = [sample for sample in window if sample.container == container_name]
                if not container_samples:
                    current = self.authority.current(workload_id)
                    if current is not None:
                        targets[container_name] = current.targets[container_name]
                    continue
                cpu_peak = max(sample.cpu_usage_milli for sample in container_samples)
                memory_peak = max(sample.memory_usage_mib for sample in container_samples)
                raw = Resources(
                    self._quantize(cpu_peak * 125 // 100, 64),
                    self._quantize(memory_peak * 125 // 100, 64),
                )
                targets[container_name] = spec.bounds[container_name].clamp(raw)

            current = self.authority.current(workload_id)
            if current is not None and not self._meaningful_change(current.targets, targets):
                fingerprint = self._target_fingerprint(targets)
                state = self.candidates.setdefault(workload_id, CandidateState())
                if state.fingerprint != fingerprint:
                    state.fingerprint = fingerprint
                    state.first_seen_ms = now
                    state.last_seen_ms = now
                else:
                    state.last_seen_ms = now
                continue

            fingerprint = self._target_fingerprint(targets)
            state = self.candidates.setdefault(workload_id, CandidateState())
            if state.fingerprint != fingerprint:
                state.fingerprint = fingerprint
                state.first_seen_ms = now
                state.last_seen_ms = now
                continue
            state.last_seen_ms = now

            if now - state.first_seen_ms < self.config.stability_window_ms:
                continue
            last_commit = self._last_commit_at(workload_id)
            if now - last_commit < self.config.recommendation_cooldown_ms:
                continue

            observation_epoch = max(sample.source_epoch for sample in window)
            self.authority.note_observation_epoch(observation_epoch)
            proposal = RecommendationProposal(
                proposal_id=self.new_proposal_id(),
                workload_id=workload_id,
                controller_id="safe-windowed-recommender",
                leader_epoch=self.authority.leader_epoch,
                base_revision=current.revision if current is not None else 0,
                targets=targets,
                metric_window_id=f"window-{now // self.config.metric_window_ms}",
                observation_epoch=observation_epoch,
                capacity_epoch=self.authority.capacity_epoch,
                submitted_at_ms=now,
                reason="stable-windowed-peak-with-hysteresis",
            )
            self.submit_proposal(proposal, spec)

    def pump_queue(self) -> None:
        entries = sorted(self.world.queue.values(), key=lambda entry: entry.queue_priority())
        for entry in entries:
            workload_id = entry.workload_id
            spec = self.world.workloads.get(workload_id)
            recommendation = self.authority.current(workload_id)
            if spec is None or recommendation is None:
                self.world.queue.remove(workload_id)
                continue
            if self._workload_converged(spec, recommendation):
                self.world.queue.remove(workload_id)
                continue
            if workload_id in self.workload_locks:
                continue
            if len(self.active_operations) >= self.config.max_concurrent_migrations:
                continue
            if self.world.now_ms() < self.retry_not_before.get(workload_id, 0):
                continue
            pod = self._next_pod_to_update(spec, recommendation)
            if pod is None:
                continue
            try:
                self._start_operation(spec, recommendation, pod)
            except Exception as exc:  # simulation audit: a failed start keeps original state
                self.world.trace.record(
                    "operation_start_failed",
                    workload_id=workload_id,
                    pod_id=pod.pod_id,
                    error=str(exc),
                )
                self.retry_not_before[workload_id] = self.world.now_ms() + self.config.retry_backoff_ms

    def _start_operation(self, spec: WorkloadSpec, recommendation: Any, pod: Any) -> Operation:
        self.operation_sequence += 1
        operation_id = self.world.new_id("op")
        kind = OperationKind.IN_PLACE_RESIZE
        if spec.update_mode == "Recreate" or spec.update_mode == "Evict":
            kind = OperationKind.RECREATE_MIGRATION

        operation = Operation(
            operation_id=operation_id,
            workload_id=spec.workload_id,
            revision=recommendation.revision,
            kind=kind,
            created_at_ms=self.world.now_ms(),
            updated_at_ms=self.world.now_ms(),
            pod_id=pod.pod_id,
            attempts=1,
        )
        operation.add_event(self.world.now_ms(), "queued", pod_id=pod.pod_id)
        self.world.trace.record(
            "operation_started",
            operation_id=operation_id,
            workload_id=spec.workload_id,
            pod_id=pod.pod_id,
            revision=recommendation.revision,
            kind=kind.value,
            targets={name: value.to_dict() for name, value in recommendation.targets.items()},
        )

        if kind == OperationKind.IN_PLACE_RESIZE:
            try:
                transaction = self.world.prepare_resize(pod, recommendation.targets, operation_id)
            except ResizeTransactionError as exc:
                operation.kind = OperationKind.RECREATE_MIGRATION
                operation.add_event(
                    self.world.now_ms(),
                    "scheduling",
                    fallback="in-place-capacity-unavailable",
                    error=str(exc),
                )
                self.world.trace.record(
                    "resize_capacity_fallback",
                    operation_id=operation_id,
                    workload_id=spec.workload_id,
                    pod_id=pod.pod_id,
                    error=str(exc),
                )
                self._start_migration(operation, spec, recommendation, pod)
            else:
                self.transactions[operation_id] = transaction
                operation.add_event(self.world.now_ms(), "preparing")
                self.world.clock.schedule(
                    self.config.resize_prepare_ms,
                    lambda operation_id=operation_id: self._commit_in_place(operation_id),
                )
        else:
            self._start_migration(operation, spec, recommendation, pod)

        # Register only after planning and timer creation succeed; a failed
        # start therefore cannot leave an active lock or concurrency slot.
        self.active_operations[operation_id] = operation
        self.workload_locks.add(spec.workload_id)
        pod.operation_id = operation_id
        return operation

    def _abort_start(self, operation: Operation, pod: Any) -> None:
        self.active_operations.pop(operation.operation_id, None)
        self.workload_locks.discard(operation.workload_id)
        self.transactions.pop(operation.operation_id, None)
        if pod.operation_id == operation.operation_id:
            pod.operation_id = None

    def _start_migration(self, operation: Operation, spec: WorkloadSpec, recommendation: Any, old_pod: Any) -> None:
        target_total = Resources.sum(recommendation.targets[name] for name in spec.container_names)
        candidates = [node for node in self.world.all_nodes() if target_total.fits(node.available())]
        if not candidates:
            raise RuntimeError(f"no node can fit migration for {spec.workload_id}")
        node = max(candidates, key=lambda item: (item.available().cpu_milli, item.available().memory_mib, item.node_id))
        replacement = self.world.create_pod(
            spec,
            generation=old_pod.pod_generation + 1,
            node_id=None,
            targets=recommendation.targets,
            revision=recommendation.revision,
            container_revision=recommendation.revision,
            phase=PodPhase.PENDING,
        )
        replacement.operation_id = operation.operation_id
        replacement.replacement_for = old_pod.pod_id
        operation.replacement_pod_id = replacement.pod_id
        operation.node_id = node.node_id
        latency_ms = self.world.place_pod(replacement, node.node_id)
        operation.add_event(
            self.world.now_ms(),
            "scheduling",
            node_id=node.node_id,
            replacement_pod=replacement.pod_id,
            scheduling_latency_ms=latency_ms,
        )
        self.world.clock.schedule(
            max(1, latency_ms),
            lambda operation_id=operation.operation_id: self._complete_scheduling(operation_id),
        )

    def _complete_scheduling(self, operation_id: str) -> None:
        operation = self.active_operations.get(operation_id)
        if operation is None:
            return
        replacement = self.world.pods.get(operation.replacement_pod_id or "")
        if replacement is None:
            self._fail_operation(operation, "replacement pod disappeared")
            return

        if self.world.faults.consume("scheduling_failures", operation.workload_id):
            self.world.fail_scheduling(replacement, "injected scheduler failure")
            self.world.remove_pod(replacement.pod_id)
            self._fail_operation(operation, "injected scheduling failure", retry=True)
            return

        self.world.start_pod(replacement, ready=False)
        operation.add_event(self.world.now_ms(), "warming", replacement_pod=replacement.pod_id)
        self.world.clock.schedule(
            self.config.pod_warm_ms,
            lambda operation_id=operation_id: self._warm_and_cut_over(operation_id),
        )

    def _warm_and_cut_over(self, operation_id: str) -> None:
        operation = self.active_operations.get(operation_id)
        if operation is None:
            return
        replacement = self.world.pods.get(operation.replacement_pod_id or "")
        old_pod = self.world.pods.get(operation.pod_id or "")
        if replacement is None or old_pod is None:
            self._fail_operation(operation, "pod missing before cutover", retry=True)
            return

        replacement.ready = True
        replacement.ready_at_ms = self.world.now_ms()
        replacement.serving = True
        old_pod.serving = False
        self.world.begin_termination(old_pod)
        operation.add_event(
            self.world.now_ms(),
            "succeeded",
            cutover="make-before-break",
            replacement_pod=replacement.pod_id,
            old_pod=old_pod.pod_id,
        )
        self.world.trace.record(
            "migration_cutover",
            operation_id=operation.operation_id,
            workload_id=operation.workload_id,
            old_pod=old_pod.pod_id,
            replacement_pod=replacement.pod_id,
            node_id=replacement.node_id,
        )
        self.world.sample_capacity(reason="migration-cutover")
        old_id = old_pod.pod_id
        self.world.clock.schedule(
            self.config.termination_grace_ms,
            lambda pod_id=old_id: self.world.remove_pod(pod_id),
        )
        self._finish_operation(operation, OperationStatus.SUCCEEDED)

    def _commit_in_place(self, operation_id: str) -> None:
        operation = self.active_operations.get(operation_id)
        transaction = self.transactions.get(operation_id)
        if operation is None or transaction is None:
            return
        pod = transaction.pod
        fault = self.world.faults.consume("resize_commit_failures", operation.workload_id)
        operation.add_event(self.world.now_ms(), "committing", fault_injected=fault)
        try:
            transaction.commit(fault=fault)
        except Exception as exc:
            transaction.rollback()
            self.world.trace.record(
                "resize_rolled_back",
                operation_id=operation_id,
                workload_id=operation.workload_id,
                pod_id=pod.pod_id,
                error=str(exc),
            )
            self._fail_operation(operation, str(exc), retry=True, rolled_back=True)
            return

        pod.applied_revision = operation.revision
        for container in pod.containers.values():
            container.revision = operation.revision
        pod.operation_id = None
        self.world.trace.record(
            "resize_committed",
            operation_id=operation_id,
            workload_id=operation.workload_id,
            pod_id=pod.pod_id,
            revision=operation.revision,
            targets={name: value.to_dict() for name, value in transaction.targets.items()},
        )
        self.world.sample_capacity(reason="resize-commit")
        self._finish_operation(operation, OperationStatus.SUCCEEDED)

    def _fail_operation(
        self, operation: Operation, error: str, *, retry: bool = False, rolled_back: bool = False
    ) -> None:
        operation.error = error
        status = OperationStatus.ROLLED_BACK if rolled_back else OperationStatus.FAILED
        operation.add_event(self.world.now_ms(), status.value, error=error, attempts=operation.attempts)
        self.world.trace.record(
            "operation_failed",
            operation_id=operation.operation_id,
            workload_id=operation.workload_id,
            error=error,
            retry=retry,
        )
        if retry:
            self.retry_not_before[operation.workload_id] = self.world.now_ms() + self.config.retry_backoff_ms
        self._finish_operation(operation, status)

    def _finish_operation(self, operation: Operation, status: OperationStatus) -> None:
        operation.status = status
        operation.updated_at_ms = self.world.now_ms()
        self.recent_operations.append(operation.to_dict())
        self.active_operations.pop(operation.operation_id, None)
        self.transactions.pop(operation.operation_id, None)
        self.workload_locks.discard(operation.workload_id)
        pod_id = operation.pod_id
        if pod_id and pod_id in self.world.pods:
            self.world.pods[pod_id].operation_id = None
        replacement_id = operation.replacement_pod_id
        if replacement_id and replacement_id in self.world.pods:
            self.world.pods[replacement_id].operation_id = None

    def _next_pod_to_update(self, spec: WorkloadSpec, recommendation: Any) -> Any | None:
        pods = [
            pod
            for pod in self.world.pods.values()
            if pod.workload_id == spec.workload_id and pod.phase not in (PodPhase.TERMINATED,)
        ]
        pending = [
            pod
            for pod in pods
            if pod.phase != PodPhase.TERMINATING
            and (pod.applied_revision != recommendation.revision or not pod.requests_match(recommendation.targets))
        ]
        return sorted(pending, key=lambda pod: pod.pod_id)[0] if pending else None

    def _workload_converged(self, spec: WorkloadSpec, recommendation: Any) -> bool:
        pods = [
            pod
            for pod in self.world.pods.values()
            if pod.workload_id == spec.workload_id and pod.phase != PodPhase.TERMINATED
        ]
        active = [
            pod
            for pod in pods
            if pod.phase != PodPhase.TERMINATING
        ]
        if len(active) < spec.replicas:
            return False
        for pod in active:
            if not pod.ready or not pod.serving:
                return False
            if pod.applied_revision != recommendation.revision:
                return False
            if not pod.requests_match(recommendation.targets):
                return False
            if len({container.revision for container in pod.containers.values()}) != 1:
                return False
        serving = [pod for pod in active if pod.serving and pod.ready]
        return len(serving) >= spec.replicas

    def is_converged(self) -> bool:
        if self.active_operations or self.workload_locks:
            return False
        for workload_id, spec in self.world.workloads.items():
            recommendation = self.authority.current(workload_id)
            if recommendation is None or workload_id in self.world.queue:
                return False
            if not self._workload_converged(spec, recommendation):
                return False
        return True

    def unaffected_report(self) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for workload_id in sorted(self.world.unaffected_ids):
            spec = self.world.workloads[workload_id]
            pods = [pod for pod in self.world.pods.values() if pod.workload_id == workload_id]
            healthy = all(pod.ready and pod.serving and pod.phase.value == "Running" for pod in pods)
            result[workload_id] = {
                "expected_replicas": spec.replicas,
                "pods": [pod.pod_id for pod in pods],
                "healthy": healthy and len(pods) >= spec.replicas,
                "applied_revisions": sorted({pod.applied_revision for pod in pods}),
                "requests": [pod.requests_match(spec.initial_requests) for pod in pods],
            }
        return result

    def diagnostics(self) -> dict[str, Any]:
        workloads: dict[str, Any] = {}
        for workload_id, spec in self.world.workloads.items():
            recommendation = self.authority.current(workload_id)
            pods = [pod for pod in self.world.pods.values() if pod.workload_id == workload_id]
            workloads[workload_id] = {
                "recommendation_revision": recommendation.revision if recommendation else None,
                "queue_present": workload_id in self.world.queue,
                "lock_present": workload_id in self.workload_locks,
                "converged": (
                    self._workload_converged(spec, recommendation)
                    if recommendation is not None
                    else False
                ),
                "pods": [
                    {
                        "pod_id": pod.pod_id,
                        "phase": pod.phase.value,
                        "ready": pod.ready,
                        "serving": pod.serving,
                        "applied_revision": pod.applied_revision,
                        "requests_match": (
                            pod.requests_match(recommendation.targets)
                            if recommendation is not None
                            else False
                        ),
                        "container_revisions": {
                            name: container.revision for name, container in pod.containers.items()
                        },
                    }
                    for pod in pods
                ],
            }
        return {
            "converged": self.is_converged(),
            "active_operations": sorted(self.active_operations),
            "active_operation_details": [op.to_dict() for op in self.active_operations.values()],
            "workload_locks": sorted(self.workload_locks),
            "queue": [entry.__dict__ for entry in self.world.queue.values()],
            "workloads": workloads,
        }

    @staticmethod
    def _target_fingerprint(targets: dict[str, Resources]) -> str:
        return "|".join(
            f"{name}:{targets[name].cpu_milli}:{targets[name].memory_mib}" for name in sorted(targets)
        )

    @staticmethod
    def _quantize(value: int, quantum: int) -> int:
        return ((value + quantum - 1) // quantum) * quantum

    @staticmethod
    def _meaningful_change(old: dict[str, Resources], new: dict[str, Resources]) -> bool:
        for name, new_value in new.items():
            old_value = old.get(name)
            if old_value is None:
                return True
            if new_value != old_value:
                cpu_base = max(old_value.cpu_milli, 1)
                memory_base = max(old_value.memory_mib, 1)
                cpu_change = abs(new_value.cpu_milli - old_value.cpu_milli) / cpu_base
                memory_change = abs(new_value.memory_mib - old_value.memory_mib) / memory_base
                if cpu_change >= 0.10 or memory_change >= 0.10:
                    return True
        return False

    def _last_commit_at(self, workload_id: str) -> int:
        recommendation = self.authority.current(workload_id)
        return recommendation.committed_at_ms if recommendation is not None else -10**9

    def memory_budget(self) -> dict[str, Any]:
        return {
            "active_operations": len(self.active_operations),
            "workload_locks": len(self.workload_locks),
            "recent_operations_entries": len(self.recent_operations),
            "candidate_states": len(self.candidates),
            "transactions": len(self.transactions),
        }
