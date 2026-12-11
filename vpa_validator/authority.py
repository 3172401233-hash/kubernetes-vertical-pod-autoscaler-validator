"""Single authoritative recommendation store with fencing and CAS commits."""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass
from typing import Any

from .bounded import BoundedDict
from .config import ValidatorConfig
from .errors import ConstraintError, StaleStateError
from .models import Recommendation, RecommendationProposal, WorkloadSpec


@dataclass
class ProposalResult:
    accepted: bool
    recommendation: Recommendation | None
    code: str
    message: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "code": self.code,
            "message": self.message,
            "recommendation": self.recommendation.to_dict() if self.recommendation else None,
        }


class RecommendationAuthority:
    """One committed recommendation per workload.

    The lock makes the compare-and-swap commit atomic even when two controller
    threads submit concurrently. Epoch checks reject delayed proposals from
    old leaders, old metric windows and old node-capacity generations.
    """

    def __init__(self, config: ValidatorConfig) -> None:
        self.config = config
        limits = config.memory_limits["recommendations"]
        self._recommendations = BoundedDict[Recommendation](
            "recommendations", limits["max_entries"], limits["max_bytes"]
        )
        self._lock = threading.RLock()
        self.leader_epoch = 8
        self.observation_epoch = 20
        self.capacity_epoch = 1
        self._decisions: deque[ProposalResult] = deque(maxlen=256)
        self.committed_count = 0
        self.rejected_count = 0

    @property
    def recommendations(self) -> BoundedDict[Recommendation]:
        return self._recommendations

    def current(self, workload_id: str) -> Recommendation | None:
        return self._recommendations.get(workload_id)

    def all_recommendations(self) -> list[Recommendation]:
        return list(self._recommendations.values())

    def advance_leader_epoch(self, epoch: int) -> None:
        if epoch < self.leader_epoch:
            raise StaleStateError("leader epoch cannot move backwards", actual_epoch=epoch)
        self.leader_epoch = epoch

    def note_observation_epoch(self, epoch: int) -> None:
        self.observation_epoch = max(self.observation_epoch, epoch)

    def note_capacity_epoch(self, epoch: int) -> None:
        self.capacity_epoch = max(self.capacity_epoch, epoch)

    def bootstrap(self, spec: WorkloadSpec, targets: dict[str, Any], *, at_ms: int) -> Recommendation:
        validated = self._validate_targets(spec, targets)
        recommendation = Recommendation(
            workload_id=spec.workload_id,
            revision=1,
            authority_epoch=self.leader_epoch,
            targets=validated,
            controller_id="bootstrap",
            metric_window_id="bootstrap-window",
            observation_epoch=self.observation_epoch,
            capacity_epoch=self.capacity_epoch,
            base_revision=0,
            committed_at_ms=at_ms,
            reason="bootstrap",
        )
        with self._lock:
            self._recommendations[spec.workload_id] = recommendation
            self.committed_count += 1
        return recommendation

    def try_submit(self, proposal: RecommendationProposal, spec: WorkloadSpec) -> ProposalResult:
        try:
            recommendation = self.submit(proposal, spec)
        except StaleStateError as exc:
            self.rejected_count += 1
            result = ProposalResult(False, None, exc.code, str(exc))
            self._decisions.append(result)
            return result
        except ConstraintError as exc:
            self.rejected_count += 1
            result = ProposalResult(False, None, exc.code, str(exc))
            self._decisions.append(result)
            return result
        result = ProposalResult(True, recommendation, "committed", "recommendation committed")
        self._decisions.append(result)
        return result

    def submit(self, proposal: RecommendationProposal, spec: WorkloadSpec) -> Recommendation:
        with self._lock:
            current = self._recommendations.get(proposal.workload_id)

            if proposal.leader_epoch < self.leader_epoch:
                raise StaleStateError(
                    f"stale leader {proposal.controller_id} epoch {proposal.leader_epoch} "
                    f"cannot commit against current epoch {self.leader_epoch}",
                    expected_epoch=self.leader_epoch,
                    actual_epoch=proposal.leader_epoch,
                )
            if proposal.capacity_epoch < self.capacity_epoch:
                raise StaleStateError(
                    f"proposal uses node capacity epoch {proposal.capacity_epoch}; "
                    f"current cluster capacity epoch is {self.capacity_epoch}",
                    expected_epoch=self.capacity_epoch,
                    actual_epoch=proposal.capacity_epoch,
                )
            if proposal.observation_epoch < self.observation_epoch:
                raise StaleStateError(
                    f"proposal uses metric observation epoch {proposal.observation_epoch}; "
                    f"current observation epoch is {self.observation_epoch}",
                    expected_epoch=self.observation_epoch,
                    actual_epoch=proposal.observation_epoch,
                )

            expected_base = current.revision if current is not None else 0
            if proposal.base_revision != expected_base:
                raise StaleStateError(
                    f"revision CAS failed for {proposal.workload_id}: base={proposal.base_revision}, "
                    f"current={expected_base}",
                    expected_epoch=expected_base,
                    actual_epoch=proposal.base_revision,
                )

            validated = self._validate_targets(spec, proposal.targets)
            revision = expected_base + 1
            recommendation = Recommendation(
                workload_id=proposal.workload_id,
                revision=revision,
                authority_epoch=self.leader_epoch,
                targets=validated,
                controller_id=proposal.controller_id,
                metric_window_id=proposal.metric_window_id,
                observation_epoch=proposal.observation_epoch,
                capacity_epoch=proposal.capacity_epoch,
                base_revision=proposal.base_revision,
                committed_at_ms=proposal.submitted_at_ms,
                reason=proposal.reason,
            )
            self._recommendations[proposal.workload_id] = recommendation
            self.committed_count += 1
            return recommendation

    def recent_decisions(self, limit: int = 50) -> list[ProposalResult]:
        return list(self._decisions)[-limit:]

    def memory_budget(self) -> dict[str, Any]:
        budget = self._recommendations.budget()
        budget["committed_count"] = self.committed_count
        budget["rejected_count"] = self.rejected_count
        budget["recent_decision_entries"] = len(self._decisions)
        return budget

    @staticmethod
    def _validate_targets(spec: WorkloadSpec, targets: dict[str, Any]) -> dict[str, Any]:
        validated: dict[str, Any] = {}
        missing = [name for name in spec.container_names if name not in targets]
        extra = [name for name in targets if name not in spec.container_names]
        if missing or extra:
            raise ConstraintError(
                f"container target mismatch for {spec.workload_id}: missing={missing}, extra={extra}"
            )
        for name in spec.container_names:
            target = targets[name]
            if not hasattr(target, "cpu_milli"):
                from .quantities import Resources

                target = Resources.from_dict(target)
            bound = spec.bounds[name]
            clamped = bound.clamp(target)
            if clamped != target:
                # Clamping is the required single policy enforcement point.
                target = clamped
            validated[name] = target
        return validated
