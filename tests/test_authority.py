import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from vpa_validator.authority import RecommendationAuthority
from vpa_validator.config import ValidatorConfig
from vpa_validator.models import Bounds
from vpa_validator.models import RecommendationProposal
from vpa_validator.quantities import Resources
from tests.factories import make_spec


def proposal(
    authority: RecommendationAuthority,
    spec_id: str,
    *,
    base_revision: int,
    targets: dict[str, Resources],
    controller_id: str = "controller",
    leader_epoch: int | None = None,
    observation_epoch: int = 20,
    capacity_epoch: int = 1,
    submitted_at: int = 100,
) -> RecommendationProposal:
    return RecommendationProposal(
        proposal_id=f"{controller_id}-{base_revision}-{len(targets)}",
        workload_id=spec_id,
        controller_id=controller_id,
        leader_epoch=authority.leader_epoch if leader_epoch is None else leader_epoch,
        base_revision=base_revision,
        targets=targets,
        metric_window_id="window",
        observation_epoch=observation_epoch,
        capacity_epoch=capacity_epoch,
        submitted_at_ms=submitted_at,
    )


class RecommendationAuthorityTest(unittest.TestCase):
    def setUp(self) -> None:
        self.config = ValidatorConfig()
        self.authority = RecommendationAuthority(self.config)
        self.spec = make_spec(
            bounds={"api": Bounds(
                Resources(100, 128), Resources(2_000, 4_096)
            )}
        )
        self.authority.bootstrap(self.spec, self.spec.initial_requests, at_ms=0)

    def test_stale_epochs_and_cas_are_rejected(self) -> None:
        stale_leader = proposal(
            self.authority,
            self.spec.workload_id,
            base_revision=1,
            targets={"api": Resources(900, 1_024)},
            controller_id="old-leader",
            leader_epoch=7,
        )
        result = self.authority.try_submit(stale_leader, self.spec)
        self.assertFalse(result.accepted)
        self.assertEqual(result.code, "stale_state")
        self.assertEqual(self.authority.current(self.spec.workload_id).revision, 1)

        stale_capacity = proposal(
            self.authority,
            self.spec.workload_id,
            base_revision=1,
            targets={"api": Resources(900, 1_024)},
            controller_id="old-capacity",
            capacity_epoch=0,
        )
        result = self.authority.try_submit(stale_capacity, self.spec)
        self.assertFalse(result.accepted)

        stale_metrics = proposal(
            self.authority,
            self.spec.workload_id,
            base_revision=1,
            targets={"api": Resources(900, 1_024)},
            controller_id="old-metrics",
            observation_epoch=19,
        )
        result = self.authority.try_submit(stale_metrics, self.spec)
        self.assertFalse(result.accepted)

        conflicting_base = proposal(
            self.authority,
            self.spec.workload_id,
            base_revision=99,
            targets={"api": Resources(900, 1_024)},
            controller_id="bad-cas",
        )
        result = self.authority.try_submit(conflicting_base, self.spec)
        self.assertFalse(result.accepted)
        self.assertEqual(self.authority.current(self.spec.workload_id).revision, 1)

    def test_commit_clamps_to_policy_bounds_and_advances_revision(self) -> None:
        oversized = proposal(
            self.authority,
            self.spec.workload_id,
            base_revision=1,
            targets={"api": Resources(9_999, 9_999)},
            controller_id="recommender",
            observation_epoch=21,
            capacity_epoch=1,
        )
        self.authority.note_observation_epoch(21)
        result = self.authority.try_submit(oversized, self.spec)
        self.assertTrue(result.accepted, result.message)
        committed = self.authority.current(self.spec.workload_id)
        self.assertEqual(committed.revision, 2)
        self.assertEqual(committed.targets["api"], Resources(2_000, 4_096))

    def test_concurrent_controllers_have_one_winner(self) -> None:
        barrier = threading.Barrier(20)

        def submit(index: int):
            barrier.wait()
            candidate = Resources(500 + index * 10, 512 + index * 8)
            item = proposal(
                self.authority,
                self.spec.workload_id,
                base_revision=1,
                targets={"api": candidate},
                controller_id=f"controller-{index}",
                submitted_at=100 + index,
            )
            return self.authority.try_submit(item, self.spec)

        with ThreadPoolExecutor(max_workers=20) as pool:
            results = list(pool.map(submit, range(20)))

        accepted = [result for result in results if result.accepted]
        self.assertEqual(len(accepted), 1)
        self.assertEqual(self.authority.current(self.spec.workload_id).revision, 2)
        self.assertEqual(self.authority.rejected_count, 19)


if __name__ == "__main__":
    unittest.main()
