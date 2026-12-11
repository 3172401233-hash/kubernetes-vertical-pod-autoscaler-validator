import unittest

from vpa_validator.errors import ResizeTransactionError
from vpa_validator.models import Bounds
from vpa_validator.quantities import Resources
from tests.factories import make_cluster, make_proposal, make_spec


class AtomicResizeTransactionTest(unittest.TestCase):
    def test_failed_commit_leaves_all_containers_and_accounting_unchanged(self) -> None:
        spec = make_spec(
            container_names=("api", "worker"),
            initial={"api": Resources(800, 1_024), "worker": Resources(400, 512)},
            bounds={
                "api": Bounds(
                    Resources(100, 128), Resources(8_000, 8_192)
                ),
                "worker": Bounds(
                    Resources(50, 64), Resources(4_000, 4_096)
                ),
            },
        )
        cluster = make_cluster(spec=spec, node_count=1)
        world = cluster.world
        pod = world.pods["wl-pod-0"]
        target = {"api": Resources(900, 1_280), "worker": Resources(450, 640)}

        transaction = world.prepare_resize(pod, target, "op-failed")
        with self.assertRaises(ResizeTransactionError):
            transaction.commit(fault=True)

        self.assertEqual(pod.requests, spec.initial_requests)
        self.assertEqual(
            world.node("node-0").allocated,
            Resources(1_200, 1_536),
        )

        retry = world.prepare_resize(pod, target, "op-success")
        retry.commit()
        self.assertEqual(pod.requests, target)
        self.assertEqual(world.node("node-0").allocated, Resources(1_350, 1_920))

    def test_controller_rolls_back_injected_failure_and_retries_atomically(self) -> None:
        cluster = make_cluster(seed=11)
        cluster.controller.start()
        cluster.world.run_for(100)
        cluster.world.faults.resize_commit_failures[cluster.spec.workload_id] = 1
        target = {"api": Resources(1_200, 2_048)}
        result = cluster.controller.submit_proposal(
            make_proposal(cluster, target, reason="atomic-resize-test"),
            cluster.spec,
        )
        self.assertTrue(result.accepted, result.message)

        cluster.world.run_for(2_000)
        pod = cluster.world.pods["wl-pod-0"]
        self.assertEqual(pod.requests["api"], target["api"])
        self.assertEqual(pod.applied_revision, 2)
        self.assertEqual(pod.containers["api"].revision, 2)
        self.assertTrue(cluster.monitor.clean, cluster.monitor.report())
        self.assertTrue(cluster.controller.is_converged())
        statuses = [operation["status"] for operation in cluster.controller.recent_operations]
        self.assertIn("rolled_back", statuses)
        self.assertEqual(statuses[-1], "succeeded")
        self.assertEqual(cluster.trace.counts["resize_rolled_back"], 1)
        self.assertGreaterEqual(cluster.trace.counts["resize_committed"], 1)

    def test_legacy_sequential_update_can_leave_mixed_container_revisions(self) -> None:
        spec = make_spec(
            container_names=("api", "worker"),
            initial={"api": Resources(800, 1_024), "worker": Resources(400, 512)},
        )
        cluster = make_cluster(spec=spec, node_count=1)
        pod = cluster.world.pods["wl-pod-0"]
        target = {"api": Resources(900, 1_280), "worker": Resources(450, 640)}

        with self.assertRaises(ResizeTransactionError):
            cluster.world.apply_sequential_resize(
                pod, target, fail_container="worker", revision=7
            )

        self.assertEqual(pod.containers["api"].request, target["api"])
        self.assertEqual(pod.containers["api"].revision, 7)
        self.assertEqual(pod.containers["worker"].request, spec.initial_requests["worker"])
        self.assertEqual(pod.containers["worker"].revision, 1)
        cluster.monitor.check_all()
        self.assertTrue(
            any(violation.code == "partial_container_update" for violation in cluster.monitor.violations)
        )


if __name__ == "__main__":
    unittest.main()
