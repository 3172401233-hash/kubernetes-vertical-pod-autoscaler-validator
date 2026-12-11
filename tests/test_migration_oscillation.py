import unittest

from vpa_validator.models import MetricSample
from vpa_validator.quantities import Resources
from tests.factories import make_cluster, make_proposal, make_spec


class SafeMigrationTest(unittest.TestCase):
    def test_migration_is_make_before_break_and_retries_scheduling_failure(self) -> None:
        spec = make_spec(update_mode="Recreate")
        cluster = make_cluster(spec=spec, seed=21)
        cluster.controller.start()
        cluster.world.run_for(50)
        cluster.world.faults.scheduling_failures[spec.workload_id] = 1
        target = {"api": Resources(1_200, 2_048)}
        result = cluster.controller.submit_proposal(
            make_proposal(cluster, target, reason="migration-test"), spec
        )
        self.assertTrue(result.accepted, result.message)

        cluster.world.run_for(4_000)

        self.assertTrue(cluster.monitor.clean, cluster.monitor.report())
        self.assertTrue(cluster.controller.is_converged())
        self.assertNotIn("wl-pod-0", cluster.world.pods)
        pods = list(cluster.world.pods.values())
        self.assertEqual(len(pods), 1)
        replacement = pods[0]
        self.assertTrue(replacement.ready and replacement.serving)
        self.assertEqual(replacement.requests["api"], target["api"])
        self.assertEqual(replacement.applied_revision, 2)
        statuses = [operation["status"] for operation in cluster.controller.recent_operations]
        self.assertIn("failed", statuses)
        self.assertEqual(statuses[-1], "succeeded")
        self.assertEqual(len(cluster.world.scheduling_records), 2)

    def test_no_node_capacity_failure_leaves_original_pod_serving(self) -> None:
        spec = make_spec(update_mode="Recreate")
        cluster = make_cluster(
            spec=spec,
            seed=22,
            node_count=1,
            node_cpu=5_000,
            node_memory=5_000,
        )
        cluster.controller.start()
        cluster.world.run_for(50)
        target = {"api": Resources(20_000, 20_000)}
        result = cluster.controller.submit_proposal(
            make_proposal(cluster, target, reason="impossible-capacity"), spec
        )
        self.assertTrue(result.accepted)
        cluster.world.run_for(1_000)

        original = cluster.world.pods["wl-pod-0"]
        self.assertTrue(original.ready and original.serving)
        self.assertEqual(original.requests["api"], spec.initial_requests["api"])
        self.assertTrue(cluster.monitor.clean)


class OscillationGuardTest(unittest.TestCase):
    def test_alternating_high_frequency_metrics_produce_one_stable_recommendation(self) -> None:
        cluster = make_cluster(
            seed=31,
            stability_window_ms=300,
            recommendation_cooldown_ms=300,
        )
        world = cluster.world
        authority = cluster.authority
        controller = cluster.controller
        controller.start()

        def add_sample(cycle: int) -> None:
            high = cycle % 2 == 1
            usage = (1_800, 2_048) if high else (300, 512)
            world.add_metric(
                MetricSample(
                    workload_id="wl",
                    container="api",
                    at_ms=world.now_ms(),
                    cpu_usage_milli=usage[0],
                    memory_usage_mib=usage[1],
                    window_id=f"osc-window-{cycle // 10}",
                    source_epoch=21,
                )
            )

        for cycle in range(24):
            world.clock.schedule(50 + cycle * 100, lambda cycle=cycle: add_sample(cycle))

        world.run_for(5_000)

        recommendation = authority.current("wl")
        self.assertEqual(recommendation.revision, 2)
        self.assertGreaterEqual(recommendation.targets["api"].cpu_milli, 2_000)
        self.assertEqual(len(controller.recent_operations), 1)
        self.assertTrue(controller.is_converged())
        self.assertTrue(cluster.monitor.clean, cluster.monitor.report())


if __name__ == "__main__":
    unittest.main()
