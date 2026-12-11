import unittest
from dataclasses import dataclass

from vpa_validator.bounded import BoundedDict, BoundedHistory, BoundedOrderedQueue, MemoryLimitError


@dataclass(frozen=True)
class Sample:
    sequence: int
    value: int


class BoundedDictTest(unittest.TestCase):
    def test_entry_cap_is_hard(self) -> None:
        store = BoundedDict("test", max_entries=2, max_bytes=10_000)
        store["a"] = 1
        store["b"] = 2
        with self.assertRaises(MemoryLimitError):
            store["c"] = 3
        self.assertEqual(set(store), {"a", "b"})
        self.assertEqual(store.rejections, 1)
        self.assertEqual(store.peak.entries, 2)

    def test_byte_cap_rolls_back(self) -> None:
        store = BoundedDict("test", max_entries=10, max_bytes=1_000)
        store["short"] = "x"
        with self.assertRaises(MemoryLimitError):
            store["long"] = "x" * 1_000
        self.assertNotIn("long", store)
        self.assertIn("short", store)
        self.assertTrue(store.budget()["within_budget"])


class BoundedHistoryTest(unittest.TestCase):
    def test_global_and_per_key_rings_are_bounded(self) -> None:
        history = BoundedHistory("metrics", max_entries=20, max_bytes=100_000, max_per_key=5)
        for sequence in range(100):
            history.add("workload-a", Sample(sequence, sequence), sequence)
        self.assertLessEqual(history.total_entries(), 20)
        self.assertLessEqual(len(history.get("workload-a")), 5)
        self.assertGreater(history.evictions, 0)
        self.assertTrue(history.budget()["within_budget"])

    def test_byte_budget_evicts_oldest(self) -> None:
        history = BoundedHistory("metrics", max_entries=10_000, max_bytes=500, max_per_key=1_000)
        for sequence in range(50):
            history.add("workload-a", Sample(sequence, sequence), sequence)
        self.assertLessEqual(history.memory_bytes(), 500)
        self.assertTrue(history.budget()["within_budget"])


class BoundedQueueTest(unittest.TestCase):
    def test_coalesces_and_evicts_low_priority(self) -> None:
        queue = BoundedOrderedQueue("queue", max_entries=2, max_bytes=10_000)
        priority = lambda item: (item.value,)
        queue.push("a", Sample(1, 10), priority)
        queue.push("a", Sample(2, 20), priority)
        self.assertEqual(len(queue), 1)
        queue.push("b", Sample(3, 30), priority)
        queue.push("c", Sample(4, 40), priority)
        self.assertEqual(len(queue), 2)
        popped = queue.pop_next(priority)
        self.assertIsNotNone(popped)
        key, _item = popped
        self.assertIn(key, {"a", "b", "c"})
        self.assertTrue(queue.budget()["within_budget"])


if __name__ == "__main__":
    unittest.main()
