import unittest

from envoy_outlier_ejection_validator.bounded import (
    BoundedMap,
    BoundedQueue,
    CapacityExceeded,
    MemoryLimits,
)
from envoy_outlier_ejection_validator.pressure import run_memory_pressure


class SizedRecord:
    def __init__(self, payload: str) -> None:
        self.payload = payload

    def estimated_bytes(self) -> int:
        return 64 + len(self.payload)


class BoundedContainerTests(unittest.TestCase):
    def test_entry_limit_fails_closed(self) -> None:
        store = BoundedMap[str, SizedRecord](2, "test", max_bytes=10_000)
        store["a"] = SizedRecord("a")
        store["b"] = SizedRecord("bb")
        with self.assertRaises(CapacityExceeded):
            store["c"] = SizedRecord("ccc")
        self.assertEqual(len(store), 2)
        self.assertEqual(store.insert_rejections, 1)

    def test_byte_limit_fails_closed(self) -> None:
        store = BoundedMap[str, SizedRecord](
            10,
            "test",
            max_bytes=100,
            entry_size=lambda key, value: value.estimated_bytes(),
        )
        store["a"] = SizedRecord("a")
        with self.assertRaises(CapacityExceeded):
            store["b"] = SizedRecord("y" * 100)
        self.assertIn("a", store)
        self.assertNotIn("b", store)

    def test_lru_eviction(self) -> None:
        store = BoundedMap[str, int](2, "cache", evict_on_full=True)
        store["a"] = 1
        store["b"] = 2
        store["c"] = 3
        self.assertEqual(set(store.keys()), {"b", "c"})
        self.assertEqual(store.evictions, 1)

    def test_queue_limits(self) -> None:
        queue = BoundedQueue[int](2, "queue", max_bytes=10_000)
        queue.put(1)
        queue.put(2)
        with self.assertRaises(CapacityExceeded):
            queue.put(3)
        self.assertEqual(queue.popleft(), 1)
        queue.put(4)
        self.assertEqual(queue.popleft(), 2)
        self.assertEqual(queue.popleft(), 4)

    def test_memory_limits_reject_non_positive(self) -> None:
        with self.assertRaises(ValueError):
            MemoryLimits(endpoint_slots=0)

    def test_pressure_exercises_every_required_family(self) -> None:
        report = run_memory_pressure()
        self.assertTrue(report["all_caps_enforced"])
        self.assertEqual(len(report["checks"]), 7)
        for check in report["checks"]:
            self.assertTrue(check["caps_enforced"], check)


if __name__ == "__main__":
    unittest.main()
