import unittest

from envoy_outlier_ejection_validator.errors import StaleGenerationError
from envoy_outlier_ejection_validator.models import (
    EjectionRequest,
    HealthObservation,
    MeshSnapshot,
)
from envoy_outlier_ejection_validator.system import MeshSystem


class GenerationFencingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.system = MeshSystem()
        self.proxy = self.system.add_proxy("proxy-test")

    def test_address_reuse_creates_new_generation_and_retires_old(self) -> None:
        first = self.system.cp.register_endpoint(
            0, "checkout", "10.0.0.10:8080", "old-instance", "gen-1"
        )
        second = self.system.cp.register_endpoint(
            100, "checkout", "10.0.0.10:8080", "new-instance", "gen-2"
        )
        self.assertTrue(first.accepted and second.accepted)
        current = self.system.registry.get_current("checkout", "10.0.0.10:8080")
        old = self.system.registry.get_generation("gen-1")
        self.assertEqual(current.generation_id, "gen-2")
        self.assertEqual(current.instance_id, "new-instance")
        self.assertEqual(old.state, "RETIRED")
        self.assertIsNotNone(old.retired_at)

    def test_stale_ejection_cannot_target_reused_address(self) -> None:
        self.system.cp.register_endpoint(
            0, "checkout", "10.0.0.10:8080", "old", "gen-1"
        )
        self.system.cp.register_endpoint(
            100, "checkout", "10.0.0.10:8080", "new", "gen-2"
        )
        stale = EjectionRequest(
            service="checkout",
            address="10.0.0.10:8080",
            generation_id="gen-1",
            reason="old stats",
            observed_at=110,
        )
        with self.assertRaises(StaleGenerationError):
            self.system.ejections.request_ejection(stale, "cp-old")
        current = self.system.registry.get_current("checkout", "10.0.0.10:8080")
        self.assertTrue(current.is_routable())
        self.assertEqual(len(self.system.ejections.active_records()), 0)

    def test_late_old_health_result_does_not_change_new_generation(self) -> None:
        self.system.cp.register_endpoint(
            0, "checkout", "10.0.0.10:8080", "old", "gen-1"
        )
        self.system.record_health(
            HealthObservation("h1", "gen-1", 1, 10, False, error="timeout")
        )
        self.system.cp.register_endpoint(
            100, "checkout", "10.0.0.10:8080", "new", "gen-2"
        )
        _, applied = self.system.record_health(
            HealthObservation("h2", "gen-1", 2, 120, False, error="timeout")
        )
        self.assertTrue(applied)
        current = self.system.registry.get_current("checkout", "10.0.0.10:8080")
        old = self.system.registry.get_generation("gen-1")
        self.assertEqual(current.health_state, "HEALTHY")
        self.assertEqual(old.health_state, "UNHEALTHY")
        self.assertEqual(self.system.health.statistics_for("gen-1").consecutive_failures, 2)
        self.assertIsNone(self.system.health.statistics_for("gen-2"))

    def test_snapshot_versions_are_monotonic(self) -> None:
        self.system.cp.register_endpoint(0, "svc", "10.0.0.1:8080", "i1", "g1")
        latest = self.system.build_snapshot(1)
        self.assertTrue(self.proxy.apply_snapshot(latest, 1))
        old_snapshot = MeshSnapshot(version=0, generated_at=0)
        self.assertFalse(self.proxy.apply_snapshot(old_snapshot, 2))
        self.assertEqual(self.proxy.snapshot_version, latest.version)
        self.assertEqual(self.proxy.stale_snapshot_rejections, 1)


if __name__ == "__main__":
    unittest.main()
