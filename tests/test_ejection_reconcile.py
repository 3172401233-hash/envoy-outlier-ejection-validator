import unittest

from envoy_outlier_ejection_validator.models import EjectionRequest
from envoy_outlier_ejection_validator.system import MeshSystem


class EjectionReconcileTests(unittest.TestCase):
    def test_ejection_ttl_expires_and_restores_routing(self) -> None:
        system = MeshSystem()
        receipt = system.cp.register_endpoint(
            0, "svc", "10.0.0.1:8080", "instance", "gen-1"
        )
        self.assertTrue(receipt.accepted)
        endpoint = system.registry.get_current("svc", "10.0.0.1:8080")
        request = EjectionRequest(
            service="svc",
            address="10.0.0.1:8080",
            generation_id="gen-1",
            reason="test",
            observed_at=0,
            ttl_ms=100,
            ejection_id="ej-ttl",
        )
        record, created = system.ejections.request_ejection(request, "cp")
        self.assertTrue(created)
        self.assertEqual(endpoint.routing_state, "EJECTED")
        expired = system.ejections.expire_due(100)
        self.assertEqual(len(expired), 1)
        self.assertEqual(record.status, "EXPIRED")
        self.assertEqual(endpoint.routing_state, "ROUTABLE")
        self.assertIsNone(endpoint.ejection_id)

    def test_address_reuse_supersedes_active_old_ejection(self) -> None:
        system = MeshSystem()
        system.cp.register_endpoint(0, "svc", "10.0.0.1:8080", "old", "gen-1")
        request = EjectionRequest(
            service="svc",
            address="10.0.0.1:8080",
            generation_id="gen-1",
            reason="old",
            observed_at=10,
            ttl_ms=1_000,
            ejection_id="ej-old",
        )
        system.ejections.request_ejection(request, "cp")
        receipt = system.cp.register_endpoint(
            50, "svc", "10.0.0.1:8080", "new", "gen-2"
        )
        self.assertTrue(receipt.accepted)
        record = system.store.ejections["ej-old"]
        current = system.registry.get_current("svc", "10.0.0.1:8080")
        self.assertEqual(record.status, "SUPERSEDED")
        self.assertEqual(current.generation_id, "gen-2")
        self.assertTrue(current.is_routable())
        self.assertEqual(len(system.ejections.active_records()), 0)

    def test_reconciler_repairs_half_ejected_pointer(self) -> None:
        system = MeshSystem()
        system.cp.register_endpoint(0, "svc", "10.0.0.1:8080", "instance", "gen-1")
        endpoint = system.registry.get_current("svc", "10.0.0.1:8080")
        endpoint.routing_state = "EJECTED"
        endpoint.ejection_id = "missing-ejection"
        repaired = system.ejections.audit_half_states(10)
        self.assertEqual(len(repaired), 1)
        self.assertEqual(endpoint.routing_state, "ROUTABLE")
        self.assertIsNone(endpoint.ejection_id)

    def test_control_plane_restart_replays_deterministic_ejection(self) -> None:
        system = MeshSystem()
        system.cp.register_endpoint(0, "svc", "10.0.0.1:8080", "old", "gen-1")
        request = EjectionRequest(
            service="svc",
            address="10.0.0.1:8080",
            generation_id="gen-1",
            reason="test",
            observed_at=10,
            ttl_ms=5_000,
            ejection_id="ej-persistent",
        )
        system.cp.eject(10, request)
        info = system.restart_control_plane(100)
        self.assertEqual(info["replayed_commands"], 2)
        record = system.store.ejections.get("ej-persistent")
        self.assertIsNotNone(record)
        self.assertEqual(record.generation_id, "gen-1")
        report = system.cp.reconcile(6_000)
        self.assertEqual(len(report.expired), 1)
        self.assertEqual(len(system.ejections.active_records()), 0)


if __name__ == "__main__":
    unittest.main()
