import unittest

from envoy_outlier_ejection_validator.contracts import run_retry_contracts
from envoy_outlier_ejection_validator.models import RequestSpec
from envoy_outlier_ejection_validator.system import MeshSystem


class RetryIdempotencyTests(unittest.TestCase):
    def test_retry_contracts_all_pass(self) -> None:
        checks = run_retry_contracts()
        self.assertEqual(len(checks), 3)
        for check in checks:
            self.assertTrue(check["passed"], check)

    def test_unkeyed_uncertain_post_is_not_retried(self) -> None:
        system = MeshSystem()
        proxy = system.add_proxy("p")
        from envoy_outlier_ejection_validator.backend import BackendInstance, FaultPlan

        address = "10.0.0.1:8080"
        backend = BackendInstance("b", "svc", address, "g1")
        system.fleet.register(backend)
        system.cp.register_endpoint(0, "svc", address, "b", "g1")
        system.push_snapshot(proxy, 1)
        backend.add_fault(
            FaultPlan(
                request_id="post",
                code="RESPONSE_LOST",
                status="TIMEOUT",
                executed=True,
                outcome_unknown=True,
            )
        )
        request = RequestSpec("post", "svc", "POST", "/charge", created_at=0)
        result = proxy.send_request(request, 0, preferred_address=address)
        self.assertIsNone(result.queued_task)
        self.assertEqual(len(proxy.retry_queue), 0)
        self.assertEqual(system.fleet.total_external_effects(), 1)
        self.assertEqual(system.metrics.non_idempotent_retries_blocked, 1)

    def test_safe_get_stale_generation_is_fenced_then_retried(self) -> None:
        system = MeshSystem()
        proxy = system.add_proxy("p")
        from envoy_outlier_ejection_validator.backend import BackendInstance

        address = "10.0.0.1:8080"
        old = BackendInstance("old", "svc", address, "g1")
        new = BackendInstance("new", "svc", address, "g2")
        system.fleet.register(old)
        system.cp.register_endpoint(0, "svc", address, "old", "g1")
        system.push_snapshot(proxy, 1)
        request = RequestSpec("get", "svc", "GET", "/x", created_at=0)
        initial = proxy.send_request(request, 0, preferred_address=address)
        self.assertEqual(initial.final_attempt.code, "OK")

        system.fleet.replace_address(new)
        system.cp.register_endpoint(50, "svc", address, "new", "g2")
        # Deliberately do not refresh proxy: its route still names g1.
        stale_request = RequestSpec("stale-get", "svc", "GET", "/y", created_at=100)
        stale = proxy.send_request(stale_request, 100, preferred_address=address)
        self.assertEqual(stale.final_attempt.code, "STALE_ENDPOINT_GENERATION")
        self.assertFalse(stale.final_attempt.executed)
        proxy.refresh(110)
        retries = proxy.process_due(200)
        self.assertEqual(len(retries), 1)
        self.assertEqual(retries[0].generation_id, "g2")
        self.assertEqual(retries[0].code, "OK")
        self.assertEqual(new.external_effects, 1)


if __name__ == "__main__":
    unittest.main()
