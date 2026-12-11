import unittest

from envoy_outlier_ejection_validator.acceptance import run_acceptance
from envoy_outlier_ejection_validator.naive import run_naive_incident
from envoy_outlier_ejection_validator.scenario import (
    audit_canonical,
    canonical_summary,
    run_canonical_scenario,
)


class CanonicalScenarioTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.scenario = run_canonical_scenario()
        cls.summary = canonical_summary(cls.scenario)

    def test_no_safety_violations(self) -> None:
        violations = audit_canonical(self.scenario)
        self.assertEqual(violations, [])
        self.assertEqual(self.summary["violation_count"], 0)

    def test_convergence_within_two_seconds(self) -> None:
        self.assertLessEqual(self.summary["convergence_ms"], 2_000)
        self.assertEqual(self.summary["convergence_ms"], 1_300)

    def test_new_generation_serves_reused_address(self) -> None:
        self.assertEqual(self.summary["current_address_generation"], "gen-checkout-80337-2")
        self.assertEqual(self.summary["new_backend_effects"], 2)
        self.assertEqual(
            self.scenario.system.store.ejections["ej-80337-checkout-gen1"].status,
            "SUPERSEDED",
        )

    def test_charge_has_exactly_one_external_effect(self) -> None:
        charge_attempts = [
            attempt
            for attempt in self.scenario.system.all_attempts()
            if attempt.request_id == "req-charge-80337"
        ]
        self.assertEqual(sum(attempt.external_effects for attempt in charge_attempts), 1)
        self.assertTrue(any(attempt.duplicate for attempt in charge_attempts))

    def test_unaffected_billing_all_succeeds(self) -> None:
        self.assertEqual(self.summary["billing_requests"], 18)
        self.assertEqual(self.summary["billing_succeeded"], 18)

    def test_naive_control_reproduces_incident(self) -> None:
        report = run_naive_incident()
        self.assertGreaterEqual(report["violation_count"], 8)
        codes = {item["code"] for item in report["violations"]}
        required = {
            "ADDRESS_IDENTITY_COLLISION",
            "OLD_FAILURE_STATS_BOUND_TO_ADDRESS",
            "NEW_INSTANCE_EJECTED_BY_OLD_STATS",
            "NON_IDEMPOTENT_RETRY_DUPLICATE_EXECUTION",
            "STALE_PROXY_REQUEST_EXECUTED_ON_NEW_INSTANCE",
            "CONTROL_PLANE_LAST_WRITE_WINS_OSCILLATION",
            "PERMANENT_EJECT_AFTER_RECOVERY",
        }
        self.assertTrue(required.issubset(codes))
        self.assertEqual(report["counts"]["charge_external_executions"], 2)

    def test_quick_acceptance_report_passes(self) -> None:
        report = run_acceptance(quick=True)
        self.assertTrue(report["overall_pass"], report["gates"])
        self.assertEqual(report["gate_summary"]["passed"], report["gate_summary"]["total"])


if __name__ == "__main__":
    unittest.main()
