import unittest

from envoy_outlier_ejection_validator.performance import run_benchmark


class PerformanceSloTests(unittest.TestCase):
    def test_paired_benchmark_meets_slo(self) -> None:
        comparison = run_benchmark(seed=80337, request_count=2_400)
        self.assertGreaterEqual(comparison.throughput_ratio, 0.75)
        self.assertLessEqual(comparison.p99_ratio, 1.15)
        self.assertLessEqual(comparison.checkout_p99_ratio, 1.15)
        self.assertEqual(comparison.safe.failed, 0)
        self.assertEqual(
            comparison.safe.billing_succeeded,
            comparison.safe.billing_requests,
        )
        self.assertGreater(comparison.safe.requests, 0)


if __name__ == "__main__":
    unittest.main()
