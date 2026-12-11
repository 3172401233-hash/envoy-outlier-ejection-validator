"""Deterministic outlier detection policy."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from .models import EjectionRequest, EndpointRecord, FailureStatistics


@dataclass(frozen=True)
class OutlierPolicy:
    consecutive_failures: int = 5
    minimum_samples: int = 5
    failure_rate_threshold: float = 0.5
    ejection_ttl_ms: int = 1_200


class OutlierDetector:
    """Evaluate only statistics belonging to the endpoint's current generation."""

    def __init__(self, policy: Optional[OutlierPolicy] = None) -> None:
        self.policy = policy or OutlierPolicy()

    def evaluate(
        self,
        endpoint: Optional[EndpointRecord],
        statistics: Optional[FailureStatistics],
        at: int,
        *,
        reason: str = "CONSECUTIVE_FAILURES",
    ) -> Optional[EjectionRequest]:
        if endpoint is None or statistics is None:
            return None
        policy = self.policy
        consecutive_hit = statistics.consecutive_failures >= policy.consecutive_failures
        rate_hit = (
            statistics.window_sample_count() >= policy.minimum_samples
            and statistics.failure_rate() >= policy.failure_rate_threshold
        )
        if not (consecutive_hit or rate_hit):
            return None
        selected_reason = reason if consecutive_hit else "FAILURE_RATE"
        return EjectionRequest(
            service=endpoint.service,
            address=endpoint.address,
            generation_id=endpoint.generation_id,
            reason=selected_reason,
            observed_at=at,
            consecutive_failures=statistics.consecutive_failures,
            failure_rate=statistics.failure_rate(),
            ttl_ms=policy.ejection_ttl_ms,
            source="outlier-detector",
        )
