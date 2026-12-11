"""Small deterministic counters and latency percentile helpers."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Dict, List


@dataclass
class MeshMetrics:
    requests_total: int = 0
    requests_succeeded: int = 0
    requests_failed: int = 0
    initial_attempts: int = 0
    retry_attempts: int = 0
    retries_scheduled: int = 0
    retries_drained: int = 0
    duplicate_replays: int = 0
    stale_generation_rejections: int = 0
    stale_snapshot_rejections: int = 0
    non_idempotent_retries_blocked: int = 0
    ejection_commands_accepted: int = 0
    ejection_commands_rejected: int = 0
    recovery_commands_accepted: int = 0
    reconcile_repairs: int = 0
    capacity_rejections: int = 0
    external_effects: int = 0
    duplicate_external_effects_prevented: int = 0
    billing_requests: int = 0
    billing_succeeded: int = 0
    checkout_requests: int = 0
    checkout_succeeded: int = 0
    counters: Dict[str, int] = field(default_factory=dict)

    def increment(self, name: str, amount: int = 1) -> None:
        self.counters[name] = self.counters.get(name, 0) + amount

    def as_dict(self) -> Dict[str, int]:
        data = {
            key: value
            for key, value in self.__dict__.items()
            if isinstance(value, int) and key != "counters"
        }
        data.update(self.counters)
        return dict(sorted(data.items()))


def percentile(samples: List[float], percent: float) -> float:
    """Nearest-rank percentile; deterministic for equal inputs."""
    if not samples:
        return 0.0
    ordered = sorted(samples)
    rank = math.ceil((percent / 100.0) * len(ordered))
    rank = max(1, min(len(ordered), rank))
    return float(ordered[rank - 1])


def ratio(numerator: float, denominator: float) -> float:
    if denominator <= 0:
        return 0.0
    return numerator / denominator
