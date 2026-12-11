"""Deterministic paired throughput and P99 benchmark."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

from .backend import BackendInstance, FaultPlan
from .bounded import MemoryLimits
from .metrics import percentile, ratio
from .models import EjectionRequest, RequestSpec, SERVICE_BILLING, SERVICE_CHECKOUT
from .proxy import Proxy, RetryPolicy, RunToCompletionResult
from .system import MeshSystem


BENCH_ADDRESS = "10.20.99.10:8080"
BENCH_OLD_GEN = "gen-bench-aff-old"
BENCH_NEW_GEN = "gen-bench-aff-new"
BENCH_OLD_INSTANCE = "bench-aff-old"
BENCH_NEW_INSTANCE = "bench-aff-new"
BENCH_EJECTION_ID = "ej-bench-aff-80337"


@dataclass(frozen=True)
class BenchLoadItem:
    index: int
    at_ms: int
    service: str
    method: str
    idempotency_key: Optional[str]
    service_cost_ms: float


@dataclass
class BenchRun:
    label: str
    seed: int
    requests: int
    succeeded: int
    failed: int
    throughput_ops_s: float
    p99_latency_ms: float
    checkout_requests: int
    checkout_succeeded: int
    checkout_p99_ms: float
    billing_requests: int
    billing_succeeded: int
    billing_p99_ms: float
    external_effects: int
    duplicate_replays: int
    completion_ms: int
    memory: Dict[str, Any] = field(default_factory=dict)
    failures: List[Dict[str, Any]] = field(default_factory=list)
    timeline_events: List[Dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "label": self.label,
            "seed": self.seed,
            "requests": self.requests,
            "succeeded": self.succeeded,
            "failed": self.failed,
            "throughput_ops_s": round(self.throughput_ops_s, 6),
            "p99_latency_ms": round(self.p99_latency_ms, 6),
            "checkout_requests": self.checkout_requests,
            "checkout_succeeded": self.checkout_succeeded,
            "checkout_p99_ms": round(self.checkout_p99_ms, 6),
            "billing_requests": self.billing_requests,
            "billing_succeeded": self.billing_succeeded,
            "billing_p99_ms": round(self.billing_p99_ms, 6),
            "external_effects": self.external_effects,
            "duplicate_replays": self.duplicate_replays,
            "completion_ms": self.completion_ms,
            "memory": self.memory,
            "failures": self.failures[:10],
            "timeline_events": self.timeline_events,
        }


def generate_load(
    seed: int = 80337,
    request_count: int = 4_800,
    interval_ms: float = 2.0,
    checkout_ratio: float = 0.75,
) -> List[BenchLoadItem]:
    rng = random.Random(seed)
    checkout_count = int(request_count * checkout_ratio)
    items: List[BenchLoadItem] = []
    for index in range(request_count):
        service = SERVICE_CHECKOUT if index < checkout_count else SERVICE_BILLING
        method = "GET" if rng.random() < 0.80 else "POST"
        key = f"idem-bench-{seed}-{index}" if method == "POST" else None
        cost = round(2.0 + rng.random() * 4.0, 3)
        items.append(
            BenchLoadItem(
                index=index,
                at_ms=int(round(index * interval_ms)),
                service=service,
                method=method,
                idempotency_key=key,
                service_cost_ms=cost,
            )
        )
    return items


class BenchFaultTimeline:
    """Small fault window used only by the paired performance fleet."""

    def __init__(self, system: MeshSystem, proxies: List[Proxy]) -> None:
        self.system = system
        self.proxies = proxies
        self.stage = 0
        self.events: List[Dict[str, Any]] = []

    def apply(self, at: int) -> None:
        if self.stage == 0 and at >= 500:
            old = self.system.fleet.instances_by_generation[BENCH_OLD_GEN]
            old.add_fault(
                FaultPlan(
                    code="CONNECT_TIMEOUT",
                    status="FAILURE",
                    executed=False,
                    latency_ms=20.0,
                    min_at=500,
                    max_at=560,
                    summary="benchmark old endpoint connection failure window",
                )
            )
            self.stage = 1
            self.events.append({"at": at, "event": "fault_window_armed"})

        if self.stage == 1 and at >= 560:
            request = EjectionRequest(
                service=SERVICE_CHECKOUT,
                address=BENCH_ADDRESS,
                generation_id=BENCH_OLD_GEN,
                reason="BENCH_CONSECUTIVE_CONNECT_FAILURES",
                observed_at=560,
                consecutive_failures=5,
                failure_rate=1.0,
                ejection_id=BENCH_EJECTION_ID,
                ttl_ms=5_000,
            )
            receipt = self.system.cp.eject(560, request)
            if not receipt.accepted:
                raise RuntimeError(f"benchmark ejection failed: {receipt.code}")
            self.system.push_all_snapshots(560)
            self.stage = 2
            self.events.append({"at": 560, "event": "old_generation_ejected"})

        if self.stage == 2 and at >= 900:
            new_backend = BackendInstance(
                BENCH_NEW_INSTANCE,
                SERVICE_CHECKOUT,
                BENCH_ADDRESS,
                BENCH_NEW_GEN,
            )
            self.system.fleet.replace_address(new_backend)
            receipt = self.system.cp.register_endpoint(
                900,
                SERVICE_CHECKOUT,
                BENCH_ADDRESS,
                BENCH_NEW_INSTANCE,
                BENCH_NEW_GEN,
            )
            if not receipt.accepted:
                raise RuntimeError(f"benchmark reuse registration failed: {receipt.code}")
            self.system.push_all_snapshots(900)
            self.stage = 3
            self.events.append({"at": 900, "event": "address_reused_new_generation"})

        if self.stage == 3 and at >= 1_500:
            report = self.system.cp.reconcile(1_500)
            self.system.push_all_snapshots(1_500)
            self.stage = 4
            self.events.append({"at": 1500, "event": "reconciled", "repairs": report.repairs})


def build_benchmark_system(fault: bool) -> Tuple[MeshSystem, List[Proxy], Optional[BenchFaultTimeline]]:
    limits = MemoryLimits()
    system = MeshSystem(limits)
    policy = RetryPolicy(max_attempts=3, backoff_ms=25, deadline_ms=1_000)
    proxies = [system.add_proxy(f"bench-proxy-{index}") for index in range(3)]
    for proxy in proxies:
        proxy.policy = policy

    old_backend = BackendInstance(
        BENCH_OLD_INSTANCE, SERVICE_CHECKOUT, BENCH_ADDRESS, BENCH_OLD_GEN
    )
    system.fleet.register(old_backend)
    receipt = system.cp.register_endpoint(
        0, SERVICE_CHECKOUT, BENCH_ADDRESS, BENCH_OLD_INSTANCE, BENCH_OLD_GEN
    )
    if not receipt.accepted:
        raise RuntimeError("benchmark affected endpoint registration failed")

    checkout_addresses = [
        ("10.20.99.11:8080", "bench-checkout-a", "gen-bench-checkout-a"),
        ("10.20.99.12:8080", "bench-checkout-b", "gen-bench-checkout-b"),
        ("10.20.99.13:8080", "bench-checkout-c", "gen-bench-checkout-c"),
        ("10.20.99.14:8080", "bench-checkout-d", "gen-bench-checkout-d"),
    ]
    billing_addresses = [
        ("10.30.99.10:8080", "bench-billing-a", "gen-bench-billing-a"),
        ("10.30.99.11:8080", "bench-billing-b", "gen-bench-billing-b"),
        ("10.30.99.12:8080", "bench-billing-c", "gen-bench-billing-c"),
    ]
    for address, instance_id, generation_id in checkout_addresses + billing_addresses:
        service = SERVICE_CHECKOUT if address.startswith("10.20.") else SERVICE_BILLING
        system.fleet.register(BackendInstance(instance_id, service, address, generation_id))
        result = system.cp.register_endpoint(0, service, address, instance_id, generation_id)
        if not result.accepted:
            raise RuntimeError("benchmark endpoint registration failed")
    system.push_all_snapshots(0)
    timeline = BenchFaultTimeline(system, proxies) if fault else None
    return system, proxies, timeline


def run_load(label: str, load: List[BenchLoadItem], *, fault: bool, seed: int) -> BenchRun:
    system, proxies, timeline = build_benchmark_system(fault)
    latencies: List[float] = []
    checkout_latencies: List[float] = []
    billing_latencies: List[float] = []
    succeeded = 0
    checkout_succeeded = 0
    billing_succeeded = 0
    external_effects = 0
    duplicate_replays = 0
    failures: List[Dict[str, Any]] = []
    max_completion = 0

    for item in load:
        proxy = proxies[item.index % len(proxies)]
        request = RequestSpec(
            request_id=f"bench-{seed}-{item.index}",
            service=item.service,
            method=item.method,
            path=f"/bench/{item.index}",
            idempotency_key=item.idempotency_key,
            payload_fingerprint=f"{item.method}:{item.service}:{item.index}",
            created_at=item.at_ms,
            deadline_ms=2_000,
            service_cost_ms=item.service_cost_ms,
        )
        if timeline is not None:
            timeline.apply(item.at_ms)
        callback: Optional[Callable[[int], None]] = timeline.apply if timeline else None
        result: RunToCompletionResult = proxy.run_to_completion(
            request, item.at_ms, time_callback=callback
        )
        latency = max(0.0, result.completion_at - item.at_ms)
        latencies.append(latency)
        max_completion = max(max_completion, result.completion_at)
        external_effects += result.external_effects
        duplicate_replays += result.duplicate_replays
        succeeded += int(result.success)
        if item.service == SERVICE_CHECKOUT:
            checkout_latencies.append(latency)
            checkout_succeeded += int(result.success)
        else:
            billing_latencies.append(latency)
            billing_succeeded += int(result.success)
        if not result.success:
            failures.append(
                {
                    "index": item.index,
                    "request_id": request.request_id,
                    "service": item.service,
                    "attempts": [attempt.to_dict() for attempt in result.attempts],
                }
            )

    first_at = load[0].at_ms if load else 0
    makespan_ms = max(1, max_completion - first_at)
    return BenchRun(
        label=label,
        seed=seed,
        requests=len(load),
        succeeded=succeeded,
        failed=len(load) - succeeded,
        throughput_ops_s=len(load) / (makespan_ms / 1_000.0),
        p99_latency_ms=percentile(latencies, 99),
        checkout_requests=sum(1 for item in load if item.service == SERVICE_CHECKOUT),
        checkout_succeeded=checkout_succeeded,
        checkout_p99_ms=percentile(checkout_latencies, 99),
        billing_requests=sum(1 for item in load if item.service == SERVICE_BILLING),
        billing_succeeded=billing_succeeded,
        billing_p99_ms=percentile(billing_latencies, 99),
        external_effects=external_effects,
        duplicate_replays=duplicate_replays,
        completion_ms=max_completion,
        memory=system.memory_report(),
        failures=failures,
        timeline_events=list(timeline.events) if timeline is not None else [],
    )


@dataclass
class BenchmarkComparison:
    seed: int
    request_count: int
    baseline: BenchRun
    safe: BenchRun
    throughput_ratio: float
    p99_ratio: float
    checkout_throughput_ratio: float = 0.0
    checkout_p99_ratio: float = 0.0
    billing_success_ratio: float = 0.0
    timeline_events: List[Dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "seed": self.seed,
            "request_count": self.request_count,
            "baseline": self.baseline.to_dict(),
            "safe": self.safe.to_dict(),
            "throughput_ratio": round(self.throughput_ratio, 6),
            "p99_ratio": round(self.p99_ratio, 6),
            "checkout_p99_ratio": round(self.checkout_p99_ratio, 6),
            "billing_success_ratio": round(self.billing_success_ratio, 6),
            "timeline_events": self.timeline_events,
            "thresholds": {
                "throughput_ratio_min": 0.75,
                "p99_ratio_max": 1.15,
            },
        }


def run_benchmark(seed: int = 80337, request_count: int = 4_800) -> BenchmarkComparison:
    load = generate_load(seed=seed, request_count=request_count)
    baseline = run_load("baseline", load, fault=False, seed=seed)
    safe = run_load("protected", load, fault=True, seed=seed)
    return BenchmarkComparison(
        seed=seed,
        request_count=request_count,
        baseline=baseline,
        safe=safe,
        throughput_ratio=ratio(safe.throughput_ops_s, baseline.throughput_ops_s),
        p99_ratio=ratio(safe.p99_latency_ms, baseline.p99_latency_ms),
        checkout_p99_ratio=ratio(safe.checkout_p99_ms, baseline.checkout_p99_ms),
        billing_success_ratio=ratio(safe.billing_succeeded, safe.billing_requests),
        timeline_events=safe.timeline_events,
    )
