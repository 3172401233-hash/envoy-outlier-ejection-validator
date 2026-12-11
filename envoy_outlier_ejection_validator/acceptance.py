"""Acceptance gates and JSON report generation."""

from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from .contracts import run_retry_contracts
from .naive import run_naive_incident
from .performance import run_benchmark
from .pressure import run_memory_pressure
from .scenario import (
    CHECKOUT_ADDRESS,
    EJECTION_ID,
    GEN_NEW,
    NEW_INSTANCE,
    canonical_summary,
    run_canonical_scenario,
)


def _json_default(value: Any) -> Any:
    if hasattr(value, "to_dict"):
        return value.to_dict()
    if isinstance(value, (set, tuple)):
        return list(value)
    return str(value)


def fingerprint(data: Any) -> str:
    raw = json.dumps(
        data,
        sort_keys=True,
        ensure_ascii=False,
        default=_json_default,
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def _memory_within_limits(memory: Dict[str, Any]) -> tuple[bool, List[str]]:
    problems: List[str] = []
    state = memory.get("state", {})
    for family, usage in state.items():
        if not isinstance(usage, dict):
            continue
        if usage.get("max_entries") and usage.get("entries", 0) > usage["max_entries"]:
            problems.append(f"{family}: entries {usage['entries']}>{usage['max_entries']}")
        if usage.get("max_bytes") and usage.get("estimated_bytes", 0) > usage["max_bytes"]:
            problems.append(
                f"{family}: bytes {usage['estimated_bytes']}>{usage['max_bytes']}"
            )
    for proxy_id, proxy_memory in memory.get("proxies", {}).items():
        queue = proxy_memory.get("retry_queue", {})
        if queue.get("max_entries") and queue.get("entries", 0) > queue["max_entries"]:
            problems.append(f"{proxy_id}: retry queue entry limit")
        if queue.get("max_bytes") and queue.get("estimated_bytes", 0) > queue["max_bytes"]:
            problems.append(f"{proxy_id}: retry queue byte limit")
    return not problems, problems


def run_acceptance(
    *,
    quick: bool = False,
    output_path: Optional[str] = None,
    trace_path: Optional[str] = None,
) -> Dict[str, Any]:
    started = time.perf_counter()
    scenario = run_canonical_scenario()
    canonical = canonical_summary(scenario)
    first_fingerprint = fingerprint(canonical)

    replay_scenario = run_canonical_scenario()
    replay_canonical = canonical_summary(replay_scenario)
    second_fingerprint = fingerprint(replay_canonical)

    naive = run_naive_incident()
    contracts = run_retry_contracts()
    pressure = run_memory_pressure()

    benchmark_configs = [(80337, 2_400)] if quick else [(80337, 4_800), (7, 2_400), (42, 2_400)]
    benchmarks = [
        run_benchmark(seed=seed, request_count=count).to_dict()
        for seed, count in benchmark_configs
    ]

    system = scenario.system
    current = system.registry.get_current("checkout", CHECKOUT_ADDRESS)
    ejection_record = system.store.ejections.get(EJECTION_ID)
    memory_ok, memory_problems = _memory_within_limits(canonical["memory"])

    gates: List[Dict[str, Any]] = []

    def gate(
        gate_id: str,
        name: str,
        passed: bool,
        actual: Any,
        threshold: str = "",
    ) -> None:
        gates.append(
            {
                "id": gate_id,
                "name": name,
                "passed": bool(passed),
                "threshold": threshold,
                "actual": actual,
            }
        )

    gate(
        "canonical_zero_safety_violations",
        "Canonical incident has zero safety invariant violations",
        canonical["violation_count"] == 0,
        {"violation_count": canonical["violation_count"], "violations": canonical["violations"]},
        "0 violations",
    )
    gate(
        "convergence_within_2s",
        "Fault convergence completes within 2000 ms",
        canonical["convergence_ms"] <= 2_000,
        {"convergence_ms": canonical["convergence_ms"]},
        "<= 2000 ms",
    )
    gate(
        "one_valid_generation_per_address",
        "Reused address points only to the new registration generation",
        current is not None
        and current.generation_id == GEN_NEW
        and current.instance_id == NEW_INSTANCE
        and current.is_routable()
        and canonical["metrics"].get("stale_generation_rejections", 0) >= 1,
        current.to_dict() if current is not None else None,
        "current generation = " + GEN_NEW,
    )

    receipt_by_label = {item.get("label"): item for item in canonical["receipts"]}
    stale_eject_receipt = receipt_by_label.get("late-old-generation-ejection-rejected", {})
    stale_cp_receipt = receipt_by_label.get("stale-control-plane-version-cas-rejected", {})
    stale_recovery_receipt = receipt_by_label.get(
        "stale-recovery-version-cas-rejected", {}
    )
    gate(
        "stale_updates_cannot_overwrite_new_generation",
        "Old health stats, ejection and control-plane writes are fenced",
        stale_eject_receipt.get("accepted") is False
        and stale_eject_receipt.get("code") == "STALE_EJECTION_GENERATION"
        and stale_cp_receipt.get("accepted") is False
        and stale_cp_receipt.get("code") == "STALE_STATE_VERSION"
        and stale_recovery_receipt.get("accepted") is False
        and stale_recovery_receipt.get("code") == "STALE_STATE_VERSION",
        {
            "late_ejection": stale_eject_receipt,
            "stale_cp_eject": stale_cp_receipt,
            "stale_cp_recovery": stale_recovery_receipt,
        },
        "all stale commands rejected",
    )

    charge_effects = sum(
        int(attempt.get("external_effects", 0)) for attempt in canonical["charge_attempts"]
    )
    charge_ledger = system.ledger.get("idem-charge-80337")
    gate(
        "retry_exactly_one_external_effect",
        "Keyed retry across response loss and address reuse has one effect",
        charge_effects == 1
        and canonical["metrics"].get("duplicate_replays", 0) >= 1
        and charge_ledger is not None
        and charge_ledger.external_effects == 1,
        {
            "charge_attempt_effects": charge_effects,
            "duplicate_replays": canonical["metrics"].get("duplicate_replays"),
            "ledger_effects": charge_ledger.external_effects if charge_ledger else None,
        },
        "exactly 1 external effect",
    )

    gate(
        "control_plane_recovery_no_permanent_state",
        "Journal replay and reconciliation leave no active/half ejection",
        len(system.ejections.active_records()) == 0
        and ejection_record is not None
        and ejection_record.status == "SUPERSEDED"
        and scenario.restart_info is not None
        and scenario.restart_info["replayed_commands"] == 10
        and system.retry_queue_total() == 0,
        {
            "active_ejections": len(system.ejections.active_records()),
            "canonical_ejection_status": ejection_record.status if ejection_record else None,
            "restart": scenario.restart_info,
            "retry_queue_total": system.retry_queue_total(),
        },
        "0 active ejections and 0 queued retries",
    )

    proxy_convergence = {}
    proxies_ok = True
    for proxy_id, proxy in system.proxies.items():
        route = proxy.routes.get(current.key) if current is not None else None
        ok = (
            route is not None
            and route.generation_id == GEN_NEW
            and proxy.snapshot_version >= system.store.global_version
            and len(proxy.retry_queue) == 0
        )
        proxies_ok = proxies_ok and ok
        proxy_convergence[proxy_id] = {
            "snapshot_version": proxy.snapshot_version,
            "global_version": system.store.global_version,
            "address_generation": route.generation_id if route else None,
            "retry_queue_entries": len(proxy.retry_queue),
            "converged": ok,
        }
    gate(
        "all_proxies_converged",
        "All three proxies apply the final generation snapshot and drain retries",
        proxies_ok,
        proxy_convergence,
        "all proxies on GEN_NEW",
    )

    gate(
        "unaffected_service_available",
        "Independent billing service completes all canonical traffic",
        canonical["billing_succeeded"] == canonical["billing_requests"]
        and canonical["billing_requests"] >= 18,
        {
            "requests": canonical["billing_requests"],
            "succeeded": canonical["billing_succeeded"],
        },
        "18/18 billing requests",
    )

    contracts_passed = all(check["passed"] for check in contracts)
    gate(
        "retry_contracts",
        "Non-idempotent uncertainty, pre-exec retry and keyed reuse contracts",
        contracts_passed,
        contracts,
        "all retry contracts pass",
    )

    required_naive_codes = {
        "ADDRESS_IDENTITY_COLLISION",
        "OLD_FAILURE_STATS_BOUND_TO_ADDRESS",
        "NEW_INSTANCE_EJECTED_BY_OLD_STATS",
        "NON_IDEMPOTENT_RETRY_DUPLICATE_EXECUTION",
        "STALE_PROXY_REQUEST_EXECUTED_ON_NEW_INSTANCE",
        "CONTROL_PLANE_LAST_WRITE_WINS_OSCILLATION",
        "PERMANENT_EJECT_AFTER_RECOVERY",
        "HALF_DRAIN_OR_EJECT_STATE",
    }
    naive_codes = {item["code"] for item in naive["violations"]}
    gate(
        "naive_negative_control_reproduces_pathologies",
        "Unsafe implementation reproduces the reported failure classes",
        naive["violation_count"] >= 8 and required_naive_codes.issubset(naive_codes),
        {"violation_count": naive["violation_count"], "codes": sorted(naive_codes)},
        ">=8 violations and all required pathology codes",
    )

    throughput_ratio_min = min(item["throughput_ratio"] for item in benchmarks)
    p99_ratio_max = max(item["p99_ratio"] for item in benchmarks)
    checkout_p99_ratio_max = max(item["checkout_p99_ratio"] for item in benchmarks)
    all_benchmark_success = all(
        item["safe"]["failed"] == 0
        and item["baseline"]["failed"] == 0
        and item["safe"]["billing_succeeded"] == item["safe"]["billing_requests"]
        for item in benchmarks
    )
    gate(
        "performance_slo",
        "Throughput >=75% baseline and P99 overhead <=15% across seeds",
        throughput_ratio_min >= 0.75
        and p99_ratio_max <= 1.15
        and checkout_p99_ratio_max <= 1.15
        and all_benchmark_success,
        {
            "throughput_ratio_min": round(throughput_ratio_min, 6),
            "p99_ratio_max": round(p99_ratio_max, 6),
            "checkout_p99_ratio_max": round(checkout_p99_ratio_max, 6),
            "benchmarks": benchmarks,
        },
        "throughput ratio >=0.75; P99 ratio <=1.15",
    )

    gate(
        "memory_bounds_enforced",
        "Endpoint, ejection, retry, health and dedup state have real caps",
        memory_ok and pressure["all_caps_enforced"],
        {"canonical_memory_problems": memory_problems, "pressure": pressure},
        "no limit violations; pressure triggers CapacityExceeded",
    )

    gate(
        "deterministic_replay",
        "Two canonical runs produce identical fingerprints",
        first_fingerprint == second_fingerprint,
        {"first": first_fingerprint, "second": second_fingerprint},
        "fingerprints equal",
    )

    passed_count = sum(1 for gate_item in gates if gate_item["passed"])
    report = {
        "task": "envoy-outlier-ejection-validator",
        "overall_pass": passed_count == len(gates),
        "gate_summary": {"passed": passed_count, "total": len(gates)},
        "thresholds": {
            "convergence_ms": 2_000,
            "throughput_ratio_min": 0.75,
            "p99_ratio_max": 1.15,
        },
        "fingerprints": {"canonical": first_fingerprint, "replay": second_fingerprint},
        "gates": gates,
        "canonical": canonical,
        "naive_control": naive,
        "retry_contracts": contracts,
        "memory_pressure": pressure,
        "benchmarks": benchmarks,
        "elapsed_seconds": round(time.perf_counter() - started, 6),
    }

    if output_path is not None:
        output = Path(output_path)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(
            json.dumps(report, indent=2, ensure_ascii=False, default=_json_default) + "\n",
            encoding="utf-8",
        )
    if trace_path is not None:
        trace = Path(trace_path)
        trace.parent.mkdir(parents=True, exist_ok=True)
        with trace.open("w", encoding="utf-8") as handle:
            for event in canonical["events"]:
                handle.write(
                    json.dumps(event, ensure_ascii=False, default=_json_default) + "\n"
                )
    return report
