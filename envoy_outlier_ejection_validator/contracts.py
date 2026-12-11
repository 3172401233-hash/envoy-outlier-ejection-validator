"""Focused retry/idempotency contracts used by acceptance and tests."""

from __future__ import annotations

from typing import Any, Dict, List

from .backend import BackendInstance, FaultPlan
from .models import RequestSpec
from .system import MeshSystem


def _ready_system(address: str = "10.0.0.1:8080", generation: str = "gen-contract-1") -> tuple[MeshSystem, Any]:
    system = MeshSystem()
    proxy = system.add_proxy("contract-proxy")
    backend = BackendInstance("contract-instance", "svc", address, generation)
    system.fleet.register(backend)
    receipt = system.cp.register_endpoint(0, "svc", address, "contract-instance", generation)
    if not receipt.accepted:
        raise RuntimeError(receipt.detail)
    system.push_snapshot(proxy, 1)
    return system, proxy


def run_retry_contracts() -> List[Dict[str, Any]]:
    checks: List[Dict[str, Any]] = []

    # Unkeyed non-idempotent POST whose effect may have happened must not be retried.
    system, proxy = _ready_system()
    address = "10.0.0.1:8080"
    system.fleet.current_instance(address).add_fault(
        FaultPlan(
            request_id="unsafe-uncertain",
            code="RESPONSE_LOST",
            status="TIMEOUT",
            executed=True,
            outcome_unknown=True,
            summary="side effect committed before response loss",
        )
    )
    request = RequestSpec(
        "unsafe-uncertain", "svc", "POST", "/charge", created_at=0, service_cost_ms=1.0
    )
    result = proxy.send_request(request, 0, preferred_address=address)
    passed = (
        result.final_attempt.code == "RESPONSE_LOST"
        and result.queued_task is None
        and len(proxy.retry_queue) == 0
        and system.fleet.total_external_effects() == 1
        and system.metrics.non_idempotent_retries_blocked == 1
    )
    checks.append(
        {
            "id": "non_idempotent_uncertain_not_retried",
            "passed": passed,
            "actual": {
                "code": result.final_attempt.code,
                "queued": result.queued_task is not None,
                "queue_entries": len(proxy.retry_queue),
                "external_effects": system.fleet.total_external_effects(),
                "blocked": system.metrics.non_idempotent_retries_blocked,
            },
        }
    )

    # A failure before execution has no external result and may safely retry.
    system, proxy = _ready_system(address="10.0.0.2:8080", generation="gen-contract-2")
    address = "10.0.0.2:8080"
    system.fleet.current_instance(address).add_fault(
        FaultPlan(
            request_id="unsafe-connect",
            code="CONNECT_TIMEOUT",
            status="FAILURE",
            executed=False,
            min_at=0,
            max_at=0,
            latency_ms=10.0,
        )
    )
    request = RequestSpec(
        "unsafe-connect", "svc", "POST", "/create", created_at=0, service_cost_ms=1.0
    )
    initial = proxy.send_request(request, 0, preferred_address=address)
    retry_attempts = proxy.process_due(100)
    retry = retry_attempts[-1]
    passed = (
        initial.final_attempt.executed is False
        and retry.code == "OK"
        and retry.external_effects == 1
        and system.fleet.total_external_effects() == 1
    )
    checks.append(
        {
            "id": "pre_execution_failure_retried_once",
            "passed": passed,
            "actual": {
                "initial_code": initial.final_attempt.code,
                "retry_code": retry.code,
                "external_effects": system.fleet.total_external_effects(),
            },
        }
    )

    # An idempotency key makes a retry safe even when the address generation is reused.
    system, proxy = _ready_system(address="10.0.0.3:8080", generation="gen-contract-3-old")
    address = "10.0.0.3:8080"
    old = system.fleet.current_instance(address)
    old.add_fault(
        FaultPlan(
            request_id="keyed-charge",
            code="RESPONSE_LOST",
            status="TIMEOUT",
            executed=True,
            outcome_unknown=True,
            summary="keyed charge applied",
        )
    )
    request = RequestSpec(
        "keyed-charge",
        "svc",
        "POST",
        "/charge",
        idempotency_key="keyed-charge-key",
        payload_fingerprint="charge:100",
        created_at=0,
    )
    initial = proxy.send_request(request, 0, preferred_address=address)
    new_backend = BackendInstance("new-instance", "svc", address, "gen-contract-3-new")
    system.fleet.replace_address(new_backend)
    system.cp.register_endpoint(
        50, "svc", address, "new-instance", "gen-contract-3-new"
    )
    system.push_snapshot(proxy, 50)
    retry_attempts = proxy.process_due(100)
    retry = retry_attempts[-1]
    ledger = system.ledger.get("keyed-charge-key")
    passed = (
        initial.final_attempt.external_effects == 1
        and retry.duplicate is True
        and retry.code == "IDEMPOTENT_REPLAY"
        and old.external_effects == 1
        and new_backend.external_effects == 0
        and ledger is not None
        and ledger.external_effects == 1
    )
    checks.append(
        {
            "id": "idempotency_key_across_address_reuse",
            "passed": passed,
            "actual": {
                "initial_code": initial.final_attempt.code,
                "retry_code": retry.code,
                "retry_duplicate": retry.duplicate,
                "old_effects": old.external_effects,
                "new_effects": new_backend.external_effects,
                "ledger_effects": ledger.external_effects if ledger else None,
            },
        }
    )
    return checks
