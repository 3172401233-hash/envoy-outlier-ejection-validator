"""Canonical deterministic incident matching the task statement."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .backend import BackendInstance, FaultPlan
from .control import StateCommand
from .models import (
    EjectionStatus,
    HealthObservation,
    RequestSpec,
    SERVICE_BILLING,
    SERVICE_CHECKOUT,
)
from .outlier import OutlierDetector
from .proxy import ProxyResult
from .system import MeshSystem


CHECKOUT_ADDRESS = "10.20.0.10:8080"
OLD_INSTANCE = "checkout-old-80337"
NEW_INSTANCE = "checkout-new-80337"
GEN_OLD = "gen-checkout-80337-1"
GEN_NEW = "gen-checkout-80337-2"

CHECKOUT_ENDPOINTS = [
    ("10.20.0.11:8080", "checkout-healthy-a-80337", "gen-checkout-a-1"),
    ("10.20.0.12:8080", "checkout-healthy-b-80337", "gen-checkout-b-1"),
    ("10.20.0.13:8080", "checkout-healthy-c-80337", "gen-checkout-c-1"),
    ("10.20.0.14:8080", "checkout-healthy-d-80337", "gen-checkout-d-1"),
]
BILLING_ENDPOINTS = [
    ("10.30.0.10:8080", "billing-primary-80337", "gen-billing-a-1"),
    ("10.30.0.11:8080", "billing-replica-b-80337", "gen-billing-b-1"),
    ("10.30.0.12:8080", "billing-replica-c-80337", "gen-billing-c-1"),
]

FAULT_DETECTED_AT = 500
EJECTION_AT = 700
ADDRESS_REUSE_AT = 950
CONTROL_RESTART_AT = 1250
CONVERGED_AT = 1800
EJECTION_ID = "ej-80337-checkout-gen1"


@dataclass
class CanonicalScenario:
    system: MeshSystem
    timeline: Dict[str, int]
    receipts: List[Dict[str, Any]] = field(default_factory=list)
    normal_results: List[ProxyResult] = field(default_factory=list)
    billing_results: List[ProxyResult] = field(default_factory=list)
    retry_attempts: List[Any] = field(default_factory=list)
    restart_info: Optional[Dict[str, Any]] = None
    final_reconcile: Any = None
    convergence_ms: int = CONVERGED_AT - FAULT_DETECTED_AT

    def add_receipt(self, receipt: Any, label: str) -> None:
        data = receipt.to_dict() if hasattr(receipt, "to_dict") else dict(receipt)
        data["label"] = label
        self.receipts.append(data)


def _register_endpoint(
    system: MeshSystem,
    at: int,
    service: str,
    address: str,
    instance_id: str,
    generation_id: str,
) -> BackendInstance:
    backend = BackendInstance(instance_id, service, address, generation_id)
    system.fleet.register(backend)
    receipt = system.cp.register_endpoint(at, service, address, instance_id, generation_id)
    if not receipt.accepted:
        raise RuntimeError(f"setup registration failed: {receipt.code} {receipt.detail}")
    return backend


def run_canonical_scenario() -> CanonicalScenario:
    system = MeshSystem()
    alpha = system.add_proxy("proxy-alpha")
    beta = system.add_proxy("proxy-beta")
    gamma = system.add_proxy("proxy-gamma")

    old_backend = _register_endpoint(
        system, 0, SERVICE_CHECKOUT, CHECKOUT_ADDRESS, OLD_INSTANCE, GEN_OLD
    )
    for address, instance_id, generation_id in CHECKOUT_ENDPOINTS:
        _register_endpoint(system, 0, SERVICE_CHECKOUT, address, instance_id, generation_id)
    for address, instance_id, generation_id in BILLING_ENDPOINTS:
        _register_endpoint(system, 0, SERVICE_BILLING, address, instance_id, generation_id)

    standby_base_version = system.store.global_version
    system.push_all_snapshots(10)
    scenario = CanonicalScenario(
        system=system,
        timeline={
            "initial_registration": 0,
            "initial_snapshot": 10,
            "fault_detected": FAULT_DETECTED_AT,
            "ejection_requested": EJECTION_AT,
            "address_reused": ADDRESS_REUSE_AT,
            "control_plane_restart": CONTROL_RESTART_AT,
            "converged": CONVERGED_AT,
        },
    )
    system.trace(0, "topology_registered", endpoints=len(system.registry.current_endpoints()))

    # Normal baseline traffic before the incident; round-robin reaches every instance.
    for index in range(12):
        at = 100 + index * 10
        request = RequestSpec(
            request_id=f"normal-checkout-{index:02d}-80337",
            service=SERVICE_CHECKOUT,
            method="GET",
            path=f"/orders/{80337 + index}",
            created_at=at,
            service_cost_ms=1.0,
        )
        result = alpha.send_request(request, at)
        scenario.normal_results.append(result)
        if not result.success:
            raise RuntimeError("pre-fault normal checkout request failed")

    # Unaffected billing traffic runs throughout the incident.
    for index in range(18):
        at = 120 + index * 90
        proxy = system.proxies[f"proxy-{'alpha beta gamma'.split()[index % 3]}"]
        request = RequestSpec(
            request_id=f"billing-{index:02d}-80337",
            service=SERVICE_BILLING,
            method="GET",
            path=f"/accounts/{80337 + index}",
            created_at=at,
            service_cost_ms=1.2,
        )
        result = proxy.send_request(request, at)
        scenario.billing_results.append(result)
        if not result.success:
            raise RuntimeError(f"unaffected billing request failed at {at}: {result.final_attempt.code}")

    # Five consecutive unhealthy active-health observations belong only to GEN_OLD.
    for sequence in range(1, 6):
        at = 400 + sequence * 20
        observation = HealthObservation(
            observation_id=f"health-old-{sequence}-80337",
            generation_id=GEN_OLD,
            sequence=sequence,
            observed_at=at,
            healthy=False,
            check_kind="active_health",
            latency_ms=12.0 + sequence,
            error="timeout" if sequence >= 3 else "upstream_503",
        )
        statistics, applied = system.record_health(observation)
        system.trace(
            at,
            "health_observation",
            generation=GEN_OLD,
            sequence=sequence,
            applied_to_authoritative_record=applied,
            consecutive_failures=statistics.consecutive_failures,
        )

    # A non-idempotent-looking charge carries an idempotency key and its response is lost
    # only after the old backend has performed the external effect.
    old_backend.add_fault(
        FaultPlan(
            request_id="req-charge-80337",
            code="RESPONSE_LOST",
            status="TIMEOUT",
            executed=True,
            http_status=200,
            latency_ms=18.0,
            outcome_unknown=True,
            summary="charge ORD-80337 committed; response lost",
        )
    )
    charge_request = RequestSpec(
        request_id="req-charge-80337",
        service=SERVICE_CHECKOUT,
        method="POST",
        path="/charges",
        idempotency_key="idem-charge-80337",
        payload_fingerprint="charge:ORD-80337:amount-100",
        created_at=650,
        service_cost_ms=3.0,
    )
    charge_result = beta.send_request(charge_request, 650, preferred_address=CHECKOUT_ADDRESS)
    if charge_result.final_attempt.code != "RESPONSE_LOST":
        raise RuntimeError("canonical charge fault was not injected")
    system.trace(
        650,
        "charge_executed_then_response_lost",
        request_id=charge_request.request_id,
        generation=GEN_OLD,
        external_effects=charge_result.final_attempt.external_effects,
        retry_due=charge_result.queued_task.due_at if charge_result.queued_task else None,
    )

    # Outlier detector reads only GEN_OLD statistics and requests ejection of GEN_OLD.
    old_endpoint = system.registry.get_current(SERVICE_CHECKOUT, CHECKOUT_ADDRESS)
    old_statistics = system.health.statistics_for(GEN_OLD)
    ejection_request = OutlierDetector().evaluate(old_endpoint, old_statistics, EJECTION_AT)
    if ejection_request is None or ejection_request.generation_id != GEN_OLD:
        raise RuntimeError("outlier detector did not select the old generation")
    ejection_request.ejection_id = EJECTION_ID
    ejection_receipt = system.cp.eject(EJECTION_AT, ejection_request, cp_id="cp-primary")
    scenario.add_receipt(ejection_receipt, "eject-old-generation")
    if not ejection_receipt.accepted:
        raise RuntimeError("safe ejection of old generation was rejected")
    ejection_record, ejection_created = ejection_receipt.result
    ejection_id = EJECTION_ID
    if ejection_record.ejection_id != EJECTION_ID:
        raise RuntimeError("ejection record id did not match deterministic command identity")
    system.trace(
        EJECTION_AT,
        "ejection_accepted",
        ejection_id=ejection_id,
        generation=GEN_OLD,
        expires_at=ejection_record.expires_at,
        version=ejection_receipt.version,
    )

    # Proxy propagation is intentionally uneven.
    system.push_snapshot(alpha, 760)
    system.trace(760, "snapshot_delivered", proxy="proxy-alpha", version=alpha.snapshot_version)

    # Beta's safe GET reaches the old address before its ejection snapshot arrives;
    # the old process fails before executing the request.
    old_backend.add_fault(
        FaultPlan(
            request_id="req-get-order-80337",
            code="CONNECT_TIMEOUT",
            status="FAILURE",
            executed=False,
            latency_ms=50.0,
            summary="old instance unavailable before request execution",
        )
    )
    get_request = RequestSpec(
        request_id="req-get-order-80337",
        service=SERVICE_CHECKOUT,
        method="GET",
        path="/orders/ORD-80337",
        created_at=800,
        service_cost_ms=2.0,
    )
    get_result = beta.send_request(get_request, 800, preferred_address=CHECKOUT_ADDRESS)
    if get_result.final_attempt.code != "CONNECT_TIMEOUT":
        raise RuntimeError("canonical GET connect fault was not injected")
    system.trace(
        800,
        "beta_get_failed_before_execution",
        request_id=get_request.request_id,
        retry_due=get_result.queued_task.due_at if get_result.queued_task else None,
    )

    # Beta receives the ejection snapshot immediately after its in-flight failure.
    system.push_snapshot(beta, 820)
    system.trace(820, "snapshot_delivered", proxy="proxy-beta", version=beta.snapshot_version)

    # Beta processes the idempotent charge retry after receiving ejection.  The shared
    # ledger returns the original outcome and never calls a backend again.
    scenario.retry_attempts.extend(beta.process_due(850))
    charge_retry = [
        attempt for attempt in scenario.retry_attempts if attempt.request_id == charge_request.request_id
    ][-1]
    if not charge_retry.duplicate or charge_retry.code != "IDEMPOTENT_REPLAY":
        raise RuntimeError("charge retry did not hit the idempotency ledger")
    system.trace(
        850,
        "charge_retry_deduplicated",
        request_id=charge_request.request_id,
        duplicate=charge_retry.duplicate,
    )

    # Address reuse: a new unique instance and generation take the same socket address.
    new_backend = BackendInstance(NEW_INSTANCE, SERVICE_CHECKOUT, CHECKOUT_ADDRESS, GEN_NEW)
    replaced_old_backend = system.fleet.replace_address(new_backend)
    reuse_receipt = system.cp.register_endpoint(
        ADDRESS_REUSE_AT,
        SERVICE_CHECKOUT,
        CHECKOUT_ADDRESS,
        NEW_INSTANCE,
        GEN_NEW,
    )
    scenario.add_receipt(reuse_receipt, "register-reused-address-generation-2")
    if not reuse_receipt.accepted:
        raise RuntimeError("new generation registration failed")
    closed_ejections = system.ejections.close_generation(
        system.registry.get_current(SERVICE_CHECKOUT, CHECKOUT_ADDRESS).key,
        GEN_OLD,
        ADDRESS_REUSE_AT,
        reason="ADDRESS_GENERATION_REUSED",
    )
    # The registration command already closes the old ejection; this explicit call is
    # idempotent and documents the boundary at the scenario layer.
    system.trace(
        ADDRESS_REUSE_AT,
        "address_reused_by_new_generation",
        address=CHECKOUT_ADDRESS,
        old_generation=GEN_OLD,
        new_generation=GEN_NEW,
        old_ejection_closed=len(closed_ejections),
        version=reuse_receipt.version,
    )

    system.push_snapshot(alpha, 960)
    system.push_snapshot(beta, 1050)
    system.trace(960, "snapshot_delivered", proxy="proxy-alpha", version=alpha.snapshot_version)
    system.trace(1050, "snapshot_delivered", proxy="proxy-beta", version=beta.snapshot_version)

    # Late health result and late outlier ejection both carry GEN_OLD.
    late_health = HealthObservation(
        observation_id="health-old-late-6-80337",
        generation_id=GEN_OLD,
        sequence=6,
        observed_at=980,
        healthy=False,
        error="timeout",
    )
    _, health_applied = system.record_health(late_health)
    current_after_reuse = system.registry.get_current(SERVICE_CHECKOUT, CHECKOUT_ADDRESS)
    stale_ejection_request = OutlierDetector().evaluate(
        old_endpoint, old_statistics, 1000, reason="LATE_OLD_STATS"
    )
    stale_ejection_receipt = system.cp.eject(1000, stale_ejection_request)
    scenario.add_receipt(stale_ejection_receipt, "late-old-generation-ejection-rejected")
    system.trace(
        980,
        "late_old_health_ignored_for_current_generation",
        applied_to_old_record=health_applied,
        current_generation=current_after_reuse.generation_id,
        current_health=current_after_reuse.health_state,
    )
    system.trace(
        1000,
        "late_old_ejection_rejected",
        accepted=stale_ejection_receipt.accepted,
        code=stale_ejection_receipt.code,
    )

    # A partitioned standby control plane replays a version-3-era command with a
    # stale expected version.  The optimistic CAS rejects it before mutation.
    stale_cp_command = StateCommand(
        kind="EJECT_ENDPOINT",
        at=1020,
        cp_id="cp-standby-partitioned",
        command_id="cmd-stale-standby-eject-80337",
        payload=stale_ejection_request.to_dict(),
        expected_version=standby_base_version,
    )
    stale_cp_receipt = system.standby_cp.submit(stale_cp_command)
    scenario.add_receipt(stale_cp_receipt, "stale-control-plane-version-cas-rejected")
    system.trace(
        1020,
        "stale_control_plane_overwrite_rejected",
        accepted=stale_cp_receipt.accepted,
        code=stale_cp_receipt.code,
        expected_version=standby_base_version,
        current_version=stale_cp_receipt.version,
    )

    # Beta's waiting GET retry now resolves through the refreshed snapshot to GEN_NEW
    # at the same address.  Generation gate and fresh stats allow the healthy instance.
    beta_retry_attempts = beta.process_due(1050)
    scenario.retry_attempts.extend(beta_retry_attempts)
    beta_get_retry = next(
        attempt for attempt in beta_retry_attempts if attempt.request_id == get_request.request_id
    )
    if beta_get_retry.generation_id != GEN_NEW or beta_get_retry.code != "OK":
        raise RuntimeError("beta retry did not safely reach the new generation")
    system.trace(
        1050,
        "beta_retry_reaches_new_generation",
        request_id=get_request.request_id,
        generation=beta_get_retry.generation_id,
        instance=beta_get_retry.instance_id,
        effects=beta_get_retry.external_effects,
    )

    # Gamma still has the initial snapshot.  Its new request presents GEN_OLD to the
    # address boundary; the backend generation gate rejects it before execution.
    gamma_request = RequestSpec(
        request_id="req-gamma-stale-80337",
        service=SERVICE_CHECKOUT,
        method="GET",
        path="/orders/ORD-80337?proxy=gamma",
        created_at=1100,
    )
    gamma_result = gamma.send_request(gamma_request, 1100, preferred_address=CHECKOUT_ADDRESS)
    gamma_initial = gamma_result.final_attempt
    if gamma_initial.code != "STALE_ENDPOINT_GENERATION" or gamma_initial.executed:
        raise RuntimeError("gamma stale request was not fenced at the generation gate")
    system.trace(
        1100,
        "gamma_stale_snapshot_generation_gate_rejected",
        request_id=gamma_request.request_id,
        attempt_generation=gamma_initial.generation_id,
        current_generation=GEN_NEW,
        executed=gamma_initial.executed,
        retry_due=gamma_result.queued_task.due_at if gamma_result.queued_task else None,
    )

    # Another stale recovery/overwrite attempt is rejected by version CAS.
    stale_recovery_command = StateCommand(
        kind="RECOVER_EJECTION",
        at=1120,
        cp_id="cp-standby-partitioned",
        command_id="cmd-stale-standby-recover-80337",
        payload={"ejection_id": ejection_id, "reason": "stale partition recovery"},
        expected_version=standby_base_version,
    )
    stale_recovery_receipt = system.standby_cp.submit(stale_recovery_command)
    scenario.add_receipt(stale_recovery_receipt, "stale-recovery-version-cas-rejected")

    # Control-plane process recovery replays the bounded journal and reconciles.
    scenario.restart_info = system.restart_control_plane(CONTROL_RESTART_AT)
    system.push_all_snapshots(1300)
    gamma_retry_attempts = gamma.process_due(1320)
    scenario.retry_attempts.extend(gamma_retry_attempts)
    gamma_retry = next(
        attempt for attempt in gamma_retry_attempts if attempt.request_id == gamma_request.request_id
    )
    if gamma_retry.generation_id != GEN_NEW or gamma_retry.code != "OK":
        raise RuntimeError("gamma retry after refresh did not reach GEN_NEW")
    system.trace(
        1320,
        "gamma_retry_after_control_plane_recovery_succeeds",
        generation=gamma_retry.generation_id,
        instance=gamma_retry.instance_id,
        effects=gamma_retry.external_effects,
    )

    scenario.final_reconcile = system.cp.reconcile(1400)
    late_recovery = system.cp.recover_ejection(1600, ejection_id, reason="late idempotent recovery")
    scenario.add_receipt(late_recovery, "late-recovery-of-superseded-ejection-idempotent")
    final_reconcile = system.cp.reconcile(CONVERGED_AT)
    scenario.final_reconcile = final_reconcile
    system.push_all_snapshots(CONVERGED_AT)
    system.trace(
        CONVERGED_AT,
        "mesh_converged",
        convergence_ms=scenario.convergence_ms,
        active_ejections=len(system.ejections.active_records()),
        retry_queue_total=system.retry_queue_total(),
        final_snapshot_version=system.store.global_version,
    )
    return scenario


def audit_canonical(scenario: CanonicalScenario) -> List[Dict[str, Any]]:
    system = scenario.system
    violations: List[Dict[str, Any]] = []

    def add(code: str, detail: str, severity: str = "SAFETY_VIOLATION") -> None:
        violations.append({"code": code, "severity": severity, "detail": detail})

    current = system.registry.get_current(SERVICE_CHECKOUT, CHECKOUT_ADDRESS)
    if current is None or current.generation_id != GEN_NEW:
        add("CURRENT_GENERATION_NOT_NEW", "address slot does not point to GEN_NEW")
    if current is not None and not current.is_routable():
        add("NEW_INSTANCE_NOT_ROUTABLE", current.to_dict())
    if any(record.generation_id == GEN_NEW for record in system.store.ejections.values()):
        add("OLD_STATS_EJECTED_NEW_INSTANCE", "an ejection record targets GEN_NEW")

    for record in system.ejections.active_records():
        endpoint = system.registry.get_by_key(record.key())
        if endpoint is None or endpoint.generation_id != record.generation_id:
            add(
                "ACTIVE_EJECTION_FOR_STALE_GENERATION",
                f"{record.ejection_id} targets {record.generation_id}",
            )

    for endpoint in system.registry.current_endpoints():
        if endpoint.routing_state == "EJECTED":
            ejection = (
                system.store.ejections.get(endpoint.ejection_id)
                if endpoint.ejection_id is not None
                else None
            )
            if ejection is None or not ejection.active or ejection.generation_id != endpoint.generation_id:
                add("HALF_EJECTED_ENDPOINT", endpoint.to_dict())

    for proxy_id, proxy in system.proxies.items():
        route = proxy.routes.get(current.key) if current is not None else None
        if route is None or route.generation_id != GEN_NEW:
            add("PROXY_NOT_CONVERGED_TO_NEW_GENERATION", f"{proxy_id} route={route}")
        if proxy.snapshot_version < system.store.global_version:
            add(
                "PROXY_SNAPSHOT_BEHIND",
                f"{proxy_id} version {proxy.snapshot_version} < {system.store.global_version}",
            )
        if len(proxy.retry_queue) != 0:
            add("RETRY_QUEUE_NOT_DRAINED", f"{proxy_id} entries={len(proxy.retry_queue)}")

    effects_by_request: Dict[str, int] = {}
    for attempt in system.all_attempts():
        if attempt.code == "STALE_ENDPOINT_GENERATION" and attempt.executed:
            add("STALE_GENERATION_ATTEMPT_EXECUTED", attempt.to_dict())
        effects_by_request[attempt.request_id] = (
            effects_by_request.get(attempt.request_id, 0) + attempt.external_effects
        )
    for request_id, effects in effects_by_request.items():
        if effects > 1:
            add("DUPLICATE_EXTERNAL_EFFECT", f"{request_id} effects={effects}")

    charge_record = system.ledger.get("idem-charge-80337")
    if charge_record is None or charge_record.external_effects != 1:
        add("IDEMPOTENCY_LEDGER_WRONG_EFFECT_COUNT", str(charge_record))

    billing_success = sum(result.success for result in scenario.billing_results)
    if billing_success != len(scenario.billing_results):
        add("UNAFFECTED_SERVICE_FAILURE", f"{billing_success}/{len(scenario.billing_results)}")

    if scenario.convergence_ms > 2_000:
        add("CONVERGENCE_TOO_SLOW", f"{scenario.convergence_ms}ms")

    report = system.memory_report()
    for family_name, usage in report["state"].items():
        if isinstance(usage, dict) and usage.get("max_entries"):
            if usage["entries"] > usage["max_entries"]:
                add("MEMORY_ENTRY_LIMIT_VIOLATED", family_name)
            if usage.get("max_bytes") and usage["estimated_bytes"] > usage["max_bytes"]:
                add("MEMORY_BYTE_LIMIT_VIOLATED", family_name)
    return violations


def canonical_summary(scenario: CanonicalScenario) -> Dict[str, Any]:
    system = scenario.system
    violations = audit_canonical(scenario)
    charge_attempts = [
        attempt.to_dict()
        for attempt in system.all_attempts()
        if attempt.request_id == "req-charge-80337"
    ]
    return {
        "convergence_ms": scenario.convergence_ms,
        "threshold_ms": 2_000,
        "passed_convergence": scenario.convergence_ms <= 2_000,
        "violation_count": len(violations),
        "violations": violations,
        "timeline": scenario.timeline,
        "current_address_generation": GEN_NEW,
        "old_backend_effects": system.fleet.instances_by_generation[GEN_OLD].external_effects,
        "new_backend_effects": system.fleet.instances_by_generation[GEN_NEW].external_effects,
        "total_backend_external_effects": system.fleet.total_external_effects(),
        "charge_attempts": charge_attempts,
        "retry_attempts": [attempt.to_dict() for attempt in scenario.retry_attempts],
        "receipts": scenario.receipts,
        "restart": scenario.restart_info,
        "final_reconcile": scenario.final_reconcile.to_dict()
        if scenario.final_reconcile is not None
        else None,
        "metrics": system.metrics.as_dict(),
        "memory": system.memory_report(),
        "events": list(system.trace_events),
        "billing_requests": len(scenario.billing_results),
        "billing_succeeded": sum(result.success for result in scenario.billing_results),
    }
