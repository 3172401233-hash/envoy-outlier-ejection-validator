"""Negative control: the unsafe last-write-wins mesh described in the prompt."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


NAIVE_ADDRESS = "10.20.0.10:8080"


@dataclass
class NaiveExecution:
    request_id: str
    proxy_id: str
    at: int
    instance_id: str
    address: str
    attempt: int
    external_effect: bool = True

    def to_dict(self) -> Dict[str, Any]:
        return self.__dict__.copy()


class NaiveMesh:
    """Address-keyed state without generation identity, CAS or idempotency fence."""

    def __init__(self) -> None:
        self.addresses: Dict[str, Dict[str, Any]] = {}
        self.failure_stats: Dict[str, int] = {}
        self.ejections: Dict[str, Dict[str, Any]] = {}
        self.control_writes: List[Dict[str, Any]] = []
        self.executions: List[NaiveExecution] = []
        self.retry_queue: List[Dict[str, Any]] = []
        self.violations: List[Dict[str, str]] = []
        self.restarted = False

    def violate(self, code: str, detail: str) -> None:
        self.violations.append({"code": code, "detail": detail})

    def register(self, at: int, address: str, instance_id: str) -> None:
        previous = self.addresses.get(address)
        self.addresses[address] = {
            "instance_id": instance_id,
            "registered_at": at,
            "healthy": True,
            "generation": None,
        }
        if previous is not None:
            # The naive implementation treats the socket address as the identity and
            # leaves every address-keyed statistic/ejection untouched.
            self.violate(
                "ADDRESS_IDENTITY_COLLISION",
                f"{address} reused by {instance_id}; previous {previous['instance_id']}",
            )

    def record_failure(self, at: int, address: str) -> None:
        self.failure_stats[address] = self.failure_stats.get(address, 0) + 1

    def eject_if_threshold(self, at: int, address: str) -> Optional[Dict[str, Any]]:
        if self.failure_stats.get(address, 0) >= 5:
            record = self.ejections.setdefault(
                address,
                {
                    "active": True,
                    "reason": "consecutive_failures",
                    "created_at": at,
                    "expires_at": None,
                    "version": 1,
                },
            )
            record["active"] = True
            record["updated_at"] = at
            return record
        return None

    def control_write(
        self,
        at: int,
        cp_id: str,
        address: str,
        *,
        ejected: Optional[bool] = None,
        draining: Optional[bool] = None,
    ) -> None:
        write = {
            "at": at,
            "cp_id": cp_id,
            "address": address,
            "ejected": ejected,
            "draining": draining,
            "version": None,
        }
        self.control_writes.append(write)
        ejection = self.ejections.setdefault(
            address,
            {"active": False, "created_at": at, "expires_at": None},
        )
        if ejected is not None:
            ejection["active"] = ejected
            ejection["updated_at"] = at
        if draining is not None:
            self.addresses.setdefault(address, {})["draining"] = draining

    def execute(
        self,
        at: int,
        proxy_id: str,
        request_id: str,
        address: str,
        attempt: int,
    ) -> NaiveExecution:
        endpoint = self.addresses[address]
        execution = NaiveExecution(
            request_id=request_id,
            proxy_id=proxy_id,
            at=at,
            instance_id=endpoint["instance_id"],
            address=address,
            attempt=attempt,
        )
        self.executions.append(execution)
        return execution

    def restart_control_plane(self, at: int) -> None:
        self.restarted = True
        # The naive CP persists the last address-keyed ejection bit and has no
        # reconciliation/TTL scan after startup.
        ejection = self.ejections.get(NAIVE_ADDRESS)
        if ejection is not None and ejection.get("active"):
            self.violate(
                "PERMANENT_EJECT_AFTER_RECOVERY",
                f"ejection for {NAIVE_ADDRESS} remains active after CP restart at {at}",
            )

    def report(self) -> Dict[str, Any]:
        charge_executions = [
            execution for execution in self.executions if execution.request_id == "charge-80337"
        ]
        reused_executions = [
            execution
            for execution in self.executions
            if execution.instance_id == "naive-new-instance-80337"
        ]
        ejection = self.ejections.get(NAIVE_ADDRESS, {})
        address = self.addresses.get(NAIVE_ADDRESS, {})
        return {
            "mode": "naive_address_keyed_last_write_wins",
            "violation_count": len(self.violations),
            "violations": self.violations,
            "counts": {
                "charge_external_executions": len(charge_executions),
                "duplicate_external_effects": max(0, len(charge_executions) - 1),
                "requests_executed_on_reused_instance": len(reused_executions),
                "control_plane_writes": len(self.control_writes),
                "retry_queue_entries_observed": len(self.retry_queue),
                "memory_bounds_enforced": False,
                "generation_identity_enforced": False,
                "idempotency_ledger_enforced": False,
            },
            "final_state": {
                "address": NAIVE_ADDRESS,
                "instance_id": address.get("instance_id"),
                "failure_count": self.failure_stats.get(NAIVE_ADDRESS, 0),
                "ejection_active": ejection.get("active"),
                "ejection_expires_at": ejection.get("expires_at"),
                "draining": address.get("draining"),
                "control_restarted": self.restarted,
            },
        }


def run_naive_incident() -> Dict[str, Any]:
    mesh = NaiveMesh()
    address = NAIVE_ADDRESS
    old_instance = "naive-old-instance-80337"
    new_instance = "naive-new-instance-80337"

    mesh.register(0, address, old_instance)
    for at in range(420, 521, 20):
        mesh.record_failure(at, address)
    mesh.eject_if_threshold(700, address)
    mesh.violate(
        "OLD_FAILURE_STATS_BOUND_TO_ADDRESS",
        "five old-generation failures remain keyed by socket address",
    )
    mesh.violate(
        "EJECTION_WITHOUT_GENERATION_FENCE",
        "ejection record has no registration generation",
    )

    # The first non-idempotent charge is executed by the old instance and its
    # response is lost.  The naive retry layer retries the same POST without a key.
    mesh.execute(650, "proxy-beta", "charge-80337", address, attempt=1)
    mesh.retry_queue.append(
        {"request_id": "charge-80337", "due_at": 900, "method": "POST", "idempotency_key": None}
    )

    # Address reuse happens before the queued retry is processed.
    mesh.register(950, address, new_instance)
    mesh.record_failure(980, address)
    mesh.eject_if_threshold(1000, address)
    if mesh.ejections[address]["active"] and mesh.addresses[address]["healthy"]:
        mesh.violate(
            "NEW_INSTANCE_EJECTED_BY_OLD_STATS",
            f"new {new_instance} is healthy but inherits active address ejection",
        )

    # The retry is routed by address only and creates a second external charge.
    mesh.execute(1000, "proxy-beta", "charge-80337", address, attempt=2)
    mesh.violate(
        "NON_IDEMPOTENT_RETRY_DUPLICATE_EXECUTION",
        "charge-80337 was externally executed twice without an idempotency fence",
    )

    # Gamma still has an old local route and sends a fresh request to the reused
    # address; the naive dispatch has no generation gate.
    mesh.execute(1100, "proxy-gamma", "gamma-stale-request-80337", address, attempt=1)
    mesh.violate(
        "STALE_PROXY_REQUEST_EXECUTED_ON_NEW_INSTANCE",
        "gamma's stale address route reached the new backend instance",
    )

    # Different control planes overwrite the same address bits with no CAS/version.
    mesh.control_write(1020, "cp-recovered", address, ejected=False)
    mesh.control_write(1080, "cp-stale-outlier", address, ejected=True)
    mesh.control_write(1150, "cp-drain", address, ejected=False, draining=True)
    mesh.control_write(1180, "cp-other", address, ejected=True, draining=False)
    mesh.violate(
        "CONTROL_PLANE_LAST_WRITE_WINS_OSCILLATION",
        "ejected/recovered/draining bits repeatedly overwrite each other",
    )
    mesh.violate(
        "HALF_DRAIN_OR_EJECT_STATE",
        "healthy address, active ejection and transient drain bit coexist",
    )

    mesh.restart_control_plane(1250)
    # No TTL/reconciler runs; the stale ejection remains forever.
    mesh.violate(
        "NO_RECONCILIATION_OR_TTL",
        "naive control plane never expires or repairs the address ejection",
    )
    return mesh.report()
