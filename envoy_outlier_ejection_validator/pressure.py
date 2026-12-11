"""Memory-bound pressure exercise for all required state families."""

from __future__ import annotations

from typing import Any, Callable, Dict, List

from .bounded import CapacityExceeded, MemoryLimits
from .control import StateCommand
from .models import EjectionRequest, RequestSpec, RetryTask
from .system import MeshSystem


def _expect_capacity(name: str, operation: Callable[[], None]) -> Dict[str, Any]:
    try:
        operation()
    except CapacityExceeded as exc:
        return {"family": name, "caps_enforced": True, "error": str(exc)}
    return {"family": name, "caps_enforced": False, "error": "capacity limit was not enforced"}


def run_memory_pressure() -> Dict[str, Any]:
    checks: List[Dict[str, Any]] = []

    limits = MemoryLimits(endpoint_slots=2)
    system = MeshSystem(limits)
    system.registry.register(0, "svc", "10.0.0.1:8080", "i1", "g1")
    system.registry.register(0, "svc", "10.0.0.2:8080", "i2", "g2")
    checks.append(
        _expect_capacity(
            "endpoint_slots",
            lambda: system.registry.register(0, "svc", "10.0.0.3:8080", "i3", "g3"),
        )
    )

    limits = MemoryLimits(endpoint_generations=3)
    system = MeshSystem(limits)
    for generation in ("g1", "g2", "g3"):
        system.registry.register(0, "svc", "10.0.0.10:8080", f"instance-{generation}", generation)
    checks.append(
        _expect_capacity(
            "endpoint_generations",
            lambda: system.registry.register(
                0, "svc", "10.0.0.10:8080", "instance-g4", "g4"
            ),
        )
    )

    limits = MemoryLimits(ejection_records=2)
    system = MeshSystem(limits)
    for index in range(2):
        address = f"10.0.0.{20 + index}:8080"
        generation = f"ge-{index}"
        system.registry.register(0, "svc", address, f"ie-{index}", generation)
        request = EjectionRequest(
            service="svc",
            address=address,
            generation_id=generation,
            reason="pressure",
            observed_at=0,
            ejection_id=f"ej-pressure-{index}",
        )
        system.ejections.request_ejection(request, "pressure-cp")
    third_request = EjectionRequest(
        service="svc",
        address="10.0.0.22:8080",
        generation_id="ge-2",
        reason="pressure",
        observed_at=0,
        ejection_id="ej-pressure-2",
    )
    system.registry.register(0, "svc", "10.0.0.22:8080", "ie-2", "ge-2")
    checks.append(
        _expect_capacity(
            "ejection_records",
            lambda: system.ejections.request_ejection(third_request, "pressure-cp"),
        )
    )

    limits = MemoryLimits(health_statistics=2, health_observations=100)
    system = MeshSystem(limits)
    from .models import HealthObservation

    for index in range(2):
        generation = f"gh-{index}"
        system.registry.register(0, "svc", f"10.0.0.{30 + index}:8080", f"ih-{index}", generation)
        system.record_health(
            HealthObservation(
                observation_id=f"obs-{index}",
                generation_id=generation,
                sequence=1,
                observed_at=0,
                healthy=False,
            )
        )
    checks.append(
        _expect_capacity(
            "health_statistics",
            lambda: (
                system.registry.register(
                    0, "svc", "10.0.0.32:8080", "ih-2", "gh-2"
                ),
                system.record_health(
                HealthObservation(
                    observation_id="obs-2",
                    generation_id="gh-2",
                    sequence=1,
                    observed_at=0,
                    healthy=False,
                )
                ),
            ),
        )
    )

    limits = MemoryLimits(retry_queue_entries=2)
    system = MeshSystem(limits)
    proxy = system.add_proxy("pressure-proxy")
    request = RequestSpec("pressure-retry", "svc", created_at=0)
    for index in range(2):
        proxy.retry_queue.put(
            RetryTask(
                task_id=f"rt-{index}",
                request=request,
                proxy_id=proxy.proxy_id,
                next_attempt_number=2,
                created_at=0,
                due_at=100,
                deadline_at=1000,
            )
        )
    checks.append(
        _expect_capacity(
            "retry_queue",
            lambda: proxy.retry_queue.put(
                RetryTask(
                    task_id="rt-3",
                    request=request,
                    proxy_id=proxy.proxy_id,
                    next_attempt_number=2,
                    created_at=0,
                    due_at=100,
                    deadline_at=1000,
                )
            ),
        )
    )

    limits = MemoryLimits(idempotency_records=2)
    system = MeshSystem(limits)
    for key in ("idem-1", "idem-2"):
        system.ledger.complete(key, at=0, result_code="OK", result_summary="pressure")
    checks.append(
        _expect_capacity(
            "idempotency_records",
            lambda: system.ledger.complete(
                "idem-3", at=0, result_code="OK", result_summary="pressure"
            ),
        )
    )

    limits = MemoryLimits(journal_entries=2)
    system = MeshSystem(limits)
    for index in range(2):
        system.store.journal.put(
            StateCommand(
                kind="NOOP",
                at=0,
                cp_id="pressure",
                command_id=f"cmd-{index}",
            )
        )
    checks.append(
        _expect_capacity(
            "control_journal",
            lambda: system.store.journal.put(
                StateCommand(kind="NOOP", at=0, cp_id="pressure", command_id="cmd-3")
            ),
        )
    )

    all_enforced = all(check["caps_enforced"] for check in checks)
    return {
        "all_caps_enforced": all_enforced,
        "checks": checks,
        "required_families": [
            "endpoint",
            "ejection_records",
            "retry_queue",
            "health_statistics",
            "idempotency",
            "control_journal",
        ],
        "note": "Byte budgets are explicit model accounting; every family also has an entry cap.",
    }
