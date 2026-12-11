"""In-process backend instances and generation-aware dispatch gate."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, Optional

from .models import AttemptRecord, RequestSpec


@dataclass
class BackendResult:
    status: str
    code: str
    executed: bool
    external_effects: int = 0
    duplicate: bool = False
    http_status: int = 200
    latency_ms: float = 2.0
    started_at: int = 0
    finished_at: int = 0
    summary: str = ""
    outcome_unknown: bool = False

    def to_attempt(
        self,
        attempt: AttemptRecord,
        *,
        proxy_id: str,
        request_id: str,
        attempt_number: int,
    ) -> AttemptRecord:
        attempt.status = self.status
        attempt.code = self.code
        attempt.executed = self.executed
        attempt.outcome_unknown = self.outcome_unknown
        attempt.external_effects = self.external_effects
        attempt.duplicate = self.duplicate
        attempt.latency_ms = self.latency_ms
        attempt.finished_at = self.finished_at
        attempt.detail = self.summary
        return attempt


@dataclass
class FaultPlan:
    """Deterministic fault for a request or time window on one instance."""

    code: str = "OK"
    status: str = "SUCCESS"
    executed: bool = True
    http_status: int = 200
    latency_ms: float = 2.0
    outcome_unknown: bool = False
    summary: str = ""
    request_id: Optional[str] = None
    min_at: Optional[int] = None
    max_at: Optional[int] = None

    def matches(self, request: RequestSpec, at: int) -> bool:
        if self.request_id is not None and self.request_id != request.request_id:
            return False
        if self.min_at is not None and at < self.min_at:
            return False
        if self.max_at is not None and at > self.max_at:
            return False
        return self.code != "OK"


@dataclass
class ExecutionRecord:
    request_id: str
    attempt_id: str
    generation_id: str
    at: int
    code: str
    external_effects: int

    def estimated_bytes(self) -> int:
        return 160 + len(self.request_id) + len(self.attempt_id) + len(self.generation_id) + len(self.code)


class BackendInstance:
    """One concrete backend process bound to one registration generation."""

    def __init__(
        self,
        instance_id: str,
        service: str,
        address: str,
        generation_id: str,
        *,
        healthy: bool = True,
    ) -> None:
        self.instance_id = instance_id
        self.service = service
        self.address = address
        self.generation_id = generation_id
        self.healthy = healthy
        self.available_at = 0
        self.execution_count = 0
        self.external_effects = 0
        self.faults: list[FaultPlan] = []
        self.operation_log: Deque[ExecutionRecord] = deque(maxlen=4_096)

    def add_fault(self, fault: FaultPlan) -> None:
        self.faults.append(fault)

    def health_probe(self, at: int) -> bool:
        return self.healthy

    def execute(
        self,
        request: RequestSpec,
        attempt: AttemptRecord,
        at: int,
    ) -> BackendResult:
        fault = next((item for item in self.faults if item.matches(request, at)), None)
        service_cost = float(request.service_cost_ms)
        start = max(at, self.available_at)

        if fault is not None:
            latency = float(fault.latency_ms or service_cost)
            finished = start + latency
            self.available_at = finished
            result = BackendResult(
                status=fault.status,
                code=fault.code,
                executed=fault.executed,
                external_effects=1 if fault.executed else 0,
                http_status=fault.http_status,
                latency_ms=max(0.0, finished - start),
                started_at=start,
                finished_at=int(round(finished)),
                summary=fault.summary,
                outcome_unknown=fault.outcome_unknown,
            )
            if fault.executed:
                self.execution_count += 1
                self.external_effects += 1
            self.operation_log.append(
                ExecutionRecord(
                    request_id=request.request_id,
                    attempt_id=attempt.attempt_id,
                    generation_id=self.generation_id,
                    at=at,
                    code=fault.code,
                    external_effects=result.external_effects,
                )
            )
            return result

        latency = service_cost
        finished = start + latency
        self.available_at = finished
        self.execution_count += 1
        self.external_effects += 1
        self.operation_log.append(
            ExecutionRecord(
                request_id=request.request_id,
                attempt_id=attempt.attempt_id,
                generation_id=self.generation_id,
                at=at,
                code="OK",
                external_effects=1,
            )
        )
        return BackendResult(
            status="SUCCESS",
            code="OK",
            executed=True,
            external_effects=1,
            http_status=200,
            latency_ms=max(0.0, finished - start),
            started_at=start,
            finished_at=int(round(finished)),
            summary=f"executed by {self.instance_id}",
        )

    def memory_usage(self) -> Dict[str, Any]:
        return {
            "instance_id": self.instance_id,
            "generation_id": self.generation_id,
            "execution_count": self.execution_count,
            "external_effects": self.external_effects,
            "operation_log_entries": len(self.operation_log),
            "operation_log_max": self.operation_log.maxlen,
        }


class BackendFleet:
    """Address routing plus a generation gate at the backend boundary."""

    def __init__(self) -> None:
        self.instances_by_generation: Dict[str, BackendInstance] = {}
        self.current_generation_by_address: Dict[str, str] = {}
        self.rejected_stale_attempts = 0

    def register(self, instance: BackendInstance) -> None:
        self.instances_by_generation[instance.generation_id] = instance
        self.current_generation_by_address[instance.address] = instance.generation_id

    def replace_address(self, instance: BackendInstance) -> BackendInstance:
        old_generation = self.current_generation_by_address.get(instance.address)
        old = self.instances_by_generation.get(old_generation) if old_generation else None
        self.register(instance)
        return old  # type: ignore[return-value]

    def current_instance(self, address: str) -> Optional[BackendInstance]:
        generation_id = self.current_generation_by_address.get(address)
        if generation_id is None:
            return None
        return self.instances_by_generation.get(generation_id)

    def dispatch(
        self,
        attempt: AttemptRecord,
        request: RequestSpec,
        at: int,
    ) -> BackendResult:
        address = attempt.address or request.target_address or ""
        current_generation = self.current_generation_by_address.get(address)
        if current_generation is None:
            self.rejected_stale_attempts += 1
            return BackendResult(
                status="REJECTED",
                code="NO_BACKEND",
                executed=False,
                latency_ms=0.0,
                started_at=at,
                finished_at=at,
                summary=f"no backend for address {address}",
            )
        if attempt.generation_id != current_generation:
            self.rejected_stale_attempts += 1
            return BackendResult(
                status="REJECTED",
                code="STALE_ENDPOINT_GENERATION",
                executed=False,
                latency_ms=0.0,
                started_at=at,
                finished_at=at,
                summary=(
                    f"attempt generation {attempt.generation_id} != current "
                    f"{current_generation} at {address}"
                ),
            )
        instance = self.instances_by_generation[current_generation]
        return instance.execute(request, attempt, at)

    def total_external_effects(self) -> int:
        return sum(instance.external_effects for instance in self.instances_by_generation.values())

    def memory_report(self) -> Dict[str, Any]:
        return {
            "backend_instances": [
                instance.memory_usage() for instance in self.instances_by_generation.values()
            ],
            "current_address_generations": dict(self.current_generation_by_address),
            "rejected_stale_attempts": self.rejected_stale_attempts,
        }
