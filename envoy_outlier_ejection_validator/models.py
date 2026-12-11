"""Domain models for generation-aware Envoy outlier ejection."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field, replace
from typing import Any, Deque, Dict, List, Optional


SERVICE_CHECKOUT = "checkout"
SERVICE_BILLING = "billing"


class EndpointLifecycle:
    ACTIVE = "ACTIVE"
    RETIRED = "RETIRED"
    REMOVED = "REMOVED"


class HealthState:
    HEALTHY = "HEALTHY"
    UNHEALTHY = "UNHEALTHY"
    UNKNOWN = "UNKNOWN"


class RoutingState:
    ROUTABLE = "ROUTABLE"
    EJECTED = "EJECTED"
    DRAINING = "DRAINING"
    REMOVED = "REMOVED"


class EjectionStatus:
    ACTIVE = "ACTIVE"
    EXPIRED = "EXPIRED"
    RECOVERED = "RECOVERED"
    SUPERSEDED = "SUPERSEDED"
    REJECTED = "REJECTED"


class AttemptStatus:
    PENDING = "PENDING"
    SUCCESS = "SUCCESS"
    FAILURE = "FAILURE"
    REJECTED = "REJECTED"
    QUEUED = "QUEUED"


class LedgerStatus:
    COMPLETED = "COMPLETED"
    IN_FLIGHT = "IN_FLIGHT"


SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "TRACE"})
RETRYABLE_CODES = frozenset(
    {
        "CONNECT_ERROR",
        "CONNECTION_REFUSED",
        "CONNECT_TIMEOUT",
        "REQUEST_TIMEOUT",
        "UPSTREAM_5XX",
        "RESPONSE_LOST",
        "STALE_ENDPOINT_GENERATION",
        "NO_BACKEND",
        "NO_AVAILABLE_ENDPOINT",
    }
)
PRE_EXECUTION_CODES = frozenset(
    {
        "CONNECT_ERROR",
        "CONNECTION_REFUSED",
        "CONNECT_TIMEOUT",
        "STALE_ENDPOINT_GENERATION",
        "NO_BACKEND",
        "NO_AVAILABLE_ENDPOINT",
        "GATE_REJECTED",
    }
)


@dataclass(frozen=True)
class EndpointKey:
    """Service-scoped address slot.

    The address is only a reuse key.  Every registration at this key gets a
    distinct ``generation_id`` and ``generation_number``.
    """

    service: str
    address: str

    def canonical(self) -> str:
        return f"{self.service}|{self.address}"

    def estimated_bytes(self) -> int:
        return 48 + len(self.service) + len(self.address)

    def to_dict(self) -> Dict[str, Any]:
        return {"service": self.service, "address": self.address}


@dataclass
class EndpointRecord:
    key: EndpointKey
    generation_id: str
    generation_number: int
    instance_id: str
    registered_at: int
    state: str = EndpointLifecycle.ACTIVE
    health_state: str = HealthState.HEALTHY
    health_version: int = 1
    last_health_at: int = 0
    routing_state: str = RoutingState.ROUTABLE
    ejection_id: Optional[str] = None
    registry_version: int = 0
    updated_at: int = 0
    retired_at: Optional[int] = None

    @property
    def service(self) -> str:
        return self.key.service

    @property
    def address(self) -> str:
        return self.key.address

    def matches_generation(self, generation_id: Optional[str]) -> bool:
        return generation_id is not None and generation_id == self.generation_id

    def is_routable(self) -> bool:
        return (
            self.state == EndpointLifecycle.ACTIVE
            and self.health_state == HealthState.HEALTHY
            and self.routing_state == RoutingState.ROUTABLE
            and self.ejection_id is None
        )

    def clone(self) -> "EndpointRecord":
        return replace(self, key=replace(self.key))

    def estimated_bytes(self) -> int:
        return (
            224
            + self.key.estimated_bytes()
            + len(self.generation_id)
            + len(self.instance_id)
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "key": self.key.to_dict(),
            "generation_id": self.generation_id,
            "generation_number": self.generation_number,
            "instance_id": self.instance_id,
            "registered_at": self.registered_at,
            "state": self.state,
            "health_state": self.health_state,
            "health_version": self.health_version,
            "last_health_at": self.last_health_at,
            "routing_state": self.routing_state,
            "ejection_id": self.ejection_id,
            "registry_version": self.registry_version,
            "updated_at": self.updated_at,
            "retired_at": self.retired_at,
            "routable": self.is_routable(),
        }


@dataclass(frozen=True)
class HealthObservation:
    observation_id: str
    generation_id: str
    sequence: int
    observed_at: int
    healthy: bool
    check_kind: str = "active_health"
    latency_ms: float = 0.0
    error: str = ""

    def estimated_bytes(self) -> int:
        return 128 + len(self.observation_id) + len(self.generation_id) + len(self.error)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "observation_id": self.observation_id,
            "generation_id": self.generation_id,
            "sequence": self.sequence,
            "observed_at": self.observed_at,
            "healthy": self.healthy,
            "check_kind": self.check_kind,
            "latency_ms": self.latency_ms,
            "error": self.error,
        }


@dataclass
class FailureStatistics:
    """Rolling failure statistics owned by exactly one generation."""

    generation_id: str
    window_size: int = 20
    samples: Deque[bool] = field(default_factory=deque)
    successes: int = 0
    failures: int = 0
    timeouts: int = 0
    consecutive_failures: int = 0
    last_updated_at: int = 0

    def __post_init__(self) -> None:
        if not isinstance(self.samples, deque) or self.samples.maxlen != self.window_size:
            self.samples = deque(self.samples, maxlen=self.window_size)

    def record(self, observation: HealthObservation) -> None:
        self.last_updated_at = observation.observed_at
        self.samples.append(bool(observation.healthy))
        if observation.healthy:
            self.successes += 1
            self.consecutive_failures = 0
        else:
            self.failures += 1
            self.consecutive_failures += 1
            if observation.error in {"timeout", "CONNECT_TIMEOUT", "REQUEST_TIMEOUT"}:
                self.timeouts += 1

    def window_failure_count(self) -> int:
        return sum(1 for healthy in self.samples if not healthy)

    def window_sample_count(self) -> int:
        return len(self.samples)

    def failure_rate(self) -> float:
        count = self.window_sample_count()
        if count == 0:
            return 0.0
        return self.window_failure_count() / count

    def estimated_bytes(self) -> int:
        return 192 + len(self.generation_id) + self.window_size * 32

    def to_dict(self) -> Dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "window_size": self.window_size,
            "samples": list(self.samples),
            "successes": self.successes,
            "failures": self.failures,
            "timeouts": self.timeouts,
            "consecutive_failures": self.consecutive_failures,
            "window_failure_count": self.window_failure_count(),
            "window_sample_count": self.window_sample_count(),
            "failure_rate": round(self.failure_rate(), 6),
            "last_updated_at": self.last_updated_at,
        }


@dataclass
class EjectionRequest:
    service: str
    address: str
    generation_id: str
    reason: str
    observed_at: int
    consecutive_failures: int = 0
    failure_rate: float = 0.0
    ejection_id: Optional[str] = None
    ttl_ms: int = 1_200
    source: str = "outlier-detector"

    def key(self) -> EndpointKey:
        return EndpointKey(self.service, self.address)

    def estimated_bytes(self) -> int:
        return 192 + len(self.service) + len(self.address) + len(self.generation_id) + len(self.reason)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "service": self.service,
            "address": self.address,
            "generation_id": self.generation_id,
            "reason": self.reason,
            "observed_at": self.observed_at,
            "consecutive_failures": self.consecutive_failures,
            "failure_rate": self.failure_rate,
            "ejection_id": self.ejection_id,
            "ttl_ms": self.ttl_ms,
            "source": self.source,
        }


@dataclass
class EjectionRecord:
    ejection_id: str
    service: str
    address: str
    generation_id: str
    generation_number: int
    instance_id: str
    reason: str
    created_at: int
    expires_at: int
    source_cp: str
    status: str = EjectionStatus.ACTIVE
    state_version: int = 0
    closed_at: Optional[int] = None
    close_reason: Optional[str] = None

    def key(self) -> EndpointKey:
        return EndpointKey(self.service, self.address)

    @property
    def active(self) -> bool:
        return self.status == EjectionStatus.ACTIVE

    def estimated_bytes(self) -> int:
        return 256 + sum(
            len(value)
            for value in (
                self.ejection_id,
                self.service,
                self.address,
                self.generation_id,
                self.instance_id,
                self.reason,
                self.source_cp,
            )
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ejection_id": self.ejection_id,
            "service": self.service,
            "address": self.address,
            "generation_id": self.generation_id,
            "generation_number": self.generation_number,
            "instance_id": self.instance_id,
            "reason": self.reason,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
            "source_cp": self.source_cp,
            "status": self.status,
            "state_version": self.state_version,
            "closed_at": self.closed_at,
            "close_reason": self.close_reason,
        }


@dataclass
class RequestSpec:
    request_id: str
    service: str
    method: str = "GET"
    path: str = "/"
    idempotency_key: Optional[str] = None
    payload_fingerprint: str = ""
    created_at: int = 0
    deadline_ms: int = 2_000
    service_cost_ms: float = 2.0
    target_address: Optional[str] = None

    def __post_init__(self) -> None:
        self.method = self.method.upper()
        if not self.payload_fingerprint:
            self.payload_fingerprint = f"{self.method}:{self.service}:{self.path}"

    @property
    def safe_method(self) -> bool:
        return self.method in SAFE_METHODS

    @property
    def idempotent(self) -> bool:
        return self.safe_method or self.idempotency_key is not None

    def estimated_bytes(self) -> int:
        return 224 + sum(
            len(value or "")
            for value in (
                self.request_id,
                self.service,
                self.method,
                self.path,
                self.idempotency_key,
                self.payload_fingerprint,
                self.target_address,
            )
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "request_id": self.request_id,
            "service": self.service,
            "method": self.method,
            "path": self.path,
            "idempotency_key": self.idempotency_key,
            "payload_fingerprint": self.payload_fingerprint,
            "created_at": self.created_at,
            "deadline_ms": self.deadline_ms,
            "service_cost_ms": self.service_cost_ms,
            "target_address": self.target_address,
            "safe_method": self.safe_method,
            "idempotent": self.idempotent,
        }


@dataclass
class RetryTask:
    task_id: str
    request: RequestSpec
    proxy_id: str
    next_attempt_number: int
    created_at: int
    due_at: int
    deadline_at: int
    preferred_address: Optional[str] = None
    last_code: str = ""
    retry_count: int = 0

    def estimated_bytes(self) -> int:
        return 160 + len(self.task_id) + len(self.proxy_id) + self.request.estimated_bytes()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "request": self.request.to_dict(),
            "proxy_id": self.proxy_id,
            "next_attempt_number": self.next_attempt_number,
            "created_at": self.created_at,
            "due_at": self.due_at,
            "deadline_at": self.deadline_at,
            "preferred_address": self.preferred_address,
            "last_code": self.last_code,
            "retry_count": self.retry_count,
        }


@dataclass
class AttemptRecord:
    attempt_id: str
    request_id: str
    attempt_number: int
    proxy_id: str
    started_at: int
    generation_id: Optional[str] = None
    instance_id: Optional[str] = None
    address: Optional[str] = None
    finished_at: int = 0
    status: str = AttemptStatus.PENDING
    code: str = "NOT_STARTED"
    executed: bool = False
    outcome_unknown: bool = False
    external_effects: int = 0
    duplicate: bool = False
    latency_ms: float = 0.0
    detail: str = ""

    def estimated_bytes(self) -> int:
        return 256 + sum(
            len(value or "")
            for value in (
                self.attempt_id,
                self.request_id,
                self.proxy_id,
                self.generation_id,
                self.instance_id,
                self.address,
                self.code,
                self.detail,
            )
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "attempt_id": self.attempt_id,
            "request_id": self.request_id,
            "attempt_number": self.attempt_number,
            "proxy_id": self.proxy_id,
            "started_at": self.started_at,
            "generation_id": self.generation_id,
            "instance_id": self.instance_id,
            "address": self.address,
            "finished_at": self.finished_at,
            "status": self.status,
            "code": self.code,
            "executed": self.executed,
            "outcome_unknown": self.outcome_unknown,
            "external_effects": self.external_effects,
            "duplicate": self.duplicate,
            "latency_ms": round(self.latency_ms, 6),
            "detail": self.detail,
        }


@dataclass
class IdempotencyRecord:
    key: str
    fingerprint: str
    request_id: str
    created_at: int
    completed_at: int = 0
    status: str = LedgerStatus.COMPLETED
    result_code: str = "OK"
    result_summary: str = ""
    external_effects: int = 1

    def estimated_bytes(self) -> int:
        return 192 + len(self.key) + len(self.fingerprint) + len(self.request_id) + len(self.result_summary)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "key": self.key,
            "fingerprint": self.fingerprint,
            "request_id": self.request_id,
            "created_at": self.created_at,
            "completed_at": self.completed_at,
            "status": self.status,
            "result_code": self.result_code,
            "result_summary": self.result_summary,
            "external_effects": self.external_effects,
        }


@dataclass
class MeshSnapshot:
    version: int
    generated_at: int
    endpoints: List[EndpointRecord] = field(default_factory=list)
    ejections: List[EjectionRecord] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "version": self.version,
            "generated_at": self.generated_at,
            "endpoints": [endpoint.to_dict() for endpoint in self.endpoints],
            "ejections": [ejection.to_dict() for ejection in self.ejections],
        }
