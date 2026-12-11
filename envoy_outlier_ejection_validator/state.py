"""Authoritative bounded state families and generation-aware registries."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from .bounded import BoundedMap, BoundedQueue, MemoryLimits
from .errors import IdempotencyConflictError, StaleGenerationError
from .models import (
    EjectionRecord,
    EjectionRequest,
    EjectionStatus,
    EndpointKey,
    EndpointLifecycle,
    EndpointRecord,
    HealthObservation,
    HealthState,
    IdempotencyRecord,
    LedgerStatus,
    RoutingState,
    FailureStatistics,
)


@dataclass
class RegistrationResult:
    current: EndpointRecord
    previous: Optional[EndpointRecord]
    created: bool


class MeshStateStore:
    """All mutable mesh state, each family with explicit hard bounds."""

    def __init__(self, limits: Optional[MemoryLimits] = None) -> None:
        self.limits = limits or MemoryLimits()
        limits = self.limits
        self.slots: BoundedMap[EndpointKey, EndpointRecord] = BoundedMap(
            limits.endpoint_slots,
            "endpoint_slots",
            max_bytes=limits.endpoint_bytes,
        )
        self.generations: BoundedMap[str, EndpointRecord] = BoundedMap(
            limits.endpoint_generations,
            "endpoint_generations",
            max_bytes=limits.generation_bytes,
        )
        self.ejections: BoundedMap[str, EjectionRecord] = BoundedMap(
            limits.ejection_records,
            "ejection_records",
            max_bytes=limits.ejection_bytes,
        )
        self.health_statistics: BoundedMap[str, FailureStatistics] = BoundedMap(
            limits.health_statistics,
            "health_statistics",
            max_bytes=limits.health_bytes,
        )
        self.observations: BoundedMap[str, HealthObservation] = BoundedMap(
            limits.health_observations,
            "health_observations",
            max_bytes=limits.observation_bytes,
        )
        self.idempotency: BoundedMap[str, IdempotencyRecord] = BoundedMap(
            limits.idempotency_records,
            "idempotency_records",
            max_bytes=limits.idempotency_bytes,
        )
        self.journal: BoundedQueue[Any] = BoundedQueue(
            limits.journal_entries,
            "control_journal",
            max_bytes=limits.journal_bytes,
        )
        self.event_seq = 0
        self.global_version = 0

    def next_seq(self) -> int:
        self.event_seq += 1
        return self.event_seq

    def memory_report(self) -> Dict[str, Any]:
        return {
            "endpoint_slots": self.slots.usage(),
            "endpoint_generations": self.generations.usage(),
            "ejection_records": self.ejections.usage(),
            "health_statistics": self.health_statistics.usage(),
            "health_observations": self.observations.usage(),
            "idempotency_records": self.idempotency.usage(),
            "control_journal": self.journal.usage(),
            "global_version": self.global_version,
            "event_seq": self.event_seq,
        }


class EndpointRegistry:
    """Current address slots plus immutable-per-generation endpoint records."""

    def __init__(self, store: MeshStateStore) -> None:
        self.store = store

    @staticmethod
    def slug(address: str) -> str:
        return address.replace(":", "-").replace("/", "-")

    def register(
        self,
        at: int,
        service: str,
        address: str,
        instance_id: str,
        generation_id: Optional[str] = None,
        health_state: str = HealthState.HEALTHY,
    ) -> RegistrationResult:
        key = EndpointKey(service, address)
        previous = self.store.slots.get(key)
        if previous is not None and previous.instance_id == instance_id:
            if generation_id is None or generation_id == previous.generation_id:
                previous.state = EndpointLifecycle.ACTIVE
                previous.updated_at = at
                return RegistrationResult(previous, None, False)

        generation_number = previous.generation_number + 1 if previous is not None else 1
        if generation_id is None:
            generation_id = f"gen-{service}-{self.slug(address)}-{generation_number}"

        if previous is not None:
            previous.state = EndpointLifecycle.RETIRED
            previous.routing_state = RoutingState.REMOVED
            previous.ejection_id = None
            previous.retired_at = at
            previous.updated_at = at

        record = EndpointRecord(
            key=key,
            generation_id=generation_id,
            generation_number=generation_number,
            instance_id=instance_id,
            registered_at=at,
            state=EndpointLifecycle.ACTIVE,
            health_state=health_state,
            health_version=1,
            last_health_at=at,
            routing_state=RoutingState.ROUTABLE,
            registry_version=self.store.global_version + 1,
            updated_at=at,
        )
        self.store.slots[key] = record
        self.store.generations[generation_id] = record
        return RegistrationResult(record, previous, True)

    def get_current(self, service: str, address: str) -> Optional[EndpointRecord]:
        return self.store.slots.get(EndpointKey(service, address))

    def get_by_key(self, key: EndpointKey) -> Optional[EndpointRecord]:
        return self.store.slots.get(key)

    def get_generation(self, generation_id: str) -> Optional[EndpointRecord]:
        return self.store.generations.get(generation_id)

    def current_endpoints(self, service: Optional[str] = None) -> List[EndpointRecord]:
        endpoints = list(self.store.slots.values())
        if service is not None:
            endpoints = [endpoint for endpoint in endpoints if endpoint.service == service]
        return sorted(endpoints, key=lambda endpoint: (endpoint.service, endpoint.address))


class HealthRegistry:
    """Health observations and rolling stats keyed by endpoint generation."""

    def __init__(self, store: MeshStateStore) -> None:
        self.store = store

    def record_observation(
        self, observation: HealthObservation
    ) -> Tuple[FailureStatistics, bool]:
        endpoint = self.store.generations.get(observation.generation_id)
        if endpoint is None:
            raise StaleGenerationError(
                f"unknown endpoint generation {observation.generation_id}",
                code="UNKNOWN_ENDPOINT_GENERATION",
            )

        if observation.sequence < endpoint.health_version:
            statistics = self.store.health_statistics.get(observation.generation_id)
            if statistics is None:
                statistics = FailureStatistics(
                    generation_id=observation.generation_id,
                    window_size=self.store.limits.health_sample_window,
                )
                self.store.health_statistics[observation.generation_id] = statistics
            return statistics, False

        statistics = self.store.health_statistics.get(observation.generation_id)
        if statistics is None:
            statistics = FailureStatistics(
                generation_id=observation.generation_id,
                window_size=self.store.limits.health_sample_window,
            )
            self.store.health_statistics[observation.generation_id] = statistics
        statistics.record(observation)
        self.store.observations[observation.observation_id] = observation

        if observation.sequence >= endpoint.health_version:
            endpoint.health_version = observation.sequence
            endpoint.health_state = (
                HealthState.HEALTHY if observation.healthy else HealthState.UNHEALTHY
            )
            endpoint.last_health_at = observation.observed_at
            endpoint.updated_at = observation.observed_at
        return statistics, True

    def statistics_for(self, generation_id: str) -> Optional[FailureStatistics]:
        return self.store.health_statistics.get(generation_id)


class EjectionRegistry:
    """Ejection records with generation fences and terminal reconciliation."""

    def __init__(self, store: MeshStateStore) -> None:
        self.store = store

    def active_for_generation(self, generation_id: str) -> Optional[EjectionRecord]:
        for record in self.store.ejections.values():
            if record.generation_id == generation_id and record.active:
                return record
        return None

    def request_ejection(
        self, request: EjectionRequest, source_cp: str
    ) -> Tuple[EjectionRecord, bool]:
        current = self.store.slots.get(request.key())
        if current is None:
            raise StaleGenerationError(
                f"unknown endpoint {request.service}/{request.address}",
                code="UNKNOWN_ENDPOINT",
            )
        if request.generation_id != current.generation_id:
            raise StaleGenerationError(
                "ejection targets an old registration generation",
                code="STALE_EJECTION_GENERATION",
            )

        existing = self.active_for_generation(current.generation_id)
        if existing is not None:
            return existing, False

        ejection_id = request.ejection_id or (
            f"ej-{request.service}-{EndpointRegistry.slug(request.address)}-"
            f"{current.generation_number}-{self.store.next_seq()}"
        )
        record = EjectionRecord(
            ejection_id=ejection_id,
            service=request.service,
            address=request.address,
            generation_id=current.generation_id,
            generation_number=current.generation_number,
            instance_id=current.instance_id,
            reason=request.reason,
            created_at=request.observed_at,
            expires_at=request.observed_at + max(1, request.ttl_ms),
            source_cp=source_cp,
            state_version=self.store.global_version + 1,
        )
        self.store.ejections[ejection_id] = record
        current.routing_state = RoutingState.EJECTED
        current.ejection_id = ejection_id
        current.updated_at = request.observed_at
        return record, True

    def close_generation(
        self, key: EndpointKey, generation_id: str, at: int, reason: str
    ) -> List[EjectionRecord]:
        closed: List[EjectionRecord] = []
        for record in list(self.store.ejections.values()):
            if (
                record.service == key.service
                and record.address == key.address
                and record.generation_id == generation_id
                and record.active
            ):
                record.status = EjectionStatus.SUPERSEDED
                record.closed_at = at
                record.close_reason = reason
                closed.append(record)
        return closed

    def recover(
        self, ejection_id: str, at: int, reason: str = "CONTROL_PLANE_RECOVERY"
    ) -> Tuple[EjectionRecord, bool]:
        record = self.store.ejections.get(ejection_id)
        if record is None:
            raise KeyError(f"unknown ejection {ejection_id}")
        if not record.active:
            return record, False

        current = self.store.slots.get(record.key())
        if current is None or current.generation_id != record.generation_id:
            record.status = EjectionStatus.SUPERSEDED
            record.closed_at = at
            record.close_reason = "RECOVERY_FOR_OLD_GENERATION"
            return record, True

        record.status = EjectionStatus.RECOVERED
        record.closed_at = at
        record.close_reason = reason
        if current.ejection_id == record.ejection_id:
            current.routing_state = RoutingState.ROUTABLE
            current.ejection_id = None
            current.updated_at = at
        return record, True

    def expire_due(self, at: int) -> List[EjectionRecord]:
        expired: List[EjectionRecord] = []
        for record in list(self.store.ejections.values()):
            if not record.active or record.expires_at > at:
                continue
            record.status = EjectionStatus.EXPIRED
            record.closed_at = at
            record.close_reason = "EJECTION_TTL_EXPIRED"
            current = self.store.slots.get(record.key())
            if (
                current is not None
                and current.generation_id == record.generation_id
                and current.ejection_id == record.ejection_id
            ):
                current.routing_state = RoutingState.ROUTABLE
                current.ejection_id = None
                current.updated_at = at
            expired.append(record)
        return expired

    def audit_half_states(self, at: int) -> List[EndpointRecord]:
        """Repair endpoint records whose ejection pointer is inconsistent."""
        repaired: List[EndpointRecord] = []
        for endpoint in self.store.slots.values():
            if endpoint.routing_state != RoutingState.EJECTED:
                continue
            ejection = (
                self.store.ejections.get(endpoint.ejection_id)
                if endpoint.ejection_id is not None
                else None
            )
            consistent = (
                ejection is not None
                and ejection.active
                and ejection.generation_id == endpoint.generation_id
                and ejection.ejection_id == endpoint.ejection_id
            )
            if not consistent:
                endpoint.routing_state = RoutingState.ROUTABLE
                endpoint.ejection_id = None
                endpoint.updated_at = at
                repaired.append(endpoint)
        return repaired

    def active_records(self) -> List[EjectionRecord]:
        return [record for record in self.store.ejections.values() if record.active]


class IdempotencyLedger:
    """Cluster-shared bounded dedup ledger for retried operations."""

    def __init__(self, store: MeshStateStore) -> None:
        self.store = store
        self._lock = threading.RLock()

    def get(self, key: str) -> Optional[IdempotencyRecord]:
        with self._lock:
            return self.store.idempotency.get(key)

    def check_or_create(
        self, key: str, fingerprint: str, request_id: str, at: int
    ) -> IdempotencyRecord:
        with self._lock:
            existing = self.store.idempotency.get(key)
            if existing is not None:
                if existing.fingerprint != fingerprint:
                    raise IdempotencyConflictError(
                        f"idempotency key {key} reused with different payload",
                        code="IDEMPOTENCY_KEY_REUSE_CONFLICT",
                    )
                return existing
            record = IdempotencyRecord(
                key=key,
                fingerprint=fingerprint,
                request_id=request_id,
                created_at=at,
                status=LedgerStatus.IN_FLIGHT,
                external_effects=0,
            )
            self.store.idempotency[key] = record
            return record

    def complete(
        self,
        key: str,
        *,
        at: int,
        result_code: str,
        result_summary: str,
        external_effects: int = 1,
    ) -> IdempotencyRecord:
        with self._lock:
            record = self.store.idempotency.get(key)
            if record is None:
                record = IdempotencyRecord(
                    key=key,
                    fingerprint="",
                    request_id="",
                    created_at=at,
                )
                self.store.idempotency[key] = record
            record.status = LedgerStatus.COMPLETED
            record.completed_at = at
            record.result_code = result_code
            record.result_summary = result_summary
            record.external_effects = external_effects
            return record
