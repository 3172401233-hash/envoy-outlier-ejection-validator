"""Data-plane proxy with generation-pinned routing and bounded retries."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from .bounded import BoundedQueue, CapacityExceeded
from .models import (
    AttemptRecord,
    AttemptStatus,
    EndpointRecord,
    HealthState,
    MeshSnapshot,
    PRE_EXECUTION_CODES,
    RETRYABLE_CODES,
    RequestSpec,
    RetryTask,
    RoutingState,
)

if TYPE_CHECKING:
    from .system import MeshSystem


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 2
    backoff_ms: int = 100
    deadline_ms: int = 2_000


@dataclass
class ProxyResult:
    request: RequestSpec
    attempts: List[AttemptRecord] = field(default_factory=list)
    queued_task: Optional[RetryTask] = None

    @property
    def final_attempt(self) -> Optional[AttemptRecord]:
        return self.attempts[-1] if self.attempts else None

    @property
    def success(self) -> bool:
        return any(attempt.status == AttemptStatus.SUCCESS for attempt in self.attempts)


@dataclass
class RunToCompletionResult:
    request_id: str
    success: bool
    completion_at: int
    attempts: List[AttemptRecord]
    external_effects: int
    duplicate_replays: int
    queued_tasks: int


class Proxy:
    def __init__(
        self,
        proxy_id: str,
        system: "MeshSystem",
        policy: Optional[RetryPolicy] = None,
    ) -> None:
        self.proxy_id = proxy_id
        self.system = system
        self.policy = policy or RetryPolicy()
        self.snapshot_version = 0
        self.last_snapshot_at = 0
        self.routes: Dict[Any, EndpointRecord] = {}
        self.retry_queue = BoundedQueue(
            system.limits.retry_queue_entries,
            f"retry_queue:{proxy_id}",
            max_bytes=system.limits.retry_bytes,
        )
        self.round_robin: Dict[str, int] = {}
        self.attempt_log: deque[AttemptRecord] = deque(maxlen=4_096)
        self.stale_snapshot_rejections = 0
        self.retry_queue_rejections = 0
        self.task_seq = 0

    def apply_snapshot(self, snapshot: MeshSnapshot, at: int) -> bool:
        if snapshot.version < self.snapshot_version:
            self.stale_snapshot_rejections += 1
            self.system.metrics.stale_snapshot_rejections += 1
            return False
        self.snapshot_version = snapshot.version
        self.last_snapshot_at = at
        self.routes = {
            endpoint.key: endpoint.clone() for endpoint in snapshot.endpoints
        }
        return True

    def refresh(self, at: int) -> bool:
        return self.apply_snapshot(self.system.build_snapshot(at), at)

    def select_endpoint(
        self,
        service: str,
        at: int,
        *,
        preferred_address: Optional[str] = None,
        excluded_generations: Optional[set[str]] = None,
    ) -> Optional[EndpointRecord]:
        excluded = excluded_generations or set()
        candidates = [
            endpoint
            for endpoint in self.routes.values()
            if endpoint.service == service
            and endpoint.is_routable()
            and endpoint.generation_id not in excluded
        ]
        candidates.sort(key=lambda endpoint: endpoint.address)
        if not candidates:
            return None
        if preferred_address is not None:
            preferred = [
                endpoint for endpoint in candidates if endpoint.address == preferred_address
            ]
            if preferred:
                return preferred[0]
        index = self.round_robin.get(service, 0) % len(candidates)
        selected = candidates[index]
        self.round_robin[service] = index + 1
        return selected

    def _new_attempt(
        self,
        request: RequestSpec,
        at: int,
        attempt_number: int,
        endpoint: Optional[EndpointRecord],
    ) -> AttemptRecord:
        return AttemptRecord(
            attempt_id=f"att-{self.proxy_id}-{request.request_id}-{attempt_number}",
            request_id=request.request_id,
            attempt_number=attempt_number,
            proxy_id=self.proxy_id,
            started_at=at,
            generation_id=endpoint.generation_id if endpoint else None,
            instance_id=endpoint.instance_id if endpoint else None,
            address=endpoint.address if endpoint else request.target_address,
        )

    def _record_attempt(self, attempt: AttemptRecord) -> None:
        self.attempt_log.append(attempt)

    def execute_once(
        self,
        request: RequestSpec,
        at: int,
        attempt_number: int,
        *,
        preferred_address: Optional[str] = None,
        is_retry: bool = False,
    ) -> AttemptRecord:
        metrics = self.system.metrics
        if is_retry:
            metrics.retry_attempts += 1
        else:
            metrics.initial_attempts += 1

        if request.idempotency_key is not None:
            ledger_record = self.system.ledger.check_or_create(
                request.idempotency_key,
                request.payload_fingerprint,
                request.request_id,
                at,
            )
            if ledger_record.status == "COMPLETED":
                attempt = self._new_attempt(request, at, attempt_number, None)
                attempt.finished_at = at
                attempt.status = AttemptStatus.SUCCESS
                attempt.code = "IDEMPOTENT_REPLAY"
                attempt.duplicate = True
                attempt.executed = False
                attempt.detail = ledger_record.result_summary or "idempotent replay"
                self._record_attempt(attempt)
                metrics.duplicate_replays += 1
                metrics.duplicate_external_effects_prevented += 1
                return attempt

        endpoint = self.select_endpoint(
            request.service,
            at,
            preferred_address=preferred_address or request.target_address,
        )
        attempt = self._new_attempt(request, at, attempt_number, endpoint)
        if endpoint is None:
            attempt.finished_at = at
            attempt.status = AttemptStatus.REJECTED
            attempt.code = "NO_AVAILABLE_ENDPOINT"
            attempt.detail = "no healthy routable endpoint in local snapshot"
            self._record_attempt(attempt)
            return attempt

        result = self.system.fleet.dispatch(attempt, request, at)
        result.to_attempt(
            attempt,
            proxy_id=self.proxy_id,
            request_id=request.request_id,
            attempt_number=attempt_number,
        )
        if attempt.code == "STALE_ENDPOINT_GENERATION":
            metrics.stale_generation_rejections += 1
        metrics.external_effects += attempt.external_effects
        if request.idempotency_key is not None and attempt.executed:
            self.system.ledger.complete(
                request.idempotency_key,
                at=attempt.finished_at or at,
                result_code=attempt.code,
                result_summary=attempt.detail,
                external_effects=attempt.external_effects,
            )
        self._record_attempt(attempt)
        return attempt

    def _retry_decision(
        self, request: RequestSpec, attempt: AttemptRecord, attempt_number: int
    ) -> tuple[bool, str]:
        if attempt.status == AttemptStatus.SUCCESS or attempt.duplicate:
            return False, "SUCCEEDED"
        if attempt_number >= self.policy.max_attempts:
            return False, "MAX_ATTEMPTS"
        if request.safe_method or request.idempotency_key is not None:
            if attempt.code in RETRYABLE_CODES:
                return True, "RETRYABLE_IDEMPOTENT_REQUEST"
            return False, "NON_RETRYABLE_FAILURE"
        if not attempt.executed and attempt.code in PRE_EXECUTION_CODES:
            return True, "PRE_EXECUTION_FAILURE_NO_SIDE_EFFECT"
        if attempt.executed or attempt.outcome_unknown:
            self.system.metrics.non_idempotent_retries_blocked += 1
            return False, "NON_IDEMPOTENT_UNCERTAIN_OUTCOME"
        return False, "NON_RETRYABLE_FAILURE"

    def _schedule_retry(
        self,
        request: RequestSpec,
        attempt: AttemptRecord,
        at: int,
        attempt_number: int,
        preferred_address: Optional[str],
    ) -> Optional[RetryTask]:
        allowed, reason = self._retry_decision(request, attempt, attempt_number)
        if not allowed:
            return None
        self.task_seq += 1
        task = RetryTask(
            task_id=f"retry-{self.proxy_id}-{request.request_id}-{self.task_seq}",
            request=request,
            proxy_id=self.proxy_id,
            next_attempt_number=attempt_number + 1,
            created_at=at,
            due_at=at + self.policy.backoff_ms,
            deadline_at=at + self.policy.deadline_ms,
            preferred_address=preferred_address or attempt.address,
            last_code=attempt.code,
            retry_count=0,
        )
        try:
            self.retry_queue.put(task)
        except CapacityExceeded:
            self.retry_queue_rejections += 1
            self.system.metrics.capacity_rejections += 1
            return None
        self.system.metrics.retries_scheduled += 1
        return task

    def send_request(
        self,
        request: RequestSpec,
        at: int,
        *,
        preferred_address: Optional[str] = None,
    ) -> ProxyResult:
        metrics = self.system.metrics
        metrics.requests_total += 1
        if request.service == "billing":
            metrics.billing_requests += 1
        elif request.service == "checkout":
            metrics.checkout_requests += 1

        attempt = self.execute_once(
            request,
            at,
            1,
            preferred_address=preferred_address,
            is_retry=False,
        )
        result = ProxyResult(request=request, attempts=[attempt])
        if attempt.status == AttemptStatus.SUCCESS:
            metrics.requests_succeeded += 1
            if request.service == "billing":
                metrics.billing_succeeded += 1
            elif request.service == "checkout":
                metrics.checkout_succeeded += 1
            return result

        task = self._schedule_retry(
            request,
            attempt,
            at,
            1,
            preferred_address or request.target_address,
        )
        result.queued_task = task
        return result

    def process_due(self, at: int) -> List[AttemptRecord]:
        tasks = self.retry_queue.to_list()
        self.retry_queue.clear()
        due: List[RetryTask] = []
        future: List[RetryTask] = []
        for task in tasks:
            if task.due_at <= at:
                due.append(task)
            else:
                future.append(task)
        for task in future:
            try:
                self.retry_queue.put(task)
            except CapacityExceeded:
                self.retry_queue_rejections += 1
                self.system.metrics.capacity_rejections += 1

        executed: List[AttemptRecord] = []
        for task in due:
            self.system.metrics.retries_drained += 1
            if at > task.deadline_at or task.next_attempt_number > self.policy.max_attempts:
                self.system.metrics.increment("retry_tasks_expired")
                continue
            attempt = self.execute_once(
                task.request,
                at,
                task.next_attempt_number,
                preferred_address=task.preferred_address,
                is_retry=True,
            )
            executed.append(attempt)
            if attempt.status == AttemptStatus.SUCCESS:
                self.system.metrics.requests_succeeded += 1
                if task.request.service == "billing":
                    self.system.metrics.billing_succeeded += 1
                elif task.request.service == "checkout":
                    self.system.metrics.checkout_succeeded += 1
                continue
            new_task = self._schedule_retry(
                task.request,
                attempt,
                at,
                task.next_attempt_number,
                task.preferred_address,
            )
            if new_task is not None:
                new_task.retry_count = task.retry_count + 1
        return executed

    def run_to_completion(
        self,
        request: RequestSpec,
        at: int,
        time_callback: Optional[Any] = None,
    ) -> RunToCompletionResult:
        initial = self.send_request(request, at)
        attempts = list(initial.attempts)
        queued_tasks = 1 if initial.queued_task is not None else 0
        current_at = at
        while len(self.retry_queue) > 0:
            tasks = self.retry_queue.to_list()
            next_due = min(task.due_at for task in tasks)
            current_at = max(current_at, next_due)
            if time_callback is not None:
                time_callback(current_at)
            retry_attempts = self.process_due(current_at)
            attempts.extend(retry_attempts)
            queued_tasks += sum(1 for attempt in retry_attempts if attempt.status != AttemptStatus.SUCCESS)

        success = any(attempt.status == AttemptStatus.SUCCESS for attempt in attempts)
        completion_at = max(
            (attempt.finished_at or attempt.started_at for attempt in attempts),
            default=at,
        )
        return RunToCompletionResult(
            request_id=request.request_id,
            success=success,
            completion_at=int(completion_at),
            attempts=attempts,
            external_effects=sum(attempt.external_effects for attempt in attempts),
            duplicate_replays=sum(1 for attempt in attempts if attempt.duplicate),
            queued_tasks=queued_tasks,
        )

    def queue_usage(self) -> Dict[str, Any]:
        return self.retry_queue.usage()
