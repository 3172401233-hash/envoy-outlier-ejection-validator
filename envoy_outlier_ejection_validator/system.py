"""Facade wiring state, control plane, proxies, backends and metrics."""

from __future__ import annotations

from collections import deque
from typing import Any, Deque, Dict, List, Optional

from .backend import BackendFleet
from .bounded import MemoryLimits
from .control import ControlPlane, StateCommand
from .metrics import MeshMetrics
from .models import HealthObservation, MeshSnapshot
from .proxy import Proxy
from .state import EjectionRegistry, EndpointRegistry, HealthRegistry, IdempotencyLedger, MeshStateStore


class MeshSystem:
    def __init__(self, limits: Optional[MemoryLimits] = None) -> None:
        self.limits = limits or MemoryLimits()
        self.store = MeshStateStore(self.limits)
        self.registry = EndpointRegistry(self.store)
        self.health = HealthRegistry(self.store)
        self.ejections = EjectionRegistry(self.store)
        self.ledger = IdempotencyLedger(self.store)
        self.fleet = BackendFleet()
        self.metrics = MeshMetrics()
        self.cp = ControlPlane("cp-primary", self)
        self.standby_cp = ControlPlane("cp-standby", self)
        self.proxies: Dict[str, Proxy] = {}
        self.trace_events: Deque[Dict[str, Any]] = deque(maxlen=4_096)

    def add_proxy(self, proxy_id: str) -> Proxy:
        proxy = Proxy(proxy_id, self)
        self.proxies[proxy_id] = proxy
        return proxy

    def build_snapshot(self, at: int) -> MeshSnapshot:
        return self.cp.build_snapshot(at)

    def push_snapshot(self, proxy: Proxy, at: int) -> bool:
        return proxy.apply_snapshot(self.build_snapshot(at), at)

    def push_all_snapshots(self, at: int) -> None:
        snapshot = self.build_snapshot(at)
        for proxy in self.proxies.values():
            proxy.apply_snapshot(snapshot, at)

    def record_health(self, observation: HealthObservation):
        return self.health.record_observation(observation)

    def trace(self, at: int, event: str, **details: Any) -> Dict[str, Any]:
        entry = {"at_ms": at, "event": event, **details}
        self.trace_events.append(entry)
        return entry

    def restart_control_plane(self, at: int, cp_id: str = "cp-primary-recovered") -> Dict[str, Any]:
        old_commands: List[StateCommand] = list(self.store.journal)
        old_version = self.store.global_version
        new_store = MeshStateStore(self.limits)
        # Durable data-plane/dedup and health history survive control-plane restart.
        # Control registry/ejection state is reconstructed by journal replay below.
        for family_name in ("idempotency", "health_statistics", "observations"):
            old_family = getattr(self.store, family_name)
            new_family = getattr(new_store, family_name)
            for key, value in old_family.items():
                new_family[key] = value
        new_store.event_seq = self.store.event_seq
        self.store = new_store
        self.registry = EndpointRegistry(new_store)
        self.health = HealthRegistry(new_store)
        self.ejections = EjectionRegistry(new_store)
        self.ledger = IdempotencyLedger(new_store)
        self.cp = ControlPlane(cp_id, self)
        self.standby_cp = ControlPlane("cp-standby-recovered", self)

        replayed = 0
        for command in old_commands:
            new_store.journal.put(command)
            self.cp.replay(command)
            replayed += 1
        self.trace(at, "control_plane_restarted", replayed_commands=replayed, old_version=old_version)
        return {
            "at": at,
            "replayed_commands": replayed,
            "restored_version": new_store.global_version,
        }

    def memory_report(self) -> Dict[str, Any]:
        return {
            "state": self.store.memory_report(),
            "proxies": {
                proxy_id: {
                    "snapshot_version": proxy.snapshot_version,
                    "routes": len(proxy.routes),
                    "retry_queue": proxy.queue_usage(),
                    "attempt_log_entries": len(proxy.attempt_log),
                    "stale_snapshot_rejections": proxy.stale_snapshot_rejections,
                    "retry_queue_rejections": proxy.retry_queue_rejections,
                }
                for proxy_id, proxy in self.proxies.items()
            },
            "backend_fleet": self.fleet.memory_report(),
            "metrics": self.metrics.as_dict(),
        }

    def retry_queue_total(self) -> int:
        return sum(len(proxy.retry_queue) for proxy in self.proxies.values())

    def all_attempts(self) -> List[Any]:
        attempts: List[Any] = []
        for proxy in self.proxies.values():
            attempts.extend(proxy.attempt_log)
        return attempts
