"""Versioned control-plane commands and reconciliation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from .bounded import CapacityExceeded
from .errors import StaleGenerationError
from .models import EjectionRequest, MeshSnapshot

if TYPE_CHECKING:
    from .system import MeshSystem


COMMAND_REGISTER = "REGISTER_ENDPOINT"
COMMAND_EJECT = "EJECT_ENDPOINT"
COMMAND_RECOVER = "RECOVER_EJECTION"
COMMAND_EXPIRE = "EXPIRE_DUE_EJECTIONS"
COMMAND_RECONCILE = "RECONCILE_STATE"


@dataclass
class StateCommand:
    kind: str
    at: int
    cp_id: str
    command_id: str
    payload: Dict[str, Any] = field(default_factory=dict)
    expected_version: Optional[int] = None
    seq: int = 0

    def estimated_bytes(self) -> int:
        return 160 + len(self.kind) + len(self.cp_id) + len(self.command_id) + len(str(self.payload))

    def to_dict(self) -> Dict[str, Any]:
        return {
            "kind": self.kind,
            "at": self.at,
            "cp_id": self.cp_id,
            "command_id": self.command_id,
            "payload": self.payload,
            "expected_version": self.expected_version,
            "seq": self.seq,
        }


@dataclass
class CommandReceipt:
    accepted: bool
    code: str
    version: int
    result: Any = None
    detail: str = ""
    command_id: str = ""

    def to_dict(self) -> Dict[str, Any]:
        result_data: Any = self.result
        if isinstance(result_data, tuple):
            result_data = [
                item.to_dict() if hasattr(item, "to_dict") else item for item in result_data
            ]
        elif hasattr(result_data, "to_dict"):
            result_data = result_data.to_dict()
        return {
            "accepted": self.accepted,
            "code": self.code,
            "version": self.version,
            "detail": self.detail,
            "command_id": self.command_id,
            "result": result_data,
        }


@dataclass
class ReconcileReport:
    at: int
    expired: List[Any] = field(default_factory=list)
    generation_mismatches: List[Any] = field(default_factory=list)
    repaired_endpoints: List[Any] = field(default_factory=list)

    @property
    def repairs(self) -> int:
        return len(self.expired) + len(self.generation_mismatches) + len(self.repaired_endpoints)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "at": self.at,
            "expired": [record.to_dict() for record in self.expired],
            "generation_mismatches": [
                record.to_dict() for record in self.generation_mismatches
            ],
            "repaired_endpoints": [record.to_dict() for record in self.repaired_endpoints],
            "repair_count": self.repairs,
        }


class Reconciler:
    def __init__(self, system: "MeshSystem") -> None:
        self.system = system

    def reconcile(self, at: int) -> ReconcileReport:
        system = self.system
        expired = system.ejections.expire_due(at)
        mismatches = []
        for record in system.ejections.active_records():
            current = system.registry.get_by_key(record.key())
            if current is None or current.generation_id != record.generation_id:
                system.ejections.recover(
                    record.ejection_id,
                    at,
                    reason="RECONCILE_GENERATION_MISMATCH",
                )
                mismatches.append(record)
        repaired = system.ejections.audit_half_states(at)
        system.metrics.reconcile_repairs += len(repaired)
        return ReconcileReport(
            at=at,
            expired=expired,
            generation_mismatches=mismatches,
            repaired_endpoints=repaired,
        )


class ControlPlane:
    def __init__(self, cp_id: str, system: "MeshSystem") -> None:
        self.cp_id = cp_id
        self.system = system
        self.command_seq = 0

    def _next_command_id(self, kind: str) -> str:
        self.command_seq += 1
        return f"cmd-{self.cp_id}-{kind.lower()}-{self.command_seq}"

    def build_snapshot(self, at: int) -> MeshSnapshot:
        store = self.system.store
        return MeshSnapshot(
            version=store.global_version,
            generated_at=at,
            endpoints=self.system.registry.current_endpoints(),
            ejections=list(store.ejections.values()),
        )

    def _dispatch(self, command: StateCommand) -> Any:
        system = self.system
        payload = dict(command.payload)
        if command.kind == COMMAND_REGISTER:
            result = system.registry.register(**payload)
            if result.created and result.previous is not None:
                system.ejections.close_generation(
                    result.previous.key,
                    result.previous.generation_id,
                    command.at,
                    reason="ADDRESS_GENERATION_REUSED",
                )
            return result
        if command.kind == COMMAND_EJECT:
            request = EjectionRequest(**payload)
            return system.ejections.request_ejection(request, command.cp_id)
        if command.kind == COMMAND_RECOVER:
            return system.ejections.recover(
                payload["ejection_id"],
                command.at,
                reason=payload.get("reason", "CONTROL_PLANE_RECOVERY"),
            )
        if command.kind == COMMAND_EXPIRE:
            return system.ejections.expire_due(command.at)
        if command.kind == COMMAND_RECONCILE:
            return Reconciler(system).reconcile(command.at)
        raise ValueError(f"unknown command kind: {command.kind}")

    def submit(self, command: StateCommand) -> CommandReceipt:
        store = self.system.store
        metrics = self.system.metrics
        command.command_id = command.command_id or self._next_command_id(command.kind)
        if (
            command.expected_version is not None
            and command.expected_version != store.global_version
        ):
            metrics.ejection_commands_rejected += 1
            metrics.increment("stale_version_commands_rejected")
            return CommandReceipt(
                accepted=False,
                code="STALE_STATE_VERSION",
                version=store.global_version,
                detail=(
                    f"expected version {command.expected_version}, "
                    f"current {store.global_version}"
                ),
                command_id=command.command_id,
            )
        try:
            result = self._dispatch(command)
        except StaleGenerationError as exc:
            metrics.ejection_commands_rejected += 1
            return CommandReceipt(
                accepted=False,
                code=exc.code,
                version=store.global_version,
                detail=str(exc),
                command_id=command.command_id,
            )
        except CapacityExceeded as exc:
            metrics.capacity_rejections += 1
            return CommandReceipt(
                accepted=False,
                code="CAPACITY_EXCEEDED",
                version=store.global_version,
                detail=str(exc),
                command_id=command.command_id,
            )

        command.seq = store.next_seq()
        store.journal.put(command)
        store.global_version += 1
        if command.kind == COMMAND_EJECT:
            metrics.ejection_commands_accepted += 1
        if command.kind == COMMAND_RECOVER:
            metrics.recovery_commands_accepted += 1
        return CommandReceipt(
            accepted=True,
            code="ACCEPTED",
            version=store.global_version,
            result=result,
            command_id=command.command_id,
        )

    def replay(self, command: StateCommand) -> Any:
        """Replay an accepted journal command after control-plane recovery."""
        result = self._dispatch(command)
        self.system.store.global_version += 1
        return result

    def register_endpoint(
        self,
        at: int,
        service: str,
        address: str,
        instance_id: str,
        generation_id: Optional[str] = None,
        *,
        expected_version: Optional[int] = None,
    ) -> CommandReceipt:
        command = StateCommand(
            kind=COMMAND_REGISTER,
            at=at,
            cp_id=self.cp_id,
            command_id=self._next_command_id(COMMAND_REGISTER),
            payload={
                "at": at,
                "service": service,
                "address": address,
                "instance_id": instance_id,
                "generation_id": generation_id,
            },
            expected_version=expected_version,
        )
        return self.submit(command)

    def eject(
        self,
        at: int,
        request: EjectionRequest,
        *,
        expected_version: Optional[int] = None,
        cp_id: Optional[str] = None,
    ) -> CommandReceipt:
        command = StateCommand(
            kind=COMMAND_EJECT,
            at=at,
            cp_id=cp_id or self.cp_id,
            command_id=self._next_command_id(COMMAND_EJECT),
            payload=request.to_dict(),
            expected_version=expected_version,
        )
        return self.submit(command)

    def recover_ejection(
        self,
        at: int,
        ejection_id: str,
        *,
        expected_version: Optional[int] = None,
        reason: str = "CONTROL_PLANE_RECOVERY",
    ) -> CommandReceipt:
        command = StateCommand(
            kind=COMMAND_RECOVER,
            at=at,
            cp_id=self.cp_id,
            command_id=self._next_command_id(COMMAND_RECOVER),
            payload={"ejection_id": ejection_id, "reason": reason},
            expected_version=expected_version,
        )
        return self.submit(command)

    def reconcile(self, at: int) -> ReconcileReport:
        command = StateCommand(
            kind=COMMAND_RECONCILE,
            at=at,
            cp_id=self.cp_id,
            command_id=self._next_command_id(COMMAND_RECONCILE),
        )
        receipt = self.submit(command)
        if not receipt.accepted:
            raise RuntimeError(f"reconcile failed: {receipt.code} {receipt.detail}")
        return receipt.result  # type: ignore[return-value]

    def expire_due(self, at: int) -> List[Any]:
        command = StateCommand(
            kind=COMMAND_EXPIRE,
            at=at,
            cp_id=self.cp_id,
            command_id=self._next_command_id(COMMAND_EXPIRE),
        )
        receipt = self.submit(command)
        if not receipt.accepted:
            raise RuntimeError(f"expire failed: {receipt.code} {receipt.detail}")
        return receipt.result
