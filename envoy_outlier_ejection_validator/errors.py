"""Error types and stable rejection codes for the mesh validator."""

from __future__ import annotations


class MeshValidatorError(RuntimeError):
    """Base class for deterministic mesh safety failures."""

    code = "MESH_VALIDATOR_ERROR"

    def __init__(self, message: str = "", *, code: str | None = None) -> None:
        super().__init__(message or self.code)
        if code:
            self.code = code


class CapacityExceeded(MeshValidatorError):
    code = "CAPACITY_EXCEEDED"


class StaleGenerationError(MeshValidatorError):
    code = "STALE_ENDPOINT_GENERATION"


class StaleSnapshotError(MeshValidatorError):
    code = "STALE_SNAPSHOT"


class NoAvailableEndpointError(MeshValidatorError):
    code = "NO_AVAILABLE_ENDPOINT"


class RetryNotSafeError(MeshValidatorError):
    code = "RETRY_NOT_SAFE"


class IdempotencyConflictError(MeshValidatorError):
    code = "IDEMPOTENCY_KEY_CONFLICT"


class CommandRejectedError(MeshValidatorError):
    code = "COMMAND_REJECTED"
