"""Contracts and error types for the SQLite ORC checkpoint ledger."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class LedgerError(RuntimeError):
    """Base error for checkpoint ledger failures."""


class StaleGenerationError(LedgerError):
    """Raised when a commit targets an outdated generation or fence epoch."""


class IdempotencyConflictError(LedgerError):
    """Raised when a reused batch_key carries a conflicting payload digest."""


@dataclass(frozen=True, slots=True)
class GenerationSnapshot:
    """Durable state snapshot for a committed ORC generation."""

    generation: int
    fence_epoch: int
    calibration_version: int
    weights: tuple[float, ...]
    active_sample_count: int
    state_digest: str
    status: str
    created_at_ms: int
    metadata: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        """Serialize generation snapshot to a JSON-safe dictionary."""
        return {
            "generation": self.generation,
            "fence_epoch": self.fence_epoch,
            "calibration_version": self.calibration_version,
            "weights": list(self.weights),
            "active_sample_count": self.active_sample_count,
            "state_digest": self.state_digest,
            "status": self.status,
            "created_at_ms": self.created_at_ms,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True, slots=True)
class CommitReceipt:
    """Result of committing a wellhead batch into the checkpoint ledger."""

    batch_key: str
    generation: int
    fence_epoch: int
    payload_digest: str
    idempotent_replay: bool
    active_sample_count: int
    state_digest: str


@dataclass(frozen=True, slots=True)
class CommitRecord:
    """An active (non-superseded) committed batch in generation order.

    Used to replay committed periods after a wellhead retraction without
    re-reading the raw telemetry upstream.
    """

    generation: int
    fence_epoch: int
    calibration_version: int
    sample_keys: tuple[str, ...]
    samples_payload: tuple[dict[str, Any], ...]
    active_sample_count: int
    state_digest: str


@dataclass(frozen=True, slots=True)
class CalibrationCorrection:
    """Corrected calibration state for one already-issued generation."""

    generation: int
    weights: tuple[float, ...]
    active_sample_count: int
    state_digest: str


@dataclass(frozen=True, slots=True)
class RetractionRecord:
    """Audit record for a retracted wellhead shard or sample key.

    ``idempotent_replay`` is ``True`` when an identical retraction was already
    effective for the same calibration version and therefore was not applied a
    second time (no new generation, no fence-epoch bump).
    """

    retraction_id: int
    target_key: str
    reason: str
    applied_generation: int
    fence_epoch: int
    created_at_ms: int
    calibration_version: int = 1
    idempotent_replay: bool = False
    recompute_from_generation: int | None = None
    reused_generations: tuple[int, ...] = ()
    corrections: tuple[CalibrationCorrection, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize the retraction audit record to a JSON-safe mapping."""
        return {
            "retraction_id": self.retraction_id,
            "target_key": self.target_key,
            "reason": self.reason,
            "applied_generation": self.applied_generation,
            "fence_epoch": self.fence_epoch,
            "calibration_version": self.calibration_version,
            "idempotent_replay": self.idempotent_replay,
            "recompute_from_generation": self.recompute_from_generation,
            "reused_generations": list(self.reused_generations),
            "corrected_generations": [c.generation for c in self.corrections],
        }


@dataclass(frozen=True, slots=True)
class RollbackReceipt:
    """Result of rolling back to a prior generation with a fresh fence epoch."""

    restored_from_generation: int
    new_generation: int
    new_fence_epoch: int
    superseded_commits: int
    restored_weights: tuple[float, ...]
    calibration_version: int
    reason: str
