"""SQLite WAL checkpoint ledger with optimistic concurrency and rollback fencing."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from pathlib import Path
from typing import Any, Sequence

from geothermal_expander.orc_ckpt_ledger.contracts import (
    CalibrationCorrection,
    CommitReceipt,
    CommitRecord,
    GenerationSnapshot,
    IdempotencyConflictError,
    LedgerError,
    RetractionRecord,
    RollbackReceipt,
    StaleGenerationError,
)


def _now_ms() -> int:
    return int(time.time() * 1000)


def _digest_state(
    generation: int,
    fence_epoch: int,
    calibration_version: int,
    weights: Sequence[float],
    active_sample_count: int,
) -> str:
    payload = {
        "generation": generation,
        "fence_epoch": fence_epoch,
        "calibration_version": calibration_version,
        "weights": [round(float(w), 10) for w in weights],
        "active_sample_count": active_sample_count,
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:20]


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS orc_generations (
    generation INTEGER PRIMARY KEY,
    fence_epoch INTEGER NOT NULL,
    calibration_version INTEGER NOT NULL,
    weights_json TEXT NOT NULL,
    active_sample_count INTEGER NOT NULL,
    state_digest TEXT NOT NULL,
    status TEXT NOT NULL,
    metadata_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS well_commits (
    batch_key TEXT PRIMARY KEY,
    generation INTEGER NOT NULL,
    fence_epoch INTEGER NOT NULL,
    payload_digest TEXT NOT NULL,
    sample_keys_json TEXT NOT NULL,
    samples_payload_json TEXT NOT NULL,
    active_sample_count INTEGER NOT NULL,
    state_digest TEXT NOT NULL,
    superseded INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS retraction_log (
    retraction_id INTEGER PRIMARY KEY AUTOINCREMENT,
    target_key TEXT NOT NULL,
    reason TEXT NOT NULL,
    applied_generation INTEGER NOT NULL,
    fence_epoch INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    calibration_version INTEGER NOT NULL DEFAULT 1,
    recompute_from_generation INTEGER,
    reverted INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS calibration_corrections (
    correction_id INTEGER PRIMARY KEY AUTOINCREMENT,
    retraction_id INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    original_weights_json TEXT NOT NULL,
    original_active_sample_count INTEGER NOT NULL,
    original_state_digest TEXT NOT NULL,
    original_metadata_json TEXT NOT NULL,
    original_status TEXT NOT NULL,
    corrected_weights_json TEXT NOT NULL,
    corrected_active_sample_count INTEGER NOT NULL,
    corrected_state_digest TEXT NOT NULL,
    corrected_metadata_json TEXT NOT NULL,
    reverted INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL
);
"""

_INSERT_GEN_SQL = (
    "INSERT INTO orc_generations (generation, fence_epoch, calibration_version, "
    "weights_json, active_sample_count, state_digest, status, metadata_json, "
    "created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
)

_INSERT_COMMIT_SQL = (
    "INSERT INTO well_commits (batch_key, generation, fence_epoch, payload_digest, "
    "sample_keys_json, samples_payload_json, active_sample_count, state_digest, "
    "superseded, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?)"
)

_RETRACTION_LOG_COLUMNS: tuple[tuple[str, str], ...] = (
    ("calibration_version", "INTEGER NOT NULL DEFAULT 1"),
    ("recompute_from_generation", "INTEGER"),
    ("reverted", "INTEGER NOT NULL DEFAULT 0"),
)


class OrcCheckpointLedger:
    """Persistent WAL-backed checkpoint ledger for geothermal ORC alignment."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        initial_weights: Sequence[float] = (0.45, 0.35, 0.15, 0.05),
        initial_calibration_version: int = 1,
    ) -> None:
        self._db_path = str(db_path)
        self._conn = sqlite3.connect(
            self._db_path, timeout=10.0, isolation_level=None, check_same_thread=False
        )
        self._conn.row_factory = sqlite3.Row
        if self._db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._init_schema(tuple(float(w) for w in initial_weights), initial_calibration_version)

    def _init_schema(self, weights: tuple[float, ...], cal_ver: int) -> None:
        self._conn.executescript(_SCHEMA_SQL)
        self._migrate_schema()
        row = self._conn.execute("SELECT COUNT(*) AS cnt FROM orc_generations").fetchone()
        if row["cnt"] == 0:
            digest = _digest_state(0, 1, cal_ver, weights, 0)
            self._conn.execute(
                _INSERT_GEN_SQL,
                (0, 1, cal_ver, json.dumps(list(weights)), 0, digest, "genesis", "{}", _now_ms()),
            )

    def _migrate_schema(self) -> None:
        """Add columns introduced by newer revisions to pre-existing ledger files."""
        columns = {
            str(row["name"])
            for row in self._conn.execute("PRAGMA table_info(retraction_log)").fetchall()
        }
        for name, decl in _RETRACTION_LOG_COLUMNS:
            if name not in columns:
                self._conn.execute(f"ALTER TABLE retraction_log ADD COLUMN {name} {decl}")

    def close(self) -> None:
        """Close the underlying SQLite connection."""
        self._conn.close()

    def _row_to_snapshot(self, row: sqlite3.Row) -> GenerationSnapshot:
        return GenerationSnapshot(
            generation=int(row["generation"]),
            fence_epoch=int(row["fence_epoch"]),
            calibration_version=int(row["calibration_version"]),
            weights=tuple(float(v) for v in json.loads(row["weights_json"])),
            active_sample_count=int(row["active_sample_count"]),
            state_digest=str(row["state_digest"]),
            status=str(row["status"]),
            created_at_ms=int(row["created_at_ms"]),
            metadata=dict(json.loads(row["metadata_json"])),
        )

    def current_snapshot(self) -> GenerationSnapshot:
        """Return the latest committed ORC generation snapshot."""
        row = self._conn.execute(
            "SELECT * FROM orc_generations ORDER BY generation DESC LIMIT 1"
        ).fetchone()
        if row is None:
            raise LedgerError("ledger has no genesis generation")
        return self._row_to_snapshot(row)

    def get_snapshot(self, generation: int) -> GenerationSnapshot:
        """Fetch a specific generation snapshot by its monotonic number."""
        row = self._conn.execute(
            "SELECT * FROM orc_generations WHERE generation = ?", (generation,)
        ).fetchone()
        if row is None:
            raise LedgerError(f"generation {generation} not found")
        return self._row_to_snapshot(row)

    # ------------------------------------------------------------------
    # Reads used by retraction replay.
    # ------------------------------------------------------------------
    def list_committed_batches(self) -> list[CommitRecord]:
        """Return active (non-superseded) committed batches in generation order."""
        rows = self._conn.execute(
            "SELECT * FROM well_commits WHERE superseded = 0 ORDER BY generation ASC"
        ).fetchall()
        records: list[CommitRecord] = []
        for row in rows:
            generation = int(row["generation"])
            cal_row = self._conn.execute(
                "SELECT calibration_version FROM orc_generations WHERE generation = ?",
                (generation,),
            ).fetchone()
            records.append(
                CommitRecord(
                    generation=generation,
                    fence_epoch=int(row["fence_epoch"]),
                    calibration_version=(
                        int(cal_row["calibration_version"]) if cal_row is not None else 1
                    ),
                    sample_keys=tuple(str(k) for k in json.loads(row["sample_keys_json"])),
                    samples_payload=tuple(
                        dict(item) for item in json.loads(row["samples_payload_json"])
                    ),
                    active_sample_count=int(row["active_sample_count"]),
                    state_digest=str(row["state_digest"]),
                )
            )
        return records

    def list_corrections(self, retraction_id: int) -> list[CalibrationCorrection]:
        """Return the active per-generation corrections applied by one retraction."""
        rows = self._conn.execute(
            "SELECT * FROM calibration_corrections WHERE retraction_id = ? AND reverted = 0 "
            "ORDER BY generation ASC",
            (retraction_id,),
        ).fetchall()
        return [
            CalibrationCorrection(
                generation=int(row["generation"]),
                weights=tuple(float(v) for v in json.loads(row["corrected_weights_json"])),
                active_sample_count=int(row["corrected_active_sample_count"]),
                state_digest=str(row["corrected_state_digest"]),
            )
            for row in rows
        ]

    def list_retractions(self) -> list[dict[str, Any]]:
        """Return all retraction audit rows in application order."""
        rows = self._conn.execute(
            "SELECT * FROM retraction_log ORDER BY retraction_id ASC"
        ).fetchall()
        return [dict(row) for row in rows]

    def _reused_generations(self, recompute_from: int | None) -> tuple[int, ...]:
        rows = self._conn.execute(
            "SELECT generation FROM well_commits WHERE superseded = 0 ORDER BY generation ASC"
        ).fetchall()
        return tuple(
            int(row["generation"])
            for row in rows
            if recompute_from is None or int(row["generation"]) < recompute_from
        )

    def _retraction_record(self, row: sqlite3.Row, *, idempotent: bool) -> RetractionRecord:
        ret_id = int(row["retraction_id"])
        corrections = tuple(self.list_corrections(ret_id))
        recompute_from = (
            None
            if row["recompute_from_generation"] is None
            else int(row["recompute_from_generation"])
        )
        reused = tuple(
            g
            for g in self._reused_generations(recompute_from)
            if g not in {c.generation for c in corrections}
        )
        return RetractionRecord(
            retraction_id=ret_id,
            target_key=str(row["target_key"]),
            reason=str(row["reason"]),
            applied_generation=int(row["applied_generation"]),
            fence_epoch=int(row["fence_epoch"]),
            created_at_ms=int(row["created_at_ms"]),
            calibration_version=int(row["calibration_version"]),
            idempotent_replay=idempotent,
            recompute_from_generation=recompute_from,
            reused_generations=reused,
            corrections=corrections,
        )

    def apply_generation_corrections(
        self,
        *,
        target_key: str,
        reason: str,
        corrections: Sequence[tuple[int, Sequence[float], int, dict[str, Any]]],
        calibration_version: int,
        recompute_from_generation: int | None,
        final_weights: Sequence[float] | None = None,
        final_sample_count: int | None = None,
        final_metadata: dict[str, Any] | None = None,
    ) -> RetractionRecord:
        """Record a retraction and overwrite the calibration of already-issued generations.

        ``corrections`` carries ``(generation, weights, active_sample_count, metadata)``
        tuples for each already-issued generation whose calibration must be corrected.
        Prior values are preserved in ``calibration_corrections`` so that a later
        rollback to any corrected generation restores the pre-retraction ledger.
        Retrying the same retraction under an unchanged calibration version is
        idempotent: no second generation or fence bump is produced.
        """
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self._conn.execute(
                "SELECT * FROM retraction_log WHERE target_key = ? AND reverted = 0 "
                "ORDER BY retraction_id DESC LIMIT 1",
                (target_key,),
            ).fetchone()
            if (
                existing is not None
                and int(existing["calibration_version"]) == calibration_version
                and not corrections
            ):
                # Same calibration version and nothing new to correct: apply once only.
                self._conn.execute("COMMIT")
                return self._retraction_record(existing, idempotent=True)

            latest = self._conn.execute(
                "SELECT * FROM orc_generations ORDER BY generation DESC LIMIT 1"
            ).fetchone()
            new_gen = int(latest["generation"]) + 1
            new_epoch = int(latest["fence_epoch"]) + 1
            now_ms = _now_ms()
            cur = self._conn.execute(
                "INSERT INTO retraction_log (target_key, reason, applied_generation, "
                "fence_epoch, created_at_ms, calibration_version, recompute_from_generation, "
                "reverted) VALUES (?, ?, ?, ?, ?, ?, ?, 0)",
                (
                    target_key,
                    reason,
                    new_gen,
                    new_epoch,
                    now_ms,
                    calibration_version,
                    recompute_from_generation,
                ),
            )
            ret_id = int(cur.lastrowid)

            corrected_generations: set[int] = set()
            for generation, weights, sample_count, meta in corrections:
                row = self._conn.execute(
                    "SELECT * FROM orc_generations WHERE generation = ?", (generation,)
                ).fetchone()
                if row is None:
                    raise LedgerError(f"cannot correct missing generation {generation}")
                weights_tuple = tuple(float(w) for w in weights)
                cal_ver = int(row["calibration_version"])
                digest = _digest_state(
                    generation,
                    int(row["fence_epoch"]),
                    cal_ver,
                    weights_tuple,
                    sample_count,
                )
                meta_json = json.dumps(dict(meta), sort_keys=True)
                self._conn.execute(
                    "INSERT INTO calibration_corrections (retraction_id, generation, "
                    "original_weights_json, original_active_sample_count, original_state_digest, "
                    "original_metadata_json, original_status, corrected_weights_json, "
                    "corrected_active_sample_count, corrected_state_digest, "
                    "corrected_metadata_json, reverted, created_at_ms) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)",
                    (
                        ret_id,
                        generation,
                        row["weights_json"],
                        int(row["active_sample_count"]),
                        str(row["state_digest"]),
                        row["metadata_json"],
                        str(row["status"]),
                        json.dumps(list(weights_tuple)),
                        sample_count,
                        digest,
                        meta_json,
                        now_ms,
                    ),
                )
                self._conn.execute(
                    "UPDATE orc_generations SET weights_json = ?, active_sample_count = ?, "
                    "state_digest = ?, metadata_json = ? WHERE generation = ?",
                    (
                        json.dumps(list(weights_tuple)),
                        sample_count,
                        digest,
                        meta_json,
                        generation,
                    ),
                )
                corrected_generations.add(generation)

            if final_weights is None:
                final_weights = tuple(float(w) for w in json.loads(latest["weights_json"]))
            if final_sample_count is None:
                final_sample_count = int(latest["active_sample_count"])
            final_meta = dict(final_metadata or {"retracted_key": target_key, "reason": reason})
            final_digest = _digest_state(
                new_gen, new_epoch, calibration_version, tuple(final_weights), final_sample_count
            )
            self._conn.execute(
                _INSERT_GEN_SQL,
                (
                    new_gen,
                    new_epoch,
                    calibration_version,
                    json.dumps(list(final_weights)),
                    final_sample_count,
                    final_digest,
                    "retracted",
                    json.dumps(final_meta, sort_keys=True),
                    now_ms,
                ),
            )
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

        row = self._conn.execute(
            "SELECT * FROM retraction_log WHERE retraction_id = ?", (ret_id,)
        ).fetchone()
        record = self._retraction_record(row, idempotent=False)
        return RetractionRecord(
            retraction_id=record.retraction_id,
            target_key=record.target_key,
            reason=record.reason,
            applied_generation=record.applied_generation,
            fence_epoch=record.fence_epoch,
            created_at_ms=record.created_at_ms,
            calibration_version=record.calibration_version,
            idempotent_replay=False,
            recompute_from_generation=record.recompute_from_generation,
            reused_generations=record.reused_generations,
            corrections=tuple(
                CalibrationCorrection(
                    generation=c.generation,
                    weights=c.weights,
                    active_sample_count=c.active_sample_count,
                    state_digest=c.state_digest,
                )
                for c in record.corrections
                if c.generation in corrected_generations
            ),
        )

    def commit_batch(
        self,
        *,
        batch_key: str,
        expected_generation: int,
        expected_fence_epoch: int,
        calibration_version: int,
        payload_digest: str,
        sample_keys: Sequence[str],
        samples_payload: Sequence[dict[str, Any]],
        new_weights: Sequence[float],
        active_sample_count: int,
        metadata: dict[str, Any] | None = None,
    ) -> CommitReceipt:
        """Atomically commit a batch using BEGIN IMMEDIATE optimistic fencing."""
        if not batch_key.strip():
            raise LedgerError("batch_key must be non-empty")
        meta = dict(metadata or {})
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self._conn.execute(
                "SELECT * FROM well_commits WHERE batch_key = ?", (batch_key,)
            ).fetchone()
            if existing is not None:
                if str(existing["payload_digest"]) != payload_digest:
                    raise IdempotencyConflictError(f"batch_key {batch_key!r} payload mismatch")
                self._conn.execute("COMMIT")
                return CommitReceipt(
                    batch_key=batch_key,
                    generation=int(existing["generation"]),
                    fence_epoch=int(existing["fence_epoch"]),
                    payload_digest=str(existing["payload_digest"]),
                    idempotent_replay=True,
                    active_sample_count=int(existing["active_sample_count"]),
                    state_digest=str(existing["state_digest"]),
                )

            latest = self._conn.execute(
                "SELECT * FROM orc_generations ORDER BY generation DESC LIMIT 1"
            ).fetchone()
            cur_gen, cur_epoch = int(latest["generation"]), int(latest["fence_epoch"])
            if expected_generation != cur_gen or expected_fence_epoch != cur_epoch:
                raise StaleGenerationError(
                    f"expected (gen={expected_generation}, epoch={expected_fence_epoch}), "
                    f"actual (gen={cur_gen}, epoch={cur_epoch})"
                )

            next_gen = cur_gen + 1
            weights_tuple = tuple(float(w) for w in new_weights)
            digest = _digest_state(
                next_gen, cur_epoch, calibration_version, weights_tuple, active_sample_count
            )
            now_ms = _now_ms()
            self._conn.execute(
                _INSERT_GEN_SQL,
                (
                    next_gen, cur_epoch, calibration_version, json.dumps(list(weights_tuple)),
                    active_sample_count, digest, "committed", json.dumps(meta, sort_keys=True),
                    now_ms,
                ),
            )
            self._conn.execute(
                _INSERT_COMMIT_SQL,
                (
                    batch_key, next_gen, cur_epoch, payload_digest, json.dumps(list(sample_keys)),
                    json.dumps(list(samples_payload)), active_sample_count, digest, now_ms,
                ),
            )
            self._conn.execute("COMMIT")
            return CommitReceipt(
                batch_key=batch_key, generation=next_gen, fence_epoch=cur_epoch,
                payload_digest=payload_digest, idempotent_replay=False,
                active_sample_count=active_sample_count, state_digest=digest,
            )
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def _revert_retractions_after(self, target_generation: int) -> None:
        """Undo retractions applied after target_generation and restore corrected rows."""
        rows = self._conn.execute(
            "SELECT * FROM retraction_log WHERE reverted = 0 AND applied_generation > ? "
            "ORDER BY retraction_id DESC",
            (target_generation,),
        ).fetchall()
        for row in rows:
            ret_id = int(row["retraction_id"])
            corrections = self._conn.execute(
                "SELECT * FROM calibration_corrections WHERE retraction_id = ? AND reverted = 0",
                (ret_id,),
            ).fetchall()
            for corr in corrections:
                self._conn.execute(
                    "UPDATE orc_generations SET weights_json = ?, active_sample_count = ?, "
                    "state_digest = ?, metadata_json = ?, status = ? WHERE generation = ?",
                    (
                        corr["original_weights_json"],
                        int(corr["original_active_sample_count"]),
                        str(corr["original_state_digest"]),
                        corr["original_metadata_json"],
                        str(corr["original_status"]),
                        int(corr["generation"]),
                    ),
                )
                self._conn.execute(
                    "UPDATE calibration_corrections SET reverted = 1 WHERE correction_id = ?",
                    (int(corr["correction_id"]),),
                )
            self._conn.execute(
                "UPDATE retraction_log SET reverted = 1 WHERE retraction_id = ?", (ret_id,)
            )

    def rollback_to_generation(
        self, target_generation: int, reason: str = "operator_rollback"
    ) -> RollbackReceipt:
        """Roll back ledger state to target_generation and bump fence_epoch.

        Retractions applied after ``target_generation`` are reverted so that both the
        wellhead summary and the calibration ledger return to the same period.
        """
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            latest = self._conn.execute(
                "SELECT * FROM orc_generations ORDER BY generation DESC LIMIT 1"
            ).fetchone()
            cur_gen = int(latest["generation"])
            if target_generation > cur_gen:
                raise LedgerError("target_generation exceeds current generation")
            self._revert_retractions_after(target_generation)
            target = self._conn.execute(
                "SELECT * FROM orc_generations WHERE generation = ?", (target_generation,)
            ).fetchone()
            if target is None:
                raise LedgerError(f"cannot rollback to missing generation {target_generation}")

            new_gen = cur_gen + 1
            new_epoch = int(latest["fence_epoch"]) + 1
            restored_weights = tuple(float(w) for w in json.loads(target["weights_json"]))
            cal_ver = int(target["calibration_version"])
            sample_cnt = int(target["active_sample_count"])
            cur = self._conn.execute(
                "UPDATE well_commits SET superseded = 1 WHERE generation > ? AND superseded = 0",
                (target_generation,),
            )
            superseded_cnt = int(cur.rowcount)
            digest = _digest_state(new_gen, new_epoch, cal_ver, restored_weights, sample_cnt)
            meta = {"restored_from": target_generation, "reason": reason, "superseded": superseded_cnt}
            self._conn.execute(
                _INSERT_GEN_SQL,
                (
                    new_gen, new_epoch, cal_ver, json.dumps(list(restored_weights)),
                    sample_cnt, digest, "rolled_back", json.dumps(meta, sort_keys=True), _now_ms(),
                ),
            )
            self._conn.execute("COMMIT")
            return RollbackReceipt(
                restored_from_generation=target_generation,
                new_generation=new_gen,
                new_fence_epoch=new_epoch,
                superseded_commits=superseded_cnt,
                restored_weights=restored_weights,
                calibration_version=cal_ver,
                reason=reason,
            )
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def record_retraction(
        self,
        *,
        target_key: str,
        reason: str,
        recomputed_weights: Sequence[float],
        recomputed_sample_count: int,
        calibration_version: int,
    ) -> RetractionRecord:
        """Record a late wellhead retraction and commit recomputed generation."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            latest = self._conn.execute(
                "SELECT * FROM orc_generations ORDER BY generation DESC LIMIT 1"
            ).fetchone()
            new_gen = int(latest["generation"]) + 1
            new_epoch = int(latest["fence_epoch"]) + 1
            weights_tuple = tuple(float(w) for w in recomputed_weights)
            digest = _digest_state(
                new_gen, new_epoch, calibration_version, weights_tuple, recomputed_sample_count
            )
            now_ms = _now_ms()
            meta = json.dumps({"retracted_key": target_key, "reason": reason}, sort_keys=True)
            self._conn.execute(
                _INSERT_GEN_SQL,
                (
                    new_gen, new_epoch, calibration_version, json.dumps(list(weights_tuple)),
                    recomputed_sample_count, digest, "retracted", meta, now_ms,
                ),
            )
            cur = self._conn.execute(
                "INSERT INTO retraction_log (target_key, reason, applied_generation, "
                "fence_epoch, created_at_ms, calibration_version, reverted) "
                "VALUES (?, ?, ?, ?, ?, ?, 0)",
                (target_key, reason, new_gen, new_epoch, now_ms, calibration_version),
            )
            ret_id = int(cur.lastrowid)
            self._conn.execute("COMMIT")
            return RetractionRecord(
                ret_id, target_key, reason, new_gen, new_epoch, now_ms,
                calibration_version=calibration_version,
            )
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def list_active_sample_payloads(self) -> list[dict[str, Any]]:
        """Return all non-superseded sample payloads excluding retracted keys."""
        retracted = self.list_retracted_keys()
        rows = self._conn.execute(
            "SELECT samples_payload_json FROM well_commits WHERE superseded = 0 ORDER BY generation ASC"
        ).fetchall()
        collected: list[dict[str, Any]] = []
        for row in rows:
            for item in json.loads(row["samples_payload_json"]):
                key = f"{item['well_id']}:{item['timestamp_ms']}:{item['sample_seq']}"
                if key not in retracted and item["well_id"] not in retracted:
                    collected.append(item)
        return collected

    def list_retracted_keys(self) -> set[str]:
        """Return sample keys or well IDs currently retracted (not reverted) in the ledger."""
        rows = self._conn.execute(
            "SELECT target_key FROM retraction_log WHERE reverted = 0"
        ).fetchall()
        return {str(row["target_key"]) for row in rows}
