"""End-to-end orchestration pipeline composing all 7 geothermal alignment modules."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Sequence

from geothermal_expander.brine_drift_gate import BrineDriftGateService
from geothermal_expander.enthalpy_norm import EnthalpyNormService
from geothermal_expander.orc_ckpt_ledger import (
    IdempotencyConflictError,
    OrcCheckpointLedger,
    StaleGenerationError,
)
from geothermal_expander.rotor_grad_step import GradientStepConfig, RotorGradientStepper
from geothermal_expander.screw_shard_sum import ScrewShardReducer
from geothermal_expander.thermal_parity import FaultReplayReport, ThermalParityProbe
from geothermal_expander.wellhead_slices import (
    WellheadSample,
    WellheadSliceService,
    canonical_sample_key,
    parse_wellhead_sample,
)


def load_sample_lot(path: str | Path) -> dict[str, Any]:
    """Load a JSON telemetry lot from disk."""
    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict) or "samples" not in data:
        raise ValueError("sample lot JSON must contain a top-level 'samples' list")
    return data


class ExpanderAlignmentPipeline:
    """Stateful, generation-fenced geothermal screw expander micro-batch pipeline."""

    def __init__(
        self,
        *,
        db_path: str | Path = ":memory:",
        initial_weights: Sequence[float] = (0.45, 0.35, 0.15, 0.05),
        step_config: GradientStepConfig | None = None,
    ) -> None:
        self._initial_weights = tuple(float(w) for w in initial_weights)
        self._slicer = WellheadSliceService()
        self._norm = EnthalpyNormService()
        self._reducer = ScrewShardReducer()
        self._ledger = OrcCheckpointLedger(
            db_path=db_path, initial_weights=self._initial_weights, initial_calibration_version=1
        )
        snap = self._ledger.current_snapshot()
        self._gate = BrineDriftGateService(
            calibration_version=snap.calibration_version, fence_epoch=snap.fence_epoch
        )
        self._stepper = RotorGradientStepper(
            initial_weights=snap.weights,
            generation=snap.generation,
            fence_epoch=snap.fence_epoch,
            config=step_config,
        )
        self._rebuild_reducer_from_ledger()

    def close(self) -> None:
        """Close the backing SQLite WAL checkpoint ledger."""
        self._ledger.close()

    def _rebuild_reducer_from_ledger(self) -> None:
        self._reducer.reset()
        payloads = self._ledger.list_active_sample_payloads()
        if payloads:
            self._reducer.ingest_samples([parse_wellhead_sample(item) for item in payloads])

    def current_state(self) -> dict[str, Any]:
        """Return synchronized state across ledger, drift gate, reducer, and stepper."""
        snap = self._ledger.current_snapshot()
        retractions = self._ledger.list_retractions()
        last_effective = next(
            (row for row in reversed(retractions) if not int(row["reverted"])), None
        )
        return {
            "generation": snap.generation,
            "fence_epoch": snap.fence_epoch,
            "calibration_version": snap.calibration_version,
            "status": snap.status,
            "weights": list(snap.weights),
            "active_sample_count": snap.active_sample_count,
            "state_digest": snap.state_digest,
            "gate_fence_epoch": self._gate.fence_epoch,
            "stepper_fence_epoch": self._stepper.fence_epoch,
            "stepper_staged_count": self._stepper.staged_count,
            "baseline_silica_ema": round(self._gate.baseline_silica_ema, 8),
            "retracted_keys": sorted(self._ledger.list_retracted_keys()),
            "recompute_from_generation": (
                None
                if last_effective is None
                else last_effective["recompute_from_generation"]
            ),
            "reduction": self._reducer.reduce_current().to_dict(),
        }

    def commit_wellhead_lot(
        self,
        *,
        batch_key: str,
        lot_id: str,
        window_cutoff_ms: int,
        samples: Sequence[WellheadSample | dict[str, Any]],
        calibration_version: int = 1,
        expected_generation: int | None = None,
        expected_fence_epoch: int | None = None,
        micro_batch_size: int = 2,
    ) -> dict[str, Any]:
        """Slice, normalize, reduce, drift-gate, update weights, and commit atomically."""
        snap = self._ledger.current_snapshot()
        exp_gen = snap.generation if expected_generation is None else expected_generation
        exp_epoch = snap.fence_epoch if expected_fence_epoch is None else expected_fence_epoch
        step_size = max(1, micro_batch_size)

        sliced = self._slicer.slice_lot(samples, lot_id=lot_id, window_cutoff_ms=window_cutoff_ms)
        batch_red = ScrewShardReducer()
        for chunk in self._slicer.partition_micro_batches(sliced, step_size):
            batch_red.ingest_samples(chunk)
        reduction = batch_red.reduce_current()
        moments = self._norm.fit_moments(sliced.active_samples)
        vectors = self._norm.transform_samples(sliced.active_samples, moments)
        sample_keys = [canonical_sample_key(s) for s in sliced.active_samples]
        payload_list = [s.to_dict() for s in sliced.active_samples]

        if exp_gen != snap.generation or exp_epoch != snap.fence_epoch:
            try:
                receipt = self._ledger.commit_batch(
                    batch_key=batch_key, expected_generation=exp_gen, expected_fence_epoch=exp_epoch,
                    calibration_version=calibration_version, payload_digest=sliced.slice_digest,
                    sample_keys=sample_keys, samples_payload=payload_list,
                    new_weights=snap.weights, active_sample_count=len(sliced.active_samples),
                )
            except (StaleGenerationError, IdempotencyConflictError):
                raise
            return {
                "receipt": {
                    "batch_key": receipt.batch_key, "generation": receipt.generation,
                    "fence_epoch": receipt.fence_epoch, "idempotent_replay": receipt.idempotent_replay,
                    "state_digest": receipt.state_digest,
                },
                "state": self.current_state(),
            }

        gate_dec = self._gate.evaluate_shards(
            reduction, moments, calibration_version=calibration_version,
            fence_epoch=exp_epoch, update_baseline=False,
        )
        shadow = RotorGradientStepper(
            initial_weights=self._stepper.weights,
            generation=self._stepper.generation,
            fence_epoch=self._stepper.fence_epoch,
        )
        for idx in range(0, len(vectors), step_size):
            shadow.accumulate_micro_batch(
                vectors[idx : idx + step_size], gate_dec, generation=exp_gen, fence_epoch=exp_epoch
            )
        outcome = shadow.flush_step(generation=exp_gen, fence_epoch=exp_epoch)

        receipt = self._ledger.commit_batch(
            batch_key=batch_key, expected_generation=exp_gen, expected_fence_epoch=exp_epoch,
            calibration_version=calibration_version, payload_digest=sliced.slice_digest,
            sample_keys=sample_keys, samples_payload=payload_list,
            new_weights=outcome.updated_weights, active_sample_count=len(sliced.active_samples),
            metadata={"lot_id": lot_id, "quarantined_wells": list(gate_dec.quarantined_well_ids)},
        )
        if not receipt.idempotent_replay:
            self._gate.evaluate_shards(
                reduction, moments, calibration_version=calibration_version,
                fence_epoch=exp_epoch, update_baseline=True,
            )
            self._reducer.ingest_samples(sliced.active_samples)
            self._stepper.reset_from_snapshot(self._ledger.current_snapshot())

        return {
            "receipt": {
                "batch_key": receipt.batch_key,
                "generation": receipt.generation,
                "fence_epoch": receipt.fence_epoch,
                "payload_digest": receipt.payload_digest,
                "idempotent_replay": receipt.idempotent_replay,
                "active_sample_count": receipt.active_sample_count,
                "state_digest": receipt.state_digest,
            },
            "slice_audit": {
                "total_received": sliced.audit.total_received,
                "active_count": sliced.audit.active_count,
                "masked_count": sliced.audit.masked_count,
                "future_rejected_count": sliced.audit.future_rejected_count,
            },
            "reduction": reduction.to_dict(),
            "drift_gate": gate_dec.to_dict(),
            "gradient_step": outcome.to_dict(),
        }

    def rollback_generation(
        self, target_generation: int, reason: str = "operator_rollback"
    ) -> dict[str, Any]:
        """Roll back ledger and isolate all downstream accumulators and drift gates.

        Retractions applied after the target generation are reverted inside the ledger
        so the wellhead summary and the calibration ledger return to the same period.
        """
        rb = self._ledger.rollback_to_generation(target_generation, reason=reason)
        snap = self._ledger.current_snapshot()
        self._gate.reset_fence(calibration_version=snap.calibration_version, fence_epoch=snap.fence_epoch)
        self._stepper.reset_from_snapshot(snap)
        self._rebuild_reducer_from_ledger()
        return {
            "rollback": {
                "restored_from_generation": rb.restored_from_generation,
                "new_generation": rb.new_generation,
                "new_fence_epoch": rb.new_fence_epoch,
                "superseded_commits": rb.superseded_commits,
                "reason": rb.reason,
            },
            "state": self.current_state(),
        }

    @staticmethod
    def _matches_target(payload: dict[str, Any], target_keys: set[str]) -> bool:
        key = f"{payload['well_id']}:{payload['timestamp_ms']}:{payload['sample_seq']}"
        return payload["well_id"] in target_keys or key in target_keys

    def _replay_periods(
        self, target_key: str, *, threshold: float = 1e-12
    ) -> dict[str, Any]:
        """Recompute every active period as if the target wells were never ingested.

        Replays from the committed payloads already stored in the ledger (which still
        hold the full telemetry, including retracted wells), so prior retractions must
        be excluded alongside the new target. Periods are replayed one at a time in
        generation order to mirror a fresh pipeline over the remaining batches; this
        avoids a monolithic full recompute downstream.
        """
        batches = self._ledger.list_committed_batches()
        excluded = set(self._ledger.list_retracted_keys())
        excluded.add(target_key)
        if not batches:
            return {
                "corrections": [],
                "reusable_generations": [],
                "recompute_from_generation": None,
                "final_weights": self._initial_weights,
                "final_sample_count": 0,
                "final_metadata": {},
                "baseline_silica_ema": 0.15,
                "history_count": 0,
            }

        first_gen = batches[0].generation
        base_weights = self._initial_weights
        base_cal = 1
        if first_gen > 0:
            base_snap = self._ledger.get_snapshot(first_gen - 1)
            base_weights = base_snap.weights
            base_cal = base_snap.calibration_version
        epoch = self._ledger.current_snapshot().fence_epoch

        replay_gate = BrineDriftGateService(calibration_version=base_cal, fence_epoch=epoch)
        weights = tuple(float(w) for w in base_weights)
        corrections: list[tuple[int, tuple[float, ...], int, dict[str, Any]]] = []
        reusable: list[int] = []
        recompute_from: int | None = None
        last_active_count = int(self._ledger.current_snapshot().active_sample_count)
        for record in batches:
            payloads = [
                item
                for item in record.samples_payload
                if not self._matches_target(item, excluded)
            ]
            active = [parse_wellhead_sample(item) for item in payloads]
            last_active_count = len(active)

            reduction = ScrewShardReducer().reduce_samples(active)
            moments = self._norm.fit_moments(active)
            vectors = self._norm.transform_samples(active, moments)
            decision = replay_gate.evaluate_shards(
                reduction,
                moments,
                calibration_version=record.calibration_version,
                fence_epoch=epoch,
                update_baseline=False,
            )
            shadow = RotorGradientStepper(
                initial_weights=weights, generation=record.generation, fence_epoch=epoch
            )
            for idx in range(0, len(vectors), 2):
                shadow.accumulate_micro_batch(
                    vectors[idx : idx + 2],
                    decision,
                    generation=record.generation,
                    fence_epoch=epoch,
                )
            outcome = shadow.flush_step(generation=record.generation, fence_epoch=epoch)
            weights = outcome.updated_weights
            replay_gate.evaluate_shards(
                reduction,
                moments,
                calibration_version=record.calibration_version,
                fence_epoch=epoch,
                update_baseline=True,
            )

            original = self._ledger.get_snapshot(record.generation)
            unchanged = (
                len(active) == original.active_sample_count
                and len(weights) == len(original.weights)
                and all(
                    abs(a - b) <= threshold for a, b in zip(weights, original.weights)
                )
            )
            if unchanged:
                reusable.append(record.generation)
            else:
                if recompute_from is None:
                    recompute_from = record.generation
                meta = dict(original.metadata)
                meta.update(
                    {
                        "retracted_key": target_key,
                        "recompute_from_generation": recompute_from,
                    }
                )
                corrections.append((record.generation, weights, len(active), meta))

        return {
            "corrections": corrections,
            "reusable_generations": reusable,
            "recompute_from_generation": recompute_from,
            "final_weights": weights,
            "final_sample_count": last_active_count,
            "final_metadata": {
                "retracted_key": target_key,
                "recompute_from_generation": recompute_from,
                "reused_generations": reusable,
            },
            "baseline_silica_ema": replay_gate.baseline_silica_ema,
            "history_count": replay_gate.history_count,
        }

    def retract_wellhead(
        self, target_key: str, reason: str = "late_wellhead_retraction"
    ) -> dict[str, Any]:
        """Retract a late/faulty wellhead or sample key and deterministically recompute.

        Already-issued periods are corrected in place so each period matches a
        period-by-period recompute as if the well had never been ingested. Retrying
        the same retraction under an unchanged calibration version is applied once.
        """
        snap = self._ledger.current_snapshot()
        plan = self._replay_periods(target_key)
        record = self._ledger.apply_generation_corrections(
            target_key=target_key,
            reason=reason,
            corrections=plan["corrections"],
            calibration_version=snap.calibration_version,
            recompute_from_generation=plan["recompute_from_generation"],
            final_weights=plan["final_weights"],
            final_sample_count=plan["final_sample_count"],
            final_metadata=plan["final_metadata"],
        )
        new_snap = self._ledger.current_snapshot()
        self._gate.reset_fence(
            calibration_version=new_snap.calibration_version,
            fence_epoch=new_snap.fence_epoch,
            baseline_silica_ema=plan["baseline_silica_ema"],
            history_count=plan["history_count"],
        )
        self._stepper.reset_from_snapshot(new_snap)
        self._rebuild_reducer_from_ledger()
        return {
            "retraction": record.to_dict(),
            "reconcile": {
                "reusable_generations": list(plan["reusable_generations"]),
                "recompute_from_generation": plan["recompute_from_generation"],
                "corrected_generations": [c[0] for c in plan["corrections"]],
                "idempotent_replay": record.idempotent_replay,
            },
            "state": self.current_state(),
        }


    def run_fault_replay(
        self, samples: Sequence[WellheadSample], *, window_cutoff_ms: int
    ) -> FaultReplayReport:
        """Delegate full parity, fault fencing, and linear memory replay to ThermalParityProbe."""
        return ThermalParityProbe(initial_weights=self._initial_weights).run_fault_replay(
            samples, window_cutoff_ms=window_cutoff_ms
        )
