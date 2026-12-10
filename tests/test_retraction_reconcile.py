"""Regression tests for late-wellhead retraction reconciliation and rollback coherence."""

from __future__ import annotations

import unittest

from geothermal_expander.pipeline import ExpanderAlignmentPipeline
from geothermal_expander.wellhead_slices import WellheadSample


def _sample(well_id: str, seq: int, ts: int, *, enthalpy: float | None = None) -> WellheadSample:
    return WellheadSample(
        well_id=well_id,
        timestamp_ms=ts,
        sample_seq=seq,
        brine_enthalpy_kj=740.0 + seq * 0.25 if enthalpy is None else enthalpy,
        pressure_drop_kpa=416.0 + seq * 0.1,
        mass_flow_kgs=18.0 + (seq % 4) * 0.3,
        saturation_ratio=0.905 + (seq % 3) * 0.01,
        rotor_rpm=2980.0 + seq * 2.0,
        isentropic_target_kw=312.0 + seq * 1.7,
        confidence_score=4.0 + (seq % 4) * 0.2,
        silica_index=0.14 + (seq % 3) * 0.02,
    )


CUTOFF = 1733745600000
# Three committed periods; the target well (WH-TARGET) appears in all of them.
PERIODS = (
    [_sample("WH-A", 1, CUTOFF - 5000), _sample("WH-B", 2, CUTOFF - 4000),
     _sample("WH-TARGET", 3, CUTOFF - 3000)],
    [_sample("WH-A", 4, CUTOFF - 2000), _sample("WH-TARGET", 5, CUTOFF - 1500),
     _sample("WH-C", 6, CUTOFF - 1000)],
    [_sample("WH-B", 7, CUTOFF - 800), _sample("WH-TARGET", 8, CUTOFF - 600),
     _sample("WH-C", 9, CUTOFF - 400)],
)


def _commit_all(pipeline: ExpanderAlignmentPipeline, periods=PERIODS) -> None:
    for idx, period in enumerate(periods):
        if not period:
            continue
        pipeline.commit_wellhead_lot(
            batch_key=f"lot-{idx}",
            lot_id=f"lot-{idx}",
            window_cutoff_ms=CUTOFF,
            samples=period,
            calibration_version=idx + 1,
        )


class TestRetractionReconciliation(unittest.TestCase):
    def test_retraction_matches_never_ingested_periodwise_recompute(self) -> None:
        pipe = ExpanderAlignmentPipeline(db_path=":memory:")
        fresh = ExpanderAlignmentPipeline(db_path=":memory:")
        try:
            _commit_all(pipe)
            _commit_all(
                fresh,
                [[s for s in period if s.well_id != "WH-TARGET"] for period in PERIODS],
            )
            result = pipe.retract_wellhead("WH-TARGET")
            self.assertEqual(result["reconcile"]["recompute_from_generation"], 1)

            for batch in pipe._ledger.list_committed_batches():
                corrected = pipe._ledger.get_snapshot(batch.generation)
                expected = fresh._ledger.get_snapshot(batch.generation)
                self.assertEqual(corrected.weights, expected.weights)
                self.assertEqual(
                    corrected.active_sample_count, expected.active_sample_count
                )
            state = result["state"]
            fresh_state = fresh.current_state()
            self.assertEqual(state["weights"], fresh_state["weights"])
            self.assertEqual(
                state["active_sample_count"], fresh_state["active_sample_count"]
            )
        finally:
            pipe.close()
            fresh.close()

    def test_reuses_issued_periods_before_first_divergence(self) -> None:
        pipe = ExpanderAlignmentPipeline(db_path=":memory:")
        try:
            _commit_all(
                pipe,
                [
                    [_sample("WH-A", 1, CUTOFF - 5000), _sample("WH-B", 2, CUTOFF - 4000)],
                    [_sample("WH-C", 3, CUTOFF - 3000), _sample("WH-TARGET", 4, CUTOFF - 2000)],
                ],
            )
            result = pipe.retract_wellhead("WH-TARGET")
            self.assertEqual(result["reconcile"]["reusable_generations"], [1])
            self.assertEqual(result["reconcile"]["recompute_from_generation"], 2)
        finally:
            pipe.close()

    def test_retry_without_calibration_bump_applies_once(self) -> None:
        pipe = ExpanderAlignmentPipeline(db_path=":memory:")
        try:
            _commit_all(pipe)
            first = pipe.retract_wellhead("WH-TARGET")
            generation = first["state"]["generation"]
            epoch = first["state"]["fence_epoch"]

            second = pipe.retract_wellhead("WH-TARGET")
            self.assertTrue(second["reconcile"]["idempotent_replay"])
            self.assertEqual(second["state"]["generation"], generation)
            self.assertEqual(second["state"]["fence_epoch"], epoch)
            self.assertEqual(second["state"]["weights"], first["state"]["weights"])
        finally:
            pipe.close()

    def test_rollback_restores_calibration_and_summary_to_same_period(self) -> None:
        pipe = ExpanderAlignmentPipeline(db_path=":memory:")
        try:
            _commit_all(pipe)
            pre = pipe.current_state()
            pipe.retract_wellhead("WH-TARGET")
            rolled = pipe.rollback_generation(3, reason="undo_retraction")["state"]
            self.assertEqual(rolled["generation"], 5)
            self.assertEqual(rolled["fence_epoch"], 3)
            self.assertEqual(rolled["retracted_keys"], [])
            self.assertEqual(rolled["weights"], pre["weights"])
            self.assertEqual(
                rolled["reduction"]["reduction_digest"], pre["reduction"]["reduction_digest"]
            )
            self.assertEqual(
                rolled["active_sample_count"], pre["active_sample_count"]
            )
        finally:
            pipe.close()

    def test_retry_after_new_period_recorrects(self) -> None:
        pipe = ExpanderAlignmentPipeline(db_path=":memory:")
        try:
            _commit_all(pipe)
            pipe.retract_wellhead("WH-TARGET")
            # A later period still carries the faulty well; retracting again must
            # strip it from the new period even though the calibration version is unchanged.
            pipe.commit_wellhead_lot(
                batch_key="lot-3",
                lot_id="lot-3",
                window_cutoff_ms=CUTOFF,
                samples=[_sample("WH-A", 10, CUTOFF - 200), _sample("WH-TARGET", 11, CUTOFF - 100)],
                calibration_version=3,
            )
            retried = pipe.retract_wellhead("WH-TARGET")
            self.assertFalse(retried["reconcile"]["idempotent_replay"])
            # The latest period had the faulty well stripped: only WH-A remains there,
            # while the earlier corrected periods contribute their surviving samples.
            self.assertEqual(retried["state"]["active_sample_count"], 1)
            self.assertEqual(retried["state"]["reduction"]["sample_count"], 7)
        finally:
            pipe.close()

    def test_sequential_retractions_do_not_reintroduce_earlier_well(self) -> None:
        periods = [
            [_sample("WH-A", 1, CUTOFF - 5000), _sample("WH-B", 2, CUTOFF - 4000),
             _sample("WH-C", 3, CUTOFF - 3000)],
            [_sample("WH-A", 4, CUTOFF - 2000), _sample("WH-B", 5, CUTOFF - 1500),
             _sample("WH-C", 6, CUTOFF - 1000)],
        ]
        pipe = ExpanderAlignmentPipeline(db_path=":memory:")
        fresh = ExpanderAlignmentPipeline(db_path=":memory:")
        try:
            _commit_all(pipe, periods)
            pipe.retract_wellhead("WH-A")
            result = pipe.retract_wellhead("WH-B")
            _commit_all(fresh, [[s for s in period if s.well_id == "WH-C"] for period in periods])
            self.assertEqual(pipe.current_state()["weights"], fresh.current_state()["weights"])
            self.assertEqual(result["state"]["active_sample_count"], 1)
        finally:
            pipe.close()
            fresh.close()

    def test_rollback_past_retraction_restores_corrected_periods(self) -> None:
        pipe = ExpanderAlignmentPipeline(db_path=":memory:")
        try:
            _commit_all(pipe)
            original_gen2 = pipe._ledger.get_snapshot(2).weights
            pipe.retract_wellhead("WH-TARGET")
            self.assertNotEqual(pipe._ledger.get_snapshot(2).weights, original_gen2)
            pipe.rollback_generation(0, reason="full_reset")
            self.assertEqual(pipe._ledger.get_snapshot(2).weights, original_gen2)
        finally:
            pipe.close()


if __name__ == "__main__":
    unittest.main()
