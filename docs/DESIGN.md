# System Design — `geothermal_expander`

## 1. Engineering Objectives

Dual-fluid geothermal screw expander plants aggregate telemetry from multiple production wellheads feeding an Organic Rankine Cycle (ORC) loop. Operational ingestion pipelines split telemetry differently across backfills, edge gateways, and real-time micro-batches. This service ensures that:

- Feature statistics, reduced thermal power totals, and isentropic efficiency model updates remain numerically invariant to arrival order, micro-batch size, shard partitioning, and masked maintenance padding.
- Telemetry arriving with timestamps after the configured window cutoff never leaks into current-window aggregates.
- High-offset physical channels (e.g., cumulative enthalpy baselines above `1e8`) preserve second-moment precision without catastrophic subtraction loss.
- Extreme confidence logits do not overflow or underflow during shard weighting.
- State transitions in the SQLite WAL ledger enforce optimistic generation concurrency, idempotent batch replay, and cross-module fence resets upon rollback or late-wellhead retraction.

## 2. Module Dependency Graph (Strict DAG)

```text
wellhead_slices  (Level 0)        orc_ckpt_ledger (Level 0)
    |         \                          |
    v          v                         |
enthalpy_norm  screw_shard_sum (Level 1) |
    |     \      /                       |
    |      v    v                        |
    |   brine_drift_gate (Level 2)       |
    |          |                         |
    +----+-----+-------------------------+
         v
   rotor_grad_step (Level 3)
         |
         v
   thermal_parity (Level 4)
         |
         v
   pipeline -> http_api / cli
```

Cross-package imports strictly target public facades (`__init__`, `contracts`, or `service`) without cyclic dependencies.

## 3. Numerical Invariance Mechanisms

### 3.1 Causal Slicing & Mask Isolation (`wellhead_slices`)
Every incoming observation is validated for finite telemetry values, tested against `active_mask` and masked `status_flag` values (`dry_well`, `maintenance`, `pad`, `offline`), and filtered by `timestamp_ms <= window_cutoff_ms`. Remaining observations are deduplicated and canonically sorted by `(well_id, timestamp_ms, sample_seq)`.

### 3.2 Anchor-Shifted Centered Moments (`enthalpy_norm`)
To avoid catastrophic cancellation when subtracting large channel means, each bucket shifts all channel values relative to the bucket's minimum canonical value inside high-precision `Decimal` arithmetic before computing the shifted mean and centered sum of squared deviations. Disjoint shard moments combine via exact anchor reconciliation, so merging per-wellhead shard summaries yields the same mean and variance as full-batch evaluation. Empty buckets and zero-variance channels activate explicit guards returning `std = 1.0` and zero standardized offsets.

### 3.3 High-Precision Canonical Pairwise Tree Reduction (`screw_shard_sum`)
Active telemetry observations are converted into canonical `Decimal` leaves (28 significant digits, half-even rounding) and reduced in canonical key order using a balanced binary pairwise summation tree. Because leaf ordering and tree topology depend solely on canonical sample keys rather than arrival chunks or shard grouping, single-item, micro-batch, full-batch, shuffled, and multi-shard reductions match identically. Retracting a late wellhead removes matching canonical keys and re-reduces the surviving tree cleanly.

### 3.4 Stable Extreme Confidence & Silica Drift Attenuation (`brine_drift_gate`)
Shard confidence scores are normalized by subtracting the maximum scaled score in the log domain prior to exponentiation, preventing overflow on large positive scores and zero-sum underflow on large negative scores. Shards exceeding the silica-scaling or enthalpy-deviation quarantine thresholds receive zero weight; moderate drift is smoothly damped relative to the cross-batch silica baseline.

### 3.5 Generation-Fenced Micro-Batch Accumulation (`rotor_grad_step` & `orc_ckpt_ledger`)
Per-sample weighted gradients are staged in exact `Decimal` form keyed by canonical sample identifier. Flushing reduces coordinates via balanced pairwise trees prior to L2 norm clipping and thermally decayed weight updates. Both the drift gate and gradient accumulator track the ledger's monotonic `(generation, fence_epoch)` pair. Any rollback or late retraction increments `fence_epoch` inside a `BEGIN IMMEDIATE` SQLite transaction and forces downstream modules to discard staged gradients and reset drift baselines.

### 3.6 Retroactive Period Reconciliation (`pipeline` + `orc_ckpt_ledger`)
A late wellhead retraction no longer folds every historic sample into a single monolithic recompute. The pipeline replays the committed periods one at a time from the payloads stored in `well_commits`, excluding all wells currently retracted, exactly as a fresh pipeline would have aggregated the surviving batches. Periods whose calibration is byte-for-byte unchanged are marked reusable; from the first divergent period onward the corrected weights are written back into `orc_generations` and the pre-retraction values are archived in `calibration_corrections`. This keeps the wellhead summary and the calibration ledger consistent at every period while localising downstream recomputation to `recompute_from_generation`. A retry under an unchanged calibration version is applied at most once; a rollback past a retraction reverts both the retraction row and its archived corrections, restoring summary and calibration to the same period.

## 4. Phase-2 Extension Opportunities

1. **Incremental Tree Checkpointing**: Persist intermediate per-wellhead canonical subtree digests in SQLite so multi-day rolling retractions only re-reduce affected wellheads.
2. **Non-linear Rotor Efficiency Heads**: Extend `rotor_grad_step` to support piecewise-linear or spline basis expansions over pressure ratio and rotor RPM while keeping canonical gradient reduction intact.
3. **Concurrent Read Replicas**: Expose read-only SQLite WAL snapshot queries for historical generation diffs and time-series audit exports.
