# Technical Specification — `geothermal_expander`

## 1. Telemetry Input Contract (`WellheadSample`)

Each sample submitted to `POST /api/v1/wellheads/commit` or loaded from `sample_data/*.json` follows this schema:

| Field | Type | Constraints / Notes |
| --- | --- | --- |
| `well_id` | `str` | Non-empty wellhead identifier (e.g., `WH-N01`). |
| `timestamp_ms` | `int` | Event timestamp in Unix milliseconds; rejected if `> window_cutoff_ms`. |
| `sample_seq` | `int` | Monotonic per-wellhead sequence integer. |
| `brine_enthalpy_kj` | `float` | Finite specific brine enthalpy (kJ/kg); supports large baseline offsets. |
| `pressure_drop_kpa` | `float` | Finite expander pressure drop (kPa). |
| `mass_flow_kgs` | `float` | Finite brine mass flow rate (kg/s). |
| `saturation_ratio` | `float` | Organic working-fluid saturation ratio, scaled into `[0.0, 1.0]`. |
| `rotor_rpm` | `float` | Screw expander rotor speed (RPM). |
| `isentropic_target_kw` | `float` | Target isentropic generation power (kW). |
| `confidence_score` | `float` | Finite confidence logit; handles extreme positive/negative values. |
| `silica_index` | `float` | Brine silica-scaling severity indicator (`>= 1.20` triggers quarantine). |
| `active_mask` | `bool` | `false` marks a padding/disabled slot excluded from all calculations. |
| `status_flag` | `str` | `"normal"` active; `"dry_well"`, `"maintenance"`, `"pad"`, `"offline"` masked. |

## 2. SQLite WAL Ledger Schema (`orc_ckpt_ledger`)

- `orc_generations`:
  - `generation INTEGER PRIMARY KEY` (monotonic sequence starting at `0`)
  - `fence_epoch INTEGER NOT NULL` (increments on every rollback or retraction)
  - `calibration_version INTEGER NOT NULL`
  - `weights_json TEXT NOT NULL`
  - `active_sample_count INTEGER NOT NULL`
  - `state_digest TEXT NOT NULL`
  - `status TEXT NOT NULL` (`genesis`, `committed`, `rolled_back`, `retracted`)
  - `metadata_json TEXT NOT NULL`, `created_at_ms INTEGER NOT NULL`
- `well_commits`:
  - `batch_key TEXT PRIMARY KEY` (idempotency key)
  - `generation`, `fence_epoch`, `payload_digest`, `sample_keys_json`, `samples_payload_json`, `active_sample_count`, `state_digest`, `superseded`, `created_at_ms`
- `retraction_log`:
  - `retraction_id INTEGER PRIMARY KEY AUTOINCREMENT`
  - `target_key TEXT NOT NULL` (either `well_id` or `well_id:timestamp_ms:sample_seq`)
  - `reason`, `applied_generation`, `fence_epoch`, `created_at_ms`
  - `calibration_version INTEGER NOT NULL DEFAULT 1` (calibration in force when applied)
  - `recompute_from_generation INTEGER` (first already-issued period whose calibration changed; `NULL` when all periods were reusable)
  - `reverted INTEGER NOT NULL DEFAULT 0` (set when a rollback undoes the retraction)
- `calibration_corrections`:
  - `correction_id INTEGER PRIMARY KEY AUTOINCREMENT`, `retraction_id`, `generation`
  - `original_*` / `corrected_*` snapshots of weights, sample count, digest, metadata and status
  - `reverted INTEGER NOT NULL DEFAULT 0`
  - Preserves the pre-retraction calibration of each retroactively corrected generation so a later rollback can restore it exactly. Added by an in-place schema migration; existing ledger files are upgraded on open.

## 3. HTTP Endpoint Specifications

### `GET /healthz`
Returns `200 OK`:
```json
{"status": "ok", "service": "geothermal-expander", "generation": 0, "fence_epoch": 1}
```

### `GET /routes`
Returns `200 OK` with the list of registered routes and descriptions.

### `POST /api/v1/wellheads/commit`
Request JSON:
```json
{
  "batch_key": "lot-alpha-001",
  "lot_id": "lot-alpha-20261209",
  "window_cutoff_ms": 1733745600000,
  "calibration_version": 1,
  "expected_generation": 0,
  "expected_fence_epoch": 1,
  "micro_batch_size": 2,
  "samples": []
}
```
- `200 OK`: Returns `receipt`, `slice_audit`, `reduction`, `drift_gate`, and `gradient_step`.
- `400 Bad Request`: Missing required fields or invalid types.
- `409 Conflict`: Stale `expected_generation` / `expected_fence_epoch`, stale `calibration_version`, or reused `batch_key` with mismatched payload digest.

### `GET /api/v1/generations/state`
Returns `200 OK` with current generation, fence epoch, weights, active sample count, drift gate baseline, retracted keys, the first period to recompute downstream (`recompute_from_generation`), and current reduction summary.

### `POST /api/v1/generations/rollback`
Request JSON: `{"target_generation": 0, "reason": "operator_rollback"}`.
Returns `200 OK` with `rollback` receipt and resynchronized `state`. Retractions applied after `target_generation` are reverted (corrected periods restored to their pre-retraction calibration) so the wellhead summary and the calibration ledger return to the same period.

### `POST /api/v1/reconcile/retract`
Request JSON: `{"target_key": "WH-N01", "reason": "late_sensor_fault"}`.
- Recomputes every active period as if the target well had never been ingested; each already-issued period is corrected in place rather than only the latest.
- The `reconcile` block reports `reusable_generations` (issued periods whose calibration is unchanged), `recompute_from_generation` (first period downstream consumers must recompute) and `corrected_generations`.
- Retrying the same retraction under an unchanged calibration version is idempotent: no new generation or fence-epoch bump. If a later period carrying the well was committed in between, the retry corrects that period too.
- Returns `200 OK` with `retraction` record, `reconcile` decision and deterministically recomputed `state`.

## 4. CLI Subcommands

- `python3 -m geothermal_expander.cli demo`: Commits both sample lots, verifies idempotent replay, and outputs JSON diagnostics.
- `python3 -m geothermal_expander.cli bench --items 120 --batches 4`: Reports `throughput_items_per_sec`, `p95_ms`, and `peak_memory_kb`.
- `python3 -m geothermal_expander.cli fault-replay`: Executes the 6-mode parity matrix, stale-generation/stale-calibration/rollback-isolation fault replay, exact retraction check, and linear memory probe.
- `python3 -m geothermal_expander.cli serve --host 0.0.0.0 --port 8080`: Launches the HTTP API server.

## 5. Planned Phase-2 Enhancements

1. Streaming NDJSON ingestion endpoint for high-frequency SCADA wellhead telemetry feeds.
2. Configurable multi-window watermark retention policies in `wellhead_slices` and `orc_ckpt_ledger`.
