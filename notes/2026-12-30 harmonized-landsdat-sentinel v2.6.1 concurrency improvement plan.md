# Cumulative `harmonized-landsat-sentinel` Development Plan (`v1.0.1` $\rightarrow$ `v2.6.0` $\rightarrow$ `v2.6.1`)

* **Repository:** [`STARS-Data-Fusion/harmonized-landsat-sentinel`](https://github.com/STARS-Data-Fusion/harmonized-landsat-sentinel)

* **Baseline Version:** `2.6.0` (published on `main`)

* **Target Version:** **`2.6.1`**

* **Author:** Gregory H. Halverson (NASA Jet Propulsion Laboratory)

* **Downstream Consumers:** `ECOv003-L2T-STARS`, `JET3`, `ECOv003-L3T-L4T-JET`, `VCD43NRT`, `ecostress-level-2-3-4`

* **Date:** December 30, 2026

## 1. Executive Summary & Release Scope

`harmonized-landsat-sentinel` `2.6.0` is published on `main`, establishing a mission-agnostic `concurrency_quota` parameter (`DEFAULT_CONCURRENCY_QUOTA = 30`, env-backed by `HLS_CONCURRENCY_QUOTA`), `_CrossProcessConcurrencyGate` file-slot leasing under `.cmr_slots/`, `COLLECTION_CONCEPT_MAP` and `granule_ids` SHA-256 cache-key support, `DEFAULT_CLIENT_ID = "hls-client"`, and pooled per-thread `requests.Session` reuse.

However, downstream PGE and `ecostress-level-2-3-4` (`linux/amd64`) container rebuilds remain blocked on **`v2.6.1`** due to functional API pass-through gaps and open reliability items—primarily the newly published issues **`#55`–`#58`**, alongside carryover triage of **`#48`–`#51`**. All work must preserve strict **`BuildID 0700` output invariance** as fleet concurrency scales toward **14–16x** (~820–910 concurrent jobs) for **June 2027 Life-of-Mission (LOM)** completion.

## 2. Cumulative Development History (Reference Arc)

### Phase 0: Extraction & Modularization (`v1.0.1` – `v1.5.2`, Oct 2024 – Jul 2025)

* Extracted standalone HLS search/download capabilities from `ETtoolbox` and modularized `HLS2Connection`, `HLS2Granule`, and NASA CMR query helpers (`v1.0.1`–`v1.1.1`).

* Lowered minimum Python support to `3.10` (`v1.1.2`), standardized on `earthaccess` (`v1.2.0`–`v1.2.1`), consolidated Earthdata login with `earthaccess` log suppression (`v1.3.0`–`v1.4.1`), and simplified intermediate caching/signatures (`v1.5.0`–`v1.5.2`).

### Phase 1: HLS v2.0 Focus & Timeseries Automation (`v2.0.0` – `v2.3.1`, Jul 2025 – Apr 2026)

* Pruned legacy HLS v1.4 HTTP/HDF4 code (`HLS1Connection`, `HLS1Granule`) to focus strictly on HLS v2.0 via CMR and `earthaccess` (`v2.0.0`), with path expansion and packaging fixes (`v2.0.1`–`v2.0.3`).

* Added `generate_HLS_timeseries` and the `HLS` CLI (`v2.1.0`–`v2.1.1`), multi-source output modes (`HLS`, `S30`, `L30`, `both` in `v2.2.0`), `--skip-all-nan` / deferred directory creation (`v2.3.0`), and `CITATION.cff` / BibTeX metadata (`v2.3.1`).

### Phase 2: Download Integrity & Recovery (`v2.4.0`, Nov 2026)

* Hardened `HLS2Connection` against interrupted downloads and corrupt GeoTIFFs using raster block validation, atomic staging with `os.replace()`, scoped `.tmp` cleanup, quarantine/re-download retries, and single-sensor fallback.

### Phase 3: Core Concurrency, Caching & Pagination (`v2.5.0`, Dec 15, 2026)

* Eliminated recursive startup `glob` walks (`#41`), added shared `.cmr_cache` with `_FileLock` and atomic writes (`#42`), adopted `CMR-Search-After` pagination (`page_size=2000`), `Client-Id` headers, semaphore pacing, and jittered backoff against `https://cmr.earthdata.nasa.gov/search/granules.umm_json` (`#43`).

* Fixed `generate_HLS_timeseries()` default directory handling (`#44`), deduplicated compatibility modules (`#26`, `#45`), and added smoke, concurrency, and recovery tests.

### Phase 4: Mission-Agnostic Quota Gating & Transport Hardening (`v2.5.1` Planning $\rightarrow$ `v2.6.0` Shipped, Dec 16–18, 2026)

* Reconciled the three-tier quota context (safe `30`-connection public default, configurable ECOSTRESS fleet budgets, and external CMR Operations quota coordination) into a single mission-agnostic `concurrency_quota` model (`DEFAULT_CONCURRENCY_QUOTA = 30`, `HLS_CONCURRENCY_QUOTA`).

* Added `_CrossProcessConcurrencyGate` (`.cmr_slots/slot_NNN.lease` with stale-slot eviction and jittered backoff), `COLLECTION_CONCEPT_MAP`, `granule_ids` cache-key inclusion, per-thread pooled `requests.Session` reuse (`_get_pooled_session()`), `_FileLock` `O_EXCL` fallback, and `DEFAULT_CLIENT_ID = "hls-client"`.

* Bumped `pyproject.toml` and `CITATION.cff` to `2.6.0`, added `tests/test_concurrency_quota_param.py` and `docs/concurrency-quota.md`, and published `v2.6.0` on `main`.

## 3. Workstreams & Issue Mapping (`v2.6.1`)

### 3.1 API Pass-Through & Query Wiring (`#55`, carryover `#50`)

* Forward `collections`, `granule_ids` (`IDs`), `concurrency_quota`, and `enable_cross_process_gate` through `HLS2Connection.search()` (and optionally expose connection-level defaults in `HLS2Connection.__init__()`).

* Preserve default `HLSL30.v2.0` and `HLSS30.v2.0` behavior and SHA-256 cache-key isolation.

* Document `listing()` lookback window cache-key behavior clearly (or align reuse where safe without altering granule selection).

### 3.2 Gate Contention & Fail-Fast Semantics (`#56`, carryover `#49`)

* Add an opt-in `strict: bool = False` timeout mode (and optional env var) on `_CrossProcessConcurrencyGate` so SLA-bound jobs can fail fast instead of warning-and-proceeding past `HLS_CROSS_PROCESS_GATE_TIMEOUT_SECONDS`.

* Keep `strict=False` warning-plus-backoff behavior as the default for backward compatibility.

* Add multi-process/multi-thread contention and stale-lock eviction regression coverage in `tests/test_concurrency_quota_param.py` (and `_FileLock` tests).

### 3.3 Error-Recovery Lookup Deduplication (`#57`, carryover `#51`)

* Reuse the already-resolved granule or directory path in `HLS2Connection._compute_composite()` instead of re-invoking `sentinel_granule()` / `landsat_granule()` inside `directory_getter` on read failures.

* Confirm session pooling (`#51`) is complete and keep lock-held `_validate_geotiff()` changes scoped to verified contention wins.

### 3.4 Telemetry Attribution & Backlog Triage (`#58`, carryover `#48`)

* Confirm and document `Client-Id` attribution policy (`hls-client` default vs. mission/scheduler overrides such as `JPL-ECOSTRESS-C3-PGE`) across `README.md`, `docs/concurrency-quota.md`, and the ECOv003 scaling plan.

* Re-triage `#48`–`#51`: close `#48` (or link as superseded by `v2.6.0` mission-agnostic quotas), close `#50` once `search()` wiring lands, and narrow `#49`/`#51` to any remaining acceptance items.

## 4. Implementation & Verification Sequence (Fish / Python `3.14.10`)

1. **Branch & Edit:** Create a `v2.6.1` patch branch from `main`, implement `#55`–`#57` in `HLS2_connection.py` / `HLS_CMR_query.py`, and update docs/version metadata (`pyproject.toml`, `CITATION.cff`, `README.md`) for `#58`.

2. **Test Suite:** Run `pytest -vv -p no:warnings` in the `harmonized-landsat-sentinel` Conda environment (`3.14.10` locally; CI matrix `3.11`–`3.14`), including new pass-through and gate-timeout tests.

3. **Tag & Publish:** Merge to `main`, tag `v2.6.1`, verify the GitHub Actions PyPI publish workflow, and unblock `ECOv003-L2T-STARS` and `ecostress-level-2-3-4` rebuilds.

## 5. Exit Criteria & `BuildID 0700` Parity

* All `#55`–`#57` code changes and `#58` docs merged with green CI across Python `3.11`–`3.14`.

* Zero duplicate granule lookups on read-failure cleanup and verified `concurrency_quota` propagation from `HLS2Connection.search()`.

* Numeric parity confirmed (`np.array_equal(..., equal_nan=True)` and `BuildID == "0700"`) before ramping downstream fleets from `11x` to `14–16x`.