# Cross-Package Performance & LOM Scaling Plan (Updated)

**Primary Package:** `harmonized-landsat-sentinel` (`v2.6.0` released on `main`; `v2.6.1` patch planned for `#55`–`#58`)  
**Ancillary Meteorology Package:** `GEOS5FP` (`v2.28.1` released on PyPI; direct NCCS HTTP/OPeNDAP transport, no CMR client)  
**Downstream Consumers:** `ECOv003-L2T-STARS` (`ECOv003_DL`, `L2T_STARS`), `JET3`, `ECOv003-L3T-L4T-JET`, `VCD43NRT`  
**Unified Runtime Container:** `ecostress-level-2-3-4` (`eco-level-2-3-4-application`, `linux/amd64`)  
**Author:** Gregory H. Halverson (NASA Jet Propulsion Laboratory)  
**Date:** December 30, 2026

---

## 1. Objective & Output-Invariance Guardrails

This plan tracks concurrency gating, shared-storage caching, telemetry attribution, and release readiness across the ECOSTRESS Collection 3 stack toward the **June 2027 Life-of-Mission (LOM)** target (**14–16x** fleet concurrency, ~820–910 concurrent jobs) while enforcing strict **`BuildID 0700` output invariance**.

Core operating rules:

1. **Mission-Agnostic Quota Gating (`harmonized-landsat-sentinel`):** Keep `DEFAULT_CONCURRENCY_QUOTA = 30` (`HLS_CONCURRENCY_QUOTA`) as the safe out-of-the-box baseline; require explicit scheduler/operator overrides when coordinating aggregate budgets across `downloader`, `STARS`, and `JET`.
2. **Transport Boundary Separation:** `harmonized-landsat-sentinel` (and `VCD43NRT` where applicable) manages CMR discovery/leasing, whereas `GEOS5FP` remains strictly on direct NASA NCCS HTTP/OPeNDAP transport with no CMR discovery code.
3. **Gated Ramp Verification:** Never advance from `1x` -> `11x` -> `14–16x` without passing both numeric parity (`np.array_equal(..., equal_nan=True)` and `BuildID == "0700"`) and operational throttle/lock gates.

---

## 2. Package Readiness & Baseline Matrix (as of December 30, 2026)

| Repository | Baseline / Target | Status | Key Concurrency & Caching Controls | Remaining Action Items |
| :--- | :--- | :--- | :--- | :--- |
| **`GEOS5FP`** | `v2.28.1` (released) | **Complete** | Lock-free fast-path `.nc4` validation, NFS/GPFS `_FileLock` (`flock` + `O_EXCL` fallback), shared TTL listing cache, per-instance LRU `_raster_cache`, corrupt quarantine, `Client-Id: JPL-ECOSTRESS-C3-PGE`. | Mint/backfill Zenodo DOI in `CITATION.cff` and `README.md`; confirm Camo/Shields.io `pypi` badge catches up to `2.28.1`. |
| **`harmonized-landsat-sentinel`** | `v2.6.0` on `main` -> **`v2.6.1` patch** | **Patch Planned** | `DEFAULT_CONCURRENCY_QUOTA`, `.cmr_slots/` lease gate, `COLLECTION_CONCEPT_MAP`, SHA-256 cache keys, pooled per-thread `requests.Session`. | Ship `v2.6.1` addressing `#55`–`#58` (and re-triage `#48`–`#51`); verify Python `3.11`–`3.14` (local env `3.14.10`). |
| **`VCD43NRT`** | TBD | **Planned** | Align `CMR-Search-After` pagination, query caching, `Client-Id` config, and double-checked locking. | Assign owner, target SHA, and parity test fixture. |
| **`ECOv003-L2T-STARS`** | TBD | **Blocked on `v2.6.1`** | Pin `harmonized-landsat-sentinel>=2.6.1`, propagate `HLS_CONCURRENCY_QUOTA`, cgroup-aware `rayon` threads, local scratch staging. | Verify scheduler quota math at `11x` and `14–16x` after `v2.6.1` validation. |
| **`JET3`** | TBD | **Planned** | Memoize repeated `GEOS5FP_connection` warps within a single `JET(...)` call. | Benchmark warp deduplication overhead vs. memory footprint. |
| **`ECOv003-L3T-L4T-JET`** | TBD | **Blocked on `v2.6.1`** | Pin upstream releases, reuse archive handles, skip disabled log-only scans, parallelize independent writers. | Confirm writer lock contention on shared Lustre/GPFS paths. |
| **`ecostress-level-2-3-4`** | `linux/amd64` | **Blocked on `v2.6.1`** | Unified container rebuild with pinned upstream wheels. | Run `BuildID 0700` parity suite before `14–16x` ramp. |

---

## 3. CMR & Telemetry Reference (`harmonized-landsat-sentinel` `v2.6.0` / `v2.6.1`)

| Component | Identifier / Value | Notes |
| :--- | :--- | :--- |
| **Active CMR Query Endpoint** | `https://cmr.earthdata.nasa.gov/search/granules.umm_json` (`CMR_UMM_JSON_URL`) | HTTP `GET` with `CMR-Search-After` cursor pagination (`page_size=2000`). |
| **Base CMR Search Endpoint** | `https://cmr.earthdata.nasa.gov/search` (`CMR_SEARCH_URL`) | Assigned to `HLS2Connection.URL`. |
| **Compatibility Endpoints** | `CMR_GRANULES_JSON_URL`, `CMR_STAC_URL` | Retained in `constants.py`; inactive in UMM-JSON query path. |
| **Default Client-Id** | `DEFAULT_CLIENT_ID = "hls-client"` | Tracked in `#58` alongside `GEOS5FP` (`JPL-ECOSTRESS-C3-PGE`); document attribution policy in fleet runbooks. |
| **Default Collections** | `HLSL30.v2.0` (`C2021957657-LPCLOUD`), `HLSS30.v2.0` (`C2021957295-LPCLOUD`) | Mapped via `COLLECTION_CONCEPT_MAP`; `_resolve_concept_ids()` supports custom sets. |
| **Cache Key Inputs** | `(concept_ids, tile, start_temporal, end_temporal, granule_ids)` | SHA-256 `.cmr_cache/<sha256>.json` with double-checked `_FileLock` and `os.replace()`. |
| **Transient Retry Policy** | `429`, `500`, `502`, `503`, `504` | Exponential backoff with jitter; pooled per-thread `requests.Session`. |

---

## 4. Parameterization & Contention Guardrails

| Parameter / Env Var | Default | Scope | Scaling / Contention Guidance |
| :--- | :---: | :--- | :--- |
| `concurrency_quota` / `HLS_CONCURRENCY_QUOTA` | `30` | Cross-process (`.cmr_slots/`) | Size explicitly to approved LP DAAC/CMR allowance; avoid uncoordinated overrides across queues. |
| `enable_cross_process_gate` | `True` | `HLS_CMR_query()` / `search()` | Keep enabled on shared filesystems; only disable in isolated single-worker tests. |
| `semaphore` / `HLS_MAX_CONCURRENT_REQUESTS` | `8` | In-process threads | Keep aligned with `GEOS5FP` `max_concurrent_requests=8` to prevent socket/FD exhaustion. |
| `HLS_CROSS_PROCESS_GATE_TIMEOUT_SECONDS` | `30.0` | Cross-process gate | Pair with explicit SLA deadline; add opt-in strict fail-fast mode (`#56`) for deadline-bound PGEs. |
| `HLS_CROSS_PROCESS_SLOT_TTL_SECONDS` | `120.0` | Cross-process gate | Must exceed worst-case single CMR page + retry stall to prevent premature lease theft. |
| `HLS_SESSION_POOL_SIZE` | `16` | Per-thread HTTP pool | Tune with worker thread count so pooled sockets do not thrash. |
| `retries` / `cache_ttl_seconds` | `3` / `86400` | Query & cache | Monitor `429`/retry ratios during burst windows before raising quota. |

---

## 5. Active Issue Tracker & `v2.6.1` Patch Scope

### New Issues Published for `v2.6.1` / Scaling (`#55`–`#58`)
* **#55:** Forward `concurrency_quota` and `enable_cross_process_gate` through `HLS2Connection.search()` (and add regression tests in `tests/test_concurrency_quota_param.py`).
* **#56:** Add optional strict fail-fast mode on `_CrossProcessConcurrencyGate` timeout while preserving `strict=False` warning-plus-backoff compatibility.
* **#57:** Avoid duplicate `sentinel_granule()` / `landsat_granule()` lookups in `HLS2Connection._compute_composite()` error-recovery `directory_getter`.
* **#58:** Align and document default `Client-Id` header policy across ECOv003 dependencies (`hls-client` vs. `JPL-ECOSTRESS-C3-PGE`).

### Carryover Issues Triage (`#48`–`#51`)
* **#50:** Pair with `#55` to verify `collections` and `granule_ids` (`IDs`) pass-throughs in `HLS2Connection.search()` and document `listing()` lookback cache-key behavior.
* **#49:** Keep `_FileLock` backwards-compatible by default and add multi-process contention/stale-lock eviction regression coverage.
* **#51:** Confirm session pooling is complete and evaluate whether lock-held `_validate_geotiff()` needs further trimming under load.
* **#48:** Close or link as superseded by the `v2.6.0` mission-agnostic `concurrency_quota` model once fleet quota math is documented.

---

## 6. Phased Rollout & Exit Criteria

### Wave 1: Ingestion & Ancillary Libraries
* **Exit Criteria:**
  * `GEOS5FP` `v2.28.1` released and verified on PyPI; DOI and badge follow-up tracked.
  * `harmonized-landsat-sentinel` `v2.6.1` patch (`#55`–`#58`) merged, tested across Python `3.11`–`3.14`, and tagged.
  * `VCD43NRT` pagination, caching, and locking changes merged with owner sign-off.

### Wave 2: Science Engine & PGEs
* **Exit Criteria:**
  * `ECOv003-L2T-STARS` pins `harmonized-landsat-sentinel>=2.6.1`, propagates `HLS_CONCURRENCY_QUOTA`, and stages to local scratch.
  * `JET3` warp memoization verified with zero regression in output values.
  * `ECOv003-L3T-L4T-JET` archive-handle reuse and parallel writers validated on shared storage.

### Wave 3: Container Build & Ramp Verification Gates
* **Parity Gate (Mandatory):** `np.array_equal(actual, expected, equal_nan=True)` and `BuildID == "0700"` metadata match on representative L2T/L3T/L4T fixtures.
* **Ramp `1x` -> `11x`:** Confirm `< 1%` transient `429`/5xx rate after retries, zero uncleaned `.lock` or corrupt quarantine accumulation, and stable scratch/shared-cache I/O.
* **Ramp `11x` -> `14–16x` (~820–910 jobs):** Confirm LP DAAC/CMR quota approval, bounded lease wait times, and sustained throughput without tail-latency collapse.

---

## 7. Open Decisions & Ownership Checklist

* [ ] **Gate timeout semantics (`#56`):** Confirm opt-in strict fail-fast API/env var on `_CrossProcessConcurrencyGate`.
* [ ] **Client-Id telemetry policy (`#58`):** Confirm whether `hls-client` and `JPL-ECOSTRESS-C3-PGE` remain distinct per subsystem or map to a shared fleet tag.
* [ ] **Release pins & dates:** Fill in target SHAs and owners for `VCD43NRT`, `ECOv003-L2T-STARS`, `JET3`, and `ECOv003-L3T-L4T-JET` prior to the `ecostress-level-2-3-4` rebuild.
* [ ] **Post-release DOI:** Record the Zenodo concept/version DOI for `GEOS5FP` `v2.28.1` once minted.