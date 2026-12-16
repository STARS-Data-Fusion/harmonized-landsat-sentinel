# Concurrency Improvement Plan: `harmonized-landsat-sentinel`

**Target Package:** `harmonized-landsat-sentinel` (`2.5.0` baseline)

**Downstream Consumers:** `ECOv003-L2T-STARS` (`ECOv003_DL`, `L2T_STARS`) and `ECOv003-L3T-L4T-JET`

**Author:** Gregory H. Halverson (NASA Jet Propulsion Laboratory)

**Mission Context & Client:** ECOSTRESS mission service account (`Client-Id: JPL-ECOSTRESS-C3-PGE`)

**Primary CMR Endpoint:** `https://cmr.earthdata.nasa.gov/search/granules.umm_json` (`HLSS30.v2.0`, `HLSL30.v2.0`)

## 1. Objective & Three-Tier Concurrency Model

This plan reconciles three distinct operational requirements for `harmonized-landsat-sentinel` while preserving strict **`BuildID 0700` output invariance**:

1. **Public Default (`30`-Connection Ceiling):** General users running `harmonized-landsat-sentinel` with standard Earthdata accounts face a \~30-connection ceiling and risk `429` throttling or connection stalls under bursty queries. Default behavior must stay conservative out of the box.

2. **ECOSTRESS Configurable Target (`100`-Connection Quota):** Mission-critical ECOSTRESS processing using the dedicated mission account holds a specially granted **100-connection** allowance (raised previously from 30 to 100). Concurrency limits must be configurable via explicit parameters (and optional environment overrides) rather than hardcoded to a single ceiling, and fleet-wide active concurrency (`downloader`, `STARS`, and `JET` workers across reprocessing and forward streams) must be budgeted against this **100-connection** target.

3. **CMR Quota Appeal (`100`** $\rightarrow$ **`250` Connections):** Separately appeal to CMR Operations / LP DAAC to raise the mission account's concurrent connection limit from **100** to **250** to support June 2027 Life-of-Mission (LOM) processing. Keep active ECOSTRESS configurations aligned with **100** connections until CMR Operations confirms the higher quota and telemetry verifies stability.

## 2. Current Baseline & High-Concurrency Gaps (`100+` Processes)

Version `2.5.0` already addresses several foundational issues:

* **No recursive startup scan:** `HLS2Connection.__init__()` avoids full-tree `glob` walks, scoping temp artifact cleanup via `_cleanup_directory_temp_files()` and using staged downloads with `os.replace()`.

* **Shared disk cache & locking:** `HLS_CMR_query()` hashes canonical query parameters into `.cmr_cache/<sha256>.json` with double-checked locking via `_FileLock` and atomic writes via `_write_cache_atomically()`.

* **Pagination, headers, and backoff:** `_fetch_cmr_umm_items()` sends `Client-Id: JPL-ECOSTRESS-C3-PGE`, paginates via `CMR-Search-After` (`page_size=2000`), and retries transient HTTP errors (`429`, `500`, `502`, `503`, `504`) with exponential backoff and jitter.

However, when **100+ OS processes** run concurrently, several gaps remain:

* **Process-local thread semaphores:** `_REQUEST_SEMAPHORE` and `HLS2Connection._semaphore` (`DEFAULT_MAX_CONCURRENT_REQUESTS = 8`) are per-process `threading.Semaphore` instances. Across 100+ processes, aggregate concurrent requests can still exceed 30 (for public users) or 100 (for the mission account) during simultaneous cache misses.

* **Lock contention and fallback behavior:** `_FileLock` falls back to `.excl` polling and eventually proceeds after timeout if locks are contended or `fcntl.flock` is unsupported on shared mounts, risking duplicate CMR queries under heavy contention.

* **Query & cache key alignment:** `HLS2Connection.search()` accepts `collections` and `IDs`, but `HLS_CMR_query()` hardcodes `[L30_CONCEPT, S30_CONCEPT]` and ignores `IDs`. In addition, `HLS2Connection.listing()` expands `search_start` backward by 16 days (`max(SENTINEL_REPEAT_DAYS, LANDSAT_REPEAT_DAYS)`), which can split cache keys across overlapping queries.

* **Session reuse & download lock I/O:** `_fetch_cmr_umm_items()` creates/closes a new `requests.Session` per call when none is passed, and `_download_granule_atomically()` runs `_validate_geotiff()` on cached files while holding `<target_directory>/.download.lock`.

## 3. Technical Workstream

### Workstream A: Configurable Concurrency & Quota Parameters

* Keep public default concurrency conservative (targeting well under the **30-connection** public ceiling).

* Expose explicit parameters (and optional environment variable overrides) on `HLS_CMR_query()` and `HLS2Connection` (and propagate cleanly through `generate_HLS_timeseries()` / CLI where appropriate) so callers can set:

  * Per-process / local request concurrency limits.

  * Target / fleet-aware concurrency ceilings (configured to **100** for the ECOSTRESS mission account, and tunable up to **250** if/when approved by CMR Operations).

  * `client_id`, `retries`, `cache_directory`, and `cache_ttl_seconds`.

### Workstream B: Cross-Process Rate & Concurrency Coordination

* Add an optional cross-process coordination gate (such as a shared lock/lease or concurrency slot/rate limiter rooted in the cache/lock directory) for multi-process or multi-job workloads so aggregate in-flight CMR requests across processes stay within the configured quota (`<=30` default or `<=100` for ECOSTRESS, stepping toward `250` only after quota approval).

* Ensure graceful degradation (bounded wait + jittered retry) when slots or locks are contended to prevent thundering herds.

### Workstream C: Caching, Search Parameters & I/O Efficiency

* **Cache & lock hardening:** Review `_FileLock` timeout/eviction behavior under high multi-process contention and ensure cache keys remain deterministic and collision-free.

* **Query completeness:** Wire `collections` and `IDs` support cleanly if `HLS2Connection.search()` callers rely on them, while preserving default `HLSL30` / `HLSS30` behavior.

* **Session & filesystem I/O:** Reuse `requests.Session` instances across paginated requests within a worker and streamline filesystem/validation work under `<target_directory>/.download.lock`.

### Workstream D: Strict `BuildID 0700` Output Invariance

* Concurrency caps, cross-process pacing, and `.cmr_cache` lookups must never alter granule selection, digital-number scaling (`0.0001`, `-1000` nodata), cloud/water masks, derived indices (`NDVI`, `albedo`), or output raster arrays.

## 4. CMR Operations Appeal & Rollout Sequence

1. **Submit CMR Quota Appeal (`100`** $\rightarrow$ **`250`):** Coordinate with CMR Operations / LP DAAC for the ECOSTRESS mission account (`Client-Id: JPL-ECOSTRESS-C3-PGE`) on `https://cmr.earthdata.nasa.gov/search/granules.umm_json`, citing the \~100-connection ceiling, historical December 1, 2026 downloader stall evidence (\~4.5 min/tile, \~144 min per 32-tile scene), and June 2027 LOM processing requirements.

2. **Verify in Tests & Staging:** Add tests in `tests/` covering default 30-connection-safe behavior, parameterized 100-connection configuration, multi-process contention, and `BuildID 0700` output invariance (`np.array_equal(..., equal_nan=True)`).

3. **Phased Production Rollout:**

   * Keep public defaults safe for a **30-connection** ceiling.

   * Run ECOSTRESS configured for the **100-connection** quota first and monitor `429`/`503`/`504` rates, lock waits, and per-tile query latency.

   * Increase the configured connection target toward **250** only after CMR Operations confirms the higher limit and telemetry verifies stability.