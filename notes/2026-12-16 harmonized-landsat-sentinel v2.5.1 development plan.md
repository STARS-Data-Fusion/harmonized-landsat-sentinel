# `harmonized-landsat-sentinel` Development Plan (`v2.5.0` $\rightarrow$ `v2.5.1`)

* **Repository:** [`STARS-Data-Fusion/harmonized-landsat-sentinel`](https://github.com/STARS-Data-Fusion/harmonized-landsat-sentinel)

* **Baseline Version:** `2.5.0`

* **Target Version:** **`2.5.1`**

* **Author:** Gregory H. Halverson (NASA Jet Propulsion Laboratory)

* **Downstream Consumers:** `ECOv003-L2T-STARS`, `ECOv003-L3T-L4T-JET`, `ecostress-level-2-3-4`

* **Date:** December 16, 2026

## 1. Executive Summary & Release Scope

`harmonized-landsat-sentinel` `2.5.0` established the core Wave 1 performance and reliability foundation: removing recursive startup `glob` walks (`#41`), adding a shared `.cmr_cache` directory with `_FileLock` and atomic writes (`#42`), adopting `CMR-Search-After` cursor pagination, `Client-Id: JPL-ECOSTRESS-C3-PGE`, concurrency semaphores, and jittered retry/backoff against `https://cmr.earthdata.nasa.gov/search/granules.umm_json` (`#43`), fixing missing directory defaults in `generate_HLS_timeseries()` (`#44`), and deduplicating compatibility modules (`#26`, `#45`).

The **`v2.5.1`** target focuses on **multi-process and high-concurrency scaling** when **100+ OS processes** run concurrently, while reconciling three operational needs under strict **`BuildID 0700` output invariance**:

1. **Public Default (`30`-Connection Ceiling):** Keep default out-of-the-box concurrency conservative so general users on standard Earthdata accounts stay safely below the \~30-connection ceiling and avoid `429` throttling or connection stalls.

2. **ECOSTRESS Configurable Target (`100`-Connection Quota):** Support mission-critical ECOSTRESS processing on its specially granted **100-connection** allowance (raised previously from 30 to 100) via explicit configuration parameters (and optional environment overrides) rather than hardcoding a single ceiling, budgeting fleet-wide concurrency (`downloader`, `STARS`, and `JET` workers across reprocessing and forward streams) against **100** connections.

3. **CMR Quota Appeal (`100`** $\rightarrow$ **`250` Connections):** Support a separate operational appeal to CMR Operations / LP DAAC to raise the mission account's concurrent connection ceiling from **100** to **250** ahead of June 2027 Life-of-Mission (LOM) processing, while keeping active ECOSTRESS configurations aligned with **100** connections until the increase is confirmed and verified.

## 2. High-Concurrency Bottlenecks Identified in `2.5.0` (`100+` Processes)

* **Process-Local Semaphores vs. Multi-Process Fleet:** `_REQUEST_SEMAPHORE` and `HLS2Connection._semaphore` (`DEFAULT_MAX_CONCURRENT_REQUESTS = 8`) are per-process `threading.Semaphore` objects. Across 100+ OS processes, aggregate simultaneous requests to `CMR_UMM_JSON_URL` can still exceed 30 (public default) or 100 (mission quota) during bursts or cache misses.

* **Lock Contention & Timeout Fallback (`_FileLock`):** Under heavy contention across many workers or shared filesystems, `_FileLock` falls back from `fcntl.flock` to `.excl` polling and eventually logs a warning and proceeds after timeout, risking duplicate queries or thundering-herd bursts.

* **Cache Key & Lookback Window Alignment:** Cache keys hash exact `(concept_ids, tile, start_temporal, end_temporal)` tuples, while `HLS2Connection.listing()` expands `search_start` backward by 16 days (`max(SENTINEL_REPEAT_DAYS, LANDSAT_REPEAT_DAYS)`), which can reduce cache reuse across overlapping date queries.

* **Query Parameter Completeness:** `HLS2Connection.search()` accepts `collections` and `IDs`, whereas `HLS_CMR_query()` hardcodes `[L30_CONCEPT, S30_CONCEPT]` and ignores `IDs`.

* **Session Reuse & Download Lock I/O:** `_fetch_cmr_umm_items()` opens/closes a `requests.Session` per query when none is provided, and `_download_granule_atomically()` validates cached `.tif` files via `_validate_geotiff()` while holding `<target_directory>/.download.lock`.

## 3. Planned Workstreams for `v2.5.1`

### 3.1 Configurable Concurrency & Quota Parameters

* Preserve conservative public defaults suited to a **30-connection** ceiling.

* Expose explicit parameters (and optional environment variable overrides) across `HLS_CMR_query()` and `HLS2Connection` (and propagate cleanly through `generate_HLS_timeseries()` / CLI where applicable) for:

  * Per-process / local request concurrency limits.

  * Configurable fleet/target concurrency ceilings (set to **100** for ECOSTRESS mission workloads, and tunable up to **250** if/when approved by CMR Operations).

  * `client_id`, `retries`, `cache_directory`, and `cache_ttl_seconds`.

### 3.2 Cross-Process Rate & Concurrency Coordination

* Add an optional cross-process coordination mechanism (such as a shared lock/lease or concurrency gate in the cache/lock directory) when multi-process or multi-job workloads are active so aggregate concurrent CMR requests across processes stay within the configured target (`<=30` default or `<=100` for ECOSTRESS, stepping toward `250` only after quota confirmation).

* Ensure bounded waiting and jittered backoff when slots or locks are contended to prevent thundering herds.

### 3.3 Caching, Query Completeness & I/O Efficiency

* Harden `_FileLock` contention handling and review stale-lock eviction / timeout behavior across 100+ concurrent processes.

* Support `collections` and `IDs` filtering cleanly where expected in `HLS2Connection.search()` / `HLS_CMR_query()` while preserving default `HLSL30.v2.0` and `HLSS30.v2.0` behavior.

* Reuse `requests.Session` instances across paginated requests within a worker and streamline filesystem/validation work under `<target_directory>/.download.lock`.

### 3.4 Strict `BuildID 0700` Output Invariance

* Ensure concurrency limits, cross-process coordination, and `.cmr_cache` lookups never alter granule selection, digital-number scaling (`0.0001`, `-1000` nodata), cloud/water masks, derived spectral indices (`NDVI`, `albedo`), or output raster pixel arrays (`np.array_equal(..., equal_nan=True)`).

## 4. CMR Operations Appeal & Phased Rollout

1. **CMR Operations Appeal (`100`** $\rightarrow$ **`250` Connections):** Submit the operational request to CMR Operations / LP DAAC for the ECOSTRESS mission account (`Client-Id: JPL-ECOSTRESS-C3-PGE`) targeting `https://cmr.earthdata.nasa.gov/search/granules.umm_json` (`HLSS30.v2.0`, `HLSL30.v2.0`, and pipeline VIIRS/ancillary queries), citing the \~100-connection ceiling, historical December 1, 2026 downloader stall evidence (\~4.5 min/tile, \~144 min per 32-tile scene), and June 2027 LOM processing requirements.

2. **Test & Regression Suite:** Add unit and multi-process tests in `tests/` validating default 30-connection-safe behavior, parameterized 100-connection configuration, 100+ worker / multi-process contention, and `BuildID 0700` output invariance.

3. **Phased Deployment:**

   * Release `v2.5.1` with conservative public defaults and configurable quota support.

   * Run ECOSTRESS configured for the **100-connection** allowance first and verify reduced stalls, retries, and lock contention.

   * Raise the configured connection target toward **250** only after CMR Operations confirms the higher limit and telemetry verifies stability.