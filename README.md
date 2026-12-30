# Harmonized Landsat Sentinel (HLS) Python Search and Download Utility

**Author:** [Gregory H. Halverson](https://github.com/gregory-halverson-jpl) (they/them) — [gregory.h.halverson@jpl.nasa.gov](mailto:gregory.h.halverson@jpl.nasa.gov), NASA Jet Propulsion Laboratory 321H

## Citing This Package

If you use `harmonized-landsat-sentinel` in your research or workflows, please cite the software package along with the HLS v2.0 methodology and data product citations below:

```bibtex
@software{halverson_hls,
  author  = {Halverson, Gregory H.},
  title   = {{harmonized-landsat-sentinel}},
  year    = {2026},
  url     = {https://github.com/STARS-Data-Fusion/harmonized-landsat-sentinel},
  note    = {Computer software}
}
```

## Installation

This package is available on PyPi: <https://pypi.org/project/harmonized-landsat-sentinel>

```bash
pip install harmonized-landsat-sentinel
```

## Concurrency Parameterization & Quota Controls

CMR concurrency is configured through a mission-agnostic `concurrency_quota` parameter (with optional `HLS_CONCURRENCY_QUOTA` environment fallback) rather than hardcoded account or mission tiers:

| Parameter / Env Var | Default | Scope | Purpose |
| :--- | :--- | :--- | :--- |
| `concurrency_quota` / `HLS_CONCURRENCY_QUOTA` | `30` | Cross-process (shared cache dir) | Target concurrent CMR request slots leased under `<cache_directory>/.cmr_slots/slot_NNN.lease` |
| `strict` / `HLS_CROSS_PROCESS_GATE_STRICT` | `False` | Cross-process gate | Raises `TimeoutError` instead of warning-plus-backoff when slots stay saturated past timeout |
| `semaphore` / `HLS_MAX_CONCURRENT_REQUESTS` | `8` | In-process threads | Local `threading.Semaphore` cap per Python process |
| `enable_cross_process_gate` | `True` | Query call | Enables or disables cross-process slot-lease coordination |
| `HLS_CROSS_PROCESS_GATE_TIMEOUT_SECONDS` | `30.0` | Cross-process gate | Wait timeout before logging a warning (or raising if `strict=True`) |
| `HLS_CROSS_PROCESS_SLOT_TTL_SECONDS` | `120.0` | Cross-process gate | Age threshold for evicting stale `.lease` files after crashes |
| `HLS_SESSION_POOL_SIZE` | `16` | Per-thread HTTP pool | Connection pool size for reused `requests.Session` adapters |
| `client_id` / `DEFAULT_CLIENT_ID` | `"hls-client"` | Request header | Identifies the caller in the CMR `Client-Id` header (pass mission IDs explicitly for fleet telemetry) |
| `retries` / `cache_directory` / `cache_ttl_seconds` | `3` / `None` / `86400` | Query & cache | Retry count, shared `.cmr_cache` path, and cache entry lifetime (seconds) |

## Known Issues & Remaining Wiring

* **Lock contention and fallback behavior under heavy load:** `_FileLock` supports an optional `strict=True` timeout mode, while default contention handling still falls back to `.excl` polling and can warn/proceed on degraded mounts.
* **Cache-key overlap & download lock I/O:** `HLS2Connection.listing()` expands `search_start` backward for repeat-cycle checks (producing distinct cache keys from narrower date queries), and `_download_granule_atomically()` still validates cached GeoTIFFs while holding `<target_directory>/.download.lock`.

## Release History

| Version | Date | Summary |
| :--- | :--- | :--- |
| **`2.6.1`** | 2026-12-30 | Forwarded `collections`, `IDs` (`granule_ids`), `concurrency_quota`, and `enable_cross_process_gate` through `HLS2Connection.search()` (`#50`, `#55`); added opt-in `strict` fail-fast mode to `_CrossProcessConcurrencyGate` (`#56`); avoided duplicate granule lookups in `_compute_composite()` error recovery (`#57`). |
| **`2.6.0`** | 2026-12-18 | Parameterized CMR `concurrency_quota` (env-backed via `HLS_CONCURRENCY_QUOTA`, default `30`), added `_CrossProcessConcurrencyGate` file-slot leasing, switched `DEFAULT_CLIENT_ID` to `"hls-client"`, added `COLLECTION_CONCEPT_MAP` and `granule_ids` cache-key filtering, and added per-thread pooled `requests.Session` reuse. |
| **`2.5.0`** | 2026-12-15 | Eliminated recursive startup `glob` scans (`#41`), added shared `.cmr_cache` with `_FileLock` and atomic writes (`#42`), added `CMR-Search-After` pagination, `Client-Id`, semaphore pacing, and jittered backoff (`#43`), fixed `generate_HLS_timeseries()` default directory handling (`#44`), deduplicated compatibility modules (`#26`, `#45`), and added smoke/concurrency/recovery tests. |
