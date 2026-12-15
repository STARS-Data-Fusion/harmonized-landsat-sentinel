# `harmonized-landsat-sentinel` Comprehensive Development Plan (`v1.0.1` – `v2.5.0`)

* **Repository:** [`STARS-Data-Fusion/harmonized-landsat-sentinel`](https://github.com/STARS-Data-Fusion/harmonized-landsat-sentinel)
* **Active Branch:** `performance_improvement` (tracking `upstream/performance_improvement`)
* **Current Version:** `2.4.0` (Latest Tagged Release) $\rightarrow$ **`2.5.0`** (Pending Release)
* **Authors:** Gregory H. Halverson, Margaret C. Johnson, Evan Davis (NASA Jet Propulsion Laboratory)
* **Downstream Pipelines:** `ECOv003-L2T-STARS` (`1.20.0` $\rightarrow$ `1.21.0`), `ECOv003-L3T-L4T-JET` (`1.23.0` $\rightarrow$ `1.24.0`), `ecostress-level-2-3-4`
* **Date:** December 15, 2026

---

## 1. Executive Summary & Architectural Mission

`harmonized-landsat-sentinel` provides Python APIs (`HLS2Connection`, `HLS2Granule`, `generate_HLS_timeseries`) and a command-line interface (`HLS`) for searching, downloading, validating, and processing NASA Harmonized Landsat and Sentinel-2 (HLS v2.0) surface reflectance and derived spectral products.

Across **22 tagged releases (`v1.0.1` – `v2.4.0`)**, the package evolved from an `ETtoolbox`-derived HTTP/STAC prototype into a standalone NASA Earthdata CMR + `earthaccess` utility with atomic download staging and corrupted-cache quarantine. The pending **`v2.5.0`** release implements **Wave 1** of the **ECOSTRESS Collection 3 Coordinated Performance & LOM Scaling Plan (`11x` $\rightarrow$ `14–16x`)** while resolving all open GitHub issues (`#26`, `#41`–`#45`) under strict **backward-compatibility** and **`BuildID 0700` output-invariance** constraints.

---

## 2. Past Development History (`v1.0.1` – `v2.4.0`)

### 2.1 Chronological Release Matrix

| Release | Date (UTC) | Title | Completed Engineering Deliverables |
| :--- | :--- | :--- | :--- |
| **`v1.0.1`** | 2024-10-31 | Initial release | Forked HLS modules from `ETtoolbox`; decomposed monolithic files into `HLS1`/`HLS2` connection, granule, and query submodules; replaced `ecostress_cmr` with native `earthaccess` + NASA CMR queries (`L30_CONCEPT`, `S30_CONCEPT`); packaged as `harmonized_landsat_sentinel` in `pyproject.toml`. |
| **`v1.1.0`** | 2024-11-08 | Fixing imports | Resolved package-relative imports and unified top-level re-exports in `harmonized_landsat_sentinel/__init__.py`. |
| **`v1.1.1`** | 2024-11-08 | Fixing aliases | Standardized connection class aliases (`HLS`, `HLS2Connection`, `HLS2CMR`). |
| **`v1.1.2`** | 2025-03-05 | Setting minimum Python version to 3.10 | Exposed `__version__` via `version.txt`, updated PyPI distribution metadata to `harmonized-landsat-sentinel`, and lowered `requires-python` to `>=3.10`. |
| **`v1.2.0`** | 2025-03-25 | Using `earthaccess` | Introduced `HLS2EarthAccessConnection` and `HLS2_earthaccess_login` using `earthaccess.download()`; added `tests/test_import_dependencies.py`. |
| **`v1.2.1`** | 2025-03-26 | Using `earthaccess` | Refined `earthaccess` granule retrieval and `HLSBandNotAcquired` error handling. |
| **`v1.3.0`** | 2025-07-07 | Fixing reading credentials from environment variables | Established credential precedence (`EARTHDATA_USERNAME`/`EARTHDATA_PASSWORD` $\rightarrow$ `~/.netrc` $\rightarrow$ interactive) and added `SKIP_EARTHDATA_LOGIN` support for CI. |
| **`v1.4.0`** | 2025-07-07 | Consolidating login function | Consolidated Earthdata authentication into `harmonized_landsat_sentinel/login.py` with a module-level `_AUTH` singleton and removed `HLS2_CMR_login.py`. |
| **`v1.4.1`** | 2025-07-07 | Suppressing INFO level log statements on login | Temporarily raised the `earthaccess` logger level to `WARNING` during login to suppress noisy console output; added `debugging/test_login_logging.py`. |
| **`v1.5.0`** | 2025-07-17 | Removing intermediate file caching | Removed `products_directory` intermediate GeoTIFF/GeoJPEG disk caching for `NDVI` and `albedo` so derived indices are computed directly from cached source bands. |
| **`v1.5.1`** | 2025-07-17 | Removing intermediate file caching | Restored explicit `return NDVI` and `return albedo` paths after intermediate cache removal. |
| **`v1.5.2`** | 2025-07-17 | Removing unnecessary `**kwargs` | Simplified `NDVI()` and `albedo()` method signatures by removing unused `**kwargs`. |
| **`v2.0.0`** | 2025-07-17 | Pruning to HLS2 code only | Removed legacy HLS v1.4 HTTP/HDF4 modules (`HLS1Connection`, `HLS1Granule`, `HLS_connection.py`, `HLS_granule.py`), standardized on `HLS2Connection` and `HLS2Granule` (`ABC`), and added `HLS2Connection.product()`. |
| **`v2.0.1`** | 2025-09-25 | Fixing home directory expansion | Applied `os.path.expanduser()` to default download paths (`~/data/HLS2`) and migrated `__version__` to `importlib.metadata`. |
| **`v2.0.2`** | 2025-09-25 | `v2.0.2` | Added early empty-DataFrame return in `HLS2Connection.listing()` when `date_range(start_UTC, end_UTC)` is empty (PR `#28`). |
| **`v2.0.3`** | 2025-09-25 | `v2.0.3` | Fixed `version.py` import compatibility in `harmonized_landsat_sentinel.py` (PR `#30`). |
| **`v2.1.0`** | 2025-11-17 | Time-series generation | Introduced `generate_HLS_timeseries()`, `parse_arguments.py`, and the `HLS` CLI (`--band`, `--tile`, `--start`, `--end`, `--directory`) with date-outermost / tile-innermost iteration and `rt.mosaic()` compositing. |
| **`v2.1.1`** | 2025-12-10 | Fixing time-series generation | Fixed `if geometry is not None:` condition for spatial mosaic output generation and expanded docstrings/comments. |
| **`v2.2.0`** | 2026-02-11 | Separating S30 and L30 output in time-series generation and including sensor and band sub-directories | Expanded default `BANDS` to all 13 S30/L30 bands, added `source` modes (`"HLS"`, `"S30"`, `"L30"`, `"both"`), and organized outputs into `<band>/` or `S30/<band>/` and `L30/<band>/` subdirectories. |
| **`v2.3.0`** | 2026-02-11 | Avoiding empty directories | Added `--skip-all-nan` / `skip_all_nan=True` (`_is_all_nan_image`, `_write_geotiff_if_valid`) and deferred directory creation until valid raster data is ready to write. |
| **`v2.3.1`** | 2026-04-22 | Author list, BibTeX citation | Added `CITATION.cff`, complete author metadata (`Gregory H. Halverson`, `Margaret C. Johnson`, `Evan Davis`), and BibTeX / LP DAAC data citations in `README.md`. |
| **`v2.4.0`** | 2026-11-15 | Fixing handling of corrupted downloads | Implemented `_validate_geotiff` raster block verification, atomic staging (`tempfile.mkdtemp` + `os.replace`), startup `.tmp` cleanup, quarantine/re-download recovery on read errors, single-sensor fallback, and `tests/test_corrupt_cache_recovery.py`. |

### 2.2 Completed Pre-`2.5.0` Preparation on `performance_improvement`

* **ECOSTRESS Collection 3 Packaging & Smoke Tests (`b4e4791`):** Added `harmonized_landsat_sentinel/smoke_test.py` (`HLS test` CLI subcommand and `harmonized_landsat_sentinel.test()`), updated `requires-python = ">=3.11"` (supporting Python 3.11–3.14), and added `[project.optional-dependencies] dev`.
* **Project Workspace Organization (`44810ac` – `f06bda7`):** Consolidated Upper Kings / King's Canyon project scripts and SLURM jobs under `kings_canyon/` and excluded `kings_canyon*` from package builds and `repomix` bundles.
* **Issue Tracking & Documentation (`7f1ea6d`):** Published GitHub issues `#41`–`#45`, bumped `pyproject.toml` to `2.5.0`, and updated `README.md` with release history and known issues.

---

## 3. Pending Development Plan for `v2.5.0`

### 3.1 Engineering Objectives & Operational Drivers

To support scaling ECOSTRESS Collection 3 processing from **11x** (690 concurrent jobs) to **14–16x** (~820–910 concurrent jobs) for the **June 2027 Life-of-Mission (LOM)** deadline, `v2.5.0` eliminates the two primary `harmonized-landsat-sentinel` bottlenecks and resolves all open repository issues:

1. **Issue `#41` — Eliminate Recursive Filesystem Walks on `HLS2Connection` Initialization:**
   * *Problem:* `HLS2Connection.__init__()` runs `_cleanup_orphaned_temp_files()`, executing two recursive `glob.glob(..., recursive=True)` scans (`**/*.tmp` and `**/*.tmp.*`) across 50+ historical date directories for all 172+ concurrent downloader workers, inflating per-job runtimes from ~45 minutes to ~3 hours.
   * *Solution:* Remove `_cleanup_orphaned_temp_files()` from `HLS2Connection.__init__()`. Scope `.tmp` artifact cleanup strictly to `target_directory` via `os.scandir(target_directory)` inside `_download_granule_atomically()` immediately before staging downloads.
2. **Issue `#42` — Add Shared On-Disk CMR Metadata Cache with Double-Checked Locking:**
   * *Problem:* `HLS2Connection._listing` and `HLS2Connection._granules` exist only in process memory, causing 542+ concurrent `downloader` and `STARS` jobs to repeat identical CMR queries. Additionally, `dates_listed()` and `listing()` re-parse `date_UTC` strings on every lookup.
   * *Solution:* Cache serialized CMR UMM-JSON query results under `<download_directory>/.cmr_cache/<sha256>.json`, keyed by canonical `(collections, tile, start_date, end_date)` with a configurable TTL (`DEFAULT_CMR_CACHE_TTL_SECONDS`). Use double-checked file locking: check file existence and TTL lock-free first; on a miss, acquire a per-hash `.lock` file, re-check inside the lock, query CMR if still missing/expired, and commit atomically via `os.replace()`. Optimize `dates_listed()` and `listing()` date-string comparisons.
3. **Issue `#43` — Add `CMR-Search-After` Cursor Pagination, `Client-Id`, Concurrency Semaphore, and Exponential Backoff:**
   * *Problem:* High-concurrency CMR queries exceed NASA's ~100-connection ceiling, stalling tiles for ~4.5 minutes or failing with HTTP `429`/`503`/`504`.
   * *Solution:* Query `https://cmr.earthdata.nasa.gov/search/granules.umm_json` directly with `page_size=2000`, `Client-Id: JPL-ECOSTRESS-C3-PGE` header, and `CMR-Search-After` cursor pagination until exhausted. Bound per-process HTTP concurrency with a `threading.Semaphore` and wrap `429`/`503`/`504` and transient network errors in exponential backoff with jitter before raising `CMRServerUnreachable`.
4. **Issue `#44` — Fix `TypeError` in `generate_HLS_timeseries()` When `download_directory` and `output_directory` Are Omitted:**
   * *Problem:* When both `download_directory=None` and `output_directory=None`, `output_directory` stays `None` and raises `TypeError` in `os.path.join(output_directory, band)`.
   * *Solution:* Default `output_directory` to `HLS.download_directory` whenever both `output_directory` and `download_directory` are `None`.
5. **Issue `#45` & Issue `#26` — Deduplicate `harmonized_landsat_sentinel.py` and `process_sensor_*.py` Modules:**
   * *Problem:* `harmonized_landsat_sentinel.py` duplicates `HLS2_connection.py` verbatim, and `process_sensor_band.py` / `process_sensor_mosaic.py` duplicate `_process_sensor_band` / `_process_sensor_mosaic` in `generate_HLS_timeseries.py`.
   * *Solution:* Replace the duplicate implementation in `harmonized_landsat_sentinel.py` with clean re-exports from `.HLS2_connection` and `.generate_HLS_timeseries`, and delegate `process_sensor_band.py` / `process_sensor_mosaic.py` to the canonical helpers in `generate_HLS_timeseries.py`.

---

### 3.2 Backward-Compatibility & Output-Invariance Contract

All changes in `v2.5.0` strictly enforce two non-negotiable guarantees for downstream ECOSTRESS Collection 3 (`BuildID 0700`) pipelines:

* **Zero Breaking Signature or Import Changes:**
  * Every existing class, function, method signature, default argument, and return type (`HLS2Connection`, `HLS2Granule`, `HLS2SentinelGranule`, `HLS2LandsatGranule`, `HLS_CMR_query`, `generate_HLS_timeseries`, `process_sensor_band`, `process_sensor_mosaic`, `CLI.main`) remains 100% compatible.
  * All new parameters (`cmr_cache_directory`, `cmr_cache_ttl_seconds`, `client_id`, `max_concurrent_requests`) are optional keyword arguments with backward-compatible defaults.
  * All existing import paths (`from harmonized_landsat_sentinel import HLS2Connection`, `from harmonized_landsat_sentinel.HLS2_connection import HLS2Connection`, `from harmonized_landsat_sentinel.harmonized_landsat_sentinel import HLS2Connection`, `from harmonized_landsat_sentinel import harmonized_landsat_sentinel`) continue to work identically.
* **Bit-for-Bit `BuildID 0700` Output Invariance:**
  * `HLS_CMR_query()` reconstructs `earthaccess.search.DataGranule` objects with identical `meta` and `umm` structures and sorts results identically by `umm.TemporalExtent.RangeDateTime.BeginningDateTime`, ensuring `earthaccess.download()` resolves identical LP DAAC assets.
  * `HLS2Connection.listing()` preserves identical repeat-window constants (`SENTINEL_REPEAT_DAYS = 5`, `LANDSAT_REPEAT_DAYS = 16`, `GIVEUP_DAYS = 10`) and DataFrame schema (`["date_UTC", "tile", "sentinel", "landsat"]`).
  * `HLS2Granule` scaling, Fmask bitmasking, spectral index / albedo equations, and `rt.Raster` resampling remain completely unchanged.

---

### 3.3 File-by-File Implementation Plan

| Target File | Issues | Planned Modifications |
| :--- | :--- | :--- |
| `harmonized_landsat_sentinel/constants.py` | `#42`, `#43` | Add `CMR_UMM_JSON_URL`, `DEFAULT_CLIENT_ID = "JPL-ECOSTRESS-C3-PGE"`, `DEFAULT_CMR_CACHE_TTL_SECONDS = 86400`, `DEFAULT_MAX_CONCURRENT_REQUESTS = 4`, and `DEFAULT_BACKOFF_BASE_SECONDS = 1.0`. Retain all existing constants unchanged. |
| `harmonized_landsat_sentinel/HLS_CMR_query.py` | `#42`, `#43` | Implement `CMR-Search-After` cursor pagination against `CMR_UMM_JSON_URL` with `Client-Id` header, per-process `threading.Semaphore`, exponential backoff + jitter on `429`/`503`/`504` and request exceptions, and optional double-checked-lock `.cmr_cache/<sha256>.json` persistence reconstructing `earthaccess.search.DataGranule` objects. Preserve `(tile, start_date, end_date, page_size=PAGE_SIZE)` signature. |
| `harmonized_landsat_sentinel/HLS2_connection.py` | `#41`, `#42`, `#43` | Remove `_cleanup_orphaned_temp_files()` from `__init__()`; add local `os.scandir(target_directory)` `.tmp` cleanup inside `_download_granule_atomically()`; pass `download_directory` / cache settings into `HLS_CMR_query()`; optimize `dates_listed()` and `listing()` date-string lookups while preserving exact output DataFrames. |
| `harmonized_landsat_sentinel/harmonized_landsat_sentinel.py` | `#45`, `#26` | Replace duplicate `HLS2Connection` definition with re-exports from `.HLS2_connection` and `.generate_HLS_timeseries`. |
| `harmonized_landsat_sentinel/generate_HLS_timeseries.py` | `#44` | Default `output_directory = HLS.download_directory` when both `download_directory` and `output_directory` are `None`. |
| `harmonized_landsat_sentinel/process_sensor_band.py` | `#45` | Delegate `process_sensor_band()` to `_process_sensor_band()` in `generate_HLS_timeseries.py` while preserving its exact public signature. |
| `harmonized_landsat_sentinel/process_sensor_mosaic.py` | `#45` | Delegate `process_sensor_mosaic()` to `_process_sensor_mosaic()` in `generate_HLS_timeseries.py` while preserving its exact public signature. |
| `CITATION.cff` | Release | Update `version` from `"2.4.0"` to `"2.5.0"` and `date-released` to `"2026-12-15"`. |
| `tests/test_performance_optimizations.py` | `#41`–`#45` | Add unit tests for zero recursive `glob` on init, `.cmr_cache` hit/miss & `.lock` concurrency, `CMR-Search-After` multi-page iteration, `Client-Id` header, `429`/`503` backoff recovery, `generate_HLS_timeseries` default `output_directory`, and backward-compatible re-exports. |

---

### 3.4 Verification & Release Checklist

1. **Unit & Regression Test Suite (`make test`):**
   * Verify all existing tests (`test_corrupt_cache_recovery.py`, `test_HLS_imports.py`, `test_import_dependencies.py`) and new `test_performance_optimizations.py` tests pass across Python 3.11–3.14.
2. **Smoke Tests (`make smoke-test` & `make smoke-test-cli`):**
   * Confirm `harmonized_landsat_sentinel.test()` and `HLS test` pass cleanly.
3. **Downstream `BuildID 0700` Golden Granule Validation:**
   * Verify bit-for-bit raster and metadata equivalence in `ECOv003-L2T-STARS` (`v1.21.0`) and `ECOv003-L3T-L4T-JET` (`v1.24.0`) before publishing `v2.5.0` to PyPI and merging `performance_improvement` into `main`.