# `harmonized-landsat-sentinel` Comprehensive Development Plan (`v1.0.1` – `v2.5.0`)

* **Repository:** [`STARS-Data-Fusion/harmonized-landsat-sentinel`](https://github.com/STARS-Data-Fusion/harmonized-landsat-sentinel)
* **Active Branch:** `performance_improvement` (tracking `upstream/performance_improvement`)
* **Current Version:** `2.4.0` (Latest Tagged Release) $\rightarrow$ **`2.5.0`** (In Progress on `performance_improvement`)
* **Authors:** Gregory H. Halverson, Margaret C. Johnson, Evan Davis (NASA Jet Propulsion Laboratory)
* **Downstream Pipelines:** `ECOv003-L2T-STARS` (`1.20.0` $\rightarrow$ `1.21.0`), `ECOv003-L3T-L4T-JET` (`1.23.0` $\rightarrow$ `1.24.0`), `ecostress-level-2-3-4`
* **Date:** December 15, 2026

---

## 1. Executive Summary & Architectural Mission

`harmonized-landsat-sentinel` provides Python APIs (`HLS2Connection`, `HLS2Granule`, `generate_HLS_timeseries`) and a command-line interface (`HLS`) for searching, downloading, validating, and processing NASA Harmonized Landsat and Sentinel-2 (HLS v2.0) surface reflectance and derived spectral products.

Across **22 tagged releases (`v1.0.1` – `v2.4.0`)**, the package evolved from an `ETtoolbox`-derived HTTP/STAC prototype into a standalone NASA Earthdata CMR + `earthaccess` utility with atomic download staging and corrupted-cache quarantine. The **`v2.5.0`** release implements **Wave 1** of the **ECOSTRESS Collection 3 Coordinated Performance & LOM Scaling Plan (`11x` $\rightarrow$ `14–16x`)**, resolves all open GitHub issues (`#26`, `#41`–`#45`), and adds *a priori* concurrency and contract hardening under strict **backward-compatibility** and **`BuildID 0700` output-invariance** constraints.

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
* **Issue Tracking & Initial `v2.5.0` Implementation (`7f1ea6d` + `v2.5.0-updates.zip`):** Published GitHub issues `#41`–`#45`, bumped `pyproject.toml` and `CITATION.cff` to `2.5.0`, implemented Wave 1 optimizations (`#41`–`#45`, `#26`), and verified all 25 unit tests and smoke tests.

---

## 3. Development Plan for `v2.5.0` (Core Optimizations + *A Priori* Preventative Hardening)

### 3.1 Core Wave 1 Engineering Objectives (`#26`, `#41`–`#45`)

To support scaling ECOSTRESS Collection 3 processing from **11x** (690 concurrent jobs) to **14–16x** (~820–910 concurrent jobs) for the **June 2027 Life-of-Mission (LOM)** deadline, `v2.5.0` addresses five core items:

1. **Issue `#41` — Eliminate Recursive Filesystem Walks on `HLS2Connection` Initialization *(Implemented)*:**
   * Removed `_cleanup_orphaned_temp_files()` from `HLS2Connection.__init__()` so startup executes zero `glob.glob(..., recursive=True)` calls.
   * Scoped `.tmp` artifact cleanup strictly to `target_directory` via `os.scandir(target_directory)` inside `_download_granule_atomically()`.
2. **Issue `#42` — Shared On-Disk CMR Metadata Cache with Double-Checked Locking *(Implemented)*:**
   * Cached serialized CMR UMM-JSON query results under `<download_directory>/.cmr_cache/<sha256>.json`, keyed by canonical `(collections, tile, start_date, end_date)` with a configurable TTL (`DEFAULT_CMR_CACHE_TTL_SECONDS = 86400`), lock-free fast-path checks, per-hash `.lock` serialization, and atomic `os.replace()` commits.
   * Eliminated repeated `dateutil.parser.parse()` overhead in `HLS2Connection.dates_listed()` and `listing()`.
3. **Issue `#43` — `CMR-Search-After` Cursor Pagination, `Client-Id`, Concurrency Semaphore, and Exponential Backoff *(Implemented)*:**
   * Queries `https://cmr.earthdata.nasa.gov/search/granules.umm_json` directly with `page_size=2000`, `Client-Id: JPL-ECOSTRESS-C3-PGE`, and `CMR-Search-After` cursor pagination.
   * Bounds per-process HTTP concurrency via `threading.Semaphore` and wraps `429`/`500`/`502`/`503`/`504` and transient connection errors in exponential backoff with jitter before raising `CMRServerUnreachable`.
4. **Issue `#44` — Fix `TypeError` in `generate_HLS_timeseries()` When `download_directory` and `output_directory` Are Omitted *(Implemented)*:**
   * Defaults `output_directory = HLS.download_directory` whenever both `download_directory` and `output_directory` are `None`.
5. **Issue `#45` & Issue `#26` — Deduplicate `harmonized_landsat_sentinel.py` and `process_sensor_*.py` Modules *(Implemented)*:**
   * Replaced the duplicate `HLS2Connection` copy in `harmonized_landsat_sentinel.py` with clean re-exports from `.HLS2_connection` and `.generate_HLS_timeseries`, and delegated `process_sensor_band.py` / `process_sensor_mosaic.py` to the canonical helpers in `generate_HLS_timeseries.py`.

---

### 3.2 *A Priori* Preventative Hardening Measures *(Pending Final Pass)*

To eliminate remaining production uncertainties *a priori* before large-scale HPC deployment (multi-node NFS/GPFS/Lustre locking behavior, concurrent granule download races, `earthaccess` UMM-JSON compatibility, and `BuildID 0700` raster invariance), four preventative measures are added:

1. **NFS / GPFS-Safe `_FileLock` with Timeout & `O_CREAT | O_EXCL` Fallback:**
   * Export `_FileLock` from `HLS_CMR_query.py` with configurable `timeout_seconds` (`DEFAULT_LOCK_TIMEOUT_SECONDS = 60.0`) and `stale_seconds` (`DEFAULT_STALE_LOCK_SECONDS = 180.0`).
   * Poll `fcntl.flock(..., LOCK_EX | LOCK_NB)` with jittered sleep up to `timeout_seconds` instead of blocking indefinitely.
   * If `flock()` raises `OSError` (`ENOLCK` / `EOPNOTSUPP` on stateless NFS) or times out, fall back to an atomic `os.open(f"{lock_path}.excl", os.O_CREAT | os.O_EXCL | os.O_WRONLY)` lockfile with automatic stale-lock eviction when `time.time() - mtime > stale_seconds`.
2. **Double-Checked Per-Granule Download Locking in `HLS2Connection._download_granule_atomically()`:**
   * Acquire `_FileLock(join(target_directory, ".download.lock"))` before invoking `earthaccess.download()`.
   * Inside the lock, check whether `target_directory` already contains valid `.tif` files (and no `.tmp` files) passing `_validate_geotiff()`; if a sibling worker (`downloader` vs. `STARS`, or overlapping tiles) already completed the granule while waiting on the lock, skip `earthaccess.download()` and return the existing validated file paths immediately.
3. **Offline `earthaccess.DataGranule.data_links()` Contract Proof:**
   * Verify in unit tests that `earthaccess.results.DataGranule` objects reconstructed from cached/fetched `granules.umm_json` items (`_items_to_dataframe()`) resolve the exact expected LP DAAC HTTPS and S3 asset URLs via `granule.data_links(access="https")` and `granule.data_links(access="s3")`.
4. **Multi-Process (`multiprocessing`) & Golden Synthetic Granule Invariance Proofs:**
   * Spawn separate OS processes (`multiprocessing`) querying the same `.cmr_cache` and downloading to the same `target_directory` simultaneously to verify cross-process serialization.
   * Feed deterministic synthetic `HLS.S30` + `HLS.L30` GeoTIFF bands + `Fmask` (with clouds, water, fill `-1000`, and valid reflectance) through `HLS2Connection.NDVI()` and `albedo()` and assert bit-for-bit `np.array_equal(..., equal_nan=True)` invariance.

---

### 3.3 Backward-Compatibility & Output-Invariance Contract

All changes in `v2.5.0` strictly enforce two non-negotiable guarantees for downstream ECOSTRESS Collection 3 (`BuildID 0700`) pipelines:

* **Zero Breaking Signature or Import Changes:**
  * Every existing class, function, method signature, default argument, and return type (`HLS2Connection`, `HLS2Granule`, `HLS2SentinelGranule`, `HLS2LandsatGranule`, `HLS_CMR_query`, `generate_HLS_timeseries`, `process_sensor_band`, `process_sensor_mosaic`, `CLI.main`) remains 100% compatible.
  * All new parameters (`cmr_cache_directory`, `cmr_cache_ttl_seconds`, `client_id`, `max_concurrent_requests`, `timeout_seconds`, `stale_seconds`) are optional keyword arguments with backward-compatible defaults.
  * All existing import paths (`from harmonized_landsat_sentinel import HLS2Connection`, `from harmonized_landsat_sentinel.HLS2_connection import HLS2Connection`, `from harmonized_landsat_sentinel.harmonized_landsat_sentinel import HLS2Connection`, `from harmonized_landsat_sentinel import harmonized_landsat_sentinel`) continue to work identically.
* **Bit-for-Bit `BuildID 0700` Output Invariance:**
  * `HLS_CMR_query()` reconstructs `earthaccess.search.DataGranule` objects with identical `meta` and `umm` structures and sorts results identically by `umm.TemporalExtent.RangeDateTime.BeginningDateTime`.
  * `HLS2Connection.listing()` preserves identical repeat-window constants (`SENTINEL_REPEAT_DAYS = 5`, `LANDSAT_REPEAT_DAYS = 16`, `GIVEUP_DAYS = 10`) and DataFrame schema (`["date_UTC", "tile", "sentinel", "landsat"]`).
  * `HLS2Granule` scaling, Fmask bitmasking, spectral index / albedo equations, and `rt.Raster` resampling remain completely unchanged.

---

### 3.4 File-by-File Implementation Matrix

| Target File | Issues / Hardening | Status & Modifications |
| :--- | :--- | :--- |
| `harmonized_landsat_sentinel/constants.py` | `#42`, `#43`, Lock Hardening | Add `CMR_UMM_JSON_URL`, `DEFAULT_CLIENT_ID = "JPL-ECOSTRESS-C3-PGE"`, `DEFAULT_CMR_CACHE_TTL_SECONDS = 86400`, `DEFAULT_MAX_CONCURRENT_REQUESTS = 4`, `DEFAULT_BACKOFF_BASE_SECONDS = 1.0`, `DEFAULT_LOCK_TIMEOUT_SECONDS = 60.0`, and `DEFAULT_STALE_LOCK_SECONDS = 180.0`. |
| `harmonized_landsat_sentinel/HLS_CMR_query.py` | `#42`, `#43`, NFS-Safe `_FileLock` | Implement `CMR-Search-After` cursor pagination against `CMR_UMM_JSON_URL` with `Client-Id` header, per-process `threading.Semaphore`, exponential backoff + jitter on `429`/`500`/`502`/`503`/`504`, shared `.cmr_cache/<sha256>.json`, and timeout-bounded `_FileLock` with `O_CREAT \| O_EXCL` stale-lock fallback. |
| `harmonized_landsat_sentinel/HLS2_connection.py` | `#41`, `#42`, `#43`, Granule Lock | Remove `_cleanup_orphaned_temp_files()` from `__init__()`; scope `.tmp` cleanup to `target_directory` via `os.scandir()`; guard `_download_granule_atomically()` with double-checked `_FileLock(join(target_directory, ".download.lock"))`; wire `.cmr_cache` into `search()` / `listing()`; optimize `dates_listed()` and `listing()` date-string lookups. |
| `harmonized_landsat_sentinel/harmonized_landsat_sentinel.py` | `#45`, `#26` | *(Completed)* Re-export `HLS2Connection` and helpers from `.HLS2_connection` and `.generate_HLS_timeseries`. |
| `harmonized_landsat_sentinel/generate_HLS_timeseries.py` | `#44` | *(Completed)* Default `output_directory = HLS.download_directory` when both `download_directory` and `output_directory` are `None`. |
| `harmonized_landsat_sentinel/process_sensor_band.py` | `#45` | *(Completed)* Delegate `process_sensor_band()` to `_process_sensor_band()` in `generate_HLS_timeseries.py`. |
| `harmonized_landsat_sentinel/process_sensor_mosaic.py` | `#45` | *(Completed)* Delegate `process_sensor_mosaic()` to `_process_sensor_mosaic()` in `generate_HLS_timeseries.py`. |
| `CITATION.cff` & `README.md` | Release `2.5.0` | Update `CITATION.cff` to `2.5.0` *(completed)*; update `README.md` Known Issues and Release History to reflect `2.5.0` completion. |
| `tests/test_performance_optimizations.py` | `#41`–`#45` + *A Priori* Proofs | Expand test suite with `DataGranule.data_links()` contract verification, `multiprocessing` cross-process cache/download stress test, degraded-NFS `flock` fallback + stale-lock eviction test, and golden synthetic granule `NDVI`/`albedo` invariance assertions. |

---

### 3.5 Verification & Release Checklist

1. **Unit, Contract & Multi-Process Test Suite (`make test`):**
   * Verify all existing tests (`test_corrupt_cache_recovery.py`, `test_HLS_imports.py`, `test_import_dependencies.py`) and expanded `test_performance_optimizations.py` tests pass across Python 3.11–3.14.
2. **Smoke Tests (`make smoke-test` & `make smoke-test-cli`):**
   * Confirm `harmonized_landsat_sentinel.test()` and `HLS test` pass cleanly.
3. **Downstream `BuildID 0700` Golden Granule Validation:**
   * Verify bit-for-bit raster and metadata equivalence in `ECOv003-L2T-STARS` (`v1.21.0`) and `ECOv003-L3T-L4T-JET` (`v1.24.0`) before publishing `v2.5.0` to PyPI and merging `performance_improvement` into `main`.