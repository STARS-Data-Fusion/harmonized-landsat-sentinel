# `harmonized-landsat-sentinel` Repository History & Architectural Evolution (`v1.0.1` – `v2.4.0+`)

- **Repository:** [`STARS-Data-Fusion/harmonized-landsat-sentinel`](https://github.com/STARS-Data-Fusion/harmonized-landsat-sentinel)
- **Authors:** Gregory H. Halverson, Margaret C. Johnson, Evan Davis (NASA Jet Propulsion Laboratory)
- **License:** Apache-2.0
- **Initial Commit:** October 25, 2024 (`3bd2172f3ad5d9db3f5a0620c660c40f8643a619`)
- **Latest Tagged Release:** `v2.4.0` (November 15, 2026)
- **Report Date:** December 15, 2026

---

## 1. Executive Summary

`harmonized-landsat-sentinel` is a Python library and command-line utility (`HLS`) for searching, downloading, validating, and processing NASA Harmonized Landsat and Sentinel-2 (HLS) surface reflectance and derived spectral indices. Across 22 tagged releases (`v1.0.1` – `v2.4.0`) and subsequent alignment work, the codebase evolved through five major architectural phases:

1. **Extraction from `ETtoolbox` & Modularization (`v1.0.1` – `v1.1.2`, Oct 2024 – Mar 2025):** Transitioned from monolithic `ETtoolbox` HTTP/STAC scraping scripts (`HLS.py`, `HLS1.py`, `HLS2.py`) to a standalone `pip`-installable package backed by NASA Common Metadata Repository (CMR) queries and `earthaccess`.
2. **Earthdata Authentication Hardening (`v1.2.0` – `v1.4.1`, Mar – Jul 2025):** Consolidated Earthdata Login authentication into `login.py` with singleton session caching, CI test bypasses (`SKIP_EARTHDATA_LOGIN`), environment variable / `.netrc` / interactive credential fallback, and log-level suppression.
3. **HLS v2.0 Focus & Cache Simplification (`v1.5.0` – `v2.0.3`, Jul – Sep 2025):** Eliminated intermediate derived-product disk caching (`products_directory`), pruned legacy HLS v1.4 HTTP scraping code (`HLS1Connection`), and standardized user home directory expansion (`expanduser`).
4. **Timeseries Generation Pipeline & CLI (`v2.1.0` – `v2.3.1`, Nov 2025 – Apr 2026):** Built `generate_HLS_timeseries` and the `HLS` CLI to automate multi-date, multi-band, and multi-tile retrieval across combined (`"HLS"`), single-sensor (`"S30"`, `"L30"`), and dual-stream (`"both"`) workflows, including `rt.mosaic` spatial compositing, `--skip-all-nan` filtering, and formal citation metadata (`CITATION.cff`).
5. **Download Integrity, Quarantine Recovery & Ecosystem Alignment (`v2.4.0+`, Nov – Dec 2026):** Hardened `HLS2Connection` against interrupted network transfers and truncated GeoTIFFs using atomic staging directories, raster block verification, automatic quarantine/re-download, and single-sensor fallback—followed by package alignment (`smoke_test.py`, `HLS test`, Python 3.11–3.14 support, and `kings_canyon/` project organization).

---

## 2. Complete Chronological Release Timeline

| Release | Date (UTC) | Title | Primary Architectural & Functional Changes |
| :--- | :--- | :--- | :--- |
| **`v1.0.1`** | 2024-10-31 | Initial release | Extracted HLS modules from `ETtoolbox`, split monolithic files into `HLS1`/`HLS2` connection, granule, and query submodules, replaced `ecostress_cmr` with native `earthaccess` + CMR queries, and packaged as `harmonized_landsat_sentinel` in `pyproject.toml`. |
| **`v1.1.0`** | 2024-11-08 | Fixing imports | Resolved package-relative imports and consolidated exports in `harmonized_landsat_sentinel/__init__.py`. |
| **`v1.1.1`** | 2024-11-08 | Fixing aliases | Added connection aliases (`HLS`, `HLS2Connection`, `HLS2CMR`). |
| **`v1.1.2`** | 2025-03-05 | Setting minimum Python version to 3.10 | Exposed `__version__` via `version.txt`, renamed package metadata to `harmonized-landsat-sentinel`, and lowered `requires-python` to `>=3.10`. |
| **`v1.2.0`** | 2025-03-25 | Using `earthaccess` | Introduced `HLS2EarthAccessConnection` and `HLS2_earthaccess_login` using `earthaccess.download()`; added `tests/test_import_dependencies.py`. |
| **`v1.2.1`** | 2025-03-26 | Using `earthaccess` | Refined `earthaccess` granule retrieval and `HLSBandNotAcquired` error handling. |
| **`v1.3.0`** | 2025-07-07 | Fixing reading credentials from environment variables | Fixed credential priority order (`EARTHDATA_USERNAME`/`EARTHDATA_PASSWORD` $\rightarrow$ `~/.netrc` $\rightarrow$ interactive) and added `SKIP_EARTHDATA_LOGIN` support for CI. |
| **`v1.4.0`** | 2025-07-07 | Consolidating login function | Unified login logic into `harmonized_landsat_sentinel/login.py` and removed redundant `HLS2_CMR_login.py`. |
| **`v1.4.1`** | 2025-07-07 | Suppressing INFO level log statements on login | Temporarily elevated the `earthaccess` logger level to `WARNING` during authentication; added `test_login_logging.py`. |
| **`v1.5.0`** | 2025-07-17 | Removing intermediate file caching | Removed `products_directory` intermediate GeoTIFF/GeoJPEG caching for `NDVI` and `albedo` so derived indices are computed directly from cached source bands. |
| **`v1.5.1`** | 2025-07-17 | Removing intermediate file caching | Restored `return NDVI` and `return albedo` statements after removing intermediate file caching logic. |
| **`v1.5.2`** | 2025-07-17 | Removing unnecessary `**kwargs` | Cleaned up unused `**kwargs` parameters from `NDVI()` and `albedo()` signatures. |
| **`v2.0.0`** | 2025-07-17 | Pruning to HLS2 code only | Removed legacy HLS v1.4 HTTP scraping modules (`HLS1Connection`, `HLS1Granule`, `HLS_connection.py`, `HLS_granule.py`), consolidated `HLS2Connection` and `HLS2Granule`, and added `HLS2Connection.product()`. |
| **`v2.0.1`** | 2025-09-25 | Fixing home directory expansion | Applied `os.path.expanduser()` to default download paths (`~/data/HLS2`) and migrated package versioning to `importlib.metadata`. |
| **`v2.0.2`** | 2025-09-25 | `v2.0.2` | Added early return in `HLS2Connection.listing()` when `date_range(start_UTC, end_UTC)` is empty (PR `#28`). |
| **`v2.0.3`** | 2025-09-25 | `v2.0.3` | Fixed `version.py` import compatibility in `harmonized_landsat_sentinel.py` (PR `#30`). |
| **`v2.1.0`** | 2025-11-17 | Time-series generation | Added `generate_HLS_timeseries`, `parse_arguments.py`, and the `HLS` CLI (`--band`, `--tile`, `--start`, `--end`, `--directory`) with date-outermost, tile-innermost iteration and `rt.mosaic` compositing. |
| **`v2.1.1`** | 2025-12-10 | Fixing time-series generation | Fixed `if geometry is not None:` condition for mosaic output generation and expanded module docstrings/comments. |
| **`v2.2.0`** | 2026-02-11 | Separating S30 and L30 output in time-series generation and including sensor and band sub-directories | Expanded default `BANDS` to all 13 S30/L30 spectral bands, added `source` modes (`"HLS"`, `"S30"`, `"L30"`, `"both"`), and structured outputs into `<band>/` or `S30/<band>/` and `L30/<band>/` subdirectories. |
| **`v2.3.0`** | 2026-02-11 | Avoiding empty directories | Added `--skip-all-nan` / `skip_all_nan=True` (`_is_all_nan_image`, `_write_geotiff_if_valid`) and deferred directory creation until valid raster data is ready to write. |
| **`v2.3.1`** | 2026-04-22 | Author list, BibTeX citation | Added `CITATION.cff`, author list (`Gregory H. Halverson`, `Margaret C. Johnson`, `Evan Davis`), and BibTeX / LP DAAC data citations in `README.md`. |
| **`v2.4.0`** | 2026-11-15 | Fixing handling of corrupted downloads | Implemented `_validate_geotiff` block verification, atomic staging (`tempfile.mkdtemp` + `os.replace`), startup `.tmp` cleanup, automatic corrupt-file quarantine/re-download, single-sensor fallback, and `tests/test_corrupt_cache_recovery.py`. |

---

## 3. Detailed Phase-by-Phase Technical Evolution

### Phase 1: Extraction from `ETtoolbox` & Modularization (`v1.0.1` – `v1.1.2`)
- **Initial Codebase (`ef13706` – `316149b`):** The repository began on October 25, 2024 with three monolithic files (`HLS/HLS.py`, `HLS/HLS1.py`, `HLS/HLS2.py`) ported from `ETtoolbox`. Within five days, the codebase was decomposed into single-responsibility modules:
  - Granule abstractions: `HLS_granule_ID.py`, `HLS_granule.py`, `HLS_landsat_granule.py`, `HLS_sentinel_granule.py`, `HLS2_granule.py`, `HLS2_landsat_granule.py`, `HLS2_sentinel_granule.py`.
  - Connection & query layers: `HLS_connection.py`, `HLS1_connection.py`, `HLS1_CMR_connection.py`, `HLS2_CMR_connection.py`, `HLS_CMR_query.py`.
  - Utilities & constants: `constants.py`, `daterange.py`, `earliest_datetime.py`, `latest_datetime.py`, `exceptions.py`, `get_CMR_granule_ID.py`, `timer.py`.
- **Query Modernization:** Replaced legacy STAC item queries (`pystac_client`) and raw CMR JSON URL string parsing with `earthaccess.granule_query()` targeting NASA LPCLOUD concept IDs `C2021957657-LPCLOUD` (`HLSL30.v2.0`) and `C2021957295-LPCLOUD` (`HLSS30.v2.0`).
- **Package Naming (`77d214c` – `55ddf96`):** Renamed the top-level package from `HLS` to `harmonized_landsat_sentinel` (`harmonized-landsat-sentinel` on PyPI) to satisfy PyPI naming rules and set Python compatibility to `>=3.10`.

### Phase 2: Earthdata Authentication & Logging Hygiene (`v1.2.0` – `v1.4.1`)
- **Unified Login (`ab6e6ad` – `6391c32`):** Consolidated authentication into `harmonized_landsat_sentinel/login.py` with a module-level `_AUTH` singleton so repeated `HLS2Connection` instantiations authenticate once per process.
- **Credential Precedence:**
  1. `SKIP_EARTHDATA_LOGIN=true` $\rightarrow$ returns a lightweight `MockAuth` object for headless CI test suites (`.github/workflows/ci.yml`).
  2. `EARTHDATA_USERNAME` and `EARTHDATA_PASSWORD` environment variables (`strategy="environment"`).
  3. `~/.netrc` entry for `urs.earthdata.nasa.gov` (`strategy="netrc"`).
  4. Interactive prompt fallback (`strategy="interactive"`).
- **Log Suppression:** Temporarily elevates the `earthaccess` logger level to `logging.WARNING` inside a `try/finally` block during `login()` to keep CLI and library logs clean.

### Phase 3: HLS v2.0 Pruning & On-Demand Derived Products (`v1.5.0` – `v2.0.3`)
- **Removal of Derived Product Caching (`caa4a2c` – `c39753b`):** Removed `products_directory`, `save_data`, `save_preview`, and intermediate `.tif`/`.jpeg` caching from `NDVI()` and `albedo()`, eliminating stale derived-product files and simplifying method signatures.
- **Pruning Legacy HLS v1.4 (`d1d2597` – `430e6db`):** Removed `HLS1Connection`, `HLS1CMRConnection`, `HLS1Granule`, `HLS_connection.py`, `HLS_granule.py`, and HDF4 `EOS_GRID` URI accessors (~2,665 lines deleted). `HLS2Granule` became the abstract base class (`ABC`) requiring subclasses (`HLS2SentinelGranule` and `HLS2LandsatGranule`) to implement sensor-specific `albedo` equations.
- **Generic Product Accessor (`a381840`, `0a35df5`):** Added `HLS2Connection.product(product, tile, date_UTC, geometry)` to retrieve and average any spectral band or derived index (`NDVI`, `albedo`, `NDSI`, `MNDWI`, `NDWI`, `moisture`) across Sentinel-2 (S30) and Landsat-8/9 (L30).

### Phase 4: Time-Series Pipeline, Multi-Sensor Streams & CLI (`v2.1.0` – `v2.3.1`)
- **Loop Inversion for Spatial Compositing (`cdad386` – `57dba11`):** Structured `generate_HLS_timeseries()` with **dates** as the outer loop, **bands** as the middle loop, and **tiles** as the inner loop so multi-tile scenes on the same UTC date are mosaicked cleanly via `rt.mosaic(..., geometry=mosaic_geometry)`.
- **Flexible Spatial Inputs (`3e02da4`, `cd228d1`):** Added automatic Sentinel-2 tile discovery (`sentinel_tiles.tiles(...)`) from either a `RasterGeometry` or a `BBox`, preserving native 30 m cell resolution when a `BBox` is supplied.
- **Sensor Separation & Directory Hierarchy (`b3e608c` – `6c341ba`):**
  - Expanded default `BANDS` to 13 bands (`red`, `green`, `blue`, `coastal_aerosol`, `NIR`, `rededge1`, `rededge2`, `rededge3`, `NIR_broad`, `SWIR1`, `SWIR2`, `water_vapor`, `cirrus`).
  - Added `source` options: `"HLS"` (combined sensor mean), `"S30"`, `"L30"`, and `"both"` (writing separate `S30/<band>/` and `L30/<band>/` directory trees).
- **Empty Directory & All-NaN Avoidance (`37fa00f`, `7e29c7e`):** Added `--skip-all-nan` (`skip_all_nan=True`) so cloud-masked scenes with 100% `NaN` pixels are skipped without creating empty output directories.

### Phase 5: Corrupt Download Quarantine & Downstream Alignment (`v2.4.0+`)
- **Download Integrity & Atomic Staging (`f907500` in `v2.4.0`):**
  - Added `_validate_geotiff()` to verify non-zero file size and read an initial `256x256` raster window via `rasterio` (with GDAL fallback) to catch truncated downloads before caching.
  - Added `_download_granule_atomically()` using `tempfile.mkdtemp(prefix=".download.tmp.")`, hard-linking pre-validated bands, validating newly downloaded bands, and moving files into place atomically via `os.replace()`.
  - Added startup cleanup (`_cleanup_orphaned_temp_files()`), automatic quarantine/deletion of corrupt cached GeoTIFFs (`_purge_corrupt_cached_files()`), retry-on-read-failure (`_read_sensor_product()`), and graceful fallback to the surviving sensor in `_compute_composite()` when one sensor's granule is unrecoverable.
- **Post-`v2.4.0` Working-Tree Alignment (`b4e4791` – `f06bda7`):**
  - Aligned package configuration with `ECOv003-L3T-L4T-JET`: added `[project.optional-dependencies] dev`, set `requires-python = ">=3.11"` (supporting Python 3.11–3.14), added `harmonized_landsat_sentinel/smoke_test.py` (`HLS test` CLI subcommand and `harmonized_landsat_sentinel.test()`), updated `CITATION.cff` and `README.md` to `2.4.0`, configured named `harmonized-landsat-sentinel-repomix.xml` generation, and consolidated Upper Kings / King's Canyon project scripts and SLURM jobs into `kings_canyon/`.

---

## 4. Current Architecture & Recommended Next Cleanups

### Current Package Layout
- **Core Connection & Granule Classes:** `HLS2_connection.py` / `harmonized_landsat_sentinel.py` (`HLS2Connection`), `HLS2_granule.py` (`HLS2Granule`), `HLS2_sentinel_granule.py` (`HLS2SentinelGranule`), `HLS2_landsat_granule.py` (`HLS2LandsatGranule`).
- **Time-Series & CLI:** `generate_HLS_timeseries.py`, `CLI.py`, `parse_arguments.py`, `smoke_test.py`.
- **Query & Support Modules:** `HLS_CMR_query.py`, `HLS_granule_ID.py`, `login.py`, `constants.py`, `exceptions.py`, `daterange.py`, `earliest_datetime.py`, `latest_datetime.py`, `timer.py`, `version.py`.
- **Test Suite:** `tests/test_corrupt_cache_recovery.py`, `tests/test_HLS_imports.py`, `tests/test_import_dependencies.py`, plus `harmonized_landsat_sentinel/smoke_test.py`.

### Identified Maintenance Opportunities
1. **Deduplicate `HLS2_connection.py` vs. `harmonized_landsat_sentinel.py`:** Both files currently define full copies of `HLS2Connection` and `_validate_geotiff`. Having `harmonized_landsat_sentinel.py` re-export `HLS2Connection` from `.HLS2_connection` will eliminate divergence risk.
2. **Consolidate Sensor Processing Helpers:** `process_sensor_band.py` and `process_sensor_mosaic.py` duplicate `_process_sensor_band` and `_process_sensor_mosaic` in `generate_HLS_timeseries.py` (which include `skip_all_nan` and `BBox` CRS reprojection).
3. **Default `output_directory` When `download_directory=None`:** In `generate_HLS_timeseries.py`, if `download_directory` is `None` and `output_directory` is `None`, `output_directory` remains `None` instead of defaulting to `HLS.download_directory`, which causes `os.path.join(output_directory, band)` to raise a `TypeError`.
4. **Preserve Float32 Index Arrays for `NDSI` and `MNDWI`:** In `HLS2Granule`, `NDSI` and `MNDWI` call `.color("jet")` (converting the raster to an RGBA image) rather than setting `.cmap = "jet"` as `NDVI` does with `image.cmap = NDVI_CMAP`.