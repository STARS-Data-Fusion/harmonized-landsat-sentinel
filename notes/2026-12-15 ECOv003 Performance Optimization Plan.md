# ECOSTRESS Collection 3 Coordinated Performance & LOM Scaling Plan (`11x` $\rightarrow$ `14–16x`)

**Target PGEs:** `ECOv003-L2T-STARS` (`1.20.0` $\rightarrow$ `1.21.0`) & `ECOv003-L3T-L4T-JET` (`1.23.0` $\rightarrow$ `1.24.0`)

**Upstream Packages:** `harmonized-landsat-sentinel`, `VCD43NRT`, `GEOS5FP`, `JET3`

**Deployment Container:** `ecostress-level-2-3-4` (`eco-level-2-3-4-application`, `linux/amd64`)

**Date:** December 15, 2026

**Prepared For:** NASA JPL ECOSTRESS L3/L4 Processing & Reprocessing Team

---

## 1. Executive Summary

NASA Jet Propulsion Laboratory’s (JPL) ECOSTRESS Level-3 and Level-4 (L3/L4) data processing pipelines—spanning **Collection 3 Reprocessing**, **Collection 3 Forward**, and **Collection 2 Forward** streams—must scale aggregate processing throughput from **11x** (690 concurrent jobs) to **14–16x** (~820–910 concurrent jobs) to achieve **Life-of-Mission (LOM)** processing completion by **June 2027**. Currently, horizontal scaling hits a hard ceiling at **9x–11x** despite additional compute node allocation.

An operational concurrency audit across the co-deployed Product Generating Executables (`downloader` / `ECOv003_DL`, `L2T_STARS`, and `L3T_L4T_JET`) identified three severe infrastructure and software bottlenecks:

1. **CMR API & LP DAAC Earthdata Download Saturation (`542` $\rightarrow$ `~725` concurrent workers):** Concurrent `downloader` (`172`) and `STARS` (`370`) tasks exceed NASA’s **~100-connection ceiling** by **5.4x**, causing CMR `granules.umm_json` queries to stall for **~4.5 minutes per tile** (~2.4 hours per 32-tile scene).
2. **Recursive Filesystem Startup Scans (`HLS2Connection`):** Every initialization of `HLS2Connection` across **172+ parallel downloader jobs** executes two full recursive `glob` walks across 50+ historical date directories (`_cleanup_orphaned_temp_files()`), degrading per-job runtimes from **45 minutes to 3 hours**.
3. **Unconditional File Lock Contention on `GEOS5FP` (`148` $\rightarrow$ `~190` JET workers):** Parallel `L3T_L4T_JET` tasks acquire exclusive OS file locks on shared `GEOS5FP` `.nc4` granules *before* checking whether the file already exists on disk, capping horizontal JET scaling at **9x–10x**.

### Strict Output-Invariance Guarantee

Because all Collection 3 outputs are governed by static **`BuildID 0700`** consistency requirements across the mission data record, **every optimization in this coordinated plan is strictly output-invariant**:

* No science model equations, spatial/temporal windows (`SPINUP_DAYS = 7`, `VIIRS_GIVEUP_DAYS = 4`), resolutions (`70 m`, `490 m`, `980 m`), Kalman filter parameters (`nsamp = 100`, `window_buffer = 4`, `cov_wt = 0.2`, `nb_coarse = 2.0`), or radiative transfer switches (`BIAS_CORRECT_FLIES_ANN = False`, `ZERO_COT_CORRECTION = True`) are modified.
* Every generated GeoTIFF layer (`float32` data arrays, `NaN` masks, `uint8` `cloud`/`water` masks) and `.json` metadata file (`StandardMetadata` & `ProductMetadata`) remains **bit-for-bit identical** to the current `BuildID 0700` baseline.

---

## 2. Concurrency Baseline & 14–16x LOM Target Matrix

| Pipeline Stream | `downloader` Jobs | `STARS` Jobs | `JET` Jobs | Current Total (11x) | Projected Total (14–16x) | Primary Bottleneck Addressed |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **Collection 3 Reprocessing** | 100 | 280 | 100 | **480** | ~610 – 700 | Primary scaling lever for June 2027 LOM completion |
| **Collection 3 Forward** | 36 | 45 | 24 | **105** | 105 *(fixed)* | Real-time forward cadence |
| **Collection 2 Forward** | 36 | 45 | 24 | **105** | 105 *(fixed)* | Real-time forward cadence |
| **Total Concurrent Jobs** | **172** | **370** | **148** | **690** | **~820 – 910** | Exceeds 100-conn CMR cap (`542` $\rightarrow$ `725`) & `150`-job `geos5fp` lock ceiling |

---

## 3. Upstream-to-Downstream Package Implementation Plan

To ensure clean dependency resolution and zero runtime regressions, package updates must be executed and released in **strict upstream-to-downstream order**:

### Wave 1: Foundational Ingestion & Ancillary Libraries

#### 1. `harmonized-landsat-sentinel` (`~=2.4.0` $\rightarrow$ `2.5.0`)
* **Consumed By:** `ECOv003-L2T-STARS` (`ECOv003_DL` and `L2T_STARS`)
* **Root Cause:**
  * `HLS2Connection.__init__()` calls `_cleanup_orphaned_temp_files()`, executing two full recursive filesystem walks (`glob.glob(join(base_dir, "**/*.tmp*"), recursive=True)`) across 50+ historical date directories for all 172 concurrent downloader workers, inflating job runtimes from 45 minutes to 3 hours.
  * Uncached `granules.umm_json` queries using deprecated `page_num` pagination without a `Client-Id` header breach CMR's ~100-connection ceiling (`542` combined `downloader` + `STARS` jobs), stalling tiles for ~4.5 minutes each.
* **Actionable Changes:**
  1. **Eliminate Recursive Startup Walk:** Remove the full-tree `glob` calls from `HLS2Connection.__init__()`. Scope any `.tmp` cleanup strictly to the destination directory of the single file being written (`os.scandir(target_dir)`), write downloads via `tempfile.NamedTemporaryFile(dir=target_dir, delete=False)`, flush/close, and commit atomically via `os.replace(tmp_path, final_path)`.
  2. **Shared On-Disk CMR Metadata Cache:** In `HLS2Connection.listing()`, hash canonical query parameters (`collections`, `tile`, `start_date`, `end_date`) to `<download_directory>/.cmr_cache/<sha256>.json` using double-checked locking (check existence + TTL before acquiring a file lock, re-check inside the lock, commit via `os.replace()`).
  3. **`CMR-Search-After` Pagination, `Client-Id` & Backoff:** Attach `headers={"Client-Id": "JPL-ECOSTRESS-C3-PGE"}` to all `requests` / `earthaccess` sessions, paginate via the `CMR-Search-After` response header (`page_size=2000`) instead of `page_num`, bound per-process HTTP concurrency with a `threading.Semaphore`, and wrap `429`/`503`/`504` responses in exponential backoff + jitter before raising `CMRServerUnreachable`.
* **Output-Invariance Guarantee:** Incomplete `.tmp` files are never read as valid granules, and `CMR-Search-After` + cached UMM-JSON records return the exact same granule set as live `page_num` queries.

#### 2. `VCD43NRT` (`~=1.6.0` $\rightarrow$ `1.7.0`)
* **Consumed By:** `ECOv003-L2T-STARS` (`ECOv003_DL` and `L2T_STARS`)
* **Root Cause:**
  * Up to 370 concurrent `STARS` jobs and 172 `downloader` jobs query CMR for `VNP09GA` / `VJ109GA` / `JPSS-2` over overlapping 23-day trailing windows (`spinup_days + 16`) and contend when writing shared mosaics and tile GeoTIFFs in `VCD43NRT_mosaics` and `VCD43NRT_products`.
* **Actionable Changes:**
  1. **Shared CMR Query Cache & Headers:** Apply the identical `Client-Id: JPL-ECOSTRESS-C3-PGE` header, `CMR-Search-After` cursor pagination, exponential backoff + jitter, and deterministic `.cmr_cache/<sha256>.json` caching used in `harmonized-landsat-sentinel`.
  2. **Double-Checked Locking on Shared Mosaics/Products:** Check `os.path.exists(out_path) and os.path.getsize(out_path) > 0` without locking before generating any shared mosaic or tile GeoTIFF; only acquire a per-file `.lock` on a cache miss, re-verify inside the lock, write to a temp file in the same directory, and commit via `os.replace()`.
* **Output-Invariance Guarantee:** Atomic `os.replace()` guarantees no worker ever reads a half-written VIIRS mosaic or GeoTIFF, and cached UMM-JSON responses select the exact same granules.

#### 3. `GEOS5FP` (`~=2.27.0` $\rightarrow$ `2.28.0`)
* **Consumed By:** `ECOv003-L2T-STARS`, `JET3`, and `ECOv003-L3T-L4T-JET`
* **Root Cause:**
  * Across 148 concurrent `JET` jobs, every `GEOS5FPConnection` method (`Ta_C`, `RH`, `SM`, `AOT`, `COT`, `vapor_gccm`, `ozone_cm`, `wind_speed_mps`, `Td_K`, `CO2SC`) unconditionally acquires an exclusive OS file lock on the target `.nc4` file *before* checking whether it already exists on disk—capping horizontal scaling at 9x–10x.
  * Repeated variable calls within a single tile run re-open and re-parse the same two bracketing `.nc4` granules (`inst3_2d_asm_Nx`, `tavg1_2d_slv_Nx`, `tavg1_2d_lnd_Nx`, `tavg1_2d_rad_Nx`, `tavg3_2d_aer_Nx`).
* **Actionable Changes:**
  1. **Double-Checked Locking on `.nc4` Downloads:** Check `os.path.exists(local_path) and os.path.getsize(local_path) > 0` **lock-free** first. Only on a miss, acquire the file lock, re-check existence/non-zero size, download to `local_path + f".{os.getpid()}.tmp"`, and commit via `os.replace()`.
  2. **Per-Instance In-Memory Dataset Cache:** Cache opened `xarray.Dataset` / `netCDF4.Dataset` handles (or extracted 2D source arrays keyed by `(nc4_path, variable_name)`) on the `GEOS5FPConnection` instance so repeated variable queries within a granule run reuse already-parsed grids in memory.
* **Output-Invariance Guarantee:** Every worker reads identical `.nc4` bytes and runs identical spatial interpolation and physical unit conversions (`vapor_gccm` `/ 10.0`, `ozone_cm` `/ 1000.0`, `Td_K`).

---

### Wave 2: Science Engine & Product Generating Executables (PGEs)

#### 4. `ECOv003-L2T-STARS` (`1.20.0` $\rightarrow$ `1.21.0`)
* **Consumes:** `harmonized-landsat-sentinel~=2.5.0`, `VCD43NRT~=1.7.0`, `GEOS5FP~=2.28.0`
* **Consumed By:** `ECOv003-L3T-L4T-JET` (via `L2T_STARS` product granules)
* **Root Cause:**
  * `ECOv003_DL` prefetches sources into `L2T_STARS_SOURCES` and invokes `L2T_STARS(...)`, which re-runs `HLS_connection.listing(...)` and `VCD43NRT.prefetch(...)` per tile.
  * `THREADS = "auto"` passes `num_workers = 0` to `_stars_rust.fuse_stars_product(...)`, spawning `rayon` threads across all host cores rather than respecting container cgroup CPU limits.
  * `process_STARS_product.py` opens and re-writes all 10 posterior GeoTIFFs a second time after `L2TSTARS(...)` packaging, and runs NDVI and albedo fusion sequentially.
* **Actionable Changes:**
  1. **Bump Upstream Pins & Pre-Staged Source Fast Path:** Update `pyproject.toml` to `harmonized-landsat-sentinel~=2.5.0`, `VCD43NRT~=1.7.0`, and `GEOS5FP~=2.28.0`. Add `prefer_cached_sources: bool = True` in `L2T_STARS.py` (enabled by `ECOv003_DL.py`) to check `DOWNSAMPLED_products_directory` and local `HLS_products_directory` / `VCD43NRT_products_directory` first, querying CMR only when an expected file is absent.
  2. **Cgroup-Aware `rayon` Thread Sizing:** In `process_rust_data_fusion.py`, resolve effective CPUs from Linux cgroup v2 (`/sys/fs/cgroup/cpu.max`) or `len(os.sched_getaffinity(0))` when `threads == "auto"`, preventing host-wide thread oversubscription.
  3. **Single-Pass COG Encoding & Concurrent NDVI/Albedo Fusion:** Apply final COG/DEFLATE creation options directly in `_write_geotiff_f32` / `_write_geotiff_i32` (`process_rust_data_fusion.py`) and remove the duplicate post-packaging rewrite loop in `process_STARS_product.py`. Run NDVI and albedo fusion concurrently via a 2-worker `ThreadPoolExecutor` (splitting the container's `rayon` thread budget 50/50).
  4. **Local NVMe Scratch Staging:** Stage temporary `input_staging` and intermediate posterior rasters on node-local `/tmp` before copying final `.zip` and `.png` granules to shared network storage.
* **Output-Invariance Guarantee:** `_stars_rust` writes disjoint `(target_ij, bias_ij)` cells per window, so bounded `rayon` execution and parallel NDVI/albedo execution produce bit-identical `float32`/`int32` arrays.

#### 5. `JET3` (`~=3.3.0` $\rightarrow$ `3.4.0`, *Optional Midstream Optimization*)
* **Consumes:** `GEOS5FP~=2.28.0`
* **Consumed By:** `ECOv003-L3T-L4T-JET`
* **Root Cause:** Constituent models inside `JET3.JET(...)` (`BESS-JPL`, `PT-JPL-SM`, `PM-JPL`, `STIC-JPL`, `AquaSEBS`) independently call `GEOS5FP_connection` methods (`wind_speed_mps`, `Td_K`, `CO2SC`), repeating spatial warps onto the `1568 × 1568` MGRS grid.
* **Actionable Changes:** Memoize repeated `GEOS5FP_connection` calls within a single `JET(...)` invocation keyed by `(method_name, id(geometry), time_UTC, resampling)` so warped 70 m rasters are computed once and shared across constituent models.
* **Output-Invariance Guarantee:** Pure deterministic functions of `(geometry, time_UTC, resampling)` return identical `Raster` objects.

#### 6. `ECOv003-L3T-L4T-JET` (`1.23.0` $\rightarrow$ `1.24.0`)
* **Consumes:** `GEOS5FP~=2.28.0`, `JET3~=3.4.0`, and `L2T_STARS` product granules
* **Root Cause:**
  * Inherits the 9x–10x `geos5fp` file-lock ceiling from `GEOS5FP~=2.27.0`.
  * `SHOW_DISTRIBUTION = True` in `constants.py` computes full-array quantiles/histograms across ~12 `1568 × 1568` rasters per tile even when `--strip-console` suppresses console logging.
  * `read_ECOv003_inputs.py` opens `/vsizip/` archives separately per layer property (`ST_K`, `elevation_km`, `emissivity`, `water`, `cloud`, `NDVI`, `albedo`), and `write_ECOv003_products.py` writes **29 COGs**, renders **29 GeoJPEG `.jpeg` browse images + 4 `.png` previews**, and zips 4 product bundles sequentially on one thread.
* **Actionable Changes:**
  1. **Bump Upstream Pins:** Update `pyproject.toml` to `GEOS5FP~=2.28.0` (and `JET3~=3.4.0`).
  2. **Disable Log-Only Distribution Checks in Production:** Set `SHOW_DISTRIBUTION = False` by default in `constants.py` (or skip `check_distribution` in `read_ECOv003_inputs.py` whenever `strip_console=True` and `show_distribution=False`).
  3. **Reuse Opened Granule Handles & Parallelize Product Serialization:** Reuse opened `L2TLSTE` / `L2TSTARS` zip handles in `read_ECOv003_inputs.py`. Execute `write_L3T_JET`, `write_L3T_ETAUX`, `write_L4T_ESI`, and `write_L4T_WUE` concurrently in `write_ECOv003_products.py` via a 4-worker `ThreadPoolExecutor` (GDAL C++ COG/JPEG compression releases the Python GIL), staging intermediate files in `/tmp` (local NVMe) before moving final `.zip` and `.png` granules to `output_directory`.
* **Output-Invariance Guarantee:** Each of the 4 product writers writes to disjoint granule paths (`L3T_JET`, `L3T_ETAUX`, `L4T_ESI`, `L4T_WUE`), and `check_distribution()` is a pure logging side-effect.

---

### Wave 3: Unified Runtime Container (`ecostress-level-2-3-4`)

#### 7. `ecostress-level-2-3-4` (`eco-level-2-3-4-application`, `linux/amd64`)
* **Consumes:** `ECOv003-L2T-STARS>=1.21.0` and `ECOv003-L3T-L4T-JET>=1.24.0`
* **Actionable Changes:**
  1. Rebuild the unified `linux/amd64` container image (Python 3.12 + `conda-forge` GDAL NetCDF4/HDF5 plugins) pulling **`ECOv003-L2T-STARS>=1.21.0`** and **`ECOv003-L3T-L4T-JET>=1.24.0`** (which transitively install `harmonized-landsat-sentinel~=2.5.0`, `VCD43NRT~=1.7.0`, and `GEOS5FP~=2.28.0`).
  2. Retain `GDAL_DRIVER_PATH="/opt/venv/lib/gdalplugins"`, `GDAL_DATA="/opt/venv/share/gdal"`, and `PROJ_DATA="/opt/venv/share/proj"` pinned in `/pge/L2T_STARS.sh` and `/pge/L3T_L4T_JET.sh`.

---

## 4. Technical Response Package for CMR Operations (`isaac.j.allison@nasa.gov`)

Submit these exact operational parameters alongside the Wave 1 client optimizations so CMR Operations can adjust thresholds for JPL's `jpldatabot` Earthdata account:

* **Concurrency Profile:** **542 concurrent workers** today (`172` downloader + `370` STARS), scaling to **~650–725 concurrent workers** to achieve **14–16x throughput** for the June 2027 LOM deadline (exceeding the legacy 100-connection limit and earlier 250-connection request).
* **Earthdata User & Client Identification:** Earthdata Login username `jpldatabot` (`urs.earthdata.nasa.gov`), adding explicit HTTP header `Client-Id: JPL-ECOSTRESS-C3-PGE` across all `requests` / `earthaccess` sessions.
* **Endpoint & Collections:** `GET https://cmr.earthdata.nasa.gov/search/granules.umm_json` querying LP DAAC Earthdata Cloud collections `HLSS30 v2.0`, `HLSL30 v2.0`, `VNP09GA v0002`, `VJ109GA v002`, and `JPSS-2`.
* **Client-Side Mitigations Deployed:** Shared on-disk UMM-JSON query caching (eliminating duplicate queries across overlapping tiles), `CMR-Search-After` cursor pagination (`page_size=2000`) replacing `page_num`, per-worker concurrency semaphores, and exponential backoff with jitter on `429`/`503`/`504` responses.
* **Incident Evidence:** Representative timeout traces from `/home/rissa/ECOv002_DL_PGE_20261201T021102273.log` showing ~4.5-minute per-tile query stalls at the ~100-connection threshold.

---

## 5. Verification & Controlled Rollout Protocol

1. **Bit-for-Bit Golden Granule Regression Gate (Mandatory Before Container Publication):**
   * Run `ECOv003-L2T-STARS` (`v1.21.0`) and `ECOv003-L3T-L4T-JET` (`v1.24.0`, via `examples/example_L3T_L4T_JET_run_with_download.py`) on reference Collection 3 scenes (`orbit=44841, scene=001, tile=11SPS` and multi-tile scenes).
   * Assert `np.array_equal(..., equal_nan=True)` across every GeoTIFF layer (`L2T_STARS`, `L3T_JET`, `L3T_ETAUX`, `L4T_ESI`, `L4T_WUE`) and exact `.json` metadata parity (`BuildID == "0700"`, `InputPointer`, `AuxiliaryNWP`, QA percentages) against the `v1.20.0` / `v1.23.0` baseline.
2. **Container Smoke & Lock-Contention Verification:**
   * Execute `ECOv003-L2T-STARS test`, `ECOv003-L3T-L4T-JET test`, and `pytest tests/test_docker_smoke.py` inside the `linux/amd64` container.
   * Run a multi-worker local stress test verifying: (a) zero full-tree `glob` calls in `HLS2Connection`, (b) `1` lock acquisition per `.nc4` file in `GEOS5FP`, and (c) `rayon` thread count bounded to the container cgroup CPU quota.
3. **Step-Wise Production Concurrency Ramp:**
   * Deploy the updated container image at **11x** baseline first to verify elimination of the 4.5-min/tile CMR stalls, 3-hr downloader walks, and `geos5fp` lock queues, then ramp Collection 3 Reprocessing workers step-wise to **14–16x** (~820–910 concurrent jobs) while monitoring scene completion rate and wait-to-compute ratios to meet the **June 2027 LOM** deadline.