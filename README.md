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

@article{Ju2025_HLSv2,
  title   = {The Harmonized Landsat and Sentinel-2 version 2.0 surface reflectance dataset},
  author  = {Ju, Junchang and Zhou, Qiang and Freitag, Brian and Roy, David P. and Zhang, Hankui K. and Sridhar, Madhu and Mandel, John and Arab, Saeed and Schmidt, Gail and Crawford, Christopher J. and Gascon, Ferran and Strobl, Peter A. and Masek, Jeffrey G. and Neigh, Christopher S. R.},
  journal = {Remote Sensing of Environment},
  volume  = {324},
  pages   = {114723},
  year    = {2025},
  doi     = {10.1016/j.rse.2025.114723}
}

@misc{Masek2021_HLSL30,
  author    = {Masek, J. and Ju, J. and Roger, J. and Skakun, S. and Vermote, E. and Claverie, M. and Dungan, J. and Yin, Z. and Freitag, B. and Justice, C.},
  title     = {{HLS} Operational Land Imager Surface Reflectance and {TOA} Brightness Daily Global 30m v2.0},
  year      = {2021},
  publisher = {NASA EOSDIS Land Processes Distributed Active Archive Center},
  doi       = {10.5067/HLS/HLSL30.002},
  url       = {https://doi.org/10.5067/HLS/HLSL30.002},
  note      = {Data set. Accessed YYYY-MM-DD}
}

@misc{Masek2021_HLSS30,
  author    = {Masek, J. and Ju, J. and Roger, J. and Skakun, S. and Vermote, E. and Claverie, M. and Dungan, J. and Yin, Z. and Freitag, B. and Justice, C.},
  title     = {{HLS} Sentinel-2 Multi-spectral Instrument Surface Reflectance Daily Global 30m v2.0},
  year      = {2021},
  publisher = {NASA EOSDIS Land Processes Distributed Active Archive Center},
  doi       = {10.5067/HLS/HLSS30.002},
  url       = {https://doi.org/10.5067/HLS/HLSS30.002},
  note      = {Data set. Accessed YYYY-MM-DD}
}
```

## Installation

This package is available on PyPi: <https://pypi.org/project/harmonized-landsat-sentinel>

```bash
pip install harmonized-landsat-sentinel
```

## NASA CMR & Endpoints

`harmonized-landsat-sentinel` searches for HLS v2.0 granules (`HLSS30.v2.0` and `HLSL30.v2.0` via concept IDs `C2021957295-LPCLOUD` and `C2021957657-LPCLOUD`) using NASA's **Common Metadata Repository (CMR)** in `HLS_CMR_query()` and `HLS2Connection.search()`. Queries request UMM-JSON granule records with `CMR-Search-After` cursor pagination (`page_size=2000`), a `Client-Id` header (`JPL-ECOSTRESS-C3-PGE` by default), exponential backoff with jitter on transient errors (`429`, `500`, `502`, `503`, `504`), and optional on-disk caching under `.cmr_cache/`.

* **Active Query Endpoint (`CMR_UMM_JSON_URL`):** `https://cmr.earthdata.nasa.gov/search/granules.umm_json` — queried via HTTP `GET` to retrieve UMM-JSON granule metadata and reconstruct `DataGranule` objects for `earthaccess` downloads.

* **Base Search Endpoint (`CMR_SEARCH_URL`):** `https://cmr.earthdata.nasa.gov/search` — defined as the base CMR search URL and assigned to `HLS2Connection.URL`.

* **Additional Constants (`CMR_GRANULES_JSON_URL`, `CMR_STAC_URL`):** `https://cmr.earthdata.nasa.gov/search/granules.json` and `https://cmr.earthdata.nasa.gov/stac/LPCLOUD` are defined in `constants.py` for reference/compatibility and are not called directly in the active query path.

## Concurrency & Quota Considerations

Concurrent request behavior matters both for general users and for large multi-process or mission workloads:

* **Standard Accounts (\~30-Connection Ceiling):** General users on standard Earthdata accounts should keep concurrent CMR requests conservative (well below \~30 simultaneous connections) to avoid `429` throttling or stalls during bursty searches.

* **Elevated Mission Quotas (100+ Connections & Appeals):** Mission workflows with an approved quota (such as 100 concurrent connections, or higher limits if granted by CMR Operations) can configure concurrency parameters (`max_concurrent_requests`, `retries`, `client_id`, `cmr_cache_directory`, `cmr_cache_ttl_seconds`) on `HLS2Connection` and `HLS_CMR_query()`.

* **Per-Process vs. Multi-Process Limits:** Request semaphores (`threading.Semaphore`) in `HLS_CMR_query` and `HLS2Connection` bound threads *within a single process*. When running many separate OS processes in parallel, aggregate outbound CMR connections can exceed a single process's thread cap even when `.cmr_cache` reduces duplicate queries across workers.

## Skip all-NaN outputs

When cloud masks and nodata filtering produce rasters with no valid pixels, you can skip writing those files:

```python
from harmonized_landsat_sentinel import generate_HLS_timeseries

generate_HLS_timeseries(
   start_date_UTC="2022-08-01",
   end_date_UTC="2022-08-02",
   geometry=grid,
   output_directory="~/data/Kings_Canyon_HLS",
   source="both",
   skip_all_nan=True,
)
```

CLI:

```bash
hls --start 2022-08-01 --end 2022-08-02 --skip-all-nan
```

## Known Issues

Items resolved in **`2.5.0`** (`#26`, `#41`–`#45`)—such as recursive startup `glob` scans, missing shared `.cmr_cache` locking, `CMR-Search-After` / `Client-Id` / retry handling, `generate_HLS_timeseries()` directory defaults, and duplicate compatibility wrappers—have been addressed. Remaining multi-process and scaling items tracked for **`2.5.1`** include:

* **Process-local concurrency semaphores vs. 100+ OS processes:** Thread semaphores in `HLS_CMR_query` and `HLS2Connection` cap concurrency per process rather than across separate OS processes or job-array workers.

* **Lock contention and fallback behavior under heavy load:** `_FileLock` falls back to `.excl` polling and can log a warning and proceed after timeout under severe contention or unsupported `flock` mounts.

* **Cache key and query parameter alignment:** Cache keys match exact `(concept_ids, tile, start_temporal, end_temporal)` bounds (which shift when `listing()` applies its 16-day lookback window), and `HLS_CMR_query()` does not yet filter by `collections` or `IDs` passed to `HLS2Connection.search()`.

* **Session reuse and download lock I/O:** `_fetch_cmr_umm_items()` opens/closes a `requests.Session` per unpooled query, and `_download_granule_atomically()` validates cached GeoTIFFs while holding `<target_directory>/.download.lock`.

## Development Goals for `2.5.1`

* **Three-Tier Concurrency Support:** Maintain conservative defaults suited to a \~30-connection ceiling for general users, support configurable concurrency targets (such as a 100-connection mission quota) via explicit parameters and optional environment overrides, and align configuration with ongoing CMR quota elevation requests (up to 250 connections when approved).

* **Cross-Process Coordination:** Add cross-process concurrency/rate gating and bounded contention handling so 100+ concurrent processes stay within target limits without thundering-herd retries.

* **Cache, Query & I/O Refinements:** Improve query/cache key reuse across overlapping windows, wire `collections`/`IDs` filtering cleanly where needed, and optimize session reuse and lock-held I/O while maintaining strict `BuildID 0700` output invariance.

## Release History

| Version | Date | Summary |
| :--- | :--- | :--- |
| **`2.5.0`** | 2026-12-15 | Eliminated recursive startup `glob` scans (`#41`), added shared `.cmr_cache` with `_FileLock` and atomic writes (`#42`), added `CMR-Search-After` pagination, `Client-Id`, semaphore pacing, and jittered backoff (`#43`), fixed `generate_HLS_timeseries()` default directory handling (`#44`), deduplicated compatibility modules (`#26`, `#45`), and added smoke/concurrency/recovery tests. |
| **`2.4.0`** | 2026-11-15 | Hardened `HLS2Connection` against interrupted downloads and corrupt GeoTIFFs via block validation, atomic staging, `.tmp` cleanup, quarantine/re-download recovery, and single-sensor fallback. |
| **`2.3.1`** | 2026-04-22 | Added `CITATION.cff`, full author metadata, and BibTeX citation instructions. |
| **`2.3.0`** | 2026-02-11 | Added `--skip-all-nan` / `skip_all_nan=True` and deferred directory creation to prevent empty output directories and blank GeoTIFFs. |
| **`2.2.0`** | 2026-02-11 | Added `source` output modes (`"HLS"`, `"S30"`, `"L30"`, `"both"`) with sensor and band subdirectories in time-series generation. |
| **`2.1.1`** | 2025-12-10 | Fixed multi-tile and multi-date edge cases in time-series generation. |
| **`2.1.0`** | 2025-11-17 | Added `generate_HLS_timeseries` and the `HLS` CLI entrypoint for automated multi-date, multi-band, and mosaicked time-series generation. |
| **`2.0.1` – `2.0.3`** | 2025-09-25 | Fixed home directory (`~`) path expansion and packaging metadata. |
| **`2.0.0`** | 2025-07-17 | Pruned legacy HLS v1.4 HTTP/HDF4 code (`HLS1Connection`, `HLS1Granule`), focusing exclusively on HLS v2.0 via NASA CMR and `earthaccess`. |
| **`1.5.0` – `1.5.2`** | 2025-07-17 | Removed intermediate `products_directory` file caching and simplified method signatures. |
| **`1.3.0` – `1.4.1`** | 2025-07-07 | Consolidated Earthdata authentication into `login.py` (`SKIP_EARTHDATA_LOGIN`, environment variables, `.netrc`, interactive login) and suppressed verbose `earthaccess` `INFO` logs. |
| **`1.2.0` – `1.2.1`** | 2025-03-25 – 2025-03-26 | Standardized granule search and download workflows on `earthaccess`. |
| **`1.1.2`** | 2025-03-05 | Lowered minimum Python requirement to 3.10. |
| **`1.0.1` – `1.1.1`** | 2024-10-31 – 2024-11-08 | Initial standalone package release extracted from `ETtoolbox` and modularized into `HLS2Connection`, `HLS2Granule`, and NASA CMR query modules. |

## Acknowledgements

Thanks to Margaret C. Johnson (she/her, [maggie.johnson@jpl.nasa.gov](mailto:maggie.johnson@jpl.nasa.gov), NASA Jet Propulsion Laboratory) and Evan Davis (he/him, [evan.w.davis@jpl.nasa.gov](mailto:evan.w.davis@jpl.nasa.gov), NASA Jet Propulsion Laboratory 397K) for their contributions and support.

## References

If you use this package to access or analyze the Harmonized Landsat Sentinel (HLS) dataset, please cite the following datasets and research articles:

### Data Citations

* **HLS v2.0 (L30 and S30)**:  
  NASA Goddard Space Flight Center; U.S. Geological Survey. (2022). Harmonized Landsat Sentinel-2 (HLS) Product, Version 2.0 [Dataset]. NASA LP DAAC. https://doi.org/10.5067/HLS/HLS.020

### Peer-Reviewed Articles

1. **Roy, D. P., Li, J., Zhang, H. K., & Yan, L. (2016)**. *The Harmonized Landsat and Sentinel-2 (HLS) Product: An Analytical Framework for Characterizing Land Cover Using Satellite Remote Sensing*. Remote Sensing of Environment, 176, 152-171. https://doi.org/10.1016/j.rse.2015.12.024  
   This foundational article presents the analytical framework for harmonizing Landsat and Sentinel-2 data, discussing challenges in land cover characterization and product development.

2. **Claverie, M., Ju, J., Masek, J. G., Dungan, J. L., Vermote, E. F., Roger, J. C., Skakun, S., & Justice, C. O. (2018)**. *Harmonized Landsat-8 Sentinel-2 Products for Land Monitoring*. Remote Sensing of Environment, 219, 145-161. https://doi.org/10.1016/j.rse.2018.09.002  
   This article describes the harmonization process, atmospheric correction, and band alignment used in generating the HLS products.

3. **Feng, M., Vermote, E. F., & Masek, J. G. (2020)**. *Harmonized Landsat Sentinel-2 Data for Monitoring Global Agriculture*. Remote Sensing, 12(22), 3684. https://doi.org/10.3390/rs12223684  
   This paper highlights applications of HLS in agricultural monitoring, with validation studies that underscore its importance for tracking global agricultural patterns.
