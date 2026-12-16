# Harmonized Landsat Sentinel (HLS) Python Search and Download Utility

[![CI](https://github.com/STARS-Data-Fusion/harmonized-landsat-sentinel/actions/workflows/ci.yml/badge.svg)](https://github.com/STARS-Data-Fusion/harmonized-landsat-sentinel/actions/workflows/ci.yml)
<!-- 
[Gregory H. Halverson](https://github.com/gregory-halverson-jpl) (they/them)<br>
[gregory.h.halverson@jpl.nasa.gov](mailto:gregory.h.halverson@jpl.nasa.gov)<br>
NASA Jet Propulsion Laboratory 329G

Margaret C. Johnson (she/her)<br>
[maggie.johnson@jpl.nasa.gov](mailto:maggie.johnson@jpl.nasa.gov)<br>
NASA Jet Propulsion Laboratory 

[Evan Davis](https://github.com/evandjpl) (he/him)<br>
[evan.w.davis@jpl.nasa.gov](mailto:evan.w.davis@jpl.nasa.gov)<br>
NASA Jet Propulsion Laboratory 397K
-->
## Installation

This package is available on PyPi: [https://pypi.org/project/harmonized-landsat-sentinel](https://pypi.org/project/harmonized-landsat-sentinel)

```
pip install harmonized-landsat-sentinel
```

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

```
hls --start 2022-08-01 --end 2022-08-02 --skip-all-nan
```

## Known Issues

The following issues are tracked in the [GitHub issue tracker](https://github.com/STARS-Data-Fusion/harmonized-landsat-sentinel/issues) for upcoming `2.5.0` maintenance and scaling work:

* **#41 — Recursive filesystem walks on `HLS2Connection` initialization:** `HLS2Connection.__init__()` currently runs two recursive `glob` scans (`**/*.tmp` and `**/*.tmp.*`) across the entire `download_directory` tree on every instantiation, creating severe I/O contention across concurrent HPC/PGE workers.
* **#42 — Process-local CMR metadata queries without shared disk caching:** `HLS2Connection._listing` and `HLS2Connection._granules` are held only in process memory rather than a shared on-disk `.cmr_cache/<sha256>.json` cache with double-checked locking, causing parallel workers to repeat identical CMR queries.
* **#43 — CMR pagination, `Client-Id` header, concurrency bounds, and backoff:** `HLS_CMR_query()` needs `CMR-Search-After` cursor pagination, an explicit `Client-Id` header, a per-process concurrency semaphore, and exponential backoff with jitter on `429`/`503`/`504` responses.
* **#44 — `TypeError` in `generate_HLS_timeseries()` when `download_directory` and `output_directory` are omitted:** Omitting both directory arguments leaves `output_directory=None`, raising `TypeError` in `os.path.join(output_directory, band)`.
* **#45 / #26 — Duplicate module implementations:** `harmonized_landsat_sentinel.py` duplicates `HLS2_connection.py`, and `process_sensor_band.py` / `process_sensor_mosaic.py` duplicate helpers in `generate_HLS_timeseries.py`.

## Release History

| Version | Date | Summary |
| :--- | :--- | :--- |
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

## How to Cite This Package

If you use this software in a publication, please cite the specific release/version you used.

Suggested software citation:

- Halverson, G. H., Johnson, M. C., & Davis, E. (2026). *harmonized-landsat-sentinel* (Version 2.5.0) [Computer software]. GitHub. https://github.com/STARS-Data-Fusion/harmonized-landsat-sentinel

LaTeX (BibTeX) entry:

```bibtex
@software{halverson2026hls,
   author  = {Halverson, Gregory H. and Johnson, Margaret C. and Davis, Evan},
   title   = {{harmonized-landsat-sentinel}},
   year    = {2026},
   version = {2.5.0},
   url     = {https://github.com/STARS-Data-Fusion/harmonized-landsat-sentinel},
   note    = {Computer software}
}
```

For machine-readable citation metadata, see `CITATION.cff` in this repository.

## References

If you use this package to access or analyze the Harmonized Landsat Sentinel (HLS) dataset, please cite the following datasets and research articles:

### Data Citations

- **HLS v2.0 (L30 and S30)**:  
  NASA Goddard Space Flight Center; U.S. Geological Survey. (2022). Harmonized Landsat Sentinel-2 (HLS) Product, Version 2.0 [Dataset]. NASA LP DAAC. https://doi.org/10.5067/HLS/HLS.020

### Peer-Reviewed Articles

1. **Roy, D. P., Li, J., Zhang, H. K., & Yan, L. (2016)**. *The Harmonized Landsat and Sentinel-2 (HLS) Product: An Analytical Framework for Characterizing Land Cover Using Satellite Remote Sensing*. Remote Sensing of Environment, 176, 152-171. https://doi.org/10.1016/j.rse.2015.12.024  
   This foundational article presents the analytical framework for harmonizing Landsat and Sentinel-2 data, discussing challenges in land cover characterization and product development.

2. **Claverie, M., Ju, J., Masek, J. G., Dungan, J. L., Vermote, E. F., Roger, J. C., Skakun, S., & Justice, C. O. (2018)**. *Harmonized Landsat-8 Sentinel-2 Products for Land Monitoring*. Remote Sensing of Environment, 219, 145-161. https://doi.org/10.1016/j.rse.2018.09.002  
   This article describes the harmonization process, atmospheric correction, and band alignment used in generating the HLS products.

3. **Feng, M., Vermote, E. F., & Masek, J. G. (2020)**. *Harmonized Landsat Sentinel-2 Data for Monitoring Global Agriculture*. Remote Sensing, 12(22), 3684. https://doi.org/10.3390/rs12223684  
   This paper highlights applications of HLS in agricultural monitoring, with validation studies that underscore its importance for tracking global agricultural patterns.