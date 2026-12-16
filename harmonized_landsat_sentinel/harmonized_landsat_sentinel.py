"""
Backward-compatible re-exports for harmonized_landsat_sentinel.
Consolidates duplicate implementation into HLS2_connection.py (Issue #26 / #45).
"""

from .HLS2_connection import (
    HLS2Connection,
    granule_id,
    _validate_geotiff,
)
from .HLS2_granule import HLS2Granule
from .HLS2_sentinel_granule import HLS2SentinelGranule
from .HLS2_landsat_granule import HLS2LandsatGranule
from .HLS_granule_ID import HLSGranuleID
from .HLS_CMR_query import HLS_CMR_query
from .login import login
from .constants import *
from .exceptions import *
from .timer import Timer
from .daterange import date_range
from .generate_HLS_timeseries import generate_HLS_timeseries

__author__ = "Gregory H. Halverson, Evan Davis"

__all__ = [
    "HLS2Connection",
    "HLS2Granule",
    "HLS2SentinelGranule",
    "HLS2LandsatGranule",
    "HLSGranuleID",
    "HLS_CMR_query",
    "generate_HLS_timeseries",
    "granule_id",
    "_validate_geotiff",
    "login",
    "Timer",
    "date_range",
]
