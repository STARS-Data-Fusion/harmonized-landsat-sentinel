import os
from os.path import join, expanduser
from matplotlib.colors import LinearSegmentedColormap


def _env_int(name: str, default: int, minimum: int = 1) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return max(minimum, int(raw.strip()))
    except ValueError:
        return default


def _env_float(name: str, default: float, minimum: float = 0.0) -> float:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return max(minimum, float(raw.strip()))
    except ValueError:
        return default


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


DEFAULT_REMOTE = "https://hls.gsfc.nasa.gov/data/v1.4/"
DEFAULT_WORKING_DIRECTORY = "."

DEFAULT_TARGET_RESOLUTION = 30
DEFAULT_PRODUCTS = ["NIR", "red"]

DOWNLOAD_DIRECTORY = expanduser(join("~", "data", "HLS"))
HLS2_DOWNLOAD_DIRECTORY = expanduser(join("~", "data", "HLS2"))

CONNECTION_CLOSE = {
    "Connection": "close",
}

NDVI_CMAP = LinearSegmentedColormap.from_list(
    name="NDVI",
    colors=[
        (0, "#0000ff"),
        (0.4, "#000000"),
        (0.5, "#745d1a"),
        (0.6, "#e1dea2"),
        (0.8, "#45ff01"),
        (1, "#325e32")
    ]
)

ALBEDO_CMAP = LinearSegmentedColormap.from_list(name="albedo", colors=["black", "white"])
RED_CMAP = LinearSegmentedColormap.from_list(name="red", colors=["black", "red"])
BLUE_CMAP = LinearSegmentedColormap.from_list(name="blue", colors=["black", "blue"])
GREEN_CMAP = LinearSegmentedColormap.from_list(name="green", colors=["black", "green"])
WATER_CMAP = LinearSegmentedColormap.from_list(name="water", colors=["black", "#0eeded"])
CLOUD_CMAP = LinearSegmentedColormap.from_list(name="water", colors=["black", "white"])
CMR_STAC_URL = "https://cmr.earthdata.nasa.gov/stac/LPCLOUD"
WORKING_DIRECTORY = "."
TARGET_RESOLUTION = 30
COLLECTIONS = ["HLSS30.v2.0", "HLSL30.v2.0"]
COLLECTION_CONCEPT_MAP = {
    "HLSL30.v2.0": "C2021957657-LPCLOUD",
    "HLSS30.v2.0": "C2021957295-LPCLOUD",
}
DEFAULT_RETRIES = 3
DEFAULT_WAIT_SECONDS = 20
DEFAULT_DOWNLOAD_RETRIES = 3
DEFAULT_DOWNLOAD_WAIT_SECONDS = 60
L30_CONCEPT = "C2021957657-LPCLOUD"
S30_CONCEPT = "C2021957295-LPCLOUD"
PAGE_SIZE = 2000
CMR_SEARCH_URL = "https://cmr.earthdata.nasa.gov/search"
CMR_GRANULES_JSON_URL = f"{CMR_SEARCH_URL}/granules.json"
CMR_UMM_JSON_URL = f"{CMR_SEARCH_URL}/granules.umm_json"
DEFAULT_CLIENT_ID = "hls-client"
DEFAULT_CMR_CACHE_TTL_SECONDS = 86400

# Parameterized concurrency defaults (mission-agnostic)
DEFAULT_CONCURRENCY_QUOTA = _env_int("HLS_CONCURRENCY_QUOTA", 30, minimum=1)
DEFAULT_MAX_CONCURRENT_REQUESTS = _env_int("HLS_MAX_CONCURRENT_REQUESTS", 8, minimum=1)
DEFAULT_CROSS_PROCESS_GATE_TIMEOUT_SECONDS = _env_float(
    "HLS_CROSS_PROCESS_GATE_TIMEOUT_SECONDS",
    30.0,
    minimum=0.1,
)
DEFAULT_CROSS_PROCESS_SLOT_TTL_SECONDS = _env_float(
    "HLS_CROSS_PROCESS_SLOT_TTL_SECONDS",
    120.0,
    minimum=5.0,
)
DEFAULT_CROSS_PROCESS_GATE_STRICT = _env_bool("HLS_CROSS_PROCESS_GATE_STRICT", False)
DEFAULT_SESSION_POOL_SIZE = _env_int("HLS_SESSION_POOL_SIZE", 16, minimum=1)

DEFAULT_CMR_BACKOFF_BASE_SECONDS = 1.0
DEFAULT_CMR_BACKOFF_MAX_SECONDS = 30.0
DEFAULT_LOCK_TIMEOUT_SECONDS = _env_float("HLS_LOCK_TIMEOUT_SECONDS", 60.0, minimum=0.1)
DEFAULT_STALE_LOCK_SECONDS = _env_float("HLS_STALE_LOCK_SECONDS", 180.0, minimum=5.0)
DEFAULT_LOCK_STRICT = _env_bool("HLS_LOCK_STRICT", False)
DEFAULT_HLS1_REMOTE = "https://hls.gsfc.nasa.gov/data/v1.4/"
DEFAULT_HLS1_DOWNLOAD_DIRECTORY = "HLS1_download"
