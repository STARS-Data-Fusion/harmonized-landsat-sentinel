import hashlib
import json
import logging
import os
import random
import tempfile
import threading
import time
from datetime import date, datetime
from os.path import abspath, exists, expanduser, join
from typing import Any, List, Optional, Sequence, Union

import earthaccess
import pandas as pd
import requests
from dateutil import parser

try:
    import fcntl
except ImportError:
    fcntl = None

from .constants import *
from .earliest_datetime import earliest_datetime
from .exceptions import *
from .get_CMR_granule_ID import get_CMR_granule_ID
from .latest_datetime import latest_datetime

logger = logging.getLogger(__name__)

_REQUEST_SEMAPHORE = threading.Semaphore(DEFAULT_MAX_CONCURRENT_REQUESTS)
_RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


class _FileLock:
    """Cross-platform advisory file lock for double-checked disk cache writes."""

    def __init__(self, lock_path: str):
        self.lock_path = lock_path
        self._fd = None

    def __enter__(self):
        os.makedirs(os.path.dirname(self.lock_path), exist_ok=True)
        self._fd = open(self.lock_path, "a+")
        if fcntl is not None:
            fcntl.flock(self._fd.fileno(), fcntl.LOCK_EX)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._fd is not None:
            try:
                if fcntl is not None:
                    fcntl.flock(self._fd.fileno(), fcntl.LOCK_UN)
            finally:
                self._fd.close()
                self._fd = None


def _reconstruct_data_granule(item: dict[str, Any]) -> Any:
    """Reconstruct an earthaccess DataGranule (or compatible dict) from UMM-JSON."""
    try:
        from earthaccess.results import DataGranule
        return DataGranule(item)
    except Exception:
        try:
            return earthaccess.search.DataGranule(item)
        except Exception:
            return item


def _normalize_temporal_bound(dt_in: Union[date, datetime, str], is_end: bool) -> str:
    if isinstance(dt_in, datetime):
        return dt_in.strftime("%Y-%m-%dT%H:%M:%SZ")
    bound_dt = latest_datetime(dt_in) if is_end else earliest_datetime(dt_in)
    return bound_dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _build_cache_key(
        concept_ids: Sequence[str],
        tile: str,
        start_temporal: str,
        end_temporal: str) -> str:
    canonical = json.dumps(
        {
            "concept_ids": sorted(list(concept_ids)),
            "tile": str(tile),
            "start": start_temporal,
            "end": end_temporal,
        },
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _read_valid_cache(cache_path: str, ttl_seconds: float) -> Optional[list[dict[str, Any]]]:
    if not exists(cache_path):
        return None
    try:
        if ttl_seconds is not None and ttl_seconds >= 0:
            age = time.time() - os.path.getmtime(cache_path)
            if age > ttl_seconds:
                return None
        with open(cache_path, "r", encoding="utf-8") as f:
            payload = json.load(f)
        if isinstance(payload, dict) and "items" in payload:
            return payload["items"]
        if isinstance(payload, list):
            return payload
    except Exception as e:
        logger.debug(f"Ignoring unreadable CMR cache entry {cache_path}: {e}")
    return None


def _write_cache_atomically(cache_path: str, items: list[dict[str, Any]]) -> None:
    cache_dir = os.path.dirname(cache_path)
    os.makedirs(cache_dir, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".cmr_cache.", suffix=".tmp", dir=cache_dir)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump({"cached_at": time.time(), "items": items}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, cache_path)
    except Exception:
        try:
            if exists(tmp_path):
                os.remove(tmp_path)
        except OSError:
            pass
        raise


def _fetch_cmr_umm_items(
        concept_ids: Sequence[str],
        tile: str,
        start_temporal: str,
        end_temporal: str,
        page_size: int = PAGE_SIZE,
        client_id: str = DEFAULT_CLIENT_ID,
        retries: int = DEFAULT_RETRIES,
        backoff_base: float = DEFAULT_CMR_BACKOFF_BASE_SECONDS,
        backoff_max: float = DEFAULT_CMR_BACKOFF_MAX_SECONDS,
        session: Optional[requests.Session] = None,
        semaphore: Optional[threading.Semaphore] = None) -> list[dict[str, Any]]:
    """
    Query CMR granules.umm_json using CMR-Search-After cursor pagination,
    Client-Id identification, bounded concurrency, and exponential backoff + jitter.
    """
    own_session = session is None
    if own_session:
        session = requests.Session()

    sem = semaphore if semaphore is not None else _REQUEST_SEMAPHORE
    all_items: list[dict[str, Any]] = []
    search_after: Optional[str] = None

    params = [
        ("temporal", f"{start_temporal},{end_temporal}"),
        ("page_size", str(page_size)),
        ("producer_granule_id", f"*.T{tile}.*"),
        ("options[producer_granule_id][pattern]", "true"),
    ]
    for cid in concept_ids:
        params.append(("concept_id[]", cid))

    try:
        while True:
            headers = {
                "Client-Id": client_id,
                "Accept": "application/vnd.nasa.cmr.umm_results+json",
            }
            if search_after is not None:
                headers["CMR-Search-After"] = search_after

            response = None
            last_err: Optional[Exception] = None

            for attempt in range(1, max(1, retries) + 1):
                try:
                    with sem:
                        response = session.get(
                            CMR_UMM_JSON_URL,
                            params=params,
                            headers=headers,
                            timeout=60,
                        )
                    if response.status_code == 200:
                        last_err = None
                        break
                    if response.status_code in _RETRYABLE_STATUS_CODES:
                        last_err = CMRServerUnreachable(
                            f"CMR returned transient HTTP {response.status_code}"
                        )
                    else:
                        raise CMRServerUnreachable(
                            f"CMR returned HTTP {response.status_code}: {response.text[:200]}"
                        )
                except CMRServerUnreachable as e:
                    last_err = e
                    if "transient HTTP" not in str(e):
                        raise
                except Exception as e:
                    last_err = e

                if attempt < max(1, retries):
                    delay = min(backoff_max, backoff_base * (2 ** (attempt - 1)))
                    jitter = random.uniform(0.0, 0.5 * delay)
                    logger.warning(
                        f"CMR query attempt {attempt}/{retries} failed ({last_err}); "
                        f"retrying in {delay + jitter:.2f}s"
                    )
                    time.sleep(delay + jitter)

            if last_err is not None or response is None:
                raise CMRServerUnreachable(last_err)

            payload = response.json()
            items = payload.get("items", [])
            all_items.extend(items)

            next_cursor = response.headers.get("CMR-Search-After")
            if not next_cursor or len(items) == 0:
                break
            search_after = next_cursor

        return all_items
    finally:
        if own_session:
            session.close()


def _items_to_dataframe(items: list[dict[str, Any]]) -> pd.DataFrame:
    granules = [_reconstruct_data_granule(item) for item in items]
    granules = sorted(
        granules,
        key=lambda g: g["umm"]["TemporalExtent"]["RangeDateTime"]["BeginningDateTime"],
    )
    data = [
        {
            "ID": get_CMR_granule_ID(granule),
            "sensor": get_CMR_granule_ID(granule).split(".")[1],
            "tile": get_CMR_granule_ID(granule).split(".")[2][1:],
            "date_UTC": parser.parse(
                granule["umm"]["TemporalExtent"]["RangeDateTime"]["BeginningDateTime"]
            )
            .date()
            .strftime("%Y-%m-%d"),
            "timestamp_str": granule["umm"]["TemporalExtent"]["RangeDateTime"]["BeginningDateTime"],
            "granule": granule,
        }
        for granule in granules
    ]
    return pd.DataFrame(data, columns=["ID", "sensor", "tile", "date_UTC", "timestamp_str", "granule"])


def HLS_CMR_query(
        tile: str,
        start_date: Union[date, str],
        end_date: Union[date, str],
        page_size: int = PAGE_SIZE,
        cache_directory: Optional[str] = None,
        cache_ttl_seconds: float = DEFAULT_CMR_CACHE_TTL_SECONDS,
        client_id: str = DEFAULT_CLIENT_ID,
        retries: int = DEFAULT_RETRIES,
        session: Optional[requests.Session] = None,
        semaphore: Optional[threading.Semaphore] = None) -> pd.DataFrame:
    """Function to search for HLS at tile in date range with optional shared disk caching."""
    concept_ids = [L30_CONCEPT, S30_CONCEPT]
    start_temporal = _normalize_temporal_bound(start_date, is_end=False)
    end_temporal = _normalize_temporal_bound(end_date, is_end=True)

    if cache_directory is not None:
        resolved_cache_dir = abspath(expanduser(cache_directory))
        cache_key = _build_cache_key(concept_ids, tile, start_temporal, end_temporal)
        cache_path = join(resolved_cache_dir, f"{cache_key}.json")
        lock_path = join(resolved_cache_dir, f"{cache_key}.lock")

        # Fast path: lock-free cache lookup
        cached_items = _read_valid_cache(cache_path, cache_ttl_seconds)
        if cached_items is not None:
            logger.debug(f"CMR cache hit for tile {tile} ({start_temporal} -> {end_temporal})")
            return _items_to_dataframe(cached_items)

        # Slow path: double-checked file lock around CMR fetch
        with _FileLock(lock_path):
            cached_items = _read_valid_cache(cache_path, cache_ttl_seconds)
            if cached_items is not None:
                logger.debug(f"CMR cache hit after lock for tile {tile} ({start_temporal} -> {end_temporal})")
                return _items_to_dataframe(cached_items)

            items = _fetch_cmr_umm_items(
                concept_ids=concept_ids,
                tile=tile,
                start_temporal=start_temporal,
                end_temporal=end_temporal,
                page_size=page_size,
                client_id=client_id,
                retries=retries,
                session=session,
                semaphore=semaphore,
            )
            _write_cache_atomically(cache_path, items)
            return _items_to_dataframe(items)

    items = _fetch_cmr_umm_items(
        concept_ids=concept_ids,
        tile=tile,
        start_temporal=start_temporal,
        end_temporal=end_temporal,
        page_size=page_size,
        client_id=client_id,
        retries=retries,
        session=session,
        semaphore=semaphore,
    )
    return _items_to_dataframe(items)
