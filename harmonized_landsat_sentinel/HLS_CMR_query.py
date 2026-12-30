import errno
import hashlib
import json
import logging
import os
import random
import socket
import tempfile
import threading
import time
from datetime import date, datetime
from os.path import abspath, exists, expanduser, join
from typing import Any, Optional, Sequence, Union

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
_THREAD_LOCAL = threading.local()
_RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
_FLOCK_UNSUPPORTED_ERRNOS = {
    getattr(errno, "ENOLCK", 37),
    getattr(errno, "EOPNOTSUPP", 95),
    getattr(errno, "ENOTSUP", 95),
    getattr(errno, "ENOSYS", 38),
}


def _get_pooled_session(pool_size: int = DEFAULT_SESSION_POOL_SIZE) -> requests.Session:
    session = getattr(_THREAD_LOCAL, "session", None)
    if session is None:
        session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=max(1, pool_size),
            pool_maxsize=max(1, pool_size),
        )
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        _THREAD_LOCAL.session = session
    return session


def _pid_alive(pid: Any) -> Optional[bool]:
    if not isinstance(pid, int) or pid <= 0:
        return None
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return None


class _FileLock:
    """
    Cross-platform advisory file lock with timeout-bounded fcntl.flock() and
    owner-aware O_CREAT | O_EXCL fallback for degraded NFS/HPC mounts.
    """

    def __init__(
        self,
        lock_path: str,
        timeout_seconds: float = DEFAULT_LOCK_TIMEOUT_SECONDS,
        stale_seconds: float = DEFAULT_STALE_LOCK_SECONDS,
        strict: bool = DEFAULT_LOCK_STRICT,
    ):
        self.lock_path = lock_path
        self.timeout_seconds = max(0.05, float(timeout_seconds))
        self.stale_seconds = max(1.0, float(stale_seconds))
        self.strict = bool(strict)
        self._fd = None
        self._excl_path: Optional[str] = None
        self._token: str = f"{os.getpid()}:{socket.gethostname()}:{threading.get_ident()}:{time.monotonic_ns()}"

    def _try_evict_stale_excl(self, excl_path: str) -> bool:
        try:
            st = os.stat(excl_path)
        except OSError:
            return False
        age = time.time() - st.st_mtime
        expired = age > self.stale_seconds
        owner_dead = False
        if not expired and age > 5.0:
            try:
                with open(excl_path, "r", encoding="utf-8") as f:
                    meta = json.load(f)
                if isinstance(meta, dict) and meta.get("host") == socket.gethostname():
                    if _pid_alive(meta.get("pid")) is False:
                        owner_dead = True
            except Exception:
                pass
        if not (expired or owner_dead):
            return False
        quarantine_path = f"{excl_path}.stale.{os.getpid()}.{time.monotonic_ns()}"
        try:
            os.replace(excl_path, quarantine_path)
            os.remove(quarantine_path)
            reason = "dead owner PID" if owner_dead else f"{age:.1f}s old"
            logger.warning(f"Evicted stale lockfile ({reason}): {excl_path}")
            return True
        except OSError:
            try:
                if exists(quarantine_path):
                    os.remove(quarantine_path)
            except OSError:
                pass
            return False

    def _acquire_excl_lock(self, excl_path: str, deadline: float) -> bool:
        payload = json.dumps(
            {
                "pid": os.getpid(),
                "tid": threading.get_ident(),
                "host": socket.gethostname(),
                "token": self._token,
                "ts": time.time(),
            }
        ).encode("utf-8")

        while True:
            try:
                fd = os.open(excl_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o666)
                try:
                    os.write(fd, payload)
                finally:
                    os.close(fd)
                self._excl_path = excl_path
                return True
            except FileExistsError:
                if self._try_evict_stale_excl(excl_path):
                    continue
                if time.monotonic() >= deadline:
                    return False
                time.sleep(random.uniform(0.01, 0.08))
            except OSError as e:
                logger.debug(f"Exclusive lock creation error for {excl_path}: {e}")
                return False

    def __enter__(self):
        parent = os.path.dirname(self.lock_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        deadline = time.monotonic() + self.timeout_seconds
        excl_path = f"{self.lock_path}.excl"

        if fcntl is not None:
            self._fd = open(self.lock_path, "a+")
            while True:
                try:
                    fcntl.flock(self._fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    return self
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        msg = f"Timed out waiting for flock on {self.lock_path}"
                        if self.strict:
                            self._fd.close()
                            self._fd = None
                            raise TimeoutError(msg)
                        logger.warning(f"{msg}; falling back to O_EXCL lock")
                        self._fd.close()
                        self._fd = None
                        break
                    time.sleep(random.uniform(0.01, 0.05))
                except OSError as e:
                    self._fd.close()
                    self._fd = None
                    if e.errno in _FLOCK_UNSUPPORTED_ERRNOS:
                        logger.warning(
                            f"flock unsupported on {self.lock_path} (errno={e.errno}); "
                            f"falling back to O_EXCL lock"
                        )
                    else:
                        logger.warning(
                            f"flock failed on {self.lock_path} ({e}); falling back to O_EXCL lock"
                        )
                    break

        if not self._acquire_excl_lock(excl_path, deadline):
            msg = f"Lock contention timeout on {self.lock_path}"
            if self.strict:
                raise TimeoutError(msg)
            logger.warning(f"{msg}; proceeding with degraded contention fallback")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._fd is not None:
            try:
                if fcntl is not None:
                    fcntl.flock(self._fd.fileno(), fcntl.LOCK_UN)
            finally:
                self._fd.close()
                self._fd = None
        if self._excl_path is not None:
            try:
                owned = True
                try:
                    with open(self._excl_path, "r", encoding="utf-8") as f:
                        meta = json.load(f)
                    if isinstance(meta, dict) and "token" in meta:
                        owned = meta.get("token") == self._token
                except Exception:
                    owned = True
                if owned and exists(self._excl_path):
                    os.remove(self._excl_path)
            except OSError:
                pass
            finally:
                self._excl_path = None


class _CrossProcessConcurrencyGate:
    """
    File-slot lease gate bounding aggregate in-flight CMR requests across OS processes
    according to a caller-supplied concurrency_quota.
    """

    def __init__(
        self,
        gate_directory: Optional[str],
        concurrency_quota: int = DEFAULT_CONCURRENCY_QUOTA,
        timeout_seconds: float = DEFAULT_CROSS_PROCESS_GATE_TIMEOUT_SECONDS,
        slot_ttl_seconds: float = DEFAULT_CROSS_PROCESS_SLOT_TTL_SECONDS,
        strict: bool = DEFAULT_CROSS_PROCESS_GATE_STRICT,
    ):
        self.gate_directory = abspath(expanduser(gate_directory)) if gate_directory else None
        self.concurrency_quota = max(1, int(concurrency_quota))
        self.timeout_seconds = max(0.01, float(timeout_seconds))
        self.slot_ttl_seconds = max(5.0, float(slot_ttl_seconds))
        self.strict = bool(strict)
        self._slot_path: Optional[str] = None
        self._token: str = f"{os.getpid()}:{threading.get_ident()}:{time.monotonic_ns()}"

    def _evict_stale_slots(self, slots_dir: str) -> None:
        if not exists(slots_dir):
            return
        now = time.time()
        try:
            for name in os.listdir(slots_dir):
                if not (name.startswith("slot_") and name.endswith(".lease")):
                    continue
                path = join(slots_dir, name)
                try:
                    st = os.stat(path)
                    age = now - st.st_mtime
                    owner_dead = False
                    if age > 5.0:
                        try:
                            with open(path, "r", encoding="utf-8") as f:
                                meta = json.load(f)
                            if isinstance(meta, dict) and meta.get("host") == socket.gethostname():
                                if _pid_alive(meta.get("pid")) is False:
                                    owner_dead = True
                        except Exception:
                            pass
                    if age > self.slot_ttl_seconds or owner_dead:
                        os.remove(path)
                except OSError:
                    pass
        except OSError:
            pass

    def __enter__(self):
        if not self.gate_directory:
            return self
        slots_dir = join(self.gate_directory, ".cmr_slots")
        os.makedirs(slots_dir, exist_ok=True)
        deadline = time.monotonic() + self.timeout_seconds
        payload = json.dumps(
            {
                "pid": os.getpid(),
                "host": socket.gethostname(),
                "token": self._token,
                "ts": time.time(),
            }
        ).encode("utf-8")

        while True:
            self._evict_stale_slots(slots_dir)
            for slot_idx in range(self.concurrency_quota):
                candidate = join(slots_dir, f"slot_{slot_idx:03d}.lease")
                try:
                    fd = os.open(candidate, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o666)
                    try:
                        os.write(fd, payload)
                    finally:
                        os.close(fd)
                    self._slot_path = candidate
                    return self
                except FileExistsError:
                    continue
                except OSError:
                    return self
            if time.monotonic() >= deadline:
                msg = (
                    f"Cross-process CMR gate timed out after {self.timeout_seconds:.2f}s "
                    f"(concurrency_quota={self.concurrency_quota})"
                )
                if self.strict:
                    raise TimeoutError(msg)
                logger.warning(f"{msg}; proceeding with jittered backoff")
                time.sleep(random.uniform(0.05, 0.25))
                return self
            time.sleep(min(0.02, max(0.005, self.timeout_seconds / 10.0)))

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._slot_path is not None:
            try:
                owned = True
                try:
                    with open(self._slot_path, "r", encoding="utf-8") as f:
                        meta = json.load(f)
                    if isinstance(meta, dict) and "token" in meta:
                        owned = meta.get("token") == self._token
                except Exception:
                    owned = True
                if owned and exists(self._slot_path):
                    os.remove(self._slot_path)
            except OSError:
                pass
            finally:
                self._slot_path = None


def _reconstruct_data_granule(item: dict[str, Any]) -> Any:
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


def _resolve_concept_ids(collections: Optional[Sequence[str]] = None) -> list[str]:
    if not collections:
        return [L30_CONCEPT, S30_CONCEPT]
    concepts: list[str] = []
    for col in collections:
        mapped = COLLECTION_CONCEPT_MAP.get(col, col)
        if mapped not in concepts:
            concepts.append(mapped)
    return concepts or [L30_CONCEPT, S30_CONCEPT]


def _build_cache_key(
        concept_ids: Sequence[str],
        tile: str,
        start_temporal: str,
        end_temporal: str,
        granule_ids: Optional[Sequence[str]] = None) -> str:
    canonical = json.dumps(
        {
            "concept_ids": sorted(list(concept_ids)),
            "tile": str(tile),
            "start": start_temporal,
            "end": end_temporal,
            "granule_ids": sorted(list(granule_ids)) if granule_ids else [],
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
        semaphore: Optional[threading.Semaphore] = None,
        granule_ids: Optional[Sequence[str]] = None,
        cross_process_gate: Optional[_CrossProcessConcurrencyGate] = None) -> list[dict[str, Any]]:
    active_session = session if session is not None else _get_pooled_session()
    sem = semaphore if semaphore is not None else _REQUEST_SEMAPHORE
    gate = cross_process_gate if cross_process_gate is not None else _CrossProcessConcurrencyGate(None)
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
    if granule_ids:
        for gid in granule_ids:
            params.append(("readable_granule_name[]", gid))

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
                with gate, sem:
                    response = active_session.get(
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
        semaphore: Optional[threading.Semaphore] = None,
        collections: Optional[Sequence[str]] = None,
        granule_ids: Optional[Sequence[str]] = None,
        concurrency_quota: int = DEFAULT_CONCURRENCY_QUOTA,
        enable_cross_process_gate: bool = True,
        strict_gate: bool = DEFAULT_CROSS_PROCESS_GATE_STRICT) -> pd.DataFrame:
    concept_ids = _resolve_concept_ids(collections)
    start_temporal = _normalize_temporal_bound(start_date, is_end=False)
    end_temporal = _normalize_temporal_bound(end_date, is_end=True)
    gate_dir = cache_directory if enable_cross_process_gate else None
    gate = _CrossProcessConcurrencyGate(
        gate_directory=gate_dir,
        concurrency_quota=concurrency_quota,
        strict=strict_gate,
    )

    if cache_directory is not None:
        resolved_cache_dir = abspath(expanduser(cache_directory))
        cache_key = _build_cache_key(concept_ids, tile, start_temporal, end_temporal, granule_ids)
        cache_path = join(resolved_cache_dir, f"{cache_key}.json")
        lock_path = join(resolved_cache_dir, f"{cache_key}.lock")

        cached_items = _read_valid_cache(cache_path, cache_ttl_seconds)
        if cached_items is not None:
            return _items_to_dataframe(cached_items)

        with _FileLock(lock_path):
            cached_items = _read_valid_cache(cache_path, cache_ttl_seconds)
            if cached_items is not None:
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
                granule_ids=granule_ids,
                cross_process_gate=gate,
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
        granule_ids=granule_ids,
        cross_process_gate=gate,
    )
    return _items_to_dataframe(items)
