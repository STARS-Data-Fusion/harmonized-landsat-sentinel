import errno
import glob
import json
import multiprocessing
import os
import threading
import time
from datetime import date
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest
import rasterio
from rasterio.transform import from_origin
import rasters as rt

from harmonized_landsat_sentinel import HLS2Connection, generate_HLS_timeseries
from harmonized_landsat_sentinel import harmonized_landsat_sentinel as hls_compat
from harmonized_landsat_sentinel.HLS_CMR_query import (
    HLS_CMR_query,
    _FileLock,
    _items_to_dataframe,
)
from harmonized_landsat_sentinel.constants import DEFAULT_CLIENT_ID


def _sample_umm_item(native_id: str, beginning_dt: str) -> dict:
    base_url = f"https://data.lpdaac.earthdatacloud.nasa.gov/lp-prod-protected/HLSS30.020/{native_id}/{native_id}"
    s3_url = f"s3://lp-prod-protected/HLSS30.020/{native_id}/{native_id}"
    return {
        "meta": {
            "native-id": native_id,
            "concept-id": "G1234567890-LPCLOUD",
            "provider-id": "LPCLOUD",
        },
        "umm": {
            "TemporalExtent": {
                "RangeDateTime": {
                    "BeginningDateTime": beginning_dt,
                }
            },
            "RelatedUrls": [
                {"URL": f"{base_url}.B02.tif", "Type": "GET DATA"},
                {"URL": f"{base_url}.B03.tif", "Type": "GET DATA"},
                {"URL": f"{base_url}.B04.tif", "Type": "GET DATA"},
                {"URL": f"{base_url}.Fmask.tif", "Type": "GET DATA"},
                {"URL": f"{s3_url}.B02.tif", "Type": "GET DATA VIA DIRECT ACCESS"},
            ],
        },
    }


def _write_test_geotiff(path: str, array: np.ndarray, dtype: str = "int16") -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    transform = from_origin(500000.0, 4000000.0, 30.0, 30.0)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=array.shape[0],
        width=array.shape[1],
        count=1,
        dtype=dtype,
        crs="EPSG:32611",
        transform=transform,
    ) as dst:
        dst.write(array.astype(dtype), 1)


def _mp_cache_worker(cache_dir: str, out_queue) -> None:
    def fake_fetch(**kwargs):
        time.sleep(0.05)
        return [
            _sample_umm_item(
                "HLS.S30.T11SPS.2026299T182439.v2.0",
                "2026-10-26T18:24:39.000Z",
            )
        ]

    with patch("harmonized_landsat_sentinel.HLS_CMR_query._fetch_cmr_umm_items", side_effect=fake_fetch) as mocked:
        df = HLS_CMR_query(
            tile="11SPS",
            start_date="2026-10-26",
            end_date="2026-10-26",
            cache_directory=cache_dir,
            cache_ttl_seconds=3600,
        )
        out_queue.put((mocked.call_count, list(df["ID"])))


def test_init_does_not_perform_recursive_glob_walk(tmp_path):
    """Issue #41: HLS2Connection.__init__ must not run recursive glob scans."""
    downloads = tmp_path / "downloads"
    for idx in range(5):
        day_dir = downloads / f"2026.10.0{idx + 1}"
        day_dir.mkdir(parents=True)
        (day_dir / "stale.tmp").write_text("leftover")

    with (
        patch("harmonized_landsat_sentinel.HLS2_connection.login", return_value=MagicMock()),
        patch.object(glob, "glob", side_effect=AssertionError("glob.glob should not be called on init")),
    ):
        conn = HLS2Connection(
            working_directory=str(tmp_path / "work"),
            download_directory=str(downloads),
        )

    assert conn.download_directory == str(downloads)


def test_download_cleans_only_target_directory_temp_files(tmp_path):
    """Issue #41: Only temp files in target_directory are cleaned during download."""
    downloads = tmp_path / "downloads"
    other_dir = downloads / "2026.10.01"
    other_dir.mkdir(parents=True)
    unrelated_tmp = other_dir / "keep_me.tmp"
    unrelated_tmp.write_text("untouched")

    with patch("harmonized_landsat_sentinel.HLS2_connection.login", return_value=MagicMock()):
        conn = HLS2Connection(
            working_directory=str(tmp_path / "work"),
            download_directory=str(downloads),
        )

    granule = {"meta": {"native-id": "HLS.S30.T11SPS.2026299T182439.v2.0"}}
    target_dir = conn.sentinel_directory(granule, date_UTC=date(2026, 10, 26))
    os.makedirs(target_dir, exist_ok=True)
    stale_target_tmp = os.path.join(target_dir, "old.tmp")
    with open(stale_target_tmp, "w") as f:
        f.write("stale")

    with patch("earthaccess.download", return_value=[]):
        conn._download_granule_atomically(granule, target_dir)

    assert not os.path.exists(stale_target_tmp)
    assert unrelated_tmp.exists()


def test_double_checked_granule_download_lock_skips_redundant_downloads(tmp_path):
    """A priori hardening: concurrent workers targeting the same granule directory download only once."""
    native_id = "HLS.S30.T11SPS.2026299T182439.v2.0"
    granule = {
        "meta": {"native-id": native_id},
        "umm": {
            "RelatedUrls": [
                {"URL": f"https://example.org/{native_id}.B02.tif", "Type": "GET DATA"},
            ]
        },
    }

    with patch("harmonized_landsat_sentinel.HLS2_connection.login", return_value=MagicMock()):
        conn = HLS2Connection(
            working_directory=str(tmp_path / "work"),
            download_directory=str(tmp_path / "downloads"),
        )

    target_dir = conn.sentinel_directory(granule, date_UTC=date(2026, 10, 26))
    download_calls = 0
    call_lock = threading.Lock()

    def slow_download(_granule, staging_dir):
        nonlocal download_calls
        with call_lock:
            download_calls += 1
        time.sleep(0.05)
        staged = os.path.join(staging_dir, f"{native_id}.B02.tif")
        _write_test_geotiff(staged, np.full((8, 8), 1000, dtype=np.int16))
        return [staged]

    with patch("earthaccess.download", side_effect=slow_download):
        threads = [
            threading.Thread(target=conn._download_granule_atomically, args=(granule, target_dir))
            for _ in range(4)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    assert download_calls == 1
    assert os.path.exists(os.path.join(target_dir, f"{native_id}.B02.tif"))


def test_file_lock_falls_back_on_unsupported_flock_and_evicts_stale_locks(tmp_path):
    """A priori hardening: _FileLock falls back to O_CREAT|O_EXCL when flock fails (NFS) and evicts stale locks."""
    lock_file = str(tmp_path / "cache.lock")
    stale_excl = f"{lock_file}.excl"
    with open(stale_excl, "w") as f:
        f.write("stale")
    old_time = time.time() - 600
    os.utime(stale_excl, (old_time, old_time))

    with patch("harmonized_landsat_sentinel.HLS_CMR_query.fcntl.flock", side_effect=OSError(errno.ENOLCK, "No locks available")):
        with _FileLock(lock_file, timeout_seconds=1.0, stale_seconds=60.0):
            assert os.path.exists(stale_excl)
        assert not os.path.exists(stale_excl)


def test_reconstructed_data_granule_data_links_contract():
    """A priori hardening: reconstructed DataGranule exposes expected HTTPS/S3 data_links()."""
    native_id = "HLS.S30.T11SPS.2026299T182439.v2.0"
    item = _sample_umm_item(native_id, "2026-10-26T18:24:39.000Z")
    df = _items_to_dataframe([item])
    granule = df.iloc[0]["granule"]

    https_links = granule.data_links(access="external")
    assert any(link.endswith(f"{native_id}.B02.tif") for link in https_links)
    assert any(link.endswith(f"{native_id}.Fmask.tif") for link in https_links)


def test_cmr_search_after_pagination_client_id_and_backoff():
    """Issue #43: Verify CMR-Search-After pagination, Client-Id header, and 429/503 backoff."""
    calls = []

    class FakeResponse:
        def __init__(self, status_code, payload=None, headers=None, text=""):
            self.status_code = status_code
            self._payload = payload or {}
            self.headers = headers or {}
            self.text = text

        def json(self):
            return self._payload

    responses = [
        FakeResponse(429, text="Rate limited"),
        FakeResponse(
            200,
            payload={
                "items": [
                    _sample_umm_item(
                        "HLS.S30.T11SPS.2026299T182439.v2.0",
                        "2026-10-26T18:24:39.000Z",
                    )
                ]
            },
            headers={"CMR-Search-After": "cursor-page-2"},
        ),
        FakeResponse(
            200,
            payload={
                "items": [
                    _sample_umm_item(
                        "HLS.L30.T11SPS.2026298T181626.v2.0",
                        "2026-10-25T18:16:26.000Z",
                    )
                ]
            },
            headers={},
        ),
    ]

    def fake_get(url, params=None, headers=None, timeout=60):
        calls.append({"url": url, "params": params, "headers": dict(headers or {})})
        return responses.pop(0)

    mock_session = MagicMock()
    mock_session.get.side_effect = fake_get

    with patch("harmonized_landsat_sentinel.HLS_CMR_query.time.sleep") as mock_sleep:
        df = HLS_CMR_query(
            tile="11SPS",
            start_date="2026-10-25",
            end_date="2026-10-26",
            retries=3,
            session=mock_session,
        )

    assert len(calls) == 3
    assert mock_sleep.call_count == 1
    assert calls[0]["headers"]["Client-Id"] == DEFAULT_CLIENT_ID
    assert "CMR-Search-After" not in calls[0]["headers"]
    assert calls[2]["headers"]["CMR-Search-After"] == "cursor-page-2"
    assert list(df["ID"]) == [
        "HLS.L30.T11SPS.2026298T181626.v2.0",
        "HLS.S30.T11SPS.2026299T182439.v2.0",
    ]


def test_shared_cmr_disk_cache_deduplicates_concurrent_queries(tmp_path):
    """Issue #42: Concurrent threads querying identical parameters share .cmr_cache."""
    cache_dir = str(tmp_path / ".cmr_cache")
    network_calls = 0
    counter_lock = threading.Lock()

    def slow_fetch(**kwargs):
        nonlocal network_calls
        with counter_lock:
            network_calls += 1
        return [
            _sample_umm_item(
                "HLS.S30.T11SPS.2026299T182439.v2.0",
                "2026-10-26T18:24:39.000Z",
            )
        ]

    results = []

    def worker():
        df = HLS_CMR_query(
            tile="11SPS",
            start_date="2026-10-26",
            end_date="2026-10-26",
            cache_directory=cache_dir,
            cache_ttl_seconds=3600,
        )
        results.append(df)

    with patch("harmonized_landsat_sentinel.HLS_CMR_query._fetch_cmr_umm_items", side_effect=slow_fetch):
        threads = [threading.Thread(target=worker) for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    assert network_calls == 1
    assert len(results) == 6
    for df in results:
        assert list(df["ID"]) == ["HLS.S30.T11SPS.2026299T182439.v2.0"]

    cache_files = [f for f in os.listdir(cache_dir) if f.endswith(".json")]
    assert len(cache_files) == 1


def test_shared_cmr_disk_cache_across_os_processes(tmp_path):
    """A priori hardening: separate OS processes serialize via .cmr_cache lock and execute only 1 fetch."""
    cache_dir = str(tmp_path / ".cmr_cache")
    ctx = multiprocessing.get_context("spawn")
    out_queue = ctx.Queue()
    procs = [ctx.Process(target=_mp_cache_worker, args=(cache_dir, out_queue)) for _ in range(4)]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=30)
        assert p.exitcode == 0

    results = [out_queue.get() for _ in range(4)]
    total_network_calls = sum(r[0] for r in results)
    assert total_network_calls == 1
    for _, ids in results:
        assert ids == ["HLS.S30.T11SPS.2026299T182439.v2.0"]


def test_golden_granule_ndvi_output_invariance(tmp_path):
    """A priori hardening: synthetic S30 + L30 granules produce exact BuildID 0700 NDVI output."""
    tile = "11SPS"
    obs_date = date(2026, 10, 26)
    s30_id = "HLS.S30.T11SPS.2026299T182439.v2.0"
    l30_id = "HLS.L30.T11SPS.2026299T181626.v2.0"
    s30_meta = _sample_umm_item(s30_id, "2026-10-26T18:24:39.000Z")
    l30_meta = _sample_umm_item(l30_id, "2026-10-26T18:16:26.000Z")

    with patch("harmonized_landsat_sentinel.HLS2_connection.login", return_value=MagicMock()):
        conn = HLS2Connection(
            working_directory=str(tmp_path / "work"),
            download_directory=str(tmp_path / "downloads"),
        )

    s30_dir = conn.sentinel_directory(s30_meta, date_UTC=obs_date)
    l30_dir = conn.landsat_directory(l30_meta, tile=tile, date_UTC=obs_date)

    # Pixel (0,0): valid clear pixel; Pixel (0,1): cloud masked (Fmask bit 1 = 2);
    # Pixel (1,0): fill value (-1000); Pixel (1,1): valid clear pixel
    fmask = np.array([[0, 2], [0, 0]], dtype=np.uint8)
    s30_red = np.array([[1000, 1000], [-1000, 2000]], dtype=np.int16)
    s30_nir = np.array([[3000, 3000], [-1000, 6000]], dtype=np.int16)
    l30_red = np.array([[2000, 2000], [-1000, 1000]], dtype=np.int16)
    l30_nir = np.array([[6000, 6000], [-1000, 3000]], dtype=np.int16)

    _write_test_geotiff(os.path.join(s30_dir, f"{s30_id}.Fmask.tif"), fmask, dtype="uint8")
    _write_test_geotiff(os.path.join(s30_dir, f"{s30_id}.B04.tif"), s30_red, dtype="int16")
    _write_test_geotiff(os.path.join(s30_dir, f"{s30_id}.B8A.tif"), s30_nir, dtype="int16")

    _write_test_geotiff(os.path.join(l30_dir, f"{l30_id}.Fmask.tif"), fmask, dtype="uint8")
    _write_test_geotiff(os.path.join(l30_dir, f"{l30_id}.B04.tif"), l30_red, dtype="int16")
    _write_test_geotiff(os.path.join(l30_dir, f"{l30_id}.B05.tif"), l30_nir, dtype="int16")

    with (
        patch.object(conn, "sentinel_granule", return_value=s30_meta),
        patch.object(conn, "landsat_granule", return_value=l30_meta),
        patch("earthaccess.download", return_value=[]),
    ):
        ndvi = conn.NDVI(tile=tile, date_UTC=obs_date)

    # Expected NDVI: (0.3 - 0.1)/(0.3 + 0.1) = 0.5 on both S30 and L30
    expected = np.array([[0.5, np.nan], [np.nan, 0.5]], dtype=np.float32)
    assert isinstance(ndvi, rt.Raster)
    assert np.allclose(np.asarray(ndvi), expected, equal_nan=True)


def test_generate_hls_timeseries_defaults_output_directory(tmp_path):
    """Issue #44: Omitting both download_directory and output_directory must not raise TypeError."""
    mock_hls = MagicMock()
    mock_hls.download_directory = str(tmp_path / "default_hls2")
    mock_hls.listing.return_value = pd.DataFrame(
        columns=["date_UTC", "tile", "sentinel", "landsat"]
    )

    with patch("harmonized_landsat_sentinel.HLS2_connection.HLS2Connection", return_value=mock_hls):
        outputs = generate_HLS_timeseries(
            bands=["NDVI"],
            tiles=["11SPS"],
            start_date_UTC="2026-10-26",
            end_date_UTC="2026-10-26",
            download_directory=None,
            output_directory=None,
        )

    assert outputs == []
    mock_hls.listing.assert_called_once()


def test_backward_compatible_module_reexports():
    """Issue #45 / #26: Legacy harmonized_landsat_sentinel module attributes remain intact."""
    assert hls_compat.HLS2Connection is HLS2Connection
    assert callable(hls_compat.generate_HLS_timeseries)
    assert callable(hls_compat.granule_id)
    assert callable(hls_compat._validate_geotiff)
