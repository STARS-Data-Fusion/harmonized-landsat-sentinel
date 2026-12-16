import glob
import json
import os
import threading
from datetime import date
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from harmonized_landsat_sentinel import HLS2Connection, generate_HLS_timeseries
from harmonized_landsat_sentinel import harmonized_landsat_sentinel as hls_compat
from harmonized_landsat_sentinel.HLS_CMR_query import HLS_CMR_query
from harmonized_landsat_sentinel.constants import DEFAULT_CLIENT_ID


def _sample_umm_item(native_id: str, beginning_dt: str) -> dict:
    return {
        "meta": {"native-id": native_id},
        "umm": {
            "TemporalExtent": {
                "RangeDateTime": {
                    "BeginningDateTime": beginning_dt,
                }
            }
        },
    }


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
    """Issue #42: Concurrent workers querying identical parameters share .cmr_cache."""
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
