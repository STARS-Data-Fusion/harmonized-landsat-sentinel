from datetime import datetime
from unittest.mock import patch

from harmonized_landsat_sentinel import HLS2Connection


def test_search_caches_distinct_time_windows_and_whole_days(tmp_path):
    with patch("harmonized_landsat_sentinel.HLS2_connection.login"):
        conn = HLS2Connection(download_directory=str(tmp_path))

    with patch("requests.Session.get") as get:
        get.return_value.status_code = 200
        get.return_value.headers = {}
        get.return_value.json.return_value = {"items": []}

        start = datetime(2026, 10, 26, 18, 15)
        end = datetime(2026, 10, 26, 18, 20)
        conn.search("11SPS", start, end)
        conn.search("11SPS", end, datetime(2026, 10, 26, 18, 25))
        conn.search("11SPS", start, end)  # cache hit
        conn.search("11SPS", "2026-10-26")
        conn.search("11SPS", start)  # no end: same whole day
        conn.search("11SPS", "2026-10-27T01:30:00+02:00", "2026-10-27T00:00:00Z")
        conn.search("11SPS", "20261026T233000", "20261027T000000")  # same UTC window

    assert [dict(call.kwargs["params"])["temporal"] for call in get.call_args_list] == [
        "2026-10-26T18:15:00Z,2026-10-26T18:20:00Z",
        "2026-10-26T18:20:00Z,2026-10-26T18:25:00Z",
        "2026-10-26T00:00:00Z,2026-10-26T23:59:59Z",
        "2026-10-26T23:30:00Z,2026-10-27T00:00:00Z",
    ]
