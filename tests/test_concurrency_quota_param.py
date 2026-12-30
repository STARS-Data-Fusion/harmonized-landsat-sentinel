from unittest.mock import patch
import pandas as pd
import pytest

from harmonized_landsat_sentinel.constants import DEFAULT_CONCURRENCY_QUOTA
from harmonized_landsat_sentinel.HLS2_connection import HLS2Connection
from harmonized_landsat_sentinel.HLS_CMR_query import (
    _build_cache_key,
    _CrossProcessConcurrencyGate,
    _resolve_concept_ids,
)


def test_default_concurrency_quota_is_parameterized_int():
    assert isinstance(DEFAULT_CONCURRENCY_QUOTA, int)
    assert DEFAULT_CONCURRENCY_QUOTA >= 1


def test_gate_uses_concurrency_quota(tmp_path):
    gate = _CrossProcessConcurrencyGate(str(tmp_path), concurrency_quota=5)
    assert gate.concurrency_quota == 5
    with gate:
        slots = list((tmp_path / ".cmr_slots").glob("slot_*.lease"))
        assert len(slots) == 1


def test_gate_strict_timeout_raises(tmp_path):
    slots_dir = tmp_path / ".cmr_slots"
    slots_dir.mkdir(parents=True)
    (slots_dir / "slot_000.lease").write_text("{}")

    gate = _CrossProcessConcurrencyGate(
        str(tmp_path),
        concurrency_quota=1,
        timeout_seconds=0.1,
        strict=True,
    )
    with pytest.raises(TimeoutError):
        with gate:
            pass


def test_resolve_concept_ids_and_cache_key_includes_granule_ids():
    concepts = _resolve_concept_ids(["HLSL30.v2.0"])
    assert concepts == ["C2021957657-LPCLOUD"]
    k1 = _build_cache_key(concepts, "11SPS", "2026-10-26T00:00:00Z", "2026-10-26T23:59:59Z", ["G1"])
    k2 = _build_cache_key(concepts, "11SPS", "2026-10-26T00:00:00Z", "2026-10-26T23:59:59Z", ["G2"])
    assert k1 != k2


def test_connection_search_forwards_filters_and_quota(tmp_path):
    with patch("harmonized_landsat_sentinel.HLS2_connection.login", return_value=object()):
        conn = HLS2Connection(
            working_directory=str(tmp_path / "work"),
            download_directory=str(tmp_path / "downloads"),
        )

    captured = {}

    def fake_query(**kwargs):
        captured.update(kwargs)
        return pd.DataFrame(columns=["ID", "sensor", "tile", "date_UTC", "timestamp_str", "granule"])

    with patch("harmonized_landsat_sentinel.HLS2_connection.HLS_CMR_query", side_effect=fake_query):
        conn.search(
            tile="11SPS",
            start_UTC="2026-10-26",
            end_UTC="2026-10-26",
            collections=["HLSL30.v2.0"],
            IDs=["HLS.L30.T11SPS.2026299T181626.v2.0"],
            concurrency_quota=64,
            enable_cross_process_gate=False,
        )

    assert captured["collections"] == ["HLSL30.v2.0"]
    assert captured["granule_ids"] == ["HLS.L30.T11SPS.2026299T181626.v2.0"]
    assert captured["concurrency_quota"] == 64
    assert captured["enable_cross_process_gate"] is False
