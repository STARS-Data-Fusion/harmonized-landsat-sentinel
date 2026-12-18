from harmonized_landsat_sentinel.constants import (
    DEFAULT_ECOSTRESS_CONNECTION_QUOTA,
    DEFAULT_PUBLIC_CONNECTION_CEILING,
    MAX_APPEAL_CONNECTION_QUOTA,
)
from harmonized_landsat_sentinel.HLS_CMR_query import _build_cache_key, _resolve_concept_ids


def test_three_tier_quota_constants():
    assert DEFAULT_PUBLIC_CONNECTION_CEILING == 30
    assert DEFAULT_ECOSTRESS_CONNECTION_QUOTA == 100
    assert MAX_APPEAL_CONNECTION_QUOTA == 250


def test_resolve_concept_ids_and_cache_key_includes_granule_ids():
    concepts = _resolve_concept_ids(["HLSL30.v2.0"])
    assert concepts == ["C2021957657-LPCLOUD"]
    k1 = _build_cache_key(concepts, "11SPS", "2026-10-26T00:00:00Z", "2026-10-26T23:59:59Z", ["G1"])
    k2 = _build_cache_key(concepts, "11SPS", "2026-10-26T00:00:00Z", "2026-10-26T23:59:59Z", ["G2"])
    assert k1 != k2
