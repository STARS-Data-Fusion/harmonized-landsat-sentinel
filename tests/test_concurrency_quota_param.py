from harmonized_landsat_sentinel.constants import DEFAULT_CONCURRENCY_QUOTA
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


def test_resolve_concept_ids_and_cache_key_includes_granule_ids():
    concepts = _resolve_concept_ids(["HLSL30.v2.0"])
    assert concepts == ["C2021957657-LPCLOUD"]
    k1 = _build_cache_key(concepts, "11SPS", "2026-10-26T00:00:00Z", "2026-10-26T23:59:59Z", ["G1"])
    k2 = _build_cache_key(concepts, "11SPS", "2026-10-26T00:00:00Z", "2026-10-26T23:59:59Z", ["G2"])
    assert k1 != k2
