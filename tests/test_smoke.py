from harmonized_landsat_sentinel.smoke_test import test as run_smoke_test


def test_package_smoke():
    assert run_smoke_test() is True
