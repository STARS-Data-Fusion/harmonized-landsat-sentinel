"""
Smoke test module for harmonized-landsat-sentinel package.

Provides a top-level test() function to validate package installation
and environment compatibility.
"""

import importlib
import sys


def test() -> bool:
    """
    Run smoke tests to validate package installation and environment compatibility.
    """
    print("=" * 70)
    print("harmonized-landsat-sentinel Package Smoke Test")
    print("=" * 70)
    print()

    all_passed = True

    # Test 1: Python version
    print("[TEST] Python Version Compatibility")
    if sys.version_info < (3, 11):
        print(f"  ✗ FAIL: Python {sys.version_info.major}.{sys.version_info.minor} is below minimum required 3.11")
        all_passed = False
    else:
        print(f"  ✓ PASS: Python {sys.version_info.major}.{sys.version_info.minor}")
    print()

    # Test 2: Main package import & top-level exports
    print("[TEST] Main Package Import & Exports")
    try:
        import harmonized_landsat_sentinel
        assert callable(harmonized_landsat_sentinel.HLS2Connection), "HLS2Connection is not callable"
        assert callable(harmonized_landsat_sentinel.generate_HLS_timeseries), (
            "generate_HLS_timeseries is not callable"
        )
        print("  ✓ PASS: harmonized_landsat_sentinel and top-level exports imported successfully")
    except Exception as e:
        print(f"  ✗ FAIL: Failed to import harmonized_landsat_sentinel exports: {e}")
        all_passed = False
    print()

    # Test 3: Core modules
    print("[TEST] Core Modules Import")
    core_modules = [
        "harmonized_landsat_sentinel.CLI",
        "harmonized_landsat_sentinel.HLS2_connection",
        "harmonized_landsat_sentinel.HLS2_granule",
        "harmonized_landsat_sentinel.HLS2_landsat_granule",
        "harmonized_landsat_sentinel.HLS2_sentinel_granule",
        "harmonized_landsat_sentinel.HLS_CMR_query",
        "harmonized_landsat_sentinel.constants",
        "harmonized_landsat_sentinel.generate_HLS_timeseries",
        "harmonized_landsat_sentinel.login",
    ]
    core_ok = True
    for module_name in core_modules:
        try:
            importlib.import_module(module_name)
            print(f"  ✓ {module_name}")
        except ImportError as e:
            print(f"  ✗ {module_name}: {e}")
            core_ok = False
            all_passed = False
    if core_ok:
        print("  ✓ PASS: All core modules imported")
    else:
        print("  ✗ FAIL: Some core modules failed to import")
    print()

    # Test 4: Critical dependencies
    print("[TEST] Critical Dependencies")
    dependencies = {
        "numpy": "NumPy",
        "pandas": "Pandas",
        "rasterio": "Rasterio",
        "rasters": "Rasters",
        "earthaccess": "earthaccess",
        "sentinel_tiles": "sentinel-tiles",
        "shapely": "Shapely",
    }
    deps_ok = True
    for module_name, display_name in dependencies.items():
        try:
            mod = importlib.import_module(module_name)
            version_str = getattr(mod, "__version__", "unknown")
            print(f"  ✓ {display_name} ({version_str})")
        except ImportError as e:
            print(f"  ✗ {display_name}: {e}")
            deps_ok = False
            all_passed = False
    if deps_ok:
        print("  ✓ PASS: All critical dependencies available")
    else:
        print("  ✗ FAIL: Some dependencies are missing")
    print()

    # Test 5: Entry point
    print("[TEST] Entry Point")
    try:
        from harmonized_landsat_sentinel.CLI import main
        if callable(main):
            print("  ✓ PASS: Main entry point is callable")
        else:
            print("  ✗ FAIL: Main entry point is not callable")
            all_passed = False
    except ImportError as e:
        print(f"  ✗ FAIL: Could not import main entry point: {e}")
        all_passed = False
    print()

    # Test 6: Package metadata
    print("[TEST] Package Metadata")
    try:
        from importlib.metadata import version
        pkg_version = version("harmonized-landsat-sentinel")
        print(f"  ✓ PASS: Package version: {pkg_version}")
    except Exception as e:
        print(f"  ✗ FAIL: Could not access package metadata: {e}")
        all_passed = False
    print()

    print("=" * 70)
    if all_passed:
        print("✓ ALL SMOKE TESTS PASSED")
        print("=" * 70)
        return True
    else:
        print("✗ SOME SMOKE TESTS FAILED")
        print("=" * 70)
        return False


if __name__ == "__main__":
    sys.exit(0 if test() else 1)
