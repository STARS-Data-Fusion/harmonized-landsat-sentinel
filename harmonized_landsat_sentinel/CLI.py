import sys
from typing import Optional, List
from harmonized_landsat_sentinel import __version__, generate_HLS_timeseries

from .parse_arguments import parse_arguments
from .smoke_test import test as run_smoke_test


def print_version_and_exit() -> None:
    print(f"HLS CLI {__version__}")
    sys.exit(0)


def main(argv: Optional[List[str]] = None) -> None:
    """
    Entry point for the HLS command-line interface.
    Accepts an optional argv list for testing or custom invocation.
    """
    if argv is None:
        argv = sys.argv[1:]

    if len(argv) > 0 and argv[0] == "test":
        success = run_smoke_test()
        sys.exit(0 if success else 1)

    args = parse_arguments(argv)

    if args.version:
        print_version_and_exit()

    # Call the timeseries function with parsed arguments
    generate_HLS_timeseries(
        bands=args.band,
        tiles=args.tile,
        start_date_UTC=args.start,
        end_date_UTC=args.end,
        download_directory=args.directory,
        skip_all_nan=args.skip_all_nan,
    )


if __name__ == "__main__":
    main()
