from datetime import date
from os import makedirs
from os.path import dirname, expanduser
from typing import Optional

from .generate_HLS_timeseries import _process_sensor_band


def process_sensor_band(
    sensor: str,
    d: str,
    d_parsed: date,
    band: str,
    tile: str,
    HLS,
    output_directory: str,
    skip_all_nan: bool = False,
) -> Optional[str]:
    """
    Backward-compatible wrapper around generate_HLS_timeseries._process_sensor_band (Issue #45).
    """
    directory = expanduser(output_directory)
    if directory:
        makedirs(directory, exist_ok=True)
    return _process_sensor_band(
        sensor=sensor,
        d=d,
        d_parsed=d_parsed,
        band=band,
        tile=tile,
        HLS=HLS,
        output_directory=output_directory,
        skip_all_nan=skip_all_nan,
    )
