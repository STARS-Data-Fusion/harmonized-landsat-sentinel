from datetime import date
from os import makedirs
from os.path import expanduser
from typing import List, Optional, Union

from rasters import BBox, RasterGeometry

from .generate_HLS_timeseries import _process_sensor_mosaic


def process_sensor_mosaic(
    sensor: str,
    d: str,
    d_parsed: date,
    band: str,
    tiles: List[str],
    tile_sensor_dates: dict,
    HLS,
    geometry: Union[RasterGeometry, BBox],
    output_directory: str,
    skip_all_nan: bool = False,
) -> Optional[str]:
    """
    Backward-compatible wrapper around generate_HLS_timeseries._process_sensor_mosaic (Issue #45).
    """
    directory = expanduser(output_directory)
    if directory:
        makedirs(directory, exist_ok=True)
    return _process_sensor_mosaic(
        sensor=sensor,
        d=d,
        d_parsed=d_parsed,
        band=band,
        tiles=tiles,
        tile_sensor_dates=tile_sensor_dates,
        HLS=HLS,
        geometry=geometry,
        output_directory=output_directory,
        skip_all_nan=skip_all_nan,
    )
