# Import type hints for function annotations
from typing import Optional, Union, List
# Import path manipulation utilities for joining paths and expanding user home directory
from os.path import join, expanduser
# Import makedirs for creating directories
from os import makedirs
# Import logging module for tracking execution and debugging
import logging
# Import NumPy for NaN checks before writing output rasters
import numpy as np
# Import date and datetime classes for handling temporal data
from datetime import date, datetime
# Import parser for flexible date string parsing
from dateutil import parser
# Import sentinel_tiles for mapping geometries to Sentinel-2 tile identifiers
from sentinel_tiles import sentinel_tiles
# Import RasterGeometry, BBox, and RasterGrid classes for handling geospatial operations
from rasters import RasterGeometry, BBox, RasterGrid
# Import rasters module with alias for mosaic operations
import rasters as rt
from .constants import HLS2_DOWNLOAD_DIRECTORY

# Define the default list of spectral bands to retrieve from HLS data
# Includes bands available on both S30 (Sentinel-2) and L30 (Landsat-8) as well as sensor-specific bands
BANDS = [
    "red",              # Red band (visible spectrum, both sensors)
    "green",            # Green band (visible spectrum, both sensors)
    "blue",             # Blue band (visible spectrum, both sensors)
    "coastal_aerosol",  # Coastal/aerosol band (both sensors)
    "NIR",              # Near-Infrared band (both sensors, useful for vegetation analysis)
    "rededge1",         # Red edge 1 band (S30 only, useful for vegetation stress detection)
    "rededge2",         # Red edge 2 band (S30 only)
    "rededge3",         # Red edge 3 band (S30 only)
    "NIR_broad",        # Broad NIR band (S30 only)
    "SWIR1",            # Shortwave Infrared 1 (both sensors, useful for moisture and soil analysis)
    "SWIR2",            # Shortwave Infrared 2 (both sensors, useful for geology and burn detection)
    "water_vapor",      # Water vapor band (S30 only)
    "cirrus",           # Cirrus band (both sensors)
]

# Create a logger instance for this module to track execution progress
logger = logging.getLogger(__name__)


def _is_all_nan_image(image) -> bool:
    """
    Return True when image pixel values are entirely NaN.

    If pixel extraction fails for any reason, return False so writing behavior
    remains backward compatible.
    """
    try:
        image_array = np.asarray(image)
    except Exception as e:
        logger.debug(f"Unable to inspect raster values for NaN-only check: {e}")
        return False

    if image_array.size == 0:
        return True

    try:
        return bool(np.isnan(image_array).all())
    except Exception as e:
        logger.debug(f"NaN-only check failed for raster: {e}")
        return False


def _write_geotiff_if_valid(image, filename: str, skip_all_nan: bool = False) -> Optional[str]:
    """
    Write a raster to GeoTIFF, optionally skipping all-NaN images.

    Returns:
        Optional[str]: The filename if written, else None.
    """
    if skip_all_nan and _is_all_nan_image(image):
        logger.info(f"skipping all-NaN image: {filename}")
        return None

    logger.info(f"writing image to {filename}")
    image.to_geotiff(expanduser(filename))
    return filename


def _process_sensor_band(
    sensor: str,
    d: str,
    d_parsed: date,
    band: str,
    tile: str,
    HLS,
    output_directory: str,
    skip_all_nan: bool = False
) -> Optional[str]:
    """
    Helper to extract and save a single band for a specific sensor.
    """
    logger.info(f"extracting band {band} for {sensor} tile {tile} on date {d_parsed}")

    try:
        if sensor == "S30":
            granule = HLS.sentinel(tile=tile, date_UTC=d_parsed)
        else:  # sensor == "L30"
            granule = HLS.landsat(tile=tile, date_UTC=d_parsed)

        try:
            image = granule.product(band)
        except (AttributeError, KeyError) as e:
            logger.warning(f"Band '{band}' not available for {sensor}: {e}")
            return None

        filename = join(
            output_directory,
            f"{sensor}_{band}_{tile}_{d_parsed.strftime('%Y%m%d')}.tif"
        )
        return _write_geotiff_if_valid(image=image, filename=filename, skip_all_nan=skip_all_nan)

    except Exception as e:
        logger.error(f"Error processing {sensor} band {band} for tile {tile} on {d_parsed}: {e}")
        return None


def _process_sensor_mosaic(
    sensor: str,
    d: str,
    d_parsed: date,
    band: str,
    tiles: List[str],
    tile_sensor_dates: dict,
    HLS,
    geometry: Union[RasterGeometry, BBox],
    output_directory: str,
    skip_all_nan: bool = False
) -> Optional[str]:
    """
    Helper to extract and mosaic a band across tiles for a specific sensor.
    """
    images = []

    for tile in tiles:
        available_dates = tile_sensor_dates.get(tile, {}).get(sensor, [])
        if d not in available_dates:
            continue

        logger.info(f"extracting band {band} for {sensor} tile {tile} on date {d_parsed}")

        try:
            if sensor == "S30":
                granule = HLS.sentinel(tile=tile, date_UTC=d_parsed)
            else:  # sensor == "L30"
                granule = HLS.landsat(tile=tile, date_UTC=d_parsed)

            try:
                image = granule.product(band)
                images.append(image)
            except (AttributeError, KeyError) as e:
                logger.debug(f"Band '{band}' not available for {sensor} on tile {tile}: {e}")
                continue

        except Exception as e:
            logger.error(f"Error processing {sensor} band {band} for tile {tile} on {d_parsed}: {e}")
            continue

    if len(images) == 0:
        logger.warning(f"No images collected for {sensor} band {band} on {d_parsed}")
        return None

    filename = join(
        output_directory,
        f"{sensor}_{band}_{d_parsed.strftime('%Y%m%d')}.tif"
    )

    try:
        mosaic_geometry = geometry
        if isinstance(geometry, BBox):
            target_bbox = geometry.to_crs(images[0].geometry.crs)
            mosaic_geometry = rt.RasterGrid.from_bbox(
                bbox=target_bbox,
                cell_size=images[0].geometry.cell_size,
                crs=images[0].geometry.crs,
            )

        composite = rt.mosaic(images, geometry=mosaic_geometry)

        return _write_geotiff_if_valid(image=composite, filename=filename, skip_all_nan=skip_all_nan)
    except Exception as e:
        logger.error(f"Error creating mosaic for {sensor} band {band} on {d_parsed}: {e}")
        return None


def generate_HLS_timeseries(
    bands: Optional[Union[List[str], str]] = None,
    tiles: Optional[Union[List[str], str]] = None,
    geometry: Optional[Union[RasterGeometry, BBox]] = None,
    start_date_UTC: Optional[Union[str, date]] = None,
    end_date_UTC: Optional[Union[str, date]] = None,
    download_directory: Optional[str] = None,
    output_directory: Optional[str] = None,
    source: str = "HLS",
    skip_all_nan: bool = False) -> List[str]:
    """
    Produce a timeseries of HLS data for the specified parameters.
    """
    valid_sources = {"HLS", "S30", "L30", "both"}
    if source not in valid_sources:
        raise ValueError(f"source must be one of {valid_sources}, got '{source}'")

    if isinstance(start_date_UTC, str):
        start_date_UTC = parser.parse(start_date_UTC).date()

    if isinstance(end_date_UTC, str):
        end_date_UTC = parser.parse(end_date_UTC).date()

    if bands is None:
        bands = BANDS
    elif isinstance(bands, str):
        bands = [bands]

    if tiles is None and geometry is None:
        raise ValueError("Either 'tiles' or 'geometry' must be provided.")

    if tiles is None and geometry is not None:
        if hasattr(geometry, 'boundary_latlon'):
            target_geom = geometry.boundary_latlon.geometry
        elif hasattr(geometry, 'polygon'):
            target_geom = geometry.polygon.latlon.geometry
        else:
            target_geom = geometry if hasattr(geometry, 'geometry') else geometry

        tiles = sentinel_tiles.tiles(target_geometry=target_geom)

    if tiles is None:
        tiles = []
    elif isinstance(tiles, str):
        tiles = [tiles]

    output_filenames = []

    logger.info("Generating HLS timeseries with parameters:")
    logger.info(f"  Bands: {', '.join(bands)}")
    logger.info(f"  Tiles: {', '.join(tiles)}")
    logger.info(f"  Start date: {start_date_UTC}")
    logger.info(f"  End date: {end_date_UTC}")
    logger.info(f"  Source: {source}")
    logger.info(f"  Skip all-NaN images: {skip_all_nan}")

    from .HLS2_connection import HLS2Connection

    if download_directory is None:
        HLS = HLS2Connection()
    else:
        HLS = HLS2Connection(download_directory=download_directory)

    if output_directory is None:
        output_directory = (
            download_directory
            if download_directory is not None
            else getattr(HLS, "download_directory", HLS2_DOWNLOAD_DIRECTORY)
        )

    logger.info(f"  Output directory: {output_directory}")

    tile_sensor_dates = {}
    all_dates = set()

    for tile in tiles:
        logger.info(f"Querying tile: {tile}")

        listing = HLS.listing(
            tile=tile,
            start_UTC=start_date_UTC,
            end_UTC=end_date_UTC
        )

        s30_dates = sorted(listing[listing.sentinel.notna()].date_UTC.unique())
        l30_dates = sorted(listing[listing.landsat.notna()].date_UTC.unique())

        if len(s30_dates) == 0 and len(l30_dates) == 0:
            logger.warning(f"no dates available for tile {tile} in the date range {start_date_UTC} to {end_date_UTC}")
            tile_sensor_dates[tile] = {"S30": [], "L30": []}
            continue

        if len(s30_dates) > 0:
            logger.info(f"{len(s30_dates)} S30 dates available for tile {tile}")
            for d in s30_dates:
                logger.info(f"  * {d} (S30)")
        if len(l30_dates) > 0:
            logger.info(f"{len(l30_dates)} L30 dates available for tile {tile}")
            for d in l30_dates:
                logger.info(f"  * {d} (L30)")

        tile_sensor_dates[tile] = {"S30": s30_dates, "L30": l30_dates}
        all_dates.update(s30_dates)
        all_dates.update(l30_dates)

    all_dates = sorted(all_dates)
    logger.info(f"Total unique dates across all tiles: {len(all_dates)}")

    for d in all_dates:
        d_parsed = parser.parse(d).date()

        for band in bands:
            if source != "both":
                band_output_dir = join(output_directory, band)
                makedirs(expanduser(band_output_dir), exist_ok=True)

            if source == "HLS":
                images = []

                for tile in tiles:
                    available_dates = tile_sensor_dates.get(tile, {}).get("S30", []) + tile_sensor_dates.get(tile, {}).get("L30", [])
                    if d not in available_dates:
                        continue

                    logger.info(f"extracting band {band} for tile {tile} on date {d_parsed}")

                    try:
                        image = HLS.product(
                            product=band,
                            date_UTC=d_parsed,
                            tile=tile
                        )

                        if geometry is None:
                            filename = join(
                                band_output_dir,
                                f"HLS_{band}_{tile}_{d_parsed.strftime('%Y%m%d')}.tif"
                            )
                            written_filename = _write_geotiff_if_valid(
                                image=image,
                                filename=filename,
                                skip_all_nan=skip_all_nan
                            )
                            if written_filename:
                                output_filenames.append(written_filename)
                        else:
                            images.append(image)

                    except Exception as e:
                        logger.error(f"Error processing HLS band {band} for tile {tile} on {d_parsed}: {e}")
                        continue

                if geometry is not None and len(images) > 0:
                    try:
                        filename = join(
                            band_output_dir,
                            f"HLS_{band}_{d_parsed.strftime('%Y%m%d')}.tif"
                        )

                        mosaic_geometry = geometry
                        if isinstance(geometry, BBox):
                            target_bbox = geometry.to_crs(images[0].geometry.crs)
                            mosaic_geometry = RasterGrid.from_bbox(
                                bbox=target_bbox,
                                cell_size=images[0].geometry.cell_size,
                                crs=images[0].geometry.crs,
                            )

                        composite = rt.mosaic(images, geometry=mosaic_geometry)
                        written_filename = _write_geotiff_if_valid(
                            image=composite,
                            filename=filename,
                            skip_all_nan=skip_all_nan
                        )
                        if written_filename:
                            output_filenames.append(written_filename)
                    except Exception as e:
                        logger.error(f"Error creating HLS mosaic for band {band} on {d_parsed}: {e}")

            elif source == "S30":
                if geometry is None:
                    for tile in tiles:
                        available_dates = tile_sensor_dates.get(tile, {}).get("S30", [])
                        if d not in available_dates:
                            continue
                        filename = _process_sensor_band("S30", d, d_parsed, band, tile, HLS, band_output_dir, skip_all_nan=skip_all_nan)
                        if filename:
                            output_filenames.append(filename)
                else:
                    filename = _process_sensor_mosaic("S30", d, d_parsed, band, tiles, tile_sensor_dates, HLS, geometry, band_output_dir, skip_all_nan=skip_all_nan)
                    if filename:
                        output_filenames.append(filename)

            elif source == "L30":
                if geometry is None:
                    for tile in tiles:
                        available_dates = tile_sensor_dates.get(tile, {}).get("L30", [])
                        if d not in available_dates:
                            continue
                        filename = _process_sensor_band("L30", d, d_parsed, band, tile, HLS, band_output_dir, skip_all_nan=skip_all_nan)
                        if filename:
                            output_filenames.append(filename)
                else:
                    filename = _process_sensor_mosaic("L30", d, d_parsed, band, tiles, tile_sensor_dates, HLS, geometry, band_output_dir, skip_all_nan=skip_all_nan)
                    if filename:
                        output_filenames.append(filename)

            elif source == "both":
                s30_output_dir = join(output_directory, "S30", band)
                l30_output_dir = join(output_directory, "L30", band)
                makedirs(expanduser(s30_output_dir), exist_ok=True)
                makedirs(expanduser(l30_output_dir), exist_ok=True)

                if geometry is None:
                    for tile in tiles:
                        for sensor in ["S30", "L30"]:
                            available_dates = tile_sensor_dates.get(tile, {}).get(sensor, [])
                            if d not in available_dates:
                                continue
                            sensor_output_dir = s30_output_dir if sensor == "S30" else l30_output_dir
                            filename = _process_sensor_band(sensor, d, d_parsed, band, tile, HLS, sensor_output_dir, skip_all_nan=skip_all_nan)
                            if filename:
                                output_filenames.append(filename)
                else:
                    for sensor in ["S30", "L30"]:
                        sensor_output_dir = s30_output_dir if sensor == "S30" else l30_output_dir
                        filename = _process_sensor_mosaic(sensor, d, d_parsed, band, tiles, tile_sensor_dates, HLS, geometry, sensor_output_dir, skip_all_nan=skip_all_nan)
                        if filename:
                            output_filenames.append(filename)

    return output_filenames
