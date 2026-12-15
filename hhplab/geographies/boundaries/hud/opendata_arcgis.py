"""HUD Open Data ArcGIS Hub ingester for CoC Grantee Areas.

Fetches CoC boundary geometries from the HUD ArcGIS feature service,
normalizes them to the canonical schema, and writes to GeoParquet.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import geopandas as gpd
import httpx
from shapely.geometry import shape

from hhplab.geographies.boundaries.hud.urls import (
    HUD_ARCGIS_COC_FEATURE_SERVICE,
    HUD_ARCGIS_COC_SOURCE_REF,
)
from hhplab.geographies.coc import normalize_boundaries, validate_boundaries
from hhplab.geographies.coc.coc_io import curated_boundary_path, write_geoparquet
from hhplab.registry.source_registry import check_source_changed, register_source
from hhplab.storage.raw_snapshot import make_run_id, write_api_snapshot

logger = logging.getLogger(__name__)

# HUD ArcGIS feature service endpoint
FEATURE_SERVICE_URL = HUD_ARCGIS_COC_FEATURE_SERVICE

# Source reference for metadata
SOURCE_REF = HUD_ARCGIS_COC_SOURCE_REF

# Maximum records per request (API limit is 1000)
PAGE_SIZE = 1000

# Request timeout in seconds
REQUEST_TIMEOUT = 60.0

_SNAPSHOT_LABEL = re.compile(r"^HUDOpenData_(\d{4}-\d{2}-\d{2})$")


def _resolve_snapshot_label(snapshot_tag: str, captured_at: datetime) -> str:
    """Return a valid same-day UTC snapshot label for a live API retrieval."""
    if snapshot_tag == "latest":
        return f"HUDOpenData_{captured_at.strftime('%Y-%m-%d')}"

    match = _SNAPSHOT_LABEL.fullmatch(snapshot_tag)
    if match is None:
        raise ValueError(
            "Live HUD Open Data fetches require 'latest' or a retrieval-date label "
            "in the form 'HUDOpenData_YYYY-MM-DD'; year vintages must use HUD "
            "Exchange archives."
        )

    try:
        requested_date = datetime.strptime(match.group(1), "%Y-%m-%d").date()
    except ValueError as exc:
        raise ValueError(
            "Invalid HUD Open Data snapshot date; use a valid 'HUDOpenData_YYYY-MM-DD' "
            "label matching the current UTC date."
        ) from exc

    current_date = captured_at.date()
    if requested_date != current_date:
        raise ValueError(
            f"HUD Open Data snapshot label {snapshot_tag!r} does not match today's "
            f"UTC date ({current_date.isoformat()}); use 'latest' or "
            f"'HUDOpenData_{current_date.isoformat()}'."
        )
    return snapshot_tag


def _fetch_page(
    client: httpx.Client,
    offset: int = 0,
    page_size: int = PAGE_SIZE,
) -> dict[str, Any]:
    """Fetch a single page of features from the ArcGIS feature service.

    Args:
        client: HTTP client for making requests
        offset: Record offset for pagination
        page_size: Number of records to fetch

    Returns:
        JSON response containing features and metadata

    Raises:
        httpx.HTTPStatusError: If the request fails
    """
    params = {
        "where": "1=1",  # All features
        "outFields": "COCNUM,COCNAME,STUSAB,STATE_NAME",
        "outSR": "4326",  # WGS84 lat/lon
        "f": "geojson",
        "resultOffset": offset,
        "resultRecordCount": page_size,
    }

    response = client.get(FEATURE_SERVICE_URL, params=params, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    return response.json()


def _fetch_all_features(client: httpx.Client) -> tuple[list[dict[str, Any]], bytes]:
    """Fetch all features from the service with pagination.

    Args:
        client: HTTP client for making requests

    Returns:
        Tuple of (list of all GeoJSON features, combined raw response content)
    """
    all_features = []
    all_raw_content = []
    offset = 0

    while True:
        data = _fetch_page(client, offset=offset)
        features = data.get("features", [])

        if not features:
            break

        all_features.extend(features)
        # Store serialized JSON for consistent hashing
        all_raw_content.append(json.dumps(data, sort_keys=True).encode("utf-8"))

        # Check if we've received fewer than PAGE_SIZE, indicating last page
        if len(features) < PAGE_SIZE:
            break

        offset += PAGE_SIZE

    combined_content = b"".join(all_raw_content)
    return all_features, combined_content


def _features_to_geodataframe(features: list[dict[str, Any]]) -> gpd.GeoDataFrame:
    """Convert GeoJSON features to a GeoDataFrame.

    Args:
        features: List of GeoJSON feature dictionaries

    Returns:
        GeoDataFrame with geometry and properties
    """
    if not features:
        raise ValueError("No features to convert")

    records = []
    geometries = []
    null_count = 0

    for feature in features:
        props = feature.get("properties", {})
        geom = feature.get("geometry")

        if geom:
            geometries.append(shape(geom))
            records.append(props)
        else:
            null_count += 1

    if null_count:
        logger.warning(f"Dropped {null_count} of {len(features)} features with null geometry")

    gdf = gpd.GeoDataFrame(records, geometry=geometries, crs="EPSG:4326")
    return gdf


def _map_to_canonical_schema(
    gdf: gpd.GeoDataFrame,
    boundary_vintage: str,
    ingested_at: datetime,
) -> gpd.GeoDataFrame:
    """Map ArcGIS fields to the canonical boundary schema.

    Args:
        gdf: Input GeoDataFrame with ArcGIS field names
        boundary_vintage: Version identifier for this ingestion
        ingested_at: Timestamp of ingestion

    Returns:
        GeoDataFrame with canonical column names
    """
    required_columns = {"COCNUM", "COCNAME", "STUSAB"}
    available_columns = set(gdf.columns)
    missing = required_columns - available_columns
    if missing:
        raise ValueError(
            f"Missing required columns: {sorted(missing)}. "
            f"Available columns: {sorted(available_columns)}"
        )

    result = gpd.GeoDataFrame(
        {
            "boundary_vintage": boundary_vintage,
            "coc_id": gdf["COCNUM"].astype(str),
            "coc_name": gdf["COCNAME"].astype(str),
            "state_abbrev": gdf["STUSAB"].astype(str),
            "source": "hud_opendata",
            "source_ref": SOURCE_REF,
            "ingested_at": ingested_at,
        },
        geometry=gdf.geometry,
        crs="EPSG:4326",
    )

    return result


def ingest_hud_opendata(
    snapshot_tag: str = "latest",
    *,
    base_dir: Path | str | None = None,
    http_client: httpx.Client | None = None,
    raw_root: Path | None = None,
) -> Path:
    """Ingest CoC boundaries from HUD Open Data ArcGIS feature service.

    Fetches all CoC Grantee Area boundaries, normalizes them to the
    canonical schema, validates the data, and writes to GeoParquet.
    Raw API responses are persisted under ``data/raw/hud_opendata/``.

    Args:
        snapshot_tag: Use "latest" to generate today's UTC retrieval-date label,
            or provide today's exact label such as "HUDOpenData_2026-10-21".
            Older year vintages must be sourced from HUD Exchange archives.
        base_dir: Base data directory (defaults to "data")
        http_client: Optional HTTP client for testing/injection
        raw_root: Override the default raw data root (for testing)

    Returns:
        Path to the written GeoParquet file

    Raises:
        httpx.HTTPStatusError: If the API request fails
        ValueError: If no features are returned or validation fails with errors
    """
    ingested_at = datetime.now(UTC)
    boundary_vintage = _resolve_snapshot_label(snapshot_tag, ingested_at)

    # Fetch features from the API
    client = http_client or httpx.Client()
    should_close = http_client is None

    try:
        features, raw_content = _fetch_all_features(client)
    finally:
        if should_close:
            client.close()

    # A retrieval that crosses UTC midnight cannot be labeled with its start date.
    downloaded_at = datetime.now(UTC)
    _resolve_snapshot_label(boundary_vintage, downloaded_at)

    if not features:
        raise ValueError("No features returned from HUD Open Data API")

    # Persist raw API snapshot under data/raw/hud_opendata/<year>/<run_id>/
    # Extract canonical year from boundary_vintage (e.g. "HUDOpenData_2025-01-04" → "2025")
    year_match = re.search(r"\d{4}", boundary_vintage)
    raw_year = year_match.group() if year_match else str(ingested_at.year)
    run_id = make_run_id()
    raw_pages = [raw_content] if raw_content else []
    snap_dir, content_sha256, content_size = write_api_snapshot(
        raw_pages,
        "hud_opendata",
        year=raw_year,
        variant=run_id,
        request_metadata={
            "url": FEATURE_SERVICE_URL,
            "params": {
                "where": "1=1",
                "outFields": "COCNUM,COCNAME,STUSAB,STATE_NAME",
                "outSR": "4326",
                "f": "geojson",
            },
            "page_size": PAGE_SIZE,
        },
        record_count=len(features),
        raw_root=raw_root,
    )

    # Check for upstream changes
    changed, details = check_source_changed(
        source_type="boundary",
        source_url=FEATURE_SERVICE_URL,
        current_sha256=content_sha256,
    )

    if changed:
        logger.warning(
            f"UPSTREAM DATA CHANGED: HUD OpenData boundaries have changed since last download! "
            f"Previous hash: {details['previous_sha256'][:16]}... "
            f"Current hash: {content_sha256[:16]}... "
            f"Last ingested: {details['previous_ingested_at']}"
        )
    elif details.get("is_new"):
        logger.info("First time tracking HUD OpenData boundaries in source registry")

    # Convert to GeoDataFrame
    gdf = _features_to_geodataframe(features)

    # Map to canonical schema
    gdf = _map_to_canonical_schema(gdf, boundary_vintage, ingested_at)

    # Normalize geometries (adds geom_hash column)
    gdf = normalize_boundaries(gdf)

    # Validate the data
    validation_result = validate_boundaries(gdf)
    if not validation_result.is_valid:
        error_msgs = [str(e) for e in validation_result.errors]
        raise ValueError("Validation failed with errors:\n" + "\n".join(error_msgs))

    # Write to curated location
    output_path = curated_boundary_path(boundary_vintage, base_dir=base_dir)
    write_geoparquet(gdf, output_path)

    # Register this download in source registry (local_path → raw snapshot)
    register_source(
        source_type="boundary",
        source_url=FEATURE_SERVICE_URL,
        source_name=f"HUD OpenData CoC Boundaries {boundary_vintage}",
        raw_sha256=content_sha256,
        file_size=content_size,
        local_path=str(snap_dir),
        metadata={
            "boundary_vintage": boundary_vintage,
            "feature_count": len(features),
            "source": "hud_opendata",
            "downloaded_at": downloaded_at.isoformat(),
            "curated_path": str(output_path),
        },
    )

    return output_path
