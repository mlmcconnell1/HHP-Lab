"""Tests for retained multi-file TIGER tract acquisition evidence."""

from __future__ import annotations

import hashlib
import io
import zipfile
from datetime import datetime
from pathlib import Path

import geopandas as gpd
from shapely.geometry import Point

from hhplab.geographies.boundaries.census.ingest import tiger_tracts


class _Client:
    def __init__(self, **_kwargs) -> None:
        pass

    def __enter__(self) -> _Client:
        return self

    def __exit__(self, *_args) -> None:
        pass


def test_tiger_tract_download_records_each_exact_file_acquisition(
    monkeypatch, tmp_path: Path
) -> None:
    raw_zip = io.BytesIO()
    with zipfile.ZipFile(raw_zip, "w") as archive:
        archive.writestr("tracts.txt", "fixture")
    raw_bytes = raw_zip.getvalue()
    source_gdf = gpd.GeoDataFrame(
        {"GEOID": ["01001020100"], "geometry": [Point(-86.5, 32.5)]},
        crs="EPSG:4326",
    )
    source_gdf.attrs["downloaded_at"] = "2026-11-01T12:13:14+00:00"
    monkeypatch.setattr(tiger_tracts.httpx, "Client", _Client)
    monkeypatch.setattr(tiger_tracts, "STATE_FIPS_CODES", ["01"])
    monkeypatch.setattr(
        tiger_tracts,
        "_download_state_tracts",
        lambda *_args, **_kwargs: (source_gdf, raw_bytes),
    )

    tracts, _digest, _size, raw_paths = tiger_tracts.download_tiger_tracts(
        2023,
        raw_root=tmp_path / "raw",
    )

    [evidence] = tracts.attrs["file_acquisitions"]
    assert evidence["path"] == str(raw_paths[0])
    assert evidence["source_url"] == tiger_tracts._tract_url(2023, "01")
    assert evidence["file_sha256"] == hashlib.sha256(raw_bytes).hexdigest()
    assert datetime.fromisoformat(evidence["downloaded_at"].replace("Z", "+00:00"))
    assert (raw_paths[0].parent / (raw_paths[0].name + ".acquisition.json")).is_file()
