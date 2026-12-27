"""Results lineage checks for CPI joins and their source-sensitive inputs."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest

from hhplab.recipe.loader import load_recipe
from hhplab.results.runner import _cpi_changes_column_lineage, check_results
from hhplab.sources.bls.cpi.bulk import CPI_BULK_COLUMNS
from hhplab.sources.bls.cpi.ingest import CPI_U_PRODUCER
from hhplab.sources.bls.cpi.snapshot import CPI_BULK_ROOT, PIN_SCHEMA, TABLE_SCHEMA, _table_digest
from hhplab.storage.provenance import ProvenanceBlock, write_parquet_with_provenance

CPI_SOURCE_IDS = ("bls/cpi_u_all_items", "bls/cpi_u_local_rent")
LOCAL_SERIES_ID = "CUUSS11ASEHA"
NOMINAL_COLUMN = "nominal_zori_change"


def _write_cpi_snapshot(project_root: Path) -> tuple[str, str]:
    path = project_root / "cpi.parquet"
    records = []
    for source_id, product, series_id, period, item_code, area_code in (
        (CPI_SOURCE_IDS[0], "cpi_u_all_items", "CUUR0000SA0", "M13", "SA0", "0000"),
        (CPI_SOURCE_IDS[1], "cpi_u_local_rent", LOCAL_SERIES_ID, "S03", "SEHA", "S11A"),
    ):
        for year, value in ((2021, 270.0), (2022, 280.0), (2023, 292.0)):
            records.append({
                "source_id": source_id, "producer": CPI_U_PRODUCER, "product": product,
                "series_id": series_id, "year": year, "period": period, "value": value,
                "value_raw": str(value), "status": "observed", "footnote_codes": "",
                "series_footnote_codes": "", "area_code": area_code, "item_code": item_code,
                "item_name": "fixture", "seasonal_adjustment": "not_seasonally_adjusted",
                "periodicity_code": "R" if product == "cpi_u_all_items" else "S",
                "series_title": "fixture", "base_period": "1982-84=100",
                "units": "Index", "series_begin_year": "1913", "series_begin_period": "M01",
                "series_end_year": "", "series_end_period": "",
            })
    annual = pd.DataFrame(records, columns=CPI_BULK_COLUMNS)
    digest = hashlib.sha256(b"fixture release file").hexdigest()
    extra = {
        "schema": TABLE_SCHEMA, "producer": CPI_U_PRODUCER, "source_root": CPI_BULK_ROOT,
        "release": {
            "schema": PIN_SCHEMA, "vintage": "fixture-2026", "download_date": "2026-12-27",
            "files": {
                "cu.series": digest, "cu.item": digest, "cu.txt": digest,
                "cu.data.0.Current": digest,
            },
        },
        "series_ids": sorted(annual.series_id.unique()), "start_year": 2021, "end_year": 2023,
        "table_sha256": _table_digest(annual),
    }
    write_parquet_with_provenance(annual, path, ProvenanceBlock(extra=extra))
    return "cpi.parquet", hashlib.sha256(path.read_bytes()).hexdigest()


def _recipe(path: str, digest: str, *, nominal: bool = False) -> dict:
    return {
        "version": 2, "id": "cpi-results-lineage", "title": "CPI Results fixture",
        "authors": ["HHP-Lab test"], "universe": {"range": "2022-2023"},
        "targets": [{
            "id": "metro", "geometry": {"type": "msa", "source": "census_msa_2023"},
            "outputs": ["panel"], "panel_policy": {"cpi_changes": {
                "path": path, "sha256": digest, "anchor_column": "msa_id", "year_column": "year",
                "mode": "historical", "year_offset": -1,
                **({"nominal_column": NOMINAL_COLUMN} if nominal else {}),
            }},
        }],
        "datasets": {}, "pipelines": [{"id": "build_metro", "target": "metro", "steps": []}],
        "panels": {"panel": {"ref": {"pipeline": "build_metro", "output": "panel"},
                              "geo_key": "msa_id", "time_key": "year"}},
        "analyses": [{
            "id": "fit", "method": "regression", "input": "panels.panel",
            "sample": {"require": ["cpi_real_change" if nominal else "cpi_real_rent_change"]},
            "outcome": "cpi_real_change" if nominal else "cpi_real_rent_change",
            "predictors": ["x"], "inference": {"method": "hc1"},
        }],
        "results": {
            "bundle_dir": "results/{id}/{run_id}", "include_panels": ["panel"],
            "report": {"title": "CPI Results fixture"},
        },
    }


def _lineage_frame(recipe_data: dict, *, nominal: bool) -> pd.DataFrame:
    policy = recipe_data["targets"][0]["panel_policy"]["cpi_changes"]
    frame = pd.DataFrame({"msa_id": ["14460"], "year": [2023], "x": [1.0]})
    if nominal:
        frame[NOMINAL_COLUMN] = [0.05]
    outputs = [
        "cpi_rent_change", "cpi_inflation", "cpi_real_rent_change", "cpi_start_year",
        "cpi_end_year", "cpi_area_code", "cpi_status", "cpi_match_status", "cpi_inflation_status",
    ]
    for column in outputs:
        frame[column] = [0.01]
    if nominal:
        frame["cpi_real_change"] = [0.02]
    frame.attrs["results_panel_provenance"] = {"extra": {"cpi_changes": {
        "schema_version": "cpi-changes/1", "source_ids": list(CPI_SOURCE_IDS),
        "path": policy["path"], "sha256": policy["sha256"], "mode": policy["mode"],
        "anchor_column": "msa_id", "year_column": "year", "counties_column": None,
        "start_counties_column": None, "year_offset": -1,
        "nominal_column": policy.get("nominal_column"),
        "output_columns": outputs + (["cpi_real_change"] if nominal else []),
    }}}
    return frame


@pytest.mark.parametrize("nominal", [False, True], ids=["cpi-only", "restricted-nominal-parent"])
def test_cpi_output_lineage_includes_both_products_and_keys(tmp_path: Path, nominal: bool):
    path, digest = _write_cpi_snapshot(tmp_path)
    recipe_data = _recipe(path, digest, nominal=nominal)
    recipe = load_recipe(recipe_data, source_base_dir=tmp_path)
    target = recipe.targets[0]
    policy = target.panel_policy.cpi_changes
    frame = _lineage_frame(recipe_data, nominal=nominal)
    base_lineage = {column: ("hud/pit",) for column in frame.columns if column != NOMINAL_COLUMN}
    if nominal:
        base_lineage[NOMINAL_COLUMN] = ("zillow/zori",)
    lineage = _cpi_changes_column_lineage("panel", frame, base_lineage, policy, target)
    assert set(lineage["cpi_real_rent_change"]) == {"hud/pit", *CPI_SOURCE_IDS}
    assert "zillow/zori" not in lineage["cpi_real_rent_change"]
    if nominal:
        assert set(lineage["cpi_real_change"]) == {"hud/pit", "zillow/zori", *CPI_SOURCE_IDS}


def test_cpi_lineage_rejects_persisted_snapshot_hash_mismatch(tmp_path: Path):
    path, digest = _write_cpi_snapshot(tmp_path)
    recipe_data = _recipe(path, digest)
    recipe = load_recipe(recipe_data, source_base_dir=tmp_path)
    frame = _lineage_frame(recipe_data, nominal=False)
    frame.attrs["results_panel_provenance"]["extra"]["cpi_changes"]["sha256"] = "0" * 64
    lineage = {column: ("hud/pit",) for column in frame.columns}
    with pytest.raises(ValueError, match="does not match its recipe"):
        _cpi_changes_column_lineage(
            "panel", frame, lineage, recipe.targets[0].panel_policy.cpi_changes,
            recipe.targets[0],
        )


def test_cpi_lineage_respects_an_explicit_output_projection(tmp_path: Path):
    path, digest = _write_cpi_snapshot(tmp_path)
    recipe_data = _recipe(path, digest)
    recipe_data["targets"][0]["panel_policy"]["output_columns"] = [
        "msa_id", "year", "x", "cpi_rent_change", "cpi_inflation",
        "cpi_real_rent_change", "cpi_start_year", "cpi_end_year", "cpi_area_code",
        "cpi_status", "cpi_match_status",
    ]
    recipe = load_recipe(recipe_data, source_base_dir=tmp_path)
    frame = _lineage_frame(recipe_data, nominal=False).drop(columns=["cpi_inflation_status"])
    base_lineage = {column: ("hud/pit",) for column in frame.columns}
    lineage = _cpi_changes_column_lineage(
        "panel", frame, base_lineage, recipe.targets[0].panel_policy.cpi_changes,
        recipe.targets[0],
    )
    assert "cpi_inflation_status" not in lineage
    assert set(lineage["cpi_real_rent_change"]) == {"hud/pit", *CPI_SOURCE_IDS}


def test_check_results_rejects_a_cpi_snapshot_hash_mismatch(tmp_path: Path):
    path, _ = _write_cpi_snapshot(tmp_path)
    recipe_data = _recipe(path, "0" * 64)
    recipe = load_recipe(recipe_data, source_base_dir=tmp_path)
    checked = check_results(
        recipe, original_recipe_bytes=json.dumps(recipe_data, sort_keys=True).encode(),
        project_root=tmp_path,
    )
    assert checked["status"] == "failed"
    assert any("cannot verify its CPI snapshot" in issue["message"] for issue in checked["issues"])


def test_check_results_rejects_injected_panel_frames_for_cpi_recipe(tmp_path: Path):
    path, digest = _write_cpi_snapshot(tmp_path)
    recipe_data = _recipe(path, digest)
    recipe = load_recipe(recipe_data, source_base_dir=tmp_path)
    checked = check_results(
        recipe, original_recipe_bytes=json.dumps(recipe_data, sort_keys=True).encode(),
        project_root=tmp_path, panel_frames={"panel": pd.DataFrame()},
    )
    assert checked["status"] == "failed"
    assert any(
        "panel_frames injection cannot establish" in issue["message"]
        for issue in checked["issues"]
    )
