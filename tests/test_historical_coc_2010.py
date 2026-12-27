"""Contracts for archived CoC layers and the private 2010/2020 rent panel."""

import hashlib
import json
import os
import shutil
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest
import yaml
from typer.testing import CliRunner

from hhplab.cli.main import app
from hhplab.geographies.boundaries.hud.exchange_gis import (
    _historical_coverage_summary,
    _is_canonical_historical_layer_id,
)
from hhplab.results.workflows._paths import write_result_parquet
from hhplab.results.workflows.generate_top50_msa_coc_pit_contract_rent_2010_2020 import (
    _build_panel,
)
from tests.test_historical_prepared_cli import _cli

runner = CliRunner()
VINTAGE_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_COC_OUTPUTS"
SOURCE_RELATIVE = Path(
    "top50_msa_nonpr_coc_pit_contract_rent_2010_2020"
    "/panel__top50_msa_nonpr_coc_pit_contract_rent_2010_2020__Y2010-2020"
    "@B2020_Dcensus_msa_2023_A2010-2020.parquet"
)
GEOMETRY = {"type": "msa", "source": "census_msa_2023"}
DEFINITIONS = Path("data/curated/msa/msa_definitions__census_msa_2023.parquet")
PINNED_PANEL_SHA256 = "3aee2880763b6fea6940a0235acee5d2040c432da3fc46e2dd11a5cf5129a9c9"


def test_private_top50_coc_contract_rent_panel_recipe_roundtrip(monkeypatch):
    vintage_value = os.environ.get(VINTAGE_ENV)
    output_value = os.environ.get(OUTPUTS_ENV)
    if not vintage_value or not output_value:
        pytest.skip(f"set {VINTAGE_ENV} and fresh {OUTPUTS_ENV}")

    vintage = Path(vintage_value).resolve()
    outputs = Path(output_value).resolve()
    outputs.mkdir(mode=0o700, parents=True, exist_ok=False)
    source = vintage / SOURCE_RELATIVE
    assert source.is_file()
    assert hashlib.sha256(source.read_bytes()).hexdigest() == PINNED_PANEL_SHA256
    reference = pd.read_parquet(source)
    pd.testing.assert_frame_equal(_build_panel(), reference, check_exact=True)
    assert len(reference) == 100
    assert reference.msa_id.nunique() == 50
    assert set(reference.year.astype(int)) == {2010, 2020}
    assert not reference.duplicated(["msa_id", "year"]).any()
    assert not reference.msa_id.astype(str).str.startswith("72").any()
    measures = [column for column in reference.columns
                if column not in {"geo_type", "geo_id", "msa_id", "cbsa_code", "msa_name", "year"}]

    (outputs / DEFINITIONS).parent.mkdir(parents=True)
    shutil.copyfile(DEFINITIONS, outputs / DEFINITIONS)
    (outputs / "inputs").mkdir()
    prepared = outputs / "inputs/base.parquet"
    parent = outputs / "inputs/parent.parquet"
    shutil.copyfile(source, parent)
    source_id = "hhplab/top50_msa_nonpr_coc_pit_contract_rent_2010_2020"
    metadata = {
        "preparation": "historical-top50-coc-contract-rent/v1",
        "parents": [{"path": "inputs/parent.parquet",
                     "sha256": hashlib.sha256(parent.read_bytes()).hexdigest(),
                     "source_id": source_id}],
        "source_lineage": {column: [source_id] for column in measures},
    }
    write_result_parquet(reference, prepared, extra={"prepared_panel": metadata})
    metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()
    title = "Historical top 50 MSA CoC PIT contract rent endpoints"
    recipe = {
        "version": 2, "id": "historical-top50-coc-contract-rent",
        "title": title, "authors": ["HHP-Lab test"],
        "universe": {"years": [2010, 2020]},
        "targets": [{"id": "msa", "geometry": GEOMETRY, "outputs": ["panel"]}],
        "datasets": {"base": {
            "provider": "hhplab", "product": "prepared_panel", "version": 1,
            "native_geometry": GEOMETRY, "geo_column": "msa_id", "year_column": "year",
            "path": "inputs/base.parquet", "years": {"years": [2010, 2020]},
            "params": metadata,
        }},
        "pipelines": [{"id": "build", "target": "msa", "steps": [
            {"resample": {"dataset": "base", "to_geometry": GEOMETRY,
                           "method": "identity", "measures": measures}},
            {"join": {"datasets": ["base"], "join_on": ["geo_id", "year"]}},
        ]}],
        "panels": {"panel": {"ref": {"pipeline": "build", "output": "panel"},
                               "geo_key": "geo_id", "time_key": "year"}},
        "analyses": [{"id": "endpoint-rent-pit-correlation", "method": "correlation",
                      "input": "panels.panel",
                      "sample": {"require": ["pit_total", "median_contract_rent_weighted"]},
                      "columns": ["pit_total", "median_contract_rent_weighted"],
                      "kind": "pearson"}],
        "variants": [], "findings": [],
        "results": {"bundle_dir": "results/{id}/{run_id}", "include_panels": ["panel"],
                    "report": {"title": title}},
    }
    recipe_path = outputs / "recipe.yaml"
    recipe_path.write_text(yaml.safe_dump(recipe, sort_keys=False), encoding="utf-8")
    monkeypatch.chdir(outputs)
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(outputs))
    _cli("check", "--recipe", str(recipe_path))
    _cli("lock", "--recipe", str(recipe_path))
    run = _cli("run", "--private", "--recipe", str(recipe_path))
    assert run["statuses"]["execution_status"] == "complete", run
    assert run["lock_status"]["status"] == "matched"
    bundle = Path(run["bundle_path"])
    verification = _cli("verify", str(bundle))
    assert verification["integrity"] == verification["reproducibility"] == "pass"

    permissions = json.loads((bundle / "permissions.json").read_text(encoding="utf-8"))
    assert source_id in permissions["sources"]
    assert "hhplab/prepared_panel" not in permissions["sources"]
    actual = pd.read_parquet(bundle / "panels/panel.parquet")
    keys = ["geo_id", "year"]
    generated_columns = {"definition_version_used", "boundary_changed", "source"}
    assert generated_columns <= set(actual.columns)
    assert set(actual.columns) == set(reference.columns) | generated_columns
    assert set(actual.definition_version_used) == {"census_msa_2023"}
    assert set(actual.boundary_changed) == {False}
    assert set(actual.source) == {"msa_panel"}
    pd.testing.assert_frame_equal(
        actual.sort_values(keys).reset_index(drop=True)[reference.columns],
        reference.sort_values(keys).reset_index(drop=True),
        check_dtype=False, check_exact=True,
    )

    summary_path = vintage / SOURCE_RELATIVE.parent / (SOURCE_RELATIVE.stem + ".summary.json")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["row_count"] == 100 and summary["msa_count"] == 50
    assert summary["years"] == [2010, 2020] and summary["contains_pr_msa"] is False


@pytest.mark.parametrize(
    ("coc_id", "expected"),
    [
        pytest.param("MA-510", True, id="single-coc-id"),
        pytest.param("DC-500", True, id="district-of-columbia"),
        pytest.param(
            "MA-510_MA-513_MA-516_MA-518 Shared Jurisdiction",
            False,
            id="compound-massachusetts-shared-jurisdiction",
        ),
        pytest.param("ma-510", False, id="lowercase-is-not-canonical"),
        pytest.param("MA-51", False, id="short-number-is-not-canonical"),
        pytest.param("MA-510;MA-511", False, id="multiple-ids-are-ambiguous"),
    ],
)
def test_historical_layer_id_must_identify_exactly_one_coc(coc_id, expected):
    assert _is_canonical_historical_layer_id(coc_id) is expected


def test_historical_coverage_summary_keeps_listing_and_archive_gaps_explicit():
    native_ids = {"AR-502", "CA-525", "FL-515"}
    archive_ids = {"AR-502", "KS-507"}

    summary = _historical_coverage_summary(native_ids, archive_ids)

    assert summary == {
        "coverage_status": "partial_unresolved",
        "coverage_reference": "native_2010_listing",
        "native_listing_id_count": 3,
        "observed_archive_id_count": 2,
        "shared_native_listing_id_count": 1,
        "native_listing_missing_ids": ["CA-525", "FL-515"],
        "archive_only_ids": ["KS-507"],
    }


def test_compound_shared_layer_does_not_become_a_canonical_id():
    assert not _is_canonical_historical_layer_id(
        "MA-510_MA-513_MA-516_MA-518 Shared Jurisdiction"
    )


def test_historical_archive_ingest_cli_passes_archives_to_production_ingest():
    output_path = Path("data/curated/coc_boundaries/coc__B2010.parquet")
    with patch(
        "hhplab.geographies.boundaries.hud.ingest_hud_exchange_state_archives",
        return_value=output_path,
    ) as ingest:
        result = runner.invoke(
            app,
            [
                "ingest",
                "boundaries",
                "--source",
                "hud_exchange",
                "--vintage",
                "2010",
                "--archive-dir",
                "/archives",
                "--archive-manifest",
                "/archives/manifest.json",
                "--force",
                "--json",
            ],
        )

    assert result.exit_code == 0
    assert '"status": "ok"' in result.output
    ingest.assert_called_once_with(
        "2010", Path("/archives"), Path("/archives/manifest.json"), force=True
    )


def test_historical_archive_ingest_cli_requires_both_local_inputs():
    result = runner.invoke(
        app,
        [
            "ingest",
            "boundaries",
            "--source",
            "hud_exchange",
            "--vintage",
            "2010",
            "--archive-dir",
            "/archives",
            "--json",
        ],
    )

    assert result.exit_code == 1
    assert "Both --archive-dir and --archive-manifest are required" in result.output
