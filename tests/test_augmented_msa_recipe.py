"""Native recipe consumption for the pinned augmented-MSA panel input."""

import hashlib
from pathlib import Path

import pandas as pd
import pytest

from hhplab.recipe.default_adapters import register_defaults
from hhplab.recipe.executor import execute_recipe
from hhplab.recipe.loader import load_recipe
from hhplab.recipe.preflight.runner import run_preflight
from hhplab.sources.augmented_msa_panel import build_augmented_msa_recipe_inputs
from hhplab.storage.provenance import ProvenanceBlock, write_parquet_with_provenance

RECIPE = {
    "version": 1,
    "name": "augmented_msa_recipe_fixture",
    "universe": {"range": "2024-2025"},
    "output_root": "results",
    "targets": [
        {"id": "panel", "geometry": {"type": "augmented_msa", "source": "augmented_msa_v1"}}
    ],
    "datasets": {
        "augmented": {
            "provider": "hhplab",
            "product": "augmented_msa_panel",
            "version": 1,
            "native_geometry": {"type": "augmented_msa", "source": "augmented_msa_v1"},
            "years": "2024-2025",
            "year_column": "year",
            "geo_column": "area_id",
            "path": "data/augmented_msa_panel.parquet",
            "params": {
                "roster_version": "augmented_msa_v1",
                "area_ids": ["augmented-12345"],
                "unemployment_period": "matched_2024_25",
                "required_measures": ["pit_total", "population"],
            },
        }
    },
    "pipelines": [
        {
            "id": "build",
            "target": "panel",
            "steps": [
                {
                    "resample": {
                        "dataset": "augmented",
                        "to_geometry": {"type": "augmented_msa", "source": "augmented_msa_v1"},
                        "method": "identity",
                        "measures": {
                            "pit_total": {"aggregation": "sum"},
                            "population": {"aggregation": "sum"},
                        },
                    }
                },
            ],
        }
    ],
}

FIXTURE_ROWS = pd.DataFrame(
    {
        "area_id": ["augmented-12345", "augmented-12345"],
        "anchor_cbsa": ["12345", "12345"],
        "area_name": ["Example", "Example"],
        "year": [2024, 2025],
        "pit_total": [100, 110],
        "population": [500_000, 505_000],
        "unemployment_rate_annual_m13": [3.5, 3.7],
        "unemployment_rate_matched_2024_25": [3.4, 3.7],
        "pit_status": ["observed", "observed"],
        "hic_status": ["observed", "observed"],
        "coverage_ratio": [1.0, 1.0],
        "flags": ["", "scope_reviewed"],
        "roster_version": ["augmented_msa_v1", "augmented_msa_v1"],
    }
)


def _write_panel(
    path: Path,
    *,
    roster_version: str = "augmented_msa_v1",
    row_roster_version: str | None = None,
    population_null: bool = False,
) -> None:
    frame = FIXTURE_ROWS.copy()
    if row_roster_version is not None:
        frame["roster_version"] = row_roster_version
    if population_null:
        frame.loc[frame["year"].eq(2024), "population"] = pd.NA
    write_parquet_with_provenance(
        frame,
        path,
        ProvenanceBlock(
            geo_type="augmented_msa",
            definition_version=roster_version,
            extra={
                "roster_version": roster_version,
                "source": "augmented_msa_v1",
                "consumed_inputs": [],
            },
        ),
    )


def test_augmented_msa_native_recipe_preflight_and_build_preserve_audit_fields(
    tmp_path: Path,
) -> None:
    _write_panel(tmp_path / "data/augmented_msa_panel.parquet")
    recipe = load_recipe(RECIPE, source_base_dir=tmp_path)

    report = run_preflight(recipe, project_root=tmp_path)
    assert not [finding for finding in report.findings if finding.severity.value == "error"]

    results = execute_recipe(recipe, project_root=tmp_path, quiet=True)
    assert len(results) == 1
    assert results[0].success
    output = (
        tmp_path
        / "results"
        / "augmented_msa_recipe_fixture"
        / "panel__augmented_msa__Y2024-2025@Aaugmentedmsav1.parquet"
    )
    panel = pd.read_parquet(output)
    assert set(panel["geo_id"]) == {"augmented-12345"}
    assert panel["anchor_cbsa"].iloc[0] == "12345"
    assert panel["coverage_ratio"].tolist() == [1.0, 1.0]
    assert panel["flags"].tolist() == ["", "scope_reviewed"]
    assert panel["unemployment_rate"].tolist() == [3.4, 3.7]


def test_augmented_msa_native_recipe_rejects_roster_version_mismatch(tmp_path: Path) -> None:
    _write_panel(tmp_path / "data/augmented_msa_panel.parquet", roster_version="augmented_msa_v2")
    recipe = load_recipe(RECIPE, source_base_dir=tmp_path)

    report = run_preflight(recipe, project_root=tmp_path)
    errors = [finding.message for finding in report.findings if finding.severity.value == "error"]
    assert any("provenance" in message and "does not match" in message for message in errors)


def test_augmented_msa_native_recipe_rejects_row_roster_version_mismatch(tmp_path: Path) -> None:
    _write_panel(
        tmp_path / "data/augmented_msa_panel.parquet",
        row_roster_version="augmented_msa_v2",
    )
    recipe = load_recipe(RECIPE, source_base_dir=tmp_path)

    report = run_preflight(recipe, project_root=tmp_path)
    errors = [finding.message for finding in report.findings if finding.severity.value == "error"]
    assert any("roster_version mismatch" in message for message in errors)


def test_augmented_msa_native_recipe_rejects_null_required_numeric_values(tmp_path: Path) -> None:
    _write_panel(tmp_path / "data/augmented_msa_panel.parquet", population_null=True)
    recipe = load_recipe(RECIPE, source_base_dir=tmp_path)

    report = run_preflight(recipe, project_root=tmp_path)
    errors = [finding.message for finding in report.findings if finding.severity.value == "error"]
    assert any("required measure 'population' has null" in message for message in errors)


def test_augmented_msa_materializer_requires_a_fresh_destination(tmp_path: Path) -> None:
    destination = tmp_path / "already-pinned"
    destination.mkdir()
    with pytest.raises(FileExistsError, match="Choose a new versioned destination"):
        build_augmented_msa_recipe_inputs(
            project_root=tmp_path,
            roster_dir=tmp_path / "missing-roster",
            controls_dir=tmp_path / "missing-controls",
            output_dir=destination,
        )


def test_augmented_msa_native_recipe_rejects_changed_pinned_source_file(tmp_path: Path) -> None:
    source = tmp_path / "data/pinned.csv"
    source.parent.mkdir(parents=True)
    source.write_text("version,1\n")
    _write_panel(tmp_path / "data/augmented_msa_panel.parquet")
    panel_path = tmp_path / "data/augmented_msa_panel.parquet"
    original = pd.read_parquet(panel_path)
    write_parquet_with_provenance(
        original,
        panel_path,
        ProvenanceBlock(
            geo_type="augmented_msa",
            definition_version="augmented_msa_v1",
            extra={
                "roster_version": "augmented_msa_v1",
                "source": "augmented_msa_v1",
                "consumed_inputs": [
                    {
                        "path": str(source),
                        "sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
                    }
                ],
            },
        ),
    )
    source.write_text("version,2\n")
    recipe = load_recipe(RECIPE, source_base_dir=tmp_path)

    report = run_preflight(recipe, project_root=tmp_path)
    errors = [finding.message for finding in report.findings if finding.severity.value == "error"]
    assert any("pinned source digest mismatch" in message for message in errors)


def test_augmented_msa_adapter_rejects_unsupported_required_measure() -> None:
    register_defaults()
    invalid_recipe = {
        **RECIPE,
        "datasets": {
            "augmented": {
                **RECIPE["datasets"]["augmented"],
                "params": {
                    **RECIPE["datasets"]["augmented"]["params"],
                    "required_measures": ["median_household_income"],
                },
            }
        },
    }
    recipe = load_recipe(invalid_recipe)
    report = run_preflight(recipe)
    errors = [finding.message for finding in report.findings if finding.severity.value == "error"]
    assert any("does not support required measures" in message for message in errors)
