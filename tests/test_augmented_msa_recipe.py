"""Native recipe consumption for the pinned augmented-MSA panel input."""

import hashlib
from pathlib import Path

import pandas as pd
import pytest

from hhplab.recipe.default_adapters import register_defaults
from hhplab.recipe.executor import execute_recipe
from hhplab.recipe.loader import load_recipe
from hhplab.recipe.preflight.runner import run_preflight
from hhplab.sources.augmented_msa_panel import (
    build_augmented_msa_recipe_inputs,
    merge_2024_2025_hash_witness,
)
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
HASH_MEMBERSHIPS = pd.DataFrame({"coc_id": ["CO-503", "NY-508"]})
HASH_EQUIVALENCE_ROWS = pd.DataFrame(
    {
        "coc_id": ["CO-503", "NY-508"],
        "geom_hash_b2024": ["co-2024-hash", "ny-2024-hash"],
        "geom_hash_b2025": ["co-2024-hash", "ny-2024-hash"],
        "geometry_hash_match": [True, True],
        "boundary_vintage_b2024": ["2024", "2024"],
        "boundary_vintage_b2025": ["2025", "2025"],
    }
)
HASH_WITNESS_ROWS = pd.DataFrame(
    {
        "coc_id": ["CO-503", "NY-508"],
        "first_year": [2024, 2024],
        "last_year": [2025, 2025],
        "boundary_vintage_b2024": ["2024", "2024"],
        "boundary_vintage_b2025": ["2025", "2025"],
        "geom_hash_b2024": ["co-2024-hash", "ny-2024-hash"],
        "geom_hash_b2025": ["co-2024-hash", "ny-2024-hash"],
        "geometry_hash_match": [True, True],
        "evidence_kind": ["feature_hash_equivalence"] * 2,
        "evidence_ref": [
            "recipes/site-inputs/augmented-msa/geometry-hash-equivalence-2024-2025.csv"
        ]
        * 2,
        "roster_version": ["augmented_msa_v1"] * 2,
    }
)
HISTORICAL_ARCHIVE_ROWS = pd.DataFrame(
    {
        "coc_id": ["CO-503"],
        "old_year": [2010],
        "new_year": [2011],
        "review_ge_1pct_and_1km2": [False],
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


def test_2024_2025_hash_witness_matches_frozen_roster_and_adds_only_missing_pair_rows(
    tmp_path: Path,
) -> None:
    witness_path = tmp_path / "geometry-hash-witness.csv"
    HASH_WITNESS_ROWS.to_csv(witness_path, index=False)
    witness = pd.read_csv(witness_path)

    combined = merge_2024_2025_hash_witness(
        HISTORICAL_ARCHIVE_ROWS,
        witness,
        HASH_EQUIVALENCE_ROWS,
        HASH_MEMBERSHIPS,
    )

    historical = combined.query("old_year == 2010 and new_year == 2011")
    annual_witness = combined.query("old_year == 2024 and new_year == 2025")
    assert historical[["coc_id", "review_ge_1pct_and_1km2"]].to_dict("records") == [
        {"coc_id": "CO-503", "review_ge_1pct_and_1km2": False}
    ]
    assert set(annual_witness["coc_id"]) == {"CO-503", "NY-508"}
    assert annual_witness["review_ge_1pct_and_1km2"].eq(False).all()
    assert annual_witness["geometry_evidence_kind"].eq("feature_hash_equivalence").all()
    assert annual_witness["evidence_ref"].eq(HASH_WITNESS_ROWS["evidence_ref"].iloc[0]).all()


@pytest.mark.parametrize(
    ("column", "replacement", "message"),
    [
        ("last_year", 2024, "only 2024→2025"),
        ("boundary_vintage_b2025", "2024", "mismatched boundary vintages"),
        ("geometry_hash_match", False, "nonmatching feature hash"),
        ("geom_hash_b2025", "stale-hash", "does not match the frozen roster"),
        ("roster_version", "augmented_msa_v2", "mismatched roster version"),
    ],
    ids=[
        "wrong-transition",
        "wrong-vintage",
        "nonmatching-hash",
        "roster-hash-drift",
        "wrong-roster",
    ],
)
def test_2024_2025_hash_witness_rejects_invalid_evidence(
    column: str, replacement: object, message: str
) -> None:
    invalid_witness = HASH_WITNESS_ROWS.copy()
    invalid_witness.loc[0, column] = replacement

    with pytest.raises(ValueError, match=message):
        merge_2024_2025_hash_witness(
            HISTORICAL_ARCHIVE_ROWS,
            invalid_witness,
            HASH_EQUIVALENCE_ROWS,
            HASH_MEMBERSHIPS,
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
