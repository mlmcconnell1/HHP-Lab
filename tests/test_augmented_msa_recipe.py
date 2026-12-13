"""Native recipe consumption for the pinned augmented-MSA panel input."""

import hashlib
from copy import deepcopy
from pathlib import Path

import pandas as pd
import pytest

import hhplab.sources.augmented_msa_panel as panel_module
from hhplab.geographies.msa.augmented import AUGMENTED_ROSTER_VERSION
from hhplab.recipe.default_adapters import register_defaults
from hhplab.recipe.executor import execute_recipe
from hhplab.recipe.loader import load_recipe
from hhplab.recipe.preflight.runner import run_preflight
from hhplab.sources.augmented_msa_panel import (
    build_augmented_msa_recipe_inputs,
    merge_2024_2025_hash_witness,
)
from hhplab.storage.provenance import (
    ProvenanceBlock,
    read_provenance,
    write_parquet_with_provenance,
)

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
        "unemployment_rate_matched_2023_25": [None, 3.9],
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


@pytest.mark.parametrize("period", ["matched_2024_25", "matched_2023_25"])
def test_augmented_msa_native_recipe_preflight_and_build_preserve_audit_fields(
    tmp_path: Path, period: str,
) -> None:
    _write_panel(tmp_path / "data/augmented_msa_panel.parquet")
    spec = deepcopy(RECIPE)
    params = spec["datasets"]["augmented"]["params"]
    params["unemployment_period"] = period
    selected_rate = f"unemployment_rate_{period}"
    # A required measure must exist in every recipe year. The biennial rate skips 2024.
    if period == "matched_2024_25":
        params["required_measures"].append(selected_rate)
    recipe = load_recipe(spec, source_base_dir=tmp_path)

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
    pd.testing.assert_series_equal(
        panel["unemployment_rate"], FIXTURE_ROWS[selected_rate], check_names=False
    )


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


def test_2024_2025_hash_witness_ignores_nonmember_rows_for_subset_roster() -> None:
    subset_memberships = HASH_MEMBERSHIPS.loc[HASH_MEMBERSHIPS["coc_id"].eq("CO-503")]

    combined = merge_2024_2025_hash_witness(
        HISTORICAL_ARCHIVE_ROWS,
        HASH_WITNESS_ROWS,
        HASH_EQUIVALENCE_ROWS,
        subset_memberships,
    )

    annual_witness = combined.query("old_year == 2024 and new_year == 2025")
    assert annual_witness["coc_id"].tolist() == ["CO-503"]


def test_2024_2025_hash_witness_requires_every_subset_member() -> None:
    subset_memberships = HASH_MEMBERSHIPS.loc[HASH_MEMBERSHIPS["coc_id"].eq("CO-503")]
    missing_member_witness = HASH_WITNESS_ROWS.loc[HASH_WITNESS_ROWS["coc_id"].eq("NY-508")]

    with pytest.raises(ValueError, match="missing frozen membership CoC IDs.*CO-503"):
        merge_2024_2025_hash_witness(
            HISTORICAL_ARCHIVE_ROWS,
            missing_member_witness,
            HASH_EQUIVALENCE_ROWS,
            subset_memberships,
        )


def test_2024_2025_hash_witness_rejects_duplicate_selected_member() -> None:
    duplicate_witness = pd.concat([HASH_WITNESS_ROWS, HASH_WITNESS_ROWS.iloc[[0]]])

    with pytest.raises(ValueError, match="must have unique CoC IDs"):
        merge_2024_2025_hash_witness(
            HISTORICAL_ARCHIVE_ROWS,
            duplicate_witness,
            HASH_EQUIVALENCE_ROWS,
            HASH_MEMBERSHIPS,
        )


def test_2024_2025_hash_witness_ignores_malformed_duplicate_nonmember_rows() -> None:
    subset_memberships = HASH_MEMBERSHIPS.loc[HASH_MEMBERSHIPS["coc_id"].eq("CO-503")]
    malformed_nonmember = HASH_WITNESS_ROWS.loc[HASH_WITNESS_ROWS["coc_id"].eq("NY-508")].copy()
    malformed_nonmember["first_year"] = malformed_nonmember["first_year"].astype(object)
    malformed_nonmember["geometry_hash_match"] = malformed_nonmember[
        "geometry_hash_match"
    ].astype(object)
    malformed_nonmember.loc[:, "first_year"] = "not-a-year"
    malformed_nonmember.loc[:, "geometry_hash_match"] = float("nan")
    malformed_nonmember.loc[:, "geom_hash_b2024"] = None
    witness_with_extra_rows = pd.concat(
        [HASH_WITNESS_ROWS, malformed_nonmember], ignore_index=True
    )

    combined = merge_2024_2025_hash_witness(
        HISTORICAL_ARCHIVE_ROWS,
        witness_with_extra_rows,
        HASH_EQUIVALENCE_ROWS,
        subset_memberships,
    )

    annual_witness = combined.query("old_year == 2024 and new_year == 2025")
    assert annual_witness["coc_id"].tolist() == ["CO-503"]


@pytest.mark.parametrize(
    ("column", "replacement", "message"),
    [
        ("last_year", 2024, "only 2024→2025"),
        ("boundary_vintage_b2025", "2024", "mismatched boundary vintages"),
        ("geometry_hash_match", False, "nonmatching feature hash"),
        ("geometry_hash_match", float("nan"), "missing feature hash match value"),
        ("geom_hash_b2025", "stale-hash", "does not match the frozen roster"),
        ("roster_version", "augmented_msa_v2", "mismatched roster version"),
    ],
    ids=[
        "wrong-transition",
        "wrong-vintage",
        "nonmatching-hash",
        "missing-hash-match",
        "roster-hash-drift",
        "wrong-roster",
    ],
)
def test_2024_2025_hash_witness_rejects_invalid_evidence(
    column: str, replacement: object, message: str
) -> None:
    invalid_witness = HASH_WITNESS_ROWS.copy()
    invalid_witness[column] = invalid_witness[column].astype(object)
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


@pytest.mark.parametrize(
    "use_external_study_root", [False, True], ids=["project-root-default", "external-shared-root"]
)
def test_panel_build_writes_biennial_ledger_separate_from_annual_pairs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, use_external_study_root: bool
) -> None:
    roster_dir = tmp_path / "roster"
    controls_dir = tmp_path / "controls"
    roster_dir.mkdir()
    controls_dir.mkdir()
    root = tmp_path / "project"
    study_root = tmp_path / "shared"
    source_input_root = study_root if use_external_study_root else root
    for relative, content in (
        ("recipes/site-inputs/augmented-msa/count-curation.json", '{"pairs": [], "endpoints": []}'),
        ("recipes/site-inputs/augmented-msa/biennial-count-curation.json", '{"pairs": []}'),
        ("recipes/site-inputs/augmented-msa/sheltered-count-curation.json", '{"pairs": []}'),
        (
            "recipes/site-inputs/augmented-msa/unsheltered-count-gaps.csv",
            "area_id,coc_id,pattern\n",
        ),
        (
            "recipes/site-inputs/shelter-capacity-curation/coc-year-scopes.csv",
            "coc_id\nCO-500\n",
        ),
        (
            "recipes/site-inputs/shelter-capacity-curation/pair-decisions.csv",
            "msa_id,frozen_coc_ids\n",
        ),
        (
            "recipes/site-inputs/shelter-capacity-curation/targeted-reviews.json",
            "{}",
        ),
        (panel_module.HASH_WITNESS_EVIDENCE_PATH, "coc_id\nCO-500\n"),
    ):
        path = source_input_root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    merger_registry_path = (
        source_input_root / "recipes/site-inputs/augmented-msa/coc-merger-predecessors.csv"
    )
    merger_registry_path.write_text(
        "predecessor_coc_id,successor_coc_id,merger_year,final_successor_coc_id\n"
    )

    crosswalk_path = roster_dir / "augmented_msa_county_crosswalk_v1.parquet"
    crosswalk_path.write_text("fixture")
    pd.DataFrame({"placeholder": [1]}).to_parquet(
        roster_dir / panel_module.GEOMETRY_HASH_EQUIVALENCE_FILENAME
    )
    archive_path = tmp_path / "archive.csv"
    archive_path.write_text("placeholder\n1\n")

    years = list(range(2010, 2026))
    area_id = "augmented-12345"
    roster_version = AUGMENTED_ROSTER_VERSION
    roster = pd.DataFrame(
        {
            "area_id": [area_id],
            "anchor_cbsa": ["12345"],
            "roster_version": [roster_version],
            "name": ["Fixture"],
        }
    )
    roster_frames = {
        "roster": roster,
        "coverage": roster[["area_id", "anchor_cbsa", "roster_version"]].copy(),
        "memberships": pd.DataFrame(
            {
                "area_id": [area_id],
                "coc_id": ["CO-500"],
                "roster_version": [roster_version],
            }
        ),
    }
    endpoint_rows = pd.DataFrame(
        {
            "area_id": [area_id] * len(years),
            "anchor_cbsa": ["12345"] * len(years),
            "roster_version": [roster_version] * len(years),
            "year": years,
            "pit_status": ["observed"] * len(years),
            "hic_status": ["observed"] * len(years),
            "pit_scope_usable": [True] * len(years),
            "hic_scope_usable": [True] * len(years),
            "pit_unsheltered": [10] * len(years),
            "pit_sheltered": [20] * len(years),
            "sheltered_count": [20] * len(years),
            "shelter_beds": [30] * len(years),
            "pit_total": [30] * len(years),
            "flags": [""] * len(years),
        }
    )
    endpoint_audit = pd.DataFrame(
        {"area_id": [area_id] * len(years), "coc_id": ["CO-500"] * len(years), "year": years}
    )
    annual = pd.DataFrame(
        {
            "area_id": [area_id],
            "anchor_cbsa": ["12345"],
            "first_year": [2010],
            "last_year": [2011],
            "disposition": ["accepted"],
            "pit_disposition": ["accepted"],
            "sheltered_disposition": ["accepted"],
            "sheltered_reason": ["Accepted."],
            "flags": [""],
            "sheltered_flags": [""],
        }
    )
    biennial = pd.DataFrame(
        {
            "area_id": [area_id],
            "anchor_cbsa": ["12345"],
            "first_year": [2010],
            "last_year": [2012],
            "disposition": ["held"],
            "pit_disposition": ["held"],
            "flags": ["biennial_evidence_review_incomplete"],
        }
    )
    controls_frames = {
        "population": pd.DataFrame(
            {
                "area_id": [area_id] * len(years),
                "year": years,
                "roster_version": [roster_version] * len(years),
                "population": [100] * len(years),
            }
        ),
        "unemployment": pd.DataFrame(
            {
                "area_id": area_id,
                "year": years + [2024, 2025, 2023, 2025],
                "roster_version": roster_version,
                "period": ["annual_M13"] * len(years)
                + ["matched_2024_25"] * 2 + ["matched_2023_25"] * 2,
                "unemployment_rate": [4.0] * len(years) + [3.4, 3.7, 3.1, 3.9],
                "source_ref": ["annual"] * len(years) + ["adjacent"] * 2 + ["biennial"] * 2,
            }
        ),
        "zori": pd.DataFrame(
            {
                "area_id": [area_id] * len(years),
                "year": years,
                "roster_version": [roster_version] * len(years),
                "zori": [1000] * len(years),
            }
        ),
        "control_support": pd.DataFrame(
            {
                "area_id": [area_id],
                "roster_version": [roster_version],
                "county_fips": ["12345"],
            }
        ),
    }

    def fake_read_parquet_inputs(
        directory: Path, filenames: dict[str, str]
    ) -> dict[str, pd.DataFrame]:
        source = roster_frames if Path(directory) == roster_dir else controls_frames
        return {key: source[key].copy() for key in filenames}

    provenance = ProvenanceBlock(
        geo_type="augmented_msa",
        definition_version=roster_version,
        extra={
            "roster_version": roster_version,
            "input_sha256": {"county_crosswalk": panel_module._sha256(crosswalk_path)},
        },
    )
    monkeypatch.setattr(panel_module, "_read_parquet_inputs", fake_read_parquet_inputs)
    monkeypatch.setattr(panel_module, "read_provenance", lambda path: provenance)
    monkeypatch.setattr(
        panel_module,
        "inherit_matching_legacy_endpoint_overrides",
        lambda *args: pd.DataFrame(),
    )
    monkeypatch.setattr(
        panel_module,
        "merge_2024_2025_hash_witness",
        lambda archive, *args: archive.assign(review_witness=["merged-by-panel"]),
    )
    monkeypatch.setattr(
        panel_module,
        "load_augmented_msa_count_sources",
        lambda root: (pd.DataFrame(), pd.DataFrame()),
    )
    monkeypatch.setattr(
        panel_module,
        "build_augmented_msa_endpoints",
        lambda *args, **kwargs: (endpoint_rows.copy(), endpoint_audit.copy()),
    )
    monkeypatch.setattr(
        panel_module,
        "build_augmented_msa_pair_ledger",
        lambda *args, **kwargs: annual.copy(),
    )
    monkeypatch.setattr(
        panel_module,
        "load_hud_hic_supplement",
        lambda path: (pd.DataFrame(), "fixture-sha256"),
    )
    monkeypatch.setattr(
        panel_module,
        "build_augmented_msa_endpoint_audit",
        lambda frame, supplement, digest: frame.copy(),
    )
    forwarded_archives = []

    def fake_build_biennial(
        endpoints, audit, curation, *, archive_comparisons, gaps_path
    ):
        forwarded_archives.append(archive_comparisons)
        expected_gaps_root = (
            study_root
            if use_external_study_root
            else Path(panel_module.__file__).resolve().parents[2]
        )
        assert Path(gaps_path).is_relative_to(expected_gaps_root)
        return biennial.copy()

    monkeypatch.setattr(
        panel_module,
        "build_augmented_msa_biennial_pair_ledger",
        fake_build_biennial,
    )
    monkeypatch.setattr(
        panel_module,
        "build_augmented_msa_area_audit",
        lambda audit: pd.DataFrame(
            {"area_id": [area_id] * len(years), "year": years, "audit_flags": [""] * len(years)}
        ),
    )
    monkeypatch.setattr(
        panel_module,
        "build_augmented_msa_pair_audit",
        lambda audit, pairs, areas: pd.DataFrame(
            {
                "area_id": pairs["area_id"],
                "first_year": pairs["first_year"],
                "last_year": pairs["last_year"],
                "first_all_columns_shelter_beds": [30] * len(pairs),
                "last_all_columns_shelter_beds": [30] * len(pairs),
                "hic_source_set_change": [False] * len(pairs),
                "pit_source_set_change": [False] * len(pairs),
                "audit_flags": [""] * len(pairs),
            }
        ),
    )
    monkeypatch.setattr(
        panel_module,
        "validate_augmented_msa_panel_frame",
        lambda *args, **kwargs: None,
    )

    outputs = build_augmented_msa_recipe_inputs(
        project_root=root,
        roster_dir=roster_dir,
        controls_dir=controls_dir,
        output_dir=tmp_path / "built",
        archive_comparisons=archive_path,
        study_root=study_root if use_external_study_root else None,
    )

    assert len(forwarded_archives) == 1
    assert forwarded_archives[0]["review_witness"].tolist() == ["merged-by-panel"]
    panel = pd.read_parquet(outputs["panel"]).set_index("year")
    assert panel.loc[2025, "unemployment_rate_matched_2024_25"] == 3.7
    assert panel.loc[2025, "source_ref_matched_2024_25"] == "adjacent"
    assert panel.loc[2025, "source_ref_matched_2023_25"] == "biennial"
    assert panel.loc[[2023, 2025], "unemployment_rate_matched_2023_25"].tolist() == [3.1, 3.9]
    assert pd.isna(panel.loc[2024, "unemployment_rate_matched_2023_25"])
    assert outputs["biennial_pair_ledger"].is_file()
    biennial_frame = pd.read_parquet(outputs["biennial_pair_ledger"])
    annual_keys = set(
        map(
            tuple,
            pd.read_parquet(outputs["pair_ledger"])[["area_id", "first_year", "last_year"]]
            .itertuples(index=False, name=None),
        )
    )
    biennial_keys = set(
        map(
            tuple,
            biennial_frame[["area_id", "first_year", "last_year"]].itertuples(
                index=False, name=None
            ),
        )
    )
    pit_keys = set(
        map(
            tuple,
            pd.read_parquet(outputs["pit_pair_ledger"])[
                ["area_id", "first_year", "last_year"]
            ].itertuples(index=False, name=None),
        )
    )
    assert biennial_frame["max_flag_level"].eq("material").all()
    assert annual_keys.isdisjoint(biennial_keys)
    assert pit_keys.isdisjoint(biennial_keys)
    consumed_paths = {
        entry["path"]
        for entry in read_provenance(outputs["biennial_pair_ledger"]).extra["consumed_inputs"]
    }
    assert any(path.endswith("biennial-count-curation.json") for path in consumed_paths)
    assert any(path.endswith("unsheltered-count-gaps.csv") for path in consumed_paths)
    expected_root = study_root if use_external_study_root else root
    source_controlled_paths = {
        path
        for path in consumed_paths
        if "site-inputs" in path
        and not path.endswith(("unsheltered-count-gaps.csv", "coc-merger-predecessors.csv"))
    }
    assert all(str(expected_root) in path for path in source_controlled_paths)
    merger_provenance_path = (
        expected_root / "recipes/site-inputs/augmented-msa/coc-merger-predecessors.csv"
        if use_external_study_root
        else Path(panel_module.__file__).resolve().parents[2]
        / "recipes/site-inputs/augmented-msa/coc-merger-predecessors.csv"
    )
    assert str(merger_provenance_path) in consumed_paths
    assert next(
        entry["sha256"]
        for entry in read_provenance(outputs["biennial_pair_ledger"]).extra["consumed_inputs"]
        if entry["path"] == str(merger_provenance_path)
    ) == hashlib.sha256(merger_provenance_path.read_bytes()).hexdigest()


def test_public_augmented_msa_study_inputs_resolve_external_shared_root(tmp_path: Path) -> None:
    study_root = tmp_path / "shared"
    exclusions_path = (
        study_root / "recipes/site-inputs/augmented-msa/study-exclusions.csv"
    )
    exclusions_path.parent.mkdir(parents=True)
    exclusions_path.write_text(
        "area_id,anchor_cbsa,decision,reason,scope\n"
        "augmented-12345,12345,exclude,Fixture exclusion,all\n"
    )

    paths = panel_module.augmented_msa_study_input_paths(study_root)
    exclusions = panel_module.load_augmented_msa_study_exclusions(study_root)

    assert paths["annual_count_curation"].is_relative_to(study_root)
    assert paths["biennial_count_curation"].is_relative_to(study_root)
    assert exclusions.loc[0, "area_id"] == "augmented-12345"


def test_scope_stable_with_missing_middle_pit_is_public() -> None:
    from hhplab.sources.augmented_msa_biennial import (
        scope_stable_with_missing_middle_pit,
    )

    audit = pd.DataFrame(
        {
            "area_id": ["augmented-12345"] * 3,
            "coc_id": ["CO-500"] * 3,
            "year": [2022, 2023, 2024],
            "pit_unsheltered": [10, pd.NA, 12],
            "pit_source_coc_ids": ["CO-500", "", "CO-500"],
            "pit_count_operation": ["single", "", "single"],
            "hic_source_coc_ids": ["CO-500"] * 3,
            "hic_count_operation": ["single"] * 3,
        }
    )

    assert scope_stable_with_missing_middle_pit(
        audit, "augmented-12345", ["CO-500"], (2022, 2023, 2024)
    )
