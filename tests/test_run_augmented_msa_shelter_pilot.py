"""Small, file-backed-free checks for shelter-pilot cohort helpers."""

import csv
import importlib.util
import json
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

from hhplab.schema.measures import ZORI_PANEL_MEASURE_DICTIONARY

SCRIPT_PATH = Path(__file__).resolve().parents[1] / "scripts/run_augmented_msa_shelter_pilot.py"
SPEC = importlib.util.spec_from_file_location("augmented_msa_shelter_pilot", SCRIPT_PATH)
PILOT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PILOT)

BENCHMARK_FIXTURE_ROWS = [
    {
        "msa_id": "10000",
        "first_year": 2018,
        "last_year": 2019,
        "first_pit_unsheltered": 10,
        "last_pit_unsheltered": 12,
        "first_shelter_beds": 100,
        "last_shelter_beds": 110,
        "first_january_population": 1000,
        "last_january_population": 1010,
        "first_unemployment_rate": 4.0,
        "last_unemployment_rate": 3.5,
    },
    {
        "msa_id": "20000",
        "first_year": 2018,
        "last_year": 2019,
        "first_pit_unsheltered": 20,
        "last_pit_unsheltered": 18,
        "first_shelter_beds": 200,
        "last_shelter_beds": 190,
        "first_january_population": 2000,
        "last_january_population": 2020,
        "first_unemployment_rate": 5.0,
        "last_unemployment_rate": 4.5,
    },
]
BENCHMARK_FIXTURE = pd.DataFrame(BENCHMARK_FIXTURE_ROWS)
ACCEPTANCE_FAILURE_CASES = [
    pytest.param(
        BENCHMARK_FIXTURE.drop(index=0).reset_index(drop=True),
        BENCHMARK_FIXTURE,
        "mismatched accepted pair keys",
        id="missing-accepted-pair",
    ),
    pytest.param(
        pd.concat([BENCHMARK_FIXTURE, BENCHMARK_FIXTURE.iloc[[0]]], ignore_index=True),
        BENCHMARK_FIXTURE,
        "duplicate pair keys",
        id="duplicate-csv-pair",
    ),
    pytest.param(
        BENCHMARK_FIXTURE.assign(first_shelter_beds=[101, 190]),
        BENCHMARK_FIXTURE,
        "changed endpoint values",
        id="changed-endpoint-value",
    ),
    pytest.param(
        BENCHMARK_FIXTURE.assign(first_year=[2017, 2018]),
        BENCHMARK_FIXTURE,
        "mismatched accepted pair keys",
        id="mismatched-pair-key",
    ),
    pytest.param(
        BENCHMARK_FIXTURE,
        pd.concat([BENCHMARK_FIXTURE, BENCHMARK_FIXTURE.iloc[[0]]], ignore_index=True),
        "duplicate pair keys",
        id="duplicate-parquet-pair",
    ),
]
FLOAT_ENDPOINT_TOLERANCE_CASES = [
    pytest.param(1e-12, True, id="round-trip-noise-within-tolerance"),
    pytest.param(0.01, False, id="material-float-change-outside-tolerance"),
]

RELATIVE_THRESHOLD_CASES = [
    pytest.param(60, 100, True, id="at-threshold-included"),
    pytest.param(61, 100, False, id="above-threshold-excluded"),
    pytest.param(-60, 100, True, id="absolute-change-at-threshold"),
    pytest.param(1, 0, False, id="zero-base-not-included"),
]


@pytest.mark.parametrize("change,first_beds,expected", RELATIVE_THRESHOLD_CASES)
def test_relative_bed_change_threshold(change, first_beds, expected):
    frame = pd.DataFrame(
        {"d_beds": [change], "first_shelter_beds": [first_beds]}
    )

    assert bool(PILOT.within_relative_bed_change(frame).iloc[0]) is expected


@pytest.mark.parametrize(
    ("change", "first_beds", "keep_absolute", "keep_combined"),
    [
        pytest.param(1000, 10000, True, True, id="absolute-boundary-passes-both"),
        pytest.param(1001, 100000, False, False, id="absolute-only-flag"),
        pytest.param(61, 100, True, False, id="relative-only-flag"),
        pytest.param(-1000, 2000, True, True, id="negative-boundary-passes-both"),
    ],
)
def test_absolute_and_combined_bed_change_rules(
    change, first_beds, keep_absolute, keep_combined
):
    frame = pd.DataFrame({"d_beds": [change], "first_shelter_beds": [first_beds]})

    assert bool(PILOT.within_absolute_bed_change(frame).iloc[0]) is keep_absolute
    assert bool(PILOT.within_combined_bed_change(frame).iloc[0]) is keep_combined


@pytest.mark.parametrize(
    ("anchor_ids", "expected_area_ids"),
    [
        pytest.param(["10000", "30000"], ["augmented-10000"], id="retain-benchmark-members"),
        pytest.param(["30000", "40000"], [], id="exclude-areas-outside-benchmark"),
    ],
)
def test_benchmark_common_area_filter(anchor_ids, expected_area_ids):
    frame = pd.DataFrame(
        {"area_id": ["augmented-10000", "augmented-30000"], "anchor_cbsa": anchor_ids}
    )
    benchmark = pd.DataFrame({"msa_id": ["10000", "20000"], "eligible": [True, True]})

    result = PILOT.benchmark_common_areas(frame, benchmark)

    assert result.area_id.tolist() == expected_area_ids


@pytest.mark.parametrize(
    ("accepted_csv", "benchmark_panel", "message"), ACCEPTANCE_FAILURE_CASES
)
def test_benchmark_acceptance_contract_rejects_mismatches(
    accepted_csv, benchmark_panel, message
):
    with pytest.raises(ValueError, match=message):
        PILOT.validate_benchmark_acceptance(accepted_csv, benchmark_panel, {})


def test_shipped_benchmark_acceptance_csv_matches_parquet():
    benchmark_panel_path = (
        PILOT.BENCHMARK / "shelter_capacity_pairs__Y2011-2025@B2024.parquet"
    )
    accepted_csv_path = PILOT.BENCHMARK / "inputs/accepted-pairs.csv"
    if not benchmark_panel_path.is_file() or not accepted_csv_path.is_file():
        pytest.skip("Shipped benchmark artifacts are not available in this environment.")

    exclusions = PILOT.read_study_exclusions()
    assert exclusions == {
        "augmented": {"14860": "Bridgeport"},
        "benchmark": {
            "31700": "Manchester-Nashua",
            "14860": "Bridgeport",
        },
    }
    benchmark_panel = pd.read_parquet(benchmark_panel_path)
    accepted_csv = pd.read_csv(accepted_csv_path, dtype={"msa_id": str})

    PILOT.validate_benchmark_acceptance(
        accepted_csv, benchmark_panel, exclusions["benchmark"]
    )


@pytest.mark.parametrize("difference,should_pass", FLOAT_ENDPOINT_TOLERANCE_CASES)
def test_benchmark_acceptance_float_tolerance(difference, should_pass):
    accepted_csv = BENCHMARK_FIXTURE.copy()
    accepted_csv["first_january_population"] = accepted_csv[
        "first_january_population"
    ].astype(float)
    accepted_csv.loc[0, "first_january_population"] += difference

    if should_pass:
        PILOT.validate_benchmark_acceptance(accepted_csv, BENCHMARK_FIXTURE, {})
    else:
        with pytest.raises(ValueError, match="changed endpoint values"):
            PILOT.validate_benchmark_acceptance(accepted_csv, BENCHMARK_FIXTURE, {})


def test_main_rejects_mismatched_csv_before_creating_output(tmp_path, monkeypatch):
    benchmark_path = tmp_path / "benchmark.parquet"
    accepted_path = tmp_path / "accepted.csv"
    output_path = tmp_path / "replay-output"
    benchmark = BENCHMARK_FIXTURE.copy()
    accepted = BENCHMARK_FIXTURE.copy()
    accepted.loc[0, "first_shelter_beds"] += 1
    benchmark.to_parquet(benchmark_path, index=False)
    accepted.to_csv(accepted_path, index=False)
    monkeypatch.setattr(
        "sys.argv",
        [
            "run_augmented_msa_shelter_pilot.py",
            "--input-dir",
            str(tmp_path / "unused-inputs"),
            "--output-dir",
            str(output_path),
            "--benchmark-panel",
            str(benchmark_path),
            "--benchmark-accepted",
            str(accepted_path),
        ],
    )

    with pytest.raises(ValueError, match="changed endpoint values"):
        PILOT.main()

    assert not output_path.exists()


def test_study_exclusions_reader_separates_augmented_and_benchmark_scopes(tmp_path):
    exclusions_path = tmp_path / "study-exclusions.csv"
    pd.DataFrame(
        {
            "area_id": ["augmented-31700"],
            "anchor_cbsa": ["31700"],
            "area_name": ["Manchester-Nashua"],
            "decision": ["exclude"],
            "reason": ["Incomplete metro coverage"],
            "evidence": ["Synthetic evidence"],
            "decided_on": ["2026-12-05"],
            "scope": ["benchmark"],
        }
    ).to_csv(exclusions_path, index=False)

    assert PILOT.read_study_exclusions(exclusions_path) == {
        "augmented": {},
        "benchmark": {"31700": "Manchester-Nashua"},
    }


def test_all_scope_exclusion_applies_to_both_populations(tmp_path):
    exclusions_path = tmp_path / "study-exclusions.csv"
    pd.DataFrame(
        {
            "area_id": ["augmented-14860"],
            "anchor_cbsa": ["14860"],
            "area_name": ["Bridgeport"],
            "decision": ["exclude"],
            "reason": ["Synthetic evidence"],
            "evidence": ["Synthetic evidence"],
            "decided_on": ["2026-12-05"],
            "scope": ["all"],
        }
    ).to_csv(exclusions_path, index=False)

    assert PILOT.read_study_exclusions(exclusions_path) == {
        "augmented": {"14860": "Bridgeport"},
        "benchmark": {"14860": "Bridgeport"},
    }


@pytest.mark.parametrize("public", [True, False], ids=["public", "private"])
def test_driver_projects_only_public_evidence_and_replay_inputs(tmp_path, monkeypatch, public):
    inputs = PILOT.PACKAGE / "release-r2/package/shelter-pilot-public/source"
    panel = inputs / PILOT.PANEL_NAME
    if not panel.is_file() or "zori" not in pq.read_schema(panel).names:
        pytest.skip("Original release-r2 inputs with ZORI are unavailable")

    # Exercise the file writers without running the full regression suite.
    monkeypatch.setattr(PILOT, "fit_skip_reason", lambda *args, **kwargs: "fixture")
    output = tmp_path / "pilot"
    monkeypatch.setattr("sys.argv", [
        str(SCRIPT_PATH), "--input-dir", str(inputs), "--output-dir", str(output),
        "--benchmark-panel", str(inputs / "benchmark_pairs.parquet"),
        "--benchmark-accepted", str(inputs / "benchmark_accepted_pairs.csv"),
        *(["--public"] if public else []),
    ])
    PILOT.main()
    manifest = json.loads((output / "run_manifest.json").read_text())
    shipped = output / "source" / PILOT.PANEL_NAME
    assert manifest["panel_sha256"] == PILOT._hash(shipped)
    assert manifest["original_inputs_sha256"][PILOT.PANEL_NAME] == PILOT._hash(panel)
    assert ("zori" in pq.read_schema(shipped).names) == (not public)
    with (output / "augmented_triplets.csv").open() as stream:
        header = next(csv.reader(stream))
    assert ("first_zori" in header) == (not public)
    assert len(header) == len(set(header))


def test_public_pair_and_triplet_sidefiles_use_declared_columns():
    zillow_columns = {
        entry.column
        for entry in ZORI_PANEL_MEASURE_DICTIONARY
        if entry.source_provider == "zillow"
    }
    input_columns = {
        **{column: [1] for column in PILOT.PUBLIC_SIDEFILE_COLUMNS},
        "zori": [100.0],
        "first_zori": [99.0],
        "last_zori": [101.0],
        "zori_coc": [102.0],
        "unrelated_extra_measure": [5],
    }
    frame = pd.DataFrame(input_columns)

    pair = PILOT.public_sidefile(frame)
    triplet = PILOT.public_sidefile(
        frame.assign(d_beds_prior=[-2], first_year_prior=[2018], last_year_prior=[2019])
    )

    assert pair.columns.is_unique and triplet.columns.is_unique
    assert {"first_year_prior", "last_year_prior"} <= set(triplet)
    assert "unrelated_extra_measure" not in pair
    assert "zori" not in pair
    assert "first_zori" not in pair
    assert "last_zori" not in pair
    assert not (zillow_columns & set(pair.columns))
    assert not ({"zori", "first_zori", "last_zori"} & set(triplet.columns))
    assert "d_unsheltered" in pair
    assert "first_shelter_beds" in pair
    assert "d_beds_prior" in triplet


def test_public_source_inputs_are_positive_allowlisted_and_replay_complete():
    panel = pd.DataFrame(
        {
            **{column: [1] for column in PILOT.PUBLIC_SOURCE_PANEL_COLUMNS},
            "zori": [2.0],
            "zori_coverage_ratio": [0.9],
            "definition_version_zori": ["v1"],
            "unknown_measure": [3],
        }
    )
    projected_panel = PILOT.public_source_frame(panel, PILOT.PUBLIC_SOURCE_PANEL_COLUMNS)
    assert set(projected_panel.columns) == set(PILOT.PUBLIC_SOURCE_PANEL_COLUMNS)
    assert not any("zori" in column for column in projected_panel.columns)


@pytest.mark.parametrize(
    ("columns", "required"),
    [
        (
            PILOT.PUBLIC_SOURCE_LEDGER_COLUMNS,
            {
                "first_year_pit_sheltered_exclusion",
                "first_year_shelter_beds_exclusion",
                "sensitivity_first_shelter_beds",
                "sensitivity_last_shelter_beds",
            },
        ),
        (
            PILOT.PUBLIC_SOURCE_BENCHMARK_COLUMNS,
            {"d_unsheltered", "d_beds", "d_population", "d_unemployment"},
        ),
    ],
    ids=["ledger", "benchmark"],
)
def test_public_replay_inputs_keep_required_fields(columns, required):
    source_frame = pd.DataFrame({**{column: [1] for column in columns}, "extra": [2]})
    projected = PILOT.public_source_frame(source_frame, columns)
    assert required <= set(projected.columns)
    assert "extra" not in projected


def test_public_source_panel_allowlist_retains_model_support_columns():
    assert {
        "pit_total",
        "pit_sheltered",
        "all_columns_shelter_beds",
        "population_vintage",
        "pit_sensitivity_total",
        "pit_sensitivity_unsheltered",
        "hic_sensitivity_shelter_beds",
        "unemployment_rate_annual_m13",
        "unemployment_rate_matched_2024_25",
        "unemployment_rate_matched_2023_25",
        "source_ref_matched_2023_25",
        "source_digests_matched_2023_25",
        "source_vintage_matched_2023_25",
    } <= set(PILOT.PUBLIC_SOURCE_PANEL_COLUMNS)
    assert {
        "unemployment_period",
        "first_source_ref_matched_2023_25",
        "last_source_ref_matched_2023_25",
        "first_source_digests_matched_2023_25",
        "last_source_digests_matched_2023_25",
        "first_source_vintage_matched_2023_25",
        "last_source_vintage_matched_2023_25",
    } <= set(PILOT.PUBLIC_SIDEFILE_COLUMNS)


def _period_selection_fixture(tmp_path, *, include_2023_25):
    years = (2019, 2020, 2023, 2024, 2025)
    panel_rows = []
    for year in years:
        row = {
            "area_id": "area-1",
            "anchor_cbsa": "10000",
            "year": year,
            "pit_unsheltered": year - 2000,
            "shelter_beds": year - 1900,
            "population": year * 10,
            "pit_status": "observed",
            "hic_status": "observed",
            "unemployment_rate_annual_m13": float(year - 2010),
            "unemployment_rate_matched_2024_25": float(year - 2015),
            "source_ref_annual_m13": f"annual-{year}",
            "source_digests_annual_m13": f"annual-digest-{year}",
            "source_vintage_annual_m13": "annual-vintage",
            "source_ref_matched_2024_25": f"matched24-{year}",
            "source_digests_matched_2024_25": f"matched24-digest-{year}",
            "source_vintage_matched_2024_25": "matched24-vintage",
        }
        if include_2023_25:
            row.update(
                {
                    "unemployment_rate_matched_2023_25": float(year - 2017),
                    "source_ref_matched_2023_25": f"matched23-{year}",
                    "source_digests_matched_2023_25": f"matched23-digest-{year}",
                    "source_vintage_matched_2023_25": "matched23-vintage",
                }
            )
        panel_rows.append(row)
    ledger_rows = [
        {
            "area_id": "area-1",
            "anchor_cbsa": "10000",
            "first_year": first_year,
            "last_year": last_year,
            "disposition": "accepted",
            "reason": "",
            "flags": "",
        }
        for first_year, last_year in (
            (2019, 2020),
            (2019, 2025),
            (2023, 2025),
            (2024, 2025),
        )
    ]
    panel_path = tmp_path / "period-panel.parquet"
    ledger_path = tmp_path / "period-ledger.parquet"
    pd.DataFrame(panel_rows).to_parquet(panel_path)
    pd.DataFrame(ledger_rows).to_parquet(ledger_path)
    return panel_path, ledger_path


def test_unemployment_period_controls_and_provenance_are_selected_by_pair_years(tmp_path):
    panel_path, ledger_path = _period_selection_fixture(
        tmp_path, include_2023_25=True
    )

    pairs = PILOT.build_augmented_pairs(panel_path, ledger_path, exclusions={})
    annual, matched_2023, matched_2024 = [
        pairs.loc[pairs.first_year.eq(first_year)].iloc[0]
        for first_year in (2019, 2023, 2024)
    ]
    unsupported = pairs.loc[pairs.last_year.eq(2025) & pairs.first_year.eq(2019)].iloc[0]

    assert annual.unemployment_period == "annual_M13"
    assert (annual.first_unemployment_rate, annual.last_unemployment_rate) == (9, 10)
    assert unsupported.unemployment_period == "unavailable"
    assert not unsupported.eligible
    assert matched_2023.unemployment_period == "matched_2023_25"
    assert (matched_2023.first_unemployment_rate, matched_2023.last_unemployment_rate) == (6, 8)
    assert matched_2023.first_source_ref_matched_2023_25 == "matched23-2023"
    assert matched_2023.last_source_ref_matched_2023_25 == "matched23-2025"
    assert matched_2023.first_source_digests_matched_2023_25 == "matched23-digest-2023"
    assert matched_2023.last_source_vintage_matched_2023_25 == "matched23-vintage"
    assert matched_2024.unemployment_period == "matched_2024_25"
    assert (matched_2024.first_unemployment_rate, matched_2024.last_unemployment_rate) == (9, 10)


def test_old_panel_keeps_annual_controls_and_marks_2023_25_unavailable(tmp_path):
    panel_path, ledger_path = _period_selection_fixture(
        tmp_path, include_2023_25=False
    )

    pairs = PILOT.build_augmented_pairs(panel_path, ledger_path, exclusions={})
    annual = pairs.loc[pairs.first_year.eq(2019)].iloc[0]
    matched_2023 = pairs.loc[pairs.first_year.eq(2023)].iloc[0]

    assert annual.eligible
    assert annual.unemployment_period == "annual_M13"
    assert matched_2023.unemployment_period == "matched_2023_25"
    assert pd.isna(matched_2023.first_unemployment_rate)
    assert pd.isna(matched_2023.last_unemployment_rate)
    assert not matched_2023.eligible
    assert matched_2023.hold_or_missing_reason == "Missing controls"


def test_nonfinite_control_rates_are_ineligible(tmp_path):
    panel_path, ledger_path = _period_selection_fixture(
        tmp_path, include_2023_25=False
    )
    panel = pd.read_parquet(panel_path)
    panel.loc[panel.year.eq(2020), "unemployment_rate_annual_m13"] = float("inf")
    panel.to_parquet(panel_path)

    pair = PILOT.build_augmented_pairs(panel_path, ledger_path, exclusions={}).iloc[0]

    assert not pair.complete_controls
    assert not pair.eligible
    assert pair.hold_or_missing_reason == "Missing controls"


def test_study_exclusions_reader_reports_missing_curation_file(tmp_path):
    missing_file_message = "Restore recipes/site-inputs/augmented-msa/study-exclusions.csv"
    with pytest.raises(FileNotFoundError, match=missing_file_message):
        PILOT.read_study_exclusions(tmp_path / "missing.csv")


@pytest.mark.parametrize(
    ("n_pairs", "vary_exposure", "expected_reason"),
    [
        pytest.param(7, True, "below_min_fit_pairs:7<10", id="below-minimum"),
        pytest.param(10, False, "rank_deficient_after_year_effects:2/3", id="rank-deficient"),
        pytest.param(10, True, "", id="identified-design"),
    ],
)
def test_fit_skip_reason(n_pairs, vary_exposure, expected_reason):
    frame = pd.DataFrame(
        {
            "year": [2011] * (n_pairs // 2) + [2012] * (n_pairs - n_pairs // 2),
            "d_beds": list(range(n_pairs)) if vary_exposure else [1] * n_pairs,
            "d_population": [0, 1, 3, 2, 5, 2, 0, 4, 1, 6][:n_pairs],
            "d_unemployment": [2, 0, 1, 5, 3, 1, 6, 2, 4, 0][:n_pairs],
        }
    )

    assert PILOT.fit_skip_reason(frame) == expected_reason


def test_sheltered_pair_eligibility_uses_sheltered_ledger_decisions(tmp_path):
    exclusion = 3
    panel = pd.DataFrame(
        [
            {
                "area_id": area,
                "anchor_cbsa": cbsa,
                "year": year,
                "pit_unsheltered": 10 + year - 2018,
                "sheltered_count": 20 + year - 2018,
                "pit_sheltered": 20 + year - 2018,
                "pit_total": 30 + 2 * (year - 2018),
                "shelter_beds": 30 + year - 2018,
                "population": 1000 + year - 2018,
                "pit_status": "observed",
                "hic_status": "observed",
                "unemployment_rate_annual_m13": 4.0 + (year - 2018) / 10,
                "unemployment_rate_matched_2024_25": 4.0 + (year - 2018) / 10,
            }
            for area, cbsa in (("area-1", "10000"), ("area-2", "20000"))
            for year in (2018, 2019)
        ]
    )
    ledger = pd.DataFrame(
        [
            {
                "area_id": area,
                "anchor_cbsa": cbsa,
                "first_year": 2018,
                "last_year": 2019,
                "disposition": pit_disposition,
                "pit_disposition": pit_disposition,
                "sheltered_disposition": sheltered_disposition,
                "first_year_pit_sheltered_exclusion": exclusion,
                "sheltered_reason": "fixture decision",
                "reason": "fixture decision",
                "flags": "",
                "sheltered_flags": "",
                "sheltered_complete": True,
                "sheltered_max_flag_level": "none",
            }
            for area, cbsa, pit_disposition, sheltered_disposition in (
                ("area-1", "10000", "held", "accepted"),
                ("area-2", "20000", "accepted", "held"),
            )
        ]
    )
    panel_path, ledger_path = tmp_path / "panel.parquet", tmp_path / "ledger.parquet"
    panel.to_parquet(panel_path)
    ledger.to_parquet(ledger_path)

    pairs = PILOT.build_augmented_pairs(
        panel_path, ledger_path, exclusions={}, outcome="sheltered"
    )

    assert pairs.sheltered_eligible.tolist() == [True, False]
    assert pairs.unsheltered_eligible.tolist() == [False, True]
    assert pairs.first_sheltered_count.eq(20).all()
    assert pairs.d_sheltered.eq(1 + exclusion).all()
    assert pairs.loc[1, "hold_or_missing_reason"] == "fixture decision"


@pytest.mark.parametrize(
    "flags,expected",
    [
        ("sheltered_exceeds_year_round_beds", True),
        ("other|sheltered_non_year_round_capacity", True),
        ("other", False),
        ("", False),
    ],
)
def test_sheltered_excess_screen_uses_reviewed_flags(flags, expected):
    frame = pd.DataFrame({"analysis_flags": [flags]})
    assert PILOT.has_sheltered_excess_flags(frame).tolist() == [expected]


def test_sheltered_outcome_is_added_only_to_selected_public_projection():
    frame = pd.DataFrame(
        {
            "d_unsheltered": [1],
            "d_sheltered": [2],
            "first_sheltered_count": [10],
            "last_sheltered_count": [12],
        }
    )

    default_projection = PILOT.public_sidefile(frame)
    sheltered_projection = PILOT.public_sidefile(frame, sheltered=True)

    assert "d_sheltered" not in default_projection
    assert {"d_sheltered", "first_sheltered_count", "last_sheltered_count"} <= set(
        sheltered_projection
    )


def test_substitute_bed_change_keeps_primary_values_when_alternative_is_missing():
    frame = pd.DataFrame(
        {
            "d_beds": [10, 20, 30, 40],
            "d_sensitivity_beds": [100, None, -300, None],
        }
    )

    substituted, n_alternative = PILOT.substitute_bed_change(frame, "d_sensitivity_beds")

    assert n_alternative == 2
    assert substituted.d_beds.tolist() == [100, 20, -300, 40]


# Columns the Results V2 fit reads: identifiers and year effects need sources too.
PANEL_MODEL_COLUMNS = ["geo_id", "year", "d_unsheltered", "d_beds_per_100",
                       "lag_d_beds_per_100", *PILOT.CONTROLS]
PANEL_SAMPLE_COLUMNS = ["first_year", "last_year", "analysis_flags", "max_flag_level"]


@pytest.mark.parametrize("column", PANEL_MODEL_COLUMNS)
def test_panel_model_columns_have_registered_sources(column):
    from hhplab.sources.coverage import (
        CORE_SOURCE_COVERAGE_SPECS,
        STUDY_SOURCE_COVERAGE_SPECS,
    )

    lineage = PILOT.panel_source_lineage(PANEL_SAMPLE_COLUMNS)
    specs = [*CORE_SOURCE_COVERAGE_SPECS.values(), *STUDY_SOURCE_COVERAGE_SPECS.values()]
    # Results lineage resolves either a catalog key or a "provider/product" ID.
    known = {spec.source_id for spec in specs} | {
        f"{spec.provider}/{spec.product}" for spec in specs
    }
    assert lineage[column], f"{column} has empty lineage"
    assert set(lineage[column]) <= known


@pytest.mark.parametrize("geo", ["area_id", "msa_id"])
def test_panel_lineage_keeps_the_native_geography_key(geo):
    # The benchmark target is keyed on msa_id and the augmented one on area_id.
    lineage = PILOT.panel_source_lineage(PANEL_SAMPLE_COLUMNS, geo)
    assert set(lineage) == set(PANEL_MODEL_COLUMNS) | set(PANEL_SAMPLE_COLUMNS) | {geo}
    assert lineage[geo] == lineage["geo_id"]


WITHHELD = {"path": "panels/cbsa.parquet", "reason": "withheld_input"}
MISSING = {"path": "tables/x.csv", "reason": "missing_copy"}
# The two reasons a real strict public bundle reported on 2026-12-10.
WITHHELD_BY_TERMS = {"path": "tables/coefficients.csv",
                     "reason": "source_terms_withheld"}
PANEL_WITHHELD = {"path": "panels/cbsa.parquet", "reason": "required_panel_withheld"}
VERIFICATION_CASES = [
    # (label, report, public, acceptable)
    ("private-pass", {"integrity": "pass", "reproducibility": "pass"}, False, True),
    ("private-partial", {"integrity": "pass", "reproducibility": "partial",
                         "unavailable": [WITHHELD]}, False, False),
    ("public-withheld", {"integrity": "pass", "reproducibility": "partial",
                         "unavailable": [WITHHELD]}, True, True),
    ("public-terms-withheld", {"integrity": "pass", "reproducibility": "partial",
                               "unavailable": [WITHHELD_BY_TERMS, PANEL_WITHHELD]},
     True, True),
    ("public-other-unavailable", {"integrity": "pass", "reproducibility": "partial",
                                  "unavailable": [WITHHELD, MISSING]}, True, False),
    ("public-differences", {"integrity": "pass", "reproducibility": "partial",
                            "unavailable": [WITHHELD], "differences": [{"x": 1}]}, True, False),
    ("public-no-reason", {"integrity": "pass", "reproducibility": "partial"}, True, False),
    ("public-fail", {"integrity": "pass", "reproducibility": "fail"}, True, False),
    ("integrity-fail", {"integrity": "fail", "reproducibility": "pass"}, True, False),
]


@pytest.mark.parametrize(
    ("report", "public", "acceptable"),
    [case[1:] for case in VERIFICATION_CASES],
    ids=[case[0] for case in VERIFICATION_CASES],
)
def test_verification_acceptable(report, public, acceptable):
    assert PILOT.verification_acceptable(report, public=public) is acceptable


@pytest.mark.parametrize("column,status", [("year", "pass"), ("lag_zori", "fail")])
def test_public_receipt_records_audit_before_release(tmp_path, column, status):
    (tmp_path / "side.csv").write_text(f"{column}\n2024\n")
    if status == "fail":
        with pytest.raises(RuntimeError, match="Public package audit failed"):
            PILOT.write_public_receipt(tmp_path)
    else:
        assert PILOT.write_public_receipt(tmp_path)["status"] == status
    receipt = json.loads((tmp_path / "verification_receipt.json").read_text())
    audit = receipt["package_audit"]
    assert audit["status"] == status
    assert audit["files"][0]["path"] == "side.csv"
    assert audit["audited_tables_sha256"] == PILOT.audit_package(tmp_path).audited_tables_sha256
