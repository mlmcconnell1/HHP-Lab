"""Small, file-backed-free checks for shelter-pilot cohort helpers."""

import importlib.util
from pathlib import Path

import pandas as pd
import pytest

SCRIPT_PATH = Path(__file__).resolve().parents[1] / "scripts/run_augmented_msa_shelter_pilot.py"
SPEC = importlib.util.spec_from_file_location("augmented_msa_shelter_pilot", SCRIPT_PATH)
PILOT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PILOT)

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


def test_study_exclusions_reader_loads_curated_anchors(tmp_path):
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
        }
    ).to_csv(exclusions_path, index=False)

    assert PILOT.read_study_exclusions(exclusions_path) == {"31700": "Manchester-Nashua"}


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
