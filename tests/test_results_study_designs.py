"""Tests for the study design checks supported by prepared results samples."""

from itertools import product

import numpy as np
import pandas as pd
import pytest

from hhplab.analysis.contracts import ResolvedSampleFrame
from hhplab.analysis.study_designs import run_check


def resolved(frame: pd.DataFrame, geo: str = "geo", year: str = "year"):
    keys = tuple(zip(frame[geo], frame[year], strict=True))
    return ResolvedSampleFrame(frame, keys, geo, year)


def test_coding_bounds_keep_same_denominator_and_apply_weights():
    frame = pd.DataFrame({
        "geo": ["a", "b", "c", "d"],
        "year": [2020] * 4,
        "lower": [0, 0, 1, 1],
        "upper": [1, 0, 1, 1],
        "weight": [1.0, 2.0, 3.0, 4.0],
    })
    result = run_check(
        resolved(frame),
        {"weights": "weight"},
        {"kind": "coding_bounds", "lower": "lower", "upper": "upper"},
    )
    assert result == {
        "n": 4,
        "unresolved": 1,
        "lower_share": 0.7,
        "upper_share": 0.8,
        "uncertainty": "coding_only",
    }


@pytest.mark.parametrize(
    "lower, upper",
    [([0, 1], [0, 0]), ([0, 2], [1, 1]), ([0, np.nan], [1, 1])],
    ids=["reversed", "nonbinary", "missing"],
)
def test_coding_bounds_reject_invalid_binary_endpoints(lower, upper):
    frame = pd.DataFrame({"geo": ["a", "b"], "year": [2020, 2020],
                          "lo": lower, "hi": upper})
    with pytest.raises(ValueError, match="ordered binary indicators"):
        run_check(
            resolved(frame), {"weights": None},
            {"kind": "coding_bounds", "lower": "lo", "upper": "hi"},
        )


def sustained_request(**overrides):
    request = {
        "kind": "sustained",
        "baseline": "u0",
        "first_gain": "early",
        "retained_gain": "total",
        "outcome_change": "change",
        "share": 0.5,
        "stable_limit": 10.0,
        "strict": True,
        "retain_all": False,
    }
    request.update(overrides)
    return request


def test_sustained_uses_strict_expansion_threshold_and_rejects_reduced_gain():
    frame = pd.DataFrame({
        "geo": ["gain", "reduced", "boundary", "stable"],
        "year": [2020] * 4,
        "u0": [100.0, 100.0, 100.0, 100.0],
        "early": [51.0, 60.0, 50.0, 5.0],
        "total": [51.0, 50.0, 50.0, 10.0],
        "change": [40.0, 8.0, 12.0, 10.0],
    })
    result = run_check(resolved(frame), {}, sustained_request())
    assert result["retained"] == 1
    assert result["reversed_or_reduced"] == 1
    assert result["stable"] == 1
    assert result["matched"] == 1
    assert result["mean_paired_difference"] == 30.0


def test_sustained_percentage_stability_checks_both_legs_and_reuses_controls():
    frame = pd.DataFrame({
        "geo": ["gain1", "gain2", "stable", "drift"],
        "year": [2020] * 4,
        "u0": [100.0, 110.0, 105.0, 105.0],
        "early": [60.0, 70.0, 5.0, 5.0],
        "total": [60.0, 70.0, 10.0, 16.0],
        "change": [20.0, 30.0, 3.0, 9.0],
        "beds0": [100.0, 100.0, 100.0, 100.0],
    })
    result = run_check(
        resolved(frame), {},
        sustained_request(stable_limit=0.05, starting_inventory="beds0"),
    )
    assert result["retained"] == 2
    assert result["stable"] == 1
    assert result["matched"] == 2
    assert result["distinct_controls"] == 1
    assert result["maximum_reuse"] == 2
    assert result["mean_paired_difference"] == 22.0


def test_sustained_absolute_stability_uses_each_year_limit():
    frame = pd.DataFrame({
        "geo": ["gain", "stable", "unstable"],
        "year": [2020] * 3,
        "u0": [80.0, 100.0, 100.0],
        "early": [41.0, 10.0, 10.0],
        "total": [42.0, 20.0, 21.0],
        "change": [10.0, 2.0, 8.0],
    })
    result = run_check(
        resolved(frame), {}, sustained_request(stable_limit=10.0)
    )
    assert result["retained"] == 1
    assert result["stable"] == 1
    assert result["matched"] == 1


def test_sustained_nearest_match_tie_breaks_by_ascending_area_id():
    frame = pd.DataFrame({
        "geo": ["expansion", "z-control", "a-control"],
        "year": [2020] * 3,
        "u0": [99.0, 49.0, 199.0],
        "early": [50.0, 0.0, 0.0],
        "total": [50.0, 0.0, 0.0],
        "change": [25.0, 15.0, 5.0],
    })
    result = run_check(resolved(frame), {}, sustained_request())
    assert result["matched"] == 1
    assert result["mean_paired_difference"] == 20.0
    assert result["mean_baseline_difference"] == -100.0


def test_sustained_numeric_area_ties_use_numeric_ascending_order():
    frame = pd.DataFrame({
        "geo": [1000, 10, 2],
        "year": [2020] * 3,
        "u0": [99.0, 49.0, 199.0],
        "early": [50.0, 0.0, 0.0],
        "total": [50.0, 0.0, 0.0],
        "change": [25.0, 15.0, 5.0],
    })
    result = run_check(resolved(frame), {}, sustained_request())
    # The equally distant controls have IDs 10 and 2, so numeric order selects 2.
    assert result["mean_paired_difference"] == 20.0


def test_sustained_leaves_expansions_unmatched_without_same_year_support():
    frame = pd.DataFrame({
        "geo": ["expansion", "other-year-control"],
        "year": [2020, 2021],
        "u0": [100.0, 100.0],
        "early": [60.0, 0.0],
        "total": [60.0, 0.0],
        "change": [20.0, 5.0],
    })
    result = run_check(resolved(frame), {}, sustained_request())
    assert result["retained"] == 1
    assert result["matched"] == 0
    assert result["unmatched"] == 1
    assert result["distinct_controls"] == 0
    assert result["maximum_reuse"] == 0
    assert result["mean_paired_difference"] is None


def test_sustained_rejects_negative_or_nonfinite_prepared_values():
    frame = pd.DataFrame({
        "geo": ["bad"], "year": [2020], "u0": [-1.0],
        "early": [0.0], "total": [0.0], "change": [0.0],
    })
    with pytest.raises(ValueError, match="finite values and nonnegative baselines"):
        run_check(resolved(frame), {}, sustained_request())


def test_threshold_scan_marks_unsupported_candidates_and_adjusts_all_candidates():
    rows = []
    for geography, year_index in product(range(12), range(3)):
        x = float(geography)
        control = float(year_index)
        rows.append({
            "geo": f"g{geography}",
            "year": 2018 + year_index,
            "cluster": f"g{geography}",
            "x": x,
            "control": control,
            "y": 0.2 * x + 0.4 * control + ((geography * 3 + year_index) % 5) * 0.3,
        })
    sample = resolved(pd.DataFrame(rows))
    spec = {
        "id": "model",
        "outcome": "y",
        "predictors": ["x"],
        "controls": ["control"],
        "fixed_effects": [],
        "inference": {"method": "clustered", "cluster_by": "cluster"},
    }
    result = run_check(
        sample, spec,
        {"kind": "threshold_scan", "term": "x", "thresholds": [3.0, 7.0, 100.0],
         "min_geographies": 3},
    )
    first, second, unsupported = result["candidates"]
    assert first["status"] == second["status"] == "evaluated"
    assert first["adjusted_p"] == pytest.approx(min(1.0, first["p"] * 3))
    assert second["adjusted_p"] == pytest.approx(min(1.0, second["p"] * 3))
    assert unsupported == {"threshold": 100.0, "geographies": [12, 0],
                           "status": "insufficient_support"}
    assert result["adjustment"] == "bonferroni"


def test_threshold_scan_rejects_nonclustered_inference_and_reserved_column():
    frame = pd.DataFrame({
        "geo": [f"g{i}" for i in range(8)], "year": [2020] * 8,
        "cluster": [f"c{i}" for i in range(8)], "x": np.arange(8, dtype=float),
        "y": np.arange(8, dtype=float) ** 2,
    })
    sample = resolved(frame)
    spec = {"id": "model", "outcome": "y", "predictors": ["x"],
            "inference": {"method": "classical", "cluster_by": "cluster"}}
    request = {"kind": "threshold_scan", "term": "x", "thresholds": [2.0],
               "min_geographies": 2}
    with pytest.raises(ValueError, match="requires clustered OLS"):
        run_check(sample, spec, request)

    frame["__threshold_hinge"] = 0.0
    sample = resolved(frame)
    spec["inference"]["method"] = "clustered"
    with pytest.raises(ValueError, match="reserved threshold column"):
        run_check(sample, spec, request)
