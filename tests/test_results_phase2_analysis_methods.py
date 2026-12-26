"""Focused contracts for Phase 2 lagged and weighted descriptive methods."""

from __future__ import annotations

import pandas as pd
import pytest

from hhplab.analysis.contracts import AnalysisError, ResolvedSampleFrame
from hhplab.analysis.inspection import describe_resolved_sample
from hhplab.analysis.lagged import lagged_associations_resolved_sample
from hhplab.recipe.loader import load_recipe
from hhplab.recipe.results_plan import plan_results
from hhplab.recipe.schema_results import LaggedAssociationAnalysis
from hhplab.schema.results import validate_result_rows

WEIGHTED_VALUES = [0.0, 10.0, 20.0]
WEIGHTED_WEIGHTS = [1.0, 2.0, 1.0]
SCALED_WEIGHTS = [7.0 * weight for weight in WEIGHTED_WEIGHTS]
HUGE_WEIGHTS = [4e307 * weight for weight in WEIGHTED_WEIGHTS]


def _sample(rows: list[dict[str, object]]) -> ResolvedSampleFrame:
    frame = pd.DataFrame(rows)
    return ResolvedSampleFrame(
        frame=frame,
        row_keys=tuple(zip(frame["geo"], frame["year"], strict=True)),
        geo_key="geo",
        time_key="year",
    )


def test_lagged_association_matches_exact_calendar_years_and_validates_rows() -> None:
    sample = _sample(
        [
            {"geo": "A", "year": 2020, "x": 1.0, "y": 0.0},
            {"geo": "A", "year": 2022, "x": 99.0, "y": 10.0},
            {"geo": "B", "year": 2020, "x": 2.0, "y": 0.0},
            {"geo": "B", "year": 2022, "x": 99.0, "y": 20.0},
        ]
    )

    lag_one = lagged_associations_resolved_sample(
        sample,
        analysis_id="lagged",
        variant_id="base",
        outcome="y",
        predictors=["x"],
        lag=1,
    )
    lag_two = lagged_associations_resolved_sample(
        sample,
        analysis_id="lagged",
        variant_id="base",
        outcome="y",
        predictors=["x"],
        lag=2,
    )

    assert lag_one.iloc[0][["n", "status", "reason"]].tolist() == [
        0,
        "not_evaluated",
        "no_matching_pairs",
    ]
    assert lag_two.iloc[0]["n"] == 2
    assert lag_two.iloc[0]["correlation"] == pytest.approx(1.0)
    assert lag_two.iloc[0]["status"] == "evaluated"
    assert lag_two.iloc[0]["reason"] is None
    assert lag_two.attrs["row_keys"] == sample.row_keys
    validate_result_rows("lagged_associations", lag_two.to_dict(orient="records"))


def test_lagged_association_allows_outcome_autocorrelation() -> None:
    sample = _sample(
        [
            {"geo": "A", "year": 2020, "y": 1.0},
            {"geo": "A", "year": 2021, "y": 2.0},
            {"geo": "A", "year": 2022, "y": 3.0},
            {"geo": "B", "year": 2020, "y": 1.0},
            {"geo": "B", "year": 2021, "y": 2.0},
            {"geo": "B", "year": 2022, "y": 3.0},
        ]
    )

    result = lagged_associations_resolved_sample(
        sample,
        analysis_id="autocorrelation",
        variant_id="base",
        outcome="y",
        predictors=["y"],
        lag=1,
    )

    assert result.loc[0, "n"] == 4
    assert result.loc[0, "correlation"] == pytest.approx(1.0)


@pytest.mark.parametrize(
    "bad_year",
    ["2020.0", "not-a-year", "Infinity"],
    ids=["decimal-string", "nonnumeric", "nonfinite"],
)
def test_lagged_association_rejects_non_integral_year_values(bad_year: object) -> None:
    sample = _sample(
        [
            {"geo": "A", "year": bad_year, "x": 1.0, "y": 2.0},
            {"geo": "A", "year": 2021, "x": 2.0, "y": 4.0},
        ]
    )

    with pytest.raises(AnalysisError, match="exact integral years"):
        lagged_associations_resolved_sample(
            sample,
            analysis_id="invalid-year",
            variant_id="base",
            outcome="y",
            predictors=["x"],
            lag=1,
        )


@pytest.mark.parametrize(
    "bad_value",
    [float("inf"), float("-inf"), "not numeric"],
    ids=["positive-infinity", "negative-infinity", "nonnumeric"],
)
def test_lagged_association_rejects_unusable_resolved_sample_values(bad_value: object) -> None:
    sample = _sample(
        [
            {"geo": "A", "year": 2020, "x": 1.0, "y": 2.0},
            {"geo": "A", "year": 2021, "x": bad_value, "y": 4.0},
        ]
    )

    error = "nonfinite" if isinstance(bad_value, float) else "nonnumeric"
    with pytest.raises(AnalysisError, match=error):
        lagged_associations_resolved_sample(
            sample,
            analysis_id="invalid-value",
            variant_id="base",
            outcome="y",
            predictors=["x"],
            lag=1,
        )


@pytest.mark.parametrize(
    "weights",
    [WEIGHTED_WEIGHTS, SCALED_WEIGHTS, HUGE_WEIGHTS],
    ids=["base-scale", "rescaled", "large-finite-weights"],
)
def test_weighted_descriptive_statistics_are_scale_invariant(weights: list[float]) -> None:
    sample = _sample(
        [
            {
                "geo": f"g{index}",
                "year": 2020,
                "group": "all",
                "value": value,
                "weight": weight,
            }
            for index, (value, weight) in enumerate(zip(WEIGHTED_VALUES, weights, strict=True))
        ]
    )
    result = describe_resolved_sample(
        sample,
        analysis_id="weighted",
        variant_id="base",
        columns=["value"],
        stats=["n", "mean", "sd", "p25", "median", "p75", {"share_gte": {"value": 10}}],
        by=["group"],
        weights="weight",
    ).set_index("stat")

    assert result.loc["n", "value"] == 3
    assert result.loc["mean", "value"] == pytest.approx(10.0)
    assert result.loc["sd", "value"] == pytest.approx(80.0**0.5)
    assert result.loc["p25", "value"] == pytest.approx(10.0 / 3.0)
    assert result.loc["median", "value"] == pytest.approx(10.0)
    assert result.loc["p75", "value"] == pytest.approx(50.0 / 3.0)
    assert result.loc["share_gte", "value"] == pytest.approx(0.75)
    assert result.attrs["row_keys"] == sample.row_keys
    validate_result_rows("descriptive_stats", result.reset_index().to_dict(orient="records"))


def test_dispatch_executes_lagged_association_with_sample_identity() -> None:
    from hhplab.recipe.executor.analyses import execute_analysis

    sample = _sample(
        [
            {"geo": "A", "year": 2020, "x": 1.0, "y": 10.0},
            {"geo": "A", "year": 2021, "x": 2.0, "y": 20.0},
            {"geo": "B", "year": 2020, "x": 3.0, "y": 30.0},
            {"geo": "B", "year": 2021, "x": 4.0, "y": 40.0},
        ]
    )
    plan = {
        "analysis_id": "lagged",
        "variant_id": "base",
        "result_key": "lagged@base",
        "sample_source": "lagged@base",
        "effective_spec": {
            "method": "lagged_association",
            "outcome": "y",
            "predictors": ["x"],
            "years": 1,
        },
    }

    result = execute_analysis(plan, sample)

    assert result["status"] == "complete", result
    assert result["lagged_associations"][0]["correlation"] == pytest.approx(1.0)
    assert result["lagged_associations"][0]["lag"] == 1


def test_planning_carries_lag_and_descriptive_weight_inputs_into_samples() -> None:
    recipe = load_recipe(
        {
            "version": 2,
            "id": "phase-two-plan",
            "title": "Phase Two Plan",
            "authors": ["test"],
            "universe": {"range": "2020-2022"},
            "targets": [{"id": "target", "geometry": {"type": "coc", "vintage": 2025}}],
            "datasets": {},
            "pipelines": [{"id": "build", "target": "target", "steps": []}],
            "panels": {
                "panel": {
                    "ref": {"pipeline": "build", "output": "panel"},
                    "geo_key": "geo",
                    "time_key": "year",
                }
            },
            "analyses": [
                {
                    "id": "summary",
                    "method": "descriptive",
                    "input": "panels.panel",
                    "sample": {},
                    "columns": ["y"],
                    "stats": ["mean"],
                    "weights": "weight",
                },
                {
                    "id": "lag",
                    "method": "lagged_association",
                    "input": "panels.panel",
                    "sample": {},
                    "outcome": "y",
                    "predictors": ["x"],
                    "years": 2,
                },
            ],
            "results": {
                "bundle_dir": "results/{id}/{run_id}",
                "include_panels": ["panel"],
                "report": {"title": "Phase Two Plan"},
            },
        }
    )
    plan = plan_results(recipe, original_recipe_bytes=b"phase two plan")
    analyses = {item.analysis_id: item for item in plan.analyses}

    assert analyses["summary"].required_columns == ("y", "weight")
    assert analyses["summary"].numeric_columns == ("y", "weight")
    assert analyses["summary"].weight_columns == ("weight",)
    assert analyses["lag"].required_columns == ("y", "x")
    assert analyses["lag"].numeric_columns == ("y", "x")
    assert analyses["lag"].effective_spec["years"] == 2


def test_lagged_association_rejects_unsupported_weights() -> None:
    with pytest.raises(ValueError, match="weighted_lagged_association is not supported"):
        LaggedAssociationAnalysis(
            id="weighted-lag",
            input="panels.panel",
            sample={},
            method="lagged_association",
            outcome="y",
            predictors=["x"],
            weights="weight",
        )
