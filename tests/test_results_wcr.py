"""Regression tests for seeded, null-restricted wild-cluster inference."""

import hashlib
from itertools import product

import numpy as np
import pandas as pd
import pytest

from hhplab.analysis.contracts import ResolvedSampleFrame
from hhplab.analysis.regression import regress_resolved_frame
from hhplab.schema.results import validate_result_rows

GEOGRAPHIES = tuple(f"g{index}" for index in range(8))
YEARS = (2018, 2019, 2020, 2021)
CLUSTER_EFFECTS = np.array([-0.8, 0.4, 1.1, -0.2, 0.7, -1.0, 0.2, 0.5])
YEAR_EFFECTS = np.array([-0.3, 0.1, 0.35, -0.15])


@pytest.fixture
def weighted_panel_sample() -> ResolvedSampleFrame:
    rows = []
    for geography_index, year_index in product(range(len(GEOGRAPHIES)), range(len(YEARS))):
        x_value = ((geography_index * 7 + year_index * 5) % 13) / 4.0
        noise = ((geography_index * 3 + year_index * 2) % 5 - 2) * 0.12
        rows.append(
            {
                "geo_id": GEOGRAPHIES[geography_index],
                "year": YEARS[year_index],
                "cluster": f"c{geography_index // 1}",
                "weight": 0.5 + ((geography_index + year_index * 2) % 5),
                "x": x_value,
                "y": (
                    2.0
                    + CLUSTER_EFFECTS[geography_index]
                    + YEAR_EFFECTS[year_index]
                    + 0.75 * x_value
                    + noise
                ),
            }
        )
    frame = pd.DataFrame(rows)
    keys = tuple(zip(frame["geo_id"], frame["year"], strict=True))
    return ResolvedSampleFrame(frame, keys, "geo_id", "year")


@pytest.mark.parametrize(
    "fixed_effects", [(), ("geo_id", "year")], ids=["intercept", "two-way-fe"]
)
def test_wcr_intervals_are_seeded_and_keep_resolved_weighted_rows(
    weighted_panel_sample, fixed_effects
):
    kwargs = {
        "analysis": "wcr",
        "outcome": "y",
        "predictors": ("x",),
        "fixed_effects": fixed_effects,
        "weights": "weight",
        "inference_method": "wild_cluster_bootstrap",
        "cluster_by": "cluster",
        "ci_level": 0.8,
        "reps": 31,
        "seed": 20261217,
        "weight_type": "webb",
    }
    first = regress_resolved_frame(weighted_panel_sample, **kwargs)
    second = regress_resolved_frame(weighted_panel_sample, **kwargs)

    validate_result_rows("regression_estimates", first.regression_estimates)
    assert first.execution.consumed_row_keys == weighted_panel_sample.row_keys
    assert first.regression_fit["absorbed"] == list(fixed_effects)
    slope = next(row for row in first.regression_estimates if row["term"] == "x")
    repeated_slope = next(row for row in second.regression_estimates if row["term"] == "x")
    assert slope["ci_method"] == "bootstrap_test_inversion"
    assert slope["inference_method"] == "wild_cluster_bootstrap"
    assert slope["p_status"] == "evaluated"
    assert 0.0 <= slope["p"] <= 1.0
    assert slope["ci_lo"] < slope["estimate"] < slope["ci_hi"]
    assert (slope["ci_lo"], slope["ci_hi"], slope["p"]) == (
        repeated_slope["ci_lo"],
        repeated_slope["ci_hi"],
        repeated_slope["p"],
    )
    intercepts = [row for row in first.regression_estimates if row["term"] == "(intercept)"]
    if intercepts:
        assert intercepts[0]["inference_method"] == "clustered"
    evidence = first.design_evidence["wcr@base"]["wild_cluster_bootstrap"]
    assert evidence["seed"] == kwargs["seed"]
    assert evidence["reps"] == kwargs["reps"]
    assert evidence["weight_type"] == "webb"
    assert evidence["grid"]["x"]["status"] == "bounded"
    assert evidence["grid"]["x"]["ci_lo"] == slope["ci_lo"]
    assert evidence["grid"]["x"]["ci_hi"] == slope["ci_hi"]


@pytest.mark.parametrize(
    ("weight_type", "expected"),
    [("auto", "webb"), ("rademacher", "rademacher"), ("webb", "webb")],
)
def test_wcr_resolves_requested_or_small_cluster_weight_type(
    weighted_panel_sample, weight_type, expected
):
    from hhplab.analysis.model import build_absorbed_design
    from hhplab.analysis.resampling import _wild_cluster_bootstrap_intervals

    design = build_absorbed_design(
        weighted_panel_sample.frame,
        outcome="y",
        terms=("x",),
        fixed_effects=("geo_id", "year"),
        weights="weight",
        cluster_by="cluster",
    )
    result = _wild_cluster_bootstrap_intervals(
        design=design,
        clusters=weighted_panel_sample.frame["cluster"],
        terms=("x",),
        ci_level=0.8,
        reps=9,
        seed=17,
        weight_type=weight_type,
    )
    assert result.weight_type == expected


def test_wcr_requires_cluster_column(weighted_panel_sample):
    with pytest.raises(ValueError, match="clustered inference requires at least two clusters"):
        regress_resolved_frame(
            weighted_panel_sample,
            analysis="wcr",
            outcome="y",
            predictors=("x",),
            inference_method="wild_cluster_bootstrap",
            reps=9,
        )


@pytest.mark.parametrize("fault", ["duplicate", "malformed", "missing"])
def test_wcr_rejects_unusable_shared_rosters(weighted_panel_sample, fault):
    labels = weighted_panel_sample.frame["cluster"].unique()
    roster = [hashlib.sha256(label.encode()).hexdigest() for label in labels]
    if fault == "duplicate":
        roster.append(roster[0])
    elif fault == "malformed":
        roster[0] = "not-a-digest"
    else:
        roster.pop()
    with pytest.raises(ValueError, match="cluster_roster"):
        regress_resolved_frame(
            weighted_panel_sample, analysis="wcr", outcome="y", predictors=("x",),
            inference_method="wild_cluster_bootstrap", cluster_by="cluster",
            reps=19, seed=17, cluster_roster=tuple(roster),
        )


def test_plus_one_p_value_floor_gives_unbounded_interval(weighted_panel_sample):
    # With nine draws the smallest possible p is 0.1, above alpha = 0.05.
    result = regress_resolved_frame(
        weighted_panel_sample, analysis="wcr", outcome="y", predictors=("x",),
        inference_method="wild_cluster_bootstrap", cluster_by="cluster",
        reps=9, seed=17, ci_level=0.95,
    )
    slope = next(row for row in result.regression_estimates if row["term"] == "x")
    assert slope["ci_lo"] is slope["ci_hi"] is None
    evidence = result.design_evidence["wcr@base"]["wild_cluster_bootstrap"]["grid"]["x"]
    assert evidence["status"] == "unbounded"
    assert evidence["evaluations"][0]["null"] == 0
    assert evidence["evaluations"][0]["p"] == slope["p"]


def test_undefined_cluster_error_preserves_fit_with_absent_interval(
    weighted_panel_sample, monkeypatch
):
    from hhplab.analysis import resampling

    def zero_covariance(x, *_args, **_kwargs):
        return np.zeros((x.shape[1], x.shape[1]))

    monkeypatch.setattr(resampling, "_cr1_covariance", zero_covariance)
    result = regress_resolved_frame(
        weighted_panel_sample, analysis="wcr", outcome="y", predictors=("x",),
        inference_method="wild_cluster_bootstrap", cluster_by="cluster", reps=31, seed=17,
    )
    slope = next(row for row in result.regression_estimates if row["term"] == "x")
    assert np.isfinite(slope["estimate"])
    assert slope["p"] is slope["ci_lo"] is slope["ci_hi"] is None
    evidence = result.design_evidence["wcr@base"]["wild_cluster_bootstrap"]["grid"]["x"]
    assert evidence["status"] == "degenerate"
    assert evidence["reason"] == "observed_cluster_standard_error_undefined"


@pytest.mark.parametrize("scale", [1e-120, 1.0, 1e120], ids=["small", "unit", "large"])
def test_affine_wcr_inversion_preserves_disconnected_components_across_scales(scale):
    from hhplab.analysis.resampling import _affine_wcr_components

    components = _affine_wcr_components(
        np.array([scale]),
        np.array([0.0]),
        np.array([[10.0 * scale]]),
        np.array([[scale]]),
        correction=1.0,
        alpha=0.5,
    )
    assert len(components) == 2
    assert components[0][0] == pytest.approx(-10.09901951359298)
    assert components[0][1] == pytest.approx(-9.89897948556617)
    assert components[1][0] == pytest.approx(-0.10102051443364)
    assert components[1][1] == pytest.approx(0.09901951359278)


def test_affine_wcr_inversion_reports_unbounded_tail():
    from hhplab.analysis.resampling import _affine_wcr_components

    components = _affine_wcr_components(
        np.array([0.0]),
        np.array([2.0]),
        np.array([[0.0]]),
        np.array([[0.0]]),
        correction=1.0,
        alpha=0.5,
    )
    assert components == [(None, None)]
