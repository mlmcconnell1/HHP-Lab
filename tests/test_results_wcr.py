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


def test_public_wcr_replay_uses_sorted_full_roster_and_returns_components():
    from hhplab.analysis.resampling import replay_wcr_intervals

    rng = np.random.default_rng(8201)
    cluster_count = 12
    rows_per_cluster = 8
    labels = [f"cluster-{index:02}" for index in range(cluster_count)]
    clusters = np.repeat(labels, rows_per_cluster)
    predictor = rng.normal(size=len(clusters))
    nuisance = np.column_stack((np.ones(len(clusters)), rng.normal(size=len(clusters))))
    cluster_effect = np.repeat(rng.normal(scale=0.8, size=cluster_count), rows_per_cluster)
    outcome = 0.4 + 1.25 * nuisance[:, 1] - 0.6 * predictor + cluster_effect
    outcome += rng.normal(scale=0.6, size=len(clusters))
    roster = sorted(set(clusters.tolist()) | {"extra-a", "extra-b"})

    estimate, intervals = replay_wcr_intervals(
        outcome=outcome,
        nuisance=nuisance,
        predictor=predictor,
        clusters=clusters,
        roster=roster,
        draws=999,
        seed=8202,
    )
    repeated_estimate, repeated_intervals = replay_wcr_intervals(
        outcome=outcome,
        nuisance=nuisance,
        predictor=predictor,
        clusters=clusters,
        roster=roster,
        draws=999,
        seed=8202,
    )

    expected = np.linalg.lstsq(np.column_stack((nuisance, predictor)), outcome, rcond=None)[0][-1]
    assert estimate == pytest.approx(expected)
    assert (estimate, intervals) == (repeated_estimate, repeated_intervals)
    assert intervals
    assert all(lower < upper for lower, upper in intervals)
    assert all(left[1] <= right[0] for left, right in zip(intervals, intervals[1:], strict=False))
    assert any(lower <= estimate <= upper for lower, upper in intervals)


@pytest.mark.parametrize(
    ("override", "message"),
    [
        ({"roster": ["b", "a"]}, "sorted"),
        ({"roster": ["a", "unused"]}, "include every active"),
        ({"draws": 0}, "positive integer"),
    ],
    ids=["unsorted-roster", "missing-roster-id", "zero-draws"],
)
def test_public_wcr_replay_validates_input_contract(override, message):
    from hhplab.analysis.resampling import replay_wcr_intervals

    clusters = np.repeat(["a", "b"], 8)
    kwargs = {
        "outcome": np.linspace(-1.0, 1.0, len(clusters)),
        "nuisance": np.ones((len(clusters), 1)),
        "predictor": np.tile(np.array([-1.0, 1.0]), 8),
        "clusters": clusters,
        "roster": ["a", "b"],
        "draws": 99,
        "seed": 11,
    }
    kwargs.update(override)
    with pytest.raises(ValueError, match=message):
        replay_wcr_intervals(**kwargs)


def test_public_wcr_replay_uses_choice_stream_and_scaled_null_direction(monkeypatch):
    from hhplab.analysis import resampling

    rng = np.random.default_rng(8102)
    cluster_labels = ["a", "b", "c", "d"]
    clusters = np.repeat(cluster_labels, 6)
    nuisance = np.column_stack((np.ones(len(clusters)), rng.normal(size=len(clusters))))
    predictor = rng.normal(size=len(clusters))
    outcome = rng.normal(size=len(clusters)) + np.repeat([0.3, -0.5, 0.8, -0.2], 6)
    roster = ["a", "b", "c", "d", "extra"]
    draw_count = 23
    draw_seed = 8103
    captured = {}

    def capture(b0, b1, s0, s1, *, correction, alpha):
        captured.update(b0=b0.copy(), b1=b1.copy(), s0=s0.copy(), s1=s1.copy())
        captured.update(correction=correction, alpha=alpha)
        return [(0.0, 1.0)]

    monkeypatch.setattr(resampling, "_affine_wcr_components", capture)
    resampling.replay_wcr_intervals(
        outcome=outcome,
        nuisance=nuisance,
        predictor=predictor,
        clusters=clusters,
        roster=roster,
        draws=draw_count,
        seed=draw_seed,
    )

    design = np.column_stack((nuisance, predictor))
    q, r = np.linalg.qr(design, mode="reduced")
    scale = r[-1, -1]
    coefficient_influence = q[:, -1] / scale
    residual = outcome - q @ (q.T @ outcome)
    codes = np.repeat(np.arange(len(cluster_labels)), 6)
    correction = (len(outcome) - 1) / (len(outcome) - design.shape[1])
    correction *= len(cluster_labels) / (len(cluster_labels) - 1)
    scores = np.bincount(codes, weights=residual * coefficient_influence)
    standard_error = np.sqrt(correction * (scores @ scores))
    expected_signs = np.random.default_rng(draw_seed).choice(
        [-1.0, 1.0], size=(draw_count, len(roster))
    )[:, : len(cluster_labels)]
    expected_draw0 = expected_signs[:, codes] * residual
    expected_draw1 = expected_signs[:, codes] * (-standard_error * scale * q[:, -1])
    expected_residual0 = expected_draw0 - (expected_draw0 @ q) @ q.T
    expected_residual1 = expected_draw1 - (expected_draw1 @ q) @ q.T
    expected_s0 = np.column_stack(
        [expected_residual0[:, codes == index] @ coefficient_influence[codes == index]
         for index in range(len(cluster_labels))]
    ) * np.sqrt(correction)
    expected_s1 = np.column_stack(
        [expected_residual1[:, codes == index] @ coefficient_influence[codes == index]
         for index in range(len(cluster_labels))]
    ) * np.sqrt(correction)

    np.testing.assert_allclose(captured["b0"], expected_draw0 @ coefficient_influence)
    np.testing.assert_allclose(captured["b1"], expected_draw1 @ coefficient_influence)
    np.testing.assert_allclose(captured["s0"], expected_s0)
    np.testing.assert_allclose(captured["s1"], expected_s1)
    assert captured["correction"] == 1.0
    assert captured["alpha"] == 0.05
