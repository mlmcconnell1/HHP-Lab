"""Reference checks for clustered CR2 and CV3 regression inference."""

from __future__ import annotations

from itertools import product

import numpy as np
import pandas as pd
import pytest

from hhplab.analysis.contracts import AnalysisError, ResolvedSampleFrame
from hhplab.analysis.regression import regress_resolved_frame


def _sample(weighted: bool = False) -> ResolvedSampleFrame:
    rows = []
    for group, time in product(range(8), range(5)):
        x = (group % 3) + 0.31 * time + 0.17 * ((group * time) % 4)
        z = ((group + 2 * time) % 5) + 0.11 * group
        rows.append(
            {
                "geo": f"g{group}",
                "year": 2010 + time,
                "cluster": f"g{group}",
                "x": x,
                "z": z,
                "weight": 1.0 + (group % 3) if weighted else 1.0,
                "y": 1.3 + 0.8 * x - 0.25 * z + 0.07 * ((group + time) % 3),
            }
        )
    frame = pd.DataFrame(rows)
    keys = tuple(zip(frame["geo"], frame["year"], strict=True))
    return ResolvedSampleFrame(frame, keys, "geo", "year")


@pytest.mark.parametrize("method", ["cr2", "cv3"])
@pytest.mark.parametrize("fixed_effects", [(), ("year",)], ids=["no-fe", "year-fe"])
def test_small_sample_methods_emit_finite_term_specific_df(method: str, fixed_effects) -> None:
    sample = _sample()
    result = regress_resolved_frame(
        sample,
        analysis="small-sample",
        outcome="y",
        predictors=("x",),
        controls=("z",),
        fixed_effects=fixed_effects,
        inference_method=method,
        cluster_by="cluster",
    )
    rows = result.regression_estimates
    expected_terms = ["x", "z"] if fixed_effects else ["(intercept)", "x", "z"]
    assert [row["term"] for row in rows] == expected_terms
    assert all(row["inference_method"] == method for row in rows)
    assert all(np.isfinite(row["df"]) and row["df"] > 0 for row in rows)
    assert all(np.isfinite(row["se"]) and row["se"] >= 0 for row in rows)
    if method == "cv3":
        assert {row["df"] for row in rows} == {7.0}
    else:
        assert all(row["df"] <= 8.0 for row in rows)


def test_cv3_matches_explicit_leave_one_cluster_out_covariance() -> None:
    sample = _sample()
    frame = sample.frame
    x = np.column_stack((np.ones(len(frame)), frame[["x", "z"]].to_numpy()))
    y = frame["y"].to_numpy()
    beta = np.linalg.lstsq(x, y, rcond=None)[0]
    contributions = []
    for cluster in frame["cluster"].unique():
        mask = frame["cluster"].to_numpy() == cluster
        reduced_beta = np.linalg.lstsq(x[~mask], y[~mask], rcond=None)[0]
        contributions.append(beta - reduced_beta)
    deltas = np.asarray(contributions)
    expected = (7 / 8) * deltas.T @ deltas

    result = regress_resolved_frame(
        sample,
        analysis="cv3-reference",
        outcome="y",
        predictors=("x",),
        controls=("z",),
        inference_method="cv3",
        cluster_by="cluster",
    )
    actual_se = np.array([row["se"] for row in result.regression_estimates])
    np.testing.assert_allclose(actual_se**2, np.diag(expected), rtol=1e-9, atol=1e-12)


def test_small_sample_methods_reject_analytic_weights() -> None:
    with pytest.raises(AnalysisError, match="does not support analytic weights"):
        regress_resolved_frame(
            _sample(weighted=True),
            analysis="weighted-cr2",
            outcome="y",
            predictors=("x",),
            controls=("z",),
            weights="weight",
            inference_method="cr2",
            cluster_by="cluster",
        )


@pytest.mark.parametrize("method", ["cr2", "cv3"])
def test_cluster_geography_fixed_effect_nullspace_does_not_block_slope(method: str) -> None:
    sample = _sample()
    result = regress_resolved_frame(
        sample,
        analysis="geographic-fe",
        outcome="y",
        predictors=("x",),
        controls=("z",),
        fixed_effects=("geo",),
        inference_method=method,
        cluster_by="cluster",
    )
    assert all(np.isfinite(row["se"]) for row in result.regression_estimates)


def test_cv3_rejects_deletion_that_loses_slope_identification() -> None:
    rows = []
    for group, time in product(range(8), range(5)):
        x = float(time) if group == 0 else 0.0
        rows.append(
            {
                "geo": f"g{group}",
                "year": 2010 + time,
                "cluster": f"g{group}",
                "x": x,
                "y": 0.6 * x + group + 0.03 * time * time,
            }
        )
    frame = pd.DataFrame(rows)
    sample = ResolvedSampleFrame(
        frame,
        tuple(zip(frame["geo"], frame["year"], strict=True)),
        "geo",
        "year",
    )
    with pytest.raises(AnalysisError, match="deletion loses identification"):
        regress_resolved_frame(
            sample,
            analysis="identified-only-by-one-cluster",
            outcome="y",
            predictors=("x",),
            inference_method="cv3",
            cluster_by="cluster",
        )
