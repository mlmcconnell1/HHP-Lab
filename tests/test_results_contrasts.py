"""Exact resolved-sample regression contrast checks."""

from __future__ import annotations

import hashlib
import json
from itertools import product

import numpy as np
import pandas as pd
import pytest

from hhplab.analysis.contracts import AnalysisError, ResolvedSampleFrame
from hhplab.analysis.contrasts import run_check


def _sample() -> ResolvedSampleFrame:
    rows = []
    for group, time in product(range(8), range(5)):
        x = (group % 3) + 0.31 * time + 0.17 * ((group * time) % 4)
        z = ((group + 2 * time) % 5) + 0.11 * group
        interaction = x * z
        y_a = 1.2 + 0.7 * x - 0.3 * z + 0.2 * interaction + 0.03 * group * time
        y_b = -0.8 + 0.1 * x + 0.4 * z - 0.1 * interaction + 0.02 * group * time
        rows.append(
            {
                "geo": f"g{group}",
                "year": 2010 + time,
                "cluster": f"g{group}",
                "x": x,
                "z": z,
                "xz": interaction,
                "y_a": y_a,
                "y_b": y_b,
                "prepared_difference": y_a - y_b,
                "weight": 1.0 + group % 3,
            }
        )
    frame = pd.DataFrame(rows)
    return ResolvedSampleFrame(
        frame,
        tuple(zip(frame["geo"], frame["year"], strict=True)),
        "geo",
        "year",
    )


def _spec(*, outcome: str = "y_a", method: str = "classical") -> dict:
    inference = {"method": method, "cluster_by": "cluster"}
    if method == "wild_cluster_bootstrap":
        inference.update(
            {
                "reps": 31,
                "seed": 707,
                "weight_type": "rademacher",
                "cluster_roster": [
                    hashlib.sha256(f"g{group}".encode()).hexdigest() for group in range(8)
                ],
            }
        )
    return {
        "method": "regression",
        "outcome": outcome,
        "predictors": ["x", "z", "xz"],
        "controls": [],
        "fixed_effects": ["year"],
        "weights": None if method in {"cr2", "cv3"} else "weight",
        "inference": inference,
        "ci_level": 0.9,
    }


def test_contrast_is_exact_and_gain_loss_signs_are_symmetric() -> None:
    sample = _sample()
    spec = _spec(method="cr2")
    gain = run_check(sample, spec, {"kind": "contrast", "coefficients": {"x": 1, "z": -1}})
    loss = run_check(sample, spec, {"kind": "contrast", "coefficients": {"x": -1, "z": 1}})

    assert gain["status"] == loss["status"] == "complete"
    assert gain["estimate"] == pytest.approx(-loss["estimate"])
    assert gain["se"] == pytest.approx(loss["se"])
    assert gain["df"] == pytest.approx(loss["df"])
    assert gain["intervals"][0]["lower"] == pytest.approx(-loss["intervals"][0]["upper"])
    assert gain["intervals"][0]["upper"] == pytest.approx(-loss["intervals"][0]["lower"])
    json.dumps(gain, allow_nan=False)


def test_clustered_paired_difference_matches_explicit_lsdv_reference() -> None:
    sample = _sample()
    result = run_check(
        sample,
        _spec(outcome="prepared_difference", method="clustered"),
        {"kind": "contrast", "coefficients": {"x": 1, "z": -1}},
    )
    frame = sample.frame
    values = frame[["x", "z", "xz"]].to_numpy()
    year_dummies = pd.get_dummies(frame["year"], drop_first=True, dtype=float).to_numpy()
    raw_design = np.column_stack((np.ones(len(frame)), values, year_dummies))
    normalized_weights = frame["weight"].to_numpy() / frame["weight"].mean()
    root_weights = np.sqrt(normalized_weights)
    design = root_weights[:, None] * raw_design
    outcome = root_weights * frame["prepared_difference"].to_numpy()
    beta = np.linalg.lstsq(design, outcome, rcond=None)[0]
    residuals = outcome - design @ beta
    bread = np.linalg.inv(design.T @ design)
    meat = np.zeros_like(bread)
    for cluster in frame["cluster"].unique():
        mask = frame["cluster"].to_numpy() == cluster
        score = design[mask].T @ residuals[mask]
        meat += np.outer(score, score)
    cluster_count = frame["cluster"].nunique()
    correction = (cluster_count / (cluster_count - 1)) * (
        (len(frame) - 1) / (len(frame) - np.linalg.matrix_rank(design))
    )
    covariance = correction * bread @ meat @ bread
    contrast = np.zeros(len(beta))
    contrast[1:3] = (1.0, -1.0)
    assert result["estimate"] == pytest.approx(contrast @ beta, abs=1e-10)
    assert result["se"] == pytest.approx(np.sqrt(contrast @ covariance @ contrast), abs=1e-10)
    assert result["df"] == cluster_count - 1


def test_interaction_contrast_and_wild_cluster_roster_are_preserved() -> None:
    result = run_check(
        _sample(),
        _spec(method="wild_cluster_bootstrap"),
        {"kind": "contrast", "coefficients": {"x": 0.5, "xz": 1.0}},
    )
    assert result["inference_method"] == "wild_cluster_bootstrap"
    assert result["ci_method"] == "bootstrap_test_inversion"
    assert result["p_status"] in {"evaluated", "not_evaluated"}
    assert result["interval_status"] in {"bounded", "disconnected", "unbounded", "degenerate"}
    assert result["intervals"]
    assert all(set(interval) == {"lower", "upper"} for interval in result["intervals"])


def test_extreme_finite_coefficients_keep_the_transformed_design_finite() -> None:
    base = run_check(_sample(), _spec(), {"kind": "contrast", "coefficients": {"x": 1, "z": -1}})
    scaled = run_check(
        _sample(),
        _spec(),
        {"kind": "contrast", "coefficients": {"x": 1e250, "z": -1e250}},
    )
    assert np.isfinite(scaled["estimate"])
    assert np.isfinite(scaled["se"])
    assert scaled["estimate"] == pytest.approx(base["estimate"] * 1e250, rel=1e-12)
    assert scaled["se"] == pytest.approx(base["se"] * 1e250, rel=1e-12)


@pytest.mark.parametrize(
    "coefficients, message",
    [
        ({"unknown": 1.0}, "outside the fitted design"),
        ({"x": float("inf")}, "must be finite"),
        ({"x": 0.0, "z": 0.0}, "nonzero contrast"),
    ],
)
def test_invalid_contrasts_fail_explicitly(coefficients, message: str) -> None:
    with pytest.raises(AnalysisError, match=message):
        run_check(_sample(), _spec(), {"kind": "contrast", "coefficients": coefficients})
