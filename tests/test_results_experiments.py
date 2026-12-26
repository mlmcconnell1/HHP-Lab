"""Tests for fixed-design residual multiplier experiments."""

import hashlib
from itertools import product

import numpy as np
import pandas as pd
import pytest

from hhplab.analysis.contracts import ResolvedSampleFrame
from hhplab.analysis.experiments import run_check


@pytest.fixture
def experiment_sample() -> ResolvedSampleFrame:
    rows = []
    for cluster_index, year_index in product(range(10), range(4)):
        treatment = ((cluster_index * 5 + year_index * 3) % 11) / 3.0
        control = ((cluster_index * 2 + year_index * 7) % 13) / 5.0
        noise = ((cluster_index * 3 + year_index * 2) % 7 - 3) * 0.2
        rows.append({
            "geo": f"g{cluster_index}",
            "year": 2018 + year_index,
            "cluster": f"c{cluster_index}",
            "x": treatment,
            "control": control,
            "y": 1.0 + 0.6 * treatment - 0.3 * control + year_index * 0.1 + noise,
        })
    frame = pd.DataFrame(rows)
    keys = tuple(zip(frame["geo"], frame["year"], strict=True))
    return ResolvedSampleFrame(frame, keys, "geo", "year")


def experiment_spec():
    return {
        "outcome": "y",
        "predictors": ("x",),
        "controls": ("control",),
        "fixed_effects": ("year",),
        "inference": {"method": "clustered", "cluster_by": "cluster"},
    }


def experiment_request(**overrides):
    request = {
        "kind": "experiment",
        "term": "x",
        "law": "sign",
        "seed": 712,
        "draws": 101,
        "alternatives": [0.0, 0.6, 1.2],
        "measurement_error_sd": 0.0,
    }
    request.update(overrides)
    return request


def test_experiment_is_seeded_and_reports_coverage_power_and_assumptions(experiment_sample):
    first = run_check(experiment_sample, experiment_spec(), experiment_request())
    second = run_check(experiment_sample, experiment_spec(), experiment_request())

    assert first == second
    assert first["inference"] == "cluster_cr1_t"
    assert first["cluster_count"] == 10
    assert first["results"] == second["results"]
    assert [row["alternative"] for row in first["results"]] == [0.0, 0.6, 1.2]
    assert all(row["draws"] == 101 for row in first["results"])
    assert all(0 <= row["coverage"] <= 1 for row in first["results"])
    assert all(0 <= row["rejection_rate_zero"] <= 1 for row in first["results"])
    serialized = repr(first)
    assert "c0" not in serialized and "g0" not in serialized


def test_experiment_reports_iid_endpoint_error_semantics(experiment_sample):
    result = run_check(
        experiment_sample,
        experiment_spec(),
        experiment_request(law="normal", measurement_error_sd=0.25),
    )
    assert result["law"] == "normal"
    assert result["measurement_error"]["sd"] == 0.25
    assert "independent N(0, sd^2)" in result["measurement_error"]["semantics"]


def test_experiment_respects_ci_level_and_ordered_digest_roster(experiment_sample):
    roster = tuple(
        hashlib.sha256(f"c{index}".encode()).hexdigest()
        for index in range(10)
    ) + (hashlib.sha256(b"inactive").hexdigest(),)
    spec = {**experiment_spec(), "ci_level": 0.8}
    result = run_check(
        experiment_sample,
        spec,
        experiment_request(law="normal", cluster_roster=list(roster)),
    )
    assert result["ci_level"] == 0.8
    assert result["critical_value"] < run_check(
        experiment_sample, experiment_spec(), experiment_request()
    )["critical_value"]
    assert result["law"] == "normal"


def test_experiment_matches_direct_least_squares_coverage_and_power():
    row_count = 48
    x = np.linspace(-1.5, 2.0, row_count)
    cluster = np.repeat([f"cluster-{index}" for index in range(8)], 6)
    residual = np.tile(np.array([-0.7, 0.2, 0.8, -0.1, 0.4, -0.6]), 8)
    frame = pd.DataFrame({"geo": [f"g{i}" for i in range(row_count)],
                          "year": [2020] * row_count,
                          "cluster": cluster,
                          "x": x,
                          "y": 1.1 + 0.4 * x + residual})
    sample = ResolvedSampleFrame(
        frame, tuple(zip(frame.geo, frame.year, strict=True)), "geo", "year"
    )
    request = experiment_request(draws=37, alternatives=[0.0, 0.8])
    result = run_check(
        sample,
        {"outcome": "y", "predictors": ("x",),
         "inference": {"method": "clustered", "cluster_by": "cluster"}},
        request,
    )

    control_x = np.ones((row_count, 1))
    control_beta = np.linalg.lstsq(control_x, frame.y.to_numpy(), rcond=None)[0]
    fitted = control_x @ control_beta
    restricted_residual = frame.y.to_numpy() - fitted
    full_x = np.column_stack((control_x, x))
    influence = np.linalg.pinv(full_x)[1]
    rng = np.random.default_rng(request["seed"])
    multipliers = rng.choice([-1.0, 1.0], size=(request["draws"], 8))
    cluster_codes = pd.factorize(cluster, sort=False)[0]
    correction = (8 / 7) * ((row_count - 1) / (row_count - 2))
    critical = result["critical_value"]
    expected = []
    for alternative in request["alternatives"]:
        covered = rejected = 0
        for draw in multipliers:
            simulated = fitted + alternative * x + restricted_residual * draw[cluster_codes]
            coefficient = np.linalg.lstsq(full_x, simulated, rcond=None)[0]
            residuals = simulated - full_x @ coefficient
            scores = np.array([
                np.sum(residuals[cluster_codes == group] * influence[cluster_codes == group])
                for group in range(8)
            ])
            standard_error = np.sqrt(correction * (scores @ scores))
            covered += abs(coefficient[1] - alternative) <= critical * standard_error
            rejected += abs(coefficient[1] / standard_error) > critical
        expected.append((covered / request["draws"], rejected / request["draws"]))
    assert [(row["coverage"], row["rejection_rate_zero"]) for row in result["results"]] == expected


@pytest.mark.parametrize(
    "request_overrides, message",
    [
        ({"kind": "other"}, "kind must be 'experiment'"),
        ({"kind": "experiment", "term": "missing"}, "must be a fitted predictor or control"),
        ({"kind": "experiment", "term": "x", "law": "t"}, "law must be"),
        ({"kind": "experiment", "term": "x", "draws": 0}, "draws must be a positive integer"),
    ],
)
def test_experiment_rejects_unsupported_or_invalid_requests(
    experiment_sample, request_overrides, message
):
    request = experiment_request()
    request.update(request_overrides)
    with pytest.raises(ValueError, match=message):
        run_check(experiment_sample, experiment_spec(), request)


def test_experiment_rejects_weighted_scope_explicitly(experiment_sample):
    spec = {**experiment_spec(), "weights": "weight"}
    with pytest.raises(ValueError, match="unweighted OLS"):
        run_check(experiment_sample, spec, experiment_request())
