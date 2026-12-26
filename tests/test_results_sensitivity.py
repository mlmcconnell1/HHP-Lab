"""Frozen-membership regression sensitivity checks."""

from __future__ import annotations

import hashlib

import numpy as np
import pandas as pd
import pytest

from hhplab.analysis.contracts import ResolvedSampleFrame
from hhplab.analysis.regression import regress_resolved_frame
from hhplab.analysis.sensitivity import run_check
from hhplab.schema.results import canonical_json


def _sample() -> ResolvedSampleFrame:
    frame = pd.DataFrame({
        "geo": [f"geo-{geo}" for geo in range(6) for _ in range(3)],
        "year": [year for _geo in range(6) for year in (2018, 2019, 2020)],
        "x": [10.0, -10.0, 2.0, 1.0, -1.0, 0.5, 0.4, 0.3, -0.2,
              0.1, 0.0, -0.1, 1.5, -1.5, 0.8, 0.2, -0.2, 0.4],
        "control": np.linspace(-1, 1, 18),
        "y": np.array([1.0, -0.8, 0.2, 0.3, -0.4, 0.6, 0.1, 0.5, -0.2,
                       0.8, 0.4, 0.0, -0.2, 0.7, 0.9, -0.5, 0.2, 0.1]),
    })
    keys = tuple((geo, int(year)) for geo, year in zip(frame.geo, frame.year, strict=True))
    return ResolvedSampleFrame(frame, keys, "geo", "year")


def _spec(**overrides):
    return {
        "analysis": "sensitivity-test",
        "variant": "base",
        "outcome": "y",
        "predictors": ("x",),
        "controls": ("control",),
        "fixed_effects": ("year",),
        "weights": None,
        "ci_level": 0.9,
        "inference": {"method": "classical"},
        **overrides,
    }


def test_absolute_exposure_refits_nested_frozen_memberships_and_hashes_keys():
    sample = _sample()
    before = sample.frame.copy(deep=True)
    result = run_check(
        sample, _spec(), {"kind": "sensitivity", "term": "x",
                          "ranking": "absolute_exposure", "counts": [3, 1]},
    )

    assert [item["omitted_count"] for item in result["omissions"]] == [1, 3]
    first = result["omissions"][0]
    expected_keys = [sample.row_keys[0]]
    expected_digest = hashlib.sha256(canonical_json(expected_keys).encode()).hexdigest()
    assert first["omitted_keys_digest"] == expected_digest
    assert first["tied_at_cutoff"] is True
    assert 0 <= first["influence_share"] <= 1
    assert "geo-0" not in canonical_json(result)
    pd.testing.assert_frame_equal(sample.frame, before)

    direct = regress_resolved_frame(
        ResolvedSampleFrame(
            sample.frame.iloc[1:].copy(), sample.row_keys[1:], sample.geo_key, sample.time_key
        ),
        outcome="y", predictors=("x",), controls=("control",), fixed_effects=("year",),
        analysis="sensitivity-test", variant="base", ci_level=0.9,
    )
    target = next(row for row in direct.regression_estimates if row["term"] == "x")
    assert first["status"] == "complete"
    assert first["estimate"] == pytest.approx(target["estimate"])
    assert result["omissions"][1]["n"] == len(sample.frame) - 3


def test_partial_leverage_uses_other_regressors_and_fixed_effects():
    sample = _sample()
    result = run_check(
        sample, _spec(), {"kind": "sensitivity", "term": "x",
                          "ranking": "partial_leverage", "counts": [1]},
    )
    x = sample.frame.x.to_numpy()
    nuisance = np.column_stack([
        np.ones(len(x)),
        sample.frame.control.to_numpy(),
        pd.get_dummies(sample.frame.year, drop_first=True, dtype=float).to_numpy(),
    ])
    residual = x - nuisance @ np.linalg.lstsq(nuisance, x, rcond=None)[0]
    ranking = sorted(range(len(x)), key=lambda i: (-residual[i] ** 2, sample.row_keys[i]))
    expected = hashlib.sha256(canonical_json([sample.row_keys[ranking[0]]]).encode()).hexdigest()
    assert result["omissions"][0]["omitted_keys_digest"] == expected


def test_leave_geography_out_emits_each_omission_without_geography_identifiers():
    sample = _sample()
    result = run_check(
        sample, _spec(), {"kind": "sensitivity", "term": "x",
                          "ranking": "leave_geography_out", "counts": []},
    )

    assert len(result["omissions"]) == 6
    assert sum(row["influence_share"] for row in result["omissions"]) == pytest.approx(1)
    assert all(item["omitted_count"] == 3 for item in result["omissions"])
    assert all(len(item["omitted_keys_digest"]) == 64 for item in result["omissions"])
    assert "geo-" not in canonical_json(result)


def test_cumulative_geography_omissions_drop_whole_histories():
    sample = _sample()
    result = run_check(
        sample, _spec(), {"kind": "sensitivity", "term": "x",
                          "ranking": "geography_leverage", "counts": [1, 2]},
    )
    first, second = result["omissions"]
    assert first["omitted_count"] == 3
    assert second["omitted_count"] == 6
    assert first["influence_share"] < second["influence_share"]


def test_failed_empty_refit_is_recorded_instead_of_refitting_the_baseline():
    result = run_check(
        _sample(), _spec(), {"kind": "sensitivity", "term": "x",
                             "ranking": "absolute_exposure", "counts": [18]},
    )

    assert result["omissions"][0]["status"] == "failed"
    assert result["omissions"][0]["error"]["code"] == "analysis_failed"
    assert result["omissions"][0]["retained_n"] == 0
    assert result["baseline"]["status"] == "complete"


def test_wcr_refits_keep_roster_and_return_confidence_set_status_and_components():
    sample = _sample()
    roster = tuple(
        sorted(hashlib.sha256(value.encode()).hexdigest() for value in sample.frame.geo.unique())
    )
    result = run_check(
        sample,
        _spec(inference={
            "method": "wild_cluster_bootstrap", "cluster_by": "geo", "reps": 19,
            "seed": 41, "weight_type": "rademacher", "cluster_roster": roster,
        }),
        {"kind": "sensitivity", "term": "x", "ranking": "partial_leverage", "counts": [1]},
    )

    confidence_set = result["baseline"]["confidence_set"]
    assert confidence_set["status"] in {"bounded", "disconnected", "unbounded", "degenerate"}
    assert "components" in confidence_set
    assert "geo-" not in canonical_json(result)


@pytest.mark.parametrize("request_payload", [
    {"kind": "sensitivity", "term": "x", "ranking": "absolute_exposure", "counts": [0]},
    {"kind": "sensitivity", "term": "missing", "ranking": "absolute_exposure", "counts": [1]},
    {"kind": "sensitivity", "term": "x", "ranking": "unknown", "counts": [1]},
])
def test_invalid_sensitivity_requests_are_rejected(request_payload):
    with pytest.raises(ValueError, match="sensitivity"):
        run_check(_sample(), _spec(), request_payload)
