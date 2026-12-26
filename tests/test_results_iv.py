"""Resolved-sample 2SLS tests with named deterministic synthetic values."""

import numpy as np
import pandas as pd
import pytest

from hhplab.analysis.contracts import ResolvedSampleFrame
from hhplab.analysis.iv import anderson_rubin_resolved_sample
from hhplab.analysis.regression import iv_regress_resolved_frame
from hhplab.recipe.executor.analyses import execute_analysis


def _iv_sample() -> ResolvedSampleFrame:
    rng = np.random.default_rng(414)
    n = 240
    instrument = rng.normal(size=n)
    instrument_two = rng.normal(size=n)
    control = rng.normal(size=n)
    exogenous = rng.normal(size=n)
    first_stage_error = rng.normal(size=n)
    structural_error = rng.normal(size=n)
    endogenous = 0.9 * instrument + 0.35 * instrument_two + 0.25 * control + first_stage_error
    outcome = 1.8 * endogenous + 0.6 * control + 0.4 * exogenous + structural_error
    frame = pd.DataFrame(
        {
            "geo": [f"g{i % 24}" for i in range(n)],
            "year": [2000 + i // 24 for i in range(n)],
            "y": outcome,
            "x": control,
            "q": exogenous,
            "d": endogenous,
            "z": instrument,
            "z2": instrument_two,
        }
    )
    return ResolvedSampleFrame(
        frame,
        tuple(zip(frame.geo, frame.year, strict=True)),
        "geo",
        "year",
    )


def _spec():
    return {
        "method": "regression",
        "estimator": "2sls",
        "outcome": "y",
        "predictors": ["d", "q"],
        "endogenous": ["d"],
        "instruments": ["z", "z2"],
        "controls": ["x"],
        "inference": {"method": "clustered", "cluster_by": "geo"},
    }


def test_resolved_2sls_returns_standard_tables_and_iv_evidence():
    sample = _iv_sample()
    estimates, evidence = iv_regress_resolved_frame(
        sample,
        analysis="iv",
        outcome="y",
        predictors=["d", "q"],
        endogenous=["d"],
        instruments=["z", "z2"],
        controls=["x"],
        inference_method="clustered",
        cluster_by="geo",
    )
    by_term = {row["term"]: row for row in estimates.regression_estimates}
    assert by_term["d"]["estimate"] == pytest.approx(1.8, abs=0.2)
    assert estimates.regression_fit["n"] == len(sample.frame)
    assert evidence["first_stage"]["f_statistic"] > 10
    assert set(evidence["first_stage"]["coefficients"]) == {"q", "x", "z", "z2"}
    assert evidence["anderson_rubin"]["confidence_set"]
    estimates.execution.validate_sample(sample)


def test_dispatch_uses_2sls_without_ols_fallback():
    sample = _iv_sample()
    plan = {
        "analysis_id": "iv",
        "variant_id": "base",
        "result_key": "iv@base",
        "sample_source": "sample@base",
        "effective_spec": _spec(),
        "base_term_by_effective_term": {"d": "d", "q": "q", "x": "x"},
    }
    result = execute_analysis(plan, sample)
    assert result["status"] == "complete", result
    assert "iv" in result
    endogenous_row = next(
        row for row in result["regression_estimates"] if row["term"] == "d"
    )
    assert endogenous_row["estimate"] == pytest.approx(1.8, abs=0.2)


def test_dispatch_records_restricted_wild_configuration():
    sample = _iv_sample()
    plan = {
        "analysis_id": "iv",
        "variant_id": "wild",
        "result_key": "iv@wild",
        "sample_source": "sample@base",
        "effective_spec": {
            **_spec(),
            "inference": {
                "method": "wild_cluster_bootstrap",
                "cluster_by": "geo",
                "seed": 71,
                "reps": 9,
                "weight_type": "rademacher",
            },
        },
        "base_term_by_effective_term": {"d": "d", "q": "q", "x": "x"},
    }
    result = execute_analysis(plan, sample)
    assert result["status"] == "complete", result
    assert result["iv"]["bootstrap"]["seed"] == 71
    endogenous_row = next(row for row in result["regression_estimates"] if row["term"] == "d")
    assert endogenous_row["inference_method"] == "wild_cluster_bootstrap"
    assert endogenous_row["ci_method"] == "bootstrap_test_inversion"
    assert endogenous_row["ci_lo"] is None and endogenous_row["ci_hi"] is None


def test_restricted_wild_ar_is_seeded_and_keeps_full_interval_evidence():
    sample = _iv_sample()
    kwargs = {
        "outcome": "y",
        "predictors": ("d", "q"),
        "endogenous": "d",
        "instruments": ("z", "z2"),
        "controls": ("x",),
        "cluster_by": "geo",
        "inference_method": "wild_cluster_bootstrap",
        "seed": 18,
        "reps": 19,
        "weight_type": "rademacher",
        "grid_min": 1.5,
        "grid_max": 2.1,
        "grid_step": 0.3,
    }
    first = anderson_rubin_resolved_sample(sample, **kwargs)
    second = anderson_rubin_resolved_sample(sample, **kwargs)
    assert first == second
    assert first["bootstrap"] == {
        "seed": 18,
        "reps": 19,
        "weight_type": "rademacher",
        "test": "restricted_wild_cluster",
    }
    assert first["confidence_set"]


def test_singular_joint_ar_covariance_is_unavailable_without_partial_set():
    sample = _iv_sample()
    frame = sample.frame.iloc[:48].copy().reset_index(drop=True)
    frame["cluster"] = [f"c{i % 2}" for i in range(len(frame))]
    small_sample = ResolvedSampleFrame(
        frame,
        tuple(zip(frame.geo, frame.year, strict=True)),
        "geo",
        "year",
    )
    result = anderson_rubin_resolved_sample(
        small_sample,
        outcome="y",
        predictors=("d", "q"),
        endogenous="d",
        instruments=("z", "z2"),
        controls=("x",),
        cluster_by="cluster",
        inference_method="clustered",
        grid_min=1.5,
        grid_max=2.1,
        grid_step=0.3,
    )
    assert result["status"] == "unavailable"
    assert result["confidence_set"] == []
    assert result["reason"] == "singular_anderson_rubin_instrument_covariance"


@pytest.mark.parametrize(
    "updates, message",
    [
        ({"endogenous": []}, "exactly one"),
        ({"endogenous": ["x"]}, "listed in predictors"),
        ({"instruments": []}, "at least one"),
        ({"instruments": ["d"]}, "must be excluded"),
    ],
)
def test_invalid_iv_roles_fail_explicitly(updates, message):
    spec = _spec()
    spec.update(updates)
    plan = {
        "analysis_id": "iv",
        "variant_id": "base",
        "result_key": "iv@base",
        "sample_source": "sample@base",
        "effective_spec": spec,
        "base_term_by_effective_term": {"d": "d", "q": "q", "x": "x"},
    }
    result = execute_analysis(plan, _iv_sample())
    assert result["status"] == "failed"
    assert message in result["error"]["message"]
