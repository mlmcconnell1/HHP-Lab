"""Tests for tracked overdose-PSH state-year robustness models."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
from scipy.stats import t as student_t

from hhplab.recipe.loader import load_recipe
from hhplab.recipe.results_plan import plan_results
from hhplab.results.runner import replay_results
from hhplab.results.workflows import analyze_overdose_psh_state_year_robustness as analysis


def _fixture() -> pd.DataFrame:
    rows = []
    msas = (
        ("10000", "Alpha, CT"),
        ("11000", "Beta, CT"),
        ("20000", "Gamma, NY"),
        ("21000", "Delta, NY"),
    )
    for msa_index, (msa_id, msa_name) in enumerate(msas):
        for year_index, year in enumerate((2023, 2024, 2025)):
            rows.append(
                {
                    "msa_id": msa_id,
                    "msa_name": msa_name,
                    "year": year,
                    "overdose_coverage_ratio": 1.0,
                    "year_gap": 1,
                    "lag1_year_gap": 1,
                    "log_overdose_rate": 0.2 * msa_index + 0.1 * year_index,
                    "log_psh_rate_lag1": 0.05 * msa_index + 0.02 * year_index,
                    "log_zori": 7 + 0.01 * msa_index + 0.03 * year_index,
                    "d_log_overdose_rate": 0.1 + 0.01 * msa_index,
                    "d_log_psh_rate_lag1": 0.02 + 0.005 * msa_index,
                    "d_log_psh_rate": 0.03 + 0.002 * year_index,
                    "d_log_zori": 0.04 + 0.001 * msa_index,
                }
            )
    return pd.DataFrame(rows)


def test_fit_specs_report_expected_fixed_effects_and_samples() -> None:
    results = pd.DataFrame([analysis.fit_spec(_fixture(), spec) for spec in analysis.SPECS])

    assert results["model"].tolist() == [spec.model for spec in analysis.SPECS]
    assert set(results["fixed_effects"]) == {
        "msa_id+year",
        "msa_id+primary_state_year",
        "year",
        "primary_state_year",
    }
    assert results["nobs"].unique().tolist() == [12]
    assert results["std_error_type"].str.contains("small_sample_correction=false").all()


def _prepared_rows() -> pd.DataFrame:
    """Synthetic prepared rows, including coverage and consecutive-year edge cases.

    Coverage eligibility and gap markers are prepared upstream because RecipeV2
    cannot express the helper's numeric coverage threshold or equality checks.
    """
    rng = np.random.default_rng(817)
    rows = []
    msa_states = (("10000", "Alpha, CT"), ("11000", "Beta, CT"),
                  ("20000", "Gamma, NY"), ("21000", "Delta, NY"),
                  ("30000", "Epsilon, MA"), ("31000", "Zeta, MA"))
    years = (2020, 2021, 2022, 2023)
    for msa_index, (msa_id, msa_name) in enumerate(msa_states):
        for year_index, year in enumerate(years):
            psh = 0.13 * msa_index + 0.07 * year_index + rng.normal(scale=0.2)
            zori = 0.11 * year_index - 0.03 * msa_index + rng.normal(scale=0.15)
            d_psh_lag = 0.08 * msa_index - 0.04 * year_index + rng.normal(scale=0.2)
            d_psh = -0.02 * msa_index + 0.09 * year_index + rng.normal(scale=0.2)
            d_zori = 0.05 * msa_index + 0.03 * year_index + rng.normal(scale=0.2)
            state = analysis.primary_state(msa_name)
            rows.append({
                "msa_id": msa_id, "msa_name": msa_name, "year": year,
                "primary_state": state, "primary_state_year": f"{state}_{year}",
                "overdose_coverage_ratio": (
                    0.7 if (msa_id, year) == ("31000", 2022)
                    else 0.8 if (msa_id, year) == ("31000", 2021)
                    else 1.0
                ),
                "year_gap": (
                    2 if (msa_id, year) == ("30000", 2022)
                    else 1 if (msa_id, year) == ("30000", 2023)
                    else 1
                ),
                "lag1_year_gap": (
                    np.nan if (msa_id, year) == ("30000", 2023) else 1
                ),
                "log_overdose_rate": (
                    0.5 * psh - 0.3 * zori + 0.02 * msa_index + rng.normal(scale=0.1)
                ),
                "log_psh_rate_lag1": psh, "log_zori": zori,
                "d_log_overdose_rate": (
                    0.6 * d_psh_lag - 0.25 * d_psh + 0.4 * d_zori + rng.normal(scale=0.1)
                ),
                "d_log_psh_rate_lag1": d_psh_lag, "d_log_psh_rate": d_psh,
                "d_log_zori": d_zori,
            })
    frame = pd.DataFrame(rows)
    frame["coverage_eligible"] = frame["overdose_coverage_ratio"].where(
        frame["overdose_coverage_ratio"].ge(0.8)
    )
    consecutive = frame["year_gap"].eq(1) & frame["lag1_year_gap"].eq(1)
    frame["fd_consecutive_eligible"] = consecutive.where(consecutive, np.nan)
    return frame


def _recipe_data():
    analyses = []
    for spec in analysis.SPECS:
        required = ["coverage_eligible"]
        if spec.sample == "fd_lag1":
            required.append("fd_consecutive_eligible")
        analyses.append({
            "id": spec.model, "method": "regression", "input": "panels.panel",
            "sample": {"require": required, "drop_singletons": False}, "outcome": spec.outcome,
            "predictors": list(spec.predictors), "fixed_effects": list(spec.fixed_effects),
            "inference": {"method": "clustered", "cluster_by": "msa_id"},
        })
    return {
        "version": 2, "id": "overdose-psh-synthetic-parity",
        "title": "Synthetic overdose PSH lag parity", "authors": ["test"],
        "universe": {"range": "2020-2023"},
        "targets": [{"id": "target", "geometry": {"type": "cbsa", "vintage": 2020}}],
        "datasets": {}, "pipelines": [{"id": "build", "target": "target", "steps": []}],
        "panels": {"panel": {"ref": {"pipeline": "build", "output": "panel"},
                              "geo_key": "msa_id", "time_key": "year"}},
        "analyses": analyses, "variants": [], "diagnostics": [], "findings": [],
        "results": {"bundle_dir": "results/{id}/{run_id}", "include_panels": ["panel"],
                    "report": {"title": "Synthetic parity"}},
    }


@pytest.mark.parametrize("spec_index", range(len(analysis.SPECS)))
def test_recipe_pilot_matches_python_membership_and_coefficients(spec_index: int) -> None:
    frame = _prepared_rows()
    assert frame.loc[
        frame.msa_id.eq("31000") & frame.year.eq(2021), "coverage_eligible"
    ].notna().all()
    assert frame.loc[
        frame.msa_id.eq("31000") & frame.year.eq(2022), "coverage_eligible"
    ].isna().all()
    assert frame.loc[
        frame.msa_id.eq("30000") & frame.year.eq(2022), "fd_consecutive_eligible"
    ].isna().all()
    assert frame.loc[
        frame.msa_id.eq("30000") & frame.year.eq(2023), "fd_consecutive_eligible"
    ].isna().all()
    spec = analysis.SPECS[spec_index]
    recipe = load_recipe(_recipe_data())
    plan = plan_results(recipe, original_recipe_bytes=b"synthetic pilot")
    replay = replay_results(
        {"recipe": recipe.model_dump(mode="json", by_alias=True, exclude_none=True),
         "plan": plan.to_dict()},
        {"spec_hash": plan.plan_sha256}, {"panel": frame},
    )
    key = f"{spec.model}@base"
    python_sample = analysis.prepare_sample(frame, spec)
    recipe_sample = replay["samples"][key]
    expected_members = set(zip(python_sample.msa_id, python_sample.year, strict=True))
    recipe_members = set(zip(recipe_sample.loc[recipe_sample.included, "msa_id"],
                             recipe_sample.loc[recipe_sample.included, "year"], strict=True))
    assert recipe_members == expected_members
    assert recipe_sample.included.sum() == len(python_sample)

    python_result = analysis.fit_spec(frame, spec)
    estimates = replay["tables"]["regression_estimates"]
    recipe_result = next(row for row in estimates if row["analysis"] == spec.model
                         and row["variant"] == "base" and row["term"] == spec.focal_term)
    assert recipe_result["estimate"] == pytest.approx(
        python_result["estimate"], abs=1e-10, rel=1e-8
    )
    fit = next(row for row in replay["tables"]["regression_fit"]
               if row["analysis"] == spec.model and row["variant"] == "base")
    assert fit["n"] == python_result["nobs"]
    assert fit["n_clusters"] == python_result["clusters"]
    # Recipe CR1 multiplies the helper's uncorrected clustered covariance by
    # G/(G-1) * (N-1)/(N-k_dof). The recipe uses G-1 t df; the helper uses N-rank.
    correction = (fit["n_clusters"] / (fit["n_clusters"] - 1)) * (
        (fit["n"] - 1) / (fit["n"] - fit["k_dof"])
    )
    assert recipe_result["se"] / python_result["std_error"] == pytest.approx(
        np.sqrt(correction), abs=1e-10, rel=1e-8
    )
    assert recipe_result["df"] == python_result["clusters"] - 1
    assert python_result["dof"] == python_result["nobs"] - python_result["design_rank"]
    recipe_p = 2 * student_t.sf(
        abs(recipe_result["estimate"] / recipe_result["se"]), recipe_result["df"]
    )
    python_p = 2 * student_t.sf(
        abs(python_result["estimate"] / python_result["std_error"]), python_result["dof"]
    )
    assert recipe_result["p"] == pytest.approx(recipe_p, abs=1e-14, rel=1e-12)
    assert python_result["p_value"] == pytest.approx(python_p, abs=1e-14, rel=1e-12)
