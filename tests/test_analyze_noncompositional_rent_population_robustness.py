"""Tests for the tracked non-compositional rent-population robustness script."""

from __future__ import annotations

import importlib
from collections.abc import Mapping

import numpy as np
import pandas as pd
import pytest
from scipy import stats

from hhplab.recipe.loader import load_recipe
from hhplab.recipe.results_plan import plan_results
from hhplab.results.runner import replay_results


def _load_script(name: str):
    return importlib.import_module(f"hhplab.results.workflows.{name}")


def _fd_fixture() -> pd.DataFrame:
    rows = []
    for msa_index, (msa_id, state) in enumerate(
        [("10000", "CT"), ("20000", "NY"), ("30000", "IL"), ("40000", "OH")]
    ):
        supply_constraint_bps = 0.25 + 0.2 * msa_index
        for year_index, year in enumerate([2017, 2018, 2019]):
            rows.append(
                {
                    "msa_id": msa_id,
                    "primary_state": state,
                    "year": year,
                    "d_log_zori": 0.1 + 0.01 * year_index + 0.02 * msa_index,
                    "d_log_pop": 0.02 + 0.01 * year_index,
                    "supply_constraint_bps": supply_constraint_bps,
                    "d_log_pop_x_supply_constraint_bps": (0.02 + 0.01 * year_index)
                    * supply_constraint_bps,
                    "d_seasonal_recreational_vacancy_share": 0.01 * year_index + 0.005 * msa_index,
                }
            )
    return pd.DataFrame(rows)


def test_noncompositional_robustness_runs_str_state_year_fe_spec() -> None:
    robustness = _load_script("analyze_noncompositional_rent_population_robustness")
    frame = _fd_fixture()
    spec = next(
        spec
        for spec in robustness.STATE_YEAR_FE_SPECS
        if spec.model == "rent_fd_seasonal_recreational_vacancy_share_state_year_fe"
    )

    result = robustness.fit_spec(frame, spec)

    assert result["fixed_effects"].unique().tolist() == ["primary_state_year"]
    assert set(result["term"]) == {"d_log_pop", "d_seasonal_recreational_vacancy_share"}
    assert result["nobs"].unique().tolist() == [len(frame)]
    assert result["clusters"].unique().tolist() == [frame["msa_id"].nunique()]


def test_noncompositional_robustness_runs_supply_state_year_fe_spec() -> None:
    robustness = _load_script("analyze_noncompositional_rent_population_robustness")
    frame = _fd_fixture()
    spec = next(
        spec
        for spec in robustness.STATE_YEAR_FE_SPECS
        if spec.model == "rent_fd_population_x_supply_constraint_bps_state_year_fe"
    )

    result = robustness.fit_spec(frame, spec)

    assert result["fixed_effects"].unique().tolist() == ["primary_state_year"]
    assert set(result["term"]) == {
        "d_log_pop",
        "supply_constraint_bps",
        "d_log_pop_x_supply_constraint_bps",
    }
    assert result["nobs"].unique().tolist() == [len(frame)]
    assert result["clusters"].unique().tolist() == [frame["msa_id"].nunique()]


def test_noncompositional_robustness_rejects_supply_exposure_overlap() -> None:
    robustness = _load_script("analyze_noncompositional_rent_population_robustness")
    frame = _fd_fixture()
    frame.loc[0, "year"] = 2015
    spec = next(
        spec
        for spec in robustness.STATE_YEAR_FE_SPECS
        if spec.model == "rent_fd_population_x_supply_constraint_bps_state_year_fe"
    )

    with pytest.raises(ValueError, match="BPS exposure window"):
        robustness.fit_spec(frame, spec)


def test_noncompositional_robustness_runs_region_year_fe_specs() -> None:
    robustness = _load_script("analyze_noncompositional_rent_population_robustness")
    frame = _fd_fixture()
    supply_spec = next(
        spec
        for spec in robustness.STATE_YEAR_FE_SPECS
        if spec.model == "rent_fd_population_x_supply_constraint_bps_region_year_fe"
    )
    str_spec = next(
        spec
        for spec in robustness.STATE_YEAR_FE_SPECS
        if spec.model == "rent_fd_seasonal_recreational_vacancy_share_region_year_fe"
    )

    supply_result = robustness.fit_spec(frame, supply_spec)
    str_result = robustness.fit_spec(frame, str_spec)

    assert supply_result["fixed_effects"].unique().tolist() == ["region_year"]
    assert str_result["fixed_effects"].unique().tolist() == ["region_year"]
    assert set(supply_result["term"]) == {
        "d_log_pop",
        "supply_constraint_bps",
        "d_log_pop_x_supply_constraint_bps",
    }
    assert set(str_result["term"]) == {"d_log_pop", "d_seasonal_recreational_vacancy_share"}
    assert supply_result["nobs"].unique().tolist() == [len(frame)]
    assert str_result["clusters"].unique().tolist() == [frame["msa_id"].nunique()]


def test_noncompositional_robustness_rejects_supply_region_year_exposure_overlap() -> None:
    robustness = _load_script("analyze_noncompositional_rent_population_robustness")
    frame = _fd_fixture()
    frame.loc[0, "year"] = 2015
    spec = next(
        spec
        for spec in robustness.STATE_YEAR_FE_SPECS
        if spec.model == "rent_fd_population_x_supply_constraint_bps_region_year_fe"
    )

    with pytest.raises(ValueError, match="BPS exposure window"):
        robustness.fit_spec(frame, spec)


def test_noncompositional_robustness_requires_state_for_state_year_fe() -> None:
    robustness = _load_script("analyze_noncompositional_rent_population_robustness")
    frame = _fd_fixture().drop(columns=["primary_state"])

    with pytest.raises(ValueError, match="primary_state_year fixed effects require"):
        robustness.fit_spec(frame, robustness.STATE_YEAR_FE_SPECS[0])


def test_noncompositional_robustness_requires_state_for_region_year_fe() -> None:
    robustness = _load_script("analyze_noncompositional_rent_population_robustness")
    frame = _fd_fixture().drop(columns=["primary_state"])
    spec = next(
        spec
        for spec in robustness.STATE_YEAR_FE_SPECS
        if spec.model == "rent_fd_population_x_supply_constraint_bps_region_year_fe"
    )

    with pytest.raises(ValueError, match="region_year fixed effects require"):
        robustness.fit_spec(frame, spec)


@pytest.mark.parametrize(
    "model",
    [
        "rent_fd_population_x_supply_constraint_bps_region_year_fe",
        "rent_fd_seasonal_recreational_vacancy_share_region_year_fe",
    ],
)
def test_noncompositional_robustness_rejects_unmapped_state_for_region_year(
    model: str,
) -> None:
    robustness = _load_script("analyze_noncompositional_rent_population_robustness")
    frame = _fd_fixture()
    frame.loc[0, "primary_state"] = "PR"
    spec = next(spec for spec in robustness.STATE_YEAR_FE_SPECS if spec.model == model)

    with pytest.raises(ValueError, match="Unknown Census state abbreviation"):
        robustness.fit_spec(frame, spec)


def test_noncompositional_robustness_requires_panel_artifact(tmp_path, monkeypatch) -> None:
    robustness = _load_script("analyze_noncompositional_rent_population_robustness")
    missing_path = tmp_path / "does_not_exist.parquet"

    with pytest.raises(
        FileNotFoundError,
        match="hhplab reference study noncompositional-rent-population",
    ):
        robustness.load_required_parquet(missing_path)


def _prepared_fd_rows() -> pd.DataFrame:
    """Synthetic prepared differences spanning state-year and region-year FE.

    The named exclusions below emulate listwise deletion in the Python helper.
    Supply years begin after the BPS exposure window. The recipe receives the
    already prepared fixed-effect labels; construction of those labels and the
    numeric exposure-window rule remain upstream responsibilities.
    """
    robustness = _load_script("analyze_noncompositional_rent_population_robustness")
    states = ("CT", "NY", "MA", "IL", "MI", "OH", "TX", "FL")
    rng = np.random.default_rng(92741)
    rows = []
    for state_index, state in enumerate(states):
        for msa_rep in range(2):
            msa_id = f"{state_index * 2 + msa_rep + 100:05d}"
            for year_index, year in enumerate((2020, 2021, 2022, 2023)):
                supply = 0.3 + state_index * 0.17 + msa_rep * 0.08 + rng.normal(scale=0.13)
                d_pop = (
                    0.01 * year_index + 0.006 * state_index + 0.003 * msa_rep
                    + rng.normal(scale=0.008)
                )
                d_str = (
                    0.002 * year_index + 0.004 * state_index - 0.001 * msa_rep
                    + rng.normal(scale=0.006)
                )
                region_year = robustness._effect_series(
                    pd.DataFrame({"primary_state": [state], "year": [year]}),
                    "region_year",
                ).iloc[0]
                deterministic = (
                    0.08 * d_pop - 0.11 * d_str + 0.004 * state_index
                    + 0.002 * year_index + 0.003 * msa_rep
                )
                rows.append({
                    "msa_id": msa_id,
                    "primary_state": state,
                    "year": year,
                    "primary_state_year": f"{state}_{year}",
                    "region_year": region_year,
                    "d_log_zori": deterministic + np.sin(
                        (state_index + 1) * (year_index + 2) + msa_rep
                    ) * 0.009,
                    "d_log_pop": d_pop,
                    "supply_constraint_bps": supply,
                    "d_log_pop_x_supply_constraint_bps": d_pop * supply,
                    "d_seasonal_recreational_vacancy_share": d_str,
                })
    frame = pd.DataFrame(rows)
    # Declarative, model-specific listwise deletion cases. Each row remains in
    # the other model families where its remaining inputs are available.
    frame.loc[
        frame["msa_id"].eq("00100") & frame["year"].eq(2021),
        "supply_constraint_bps",
    ] = np.nan
    frame.loc[
        frame["msa_id"].eq("00102") & frame["year"].eq(2022),
        "d_seasonal_recreational_vacancy_share",
    ] = np.nan
    frame.loc[frame["msa_id"].eq("00104") & frame["year"].eq(2023), "d_log_pop"] = np.nan
    return frame


def _rent_recipe_data() -> Mapping[str, object]:
    robustness = _load_script("analyze_noncompositional_rent_population_robustness")
    analyses = []
    for spec in robustness.STATE_YEAR_FE_SPECS:
        fixed_effects = [
            "primary_state_year" if effect == "primary_state_year" else "region_year"
            for effect in spec.fixed_effects
        ]
        analyses.append({
            "id": spec.model,
            "method": "regression",
            "input": "panels.panel",
            "sample": {"require": [spec.outcome, *spec.predictors, *fixed_effects, "msa_id"],
                       "drop_singletons": False},
            "outcome": spec.outcome,
            "predictors": list(spec.predictors),
            "fixed_effects": fixed_effects,
            "inference": {"method": "clustered", "cluster_by": "msa_id"},
        })
    return {
        "version": 2,
        "id": "noncompositional-rent-population-synthetic-parity",
        "title": "Synthetic non-compositional rent-population parity",
        "authors": ["test"],
        "universe": {"range": "2020-2023"},
        "targets": [{"id": "target", "geometry": {"type": "cbsa", "vintage": 2020}}],
        "datasets": {},
        "pipelines": [{"id": "build", "target": "target", "steps": []}],
        "panels": {"panel": {"ref": {"pipeline": "build", "output": "panel"},
                              "geo_key": "msa_id", "time_key": "year"}},
        "analyses": analyses,
        "variants": [],
        "diagnostics": [],
        "findings": [],
        "results": {"bundle_dir": "results/{id}/{run_id}", "include_panels": ["panel"],
                    "report": {"title": "Synthetic parity"}},
    }


@pytest.mark.parametrize("spec_index", range(4))
def test_recipe_pilot_matches_python_membership_coefficients_and_covariance(
    spec_index: int,
) -> None:
    robustness = _load_script("analyze_noncompositional_rent_population_robustness")
    frame = _prepared_fd_rows()
    spec = robustness.STATE_YEAR_FE_SPECS[spec_index]
    recipe = load_recipe(_rent_recipe_data())
    plan = plan_results(recipe, original_recipe_bytes=b"synthetic prepared rent-population pilot")
    replay = replay_results(
        {"recipe": recipe.model_dump(mode="json", by_alias=True, exclude_none=True),
         "plan": plan.to_dict()},
        {"spec_hash": plan.plan_sha256}, {"panel": frame},
    )

    python_result = robustness.fit_spec(frame, spec)
    key = f"{spec.model}@base"
    helper_required = [spec.outcome, *spec.predictors, "msa_id", "primary_state", "year"]
    python_sample = frame.dropna(subset=helper_required)
    python_members = set(zip(python_sample.msa_id, python_sample.year, strict=True))
    recipe_sample = replay["samples"][key]
    recipe_members = set(zip(
        recipe_sample.loc[recipe_sample.included, "msa_id"],
        recipe_sample.loc[recipe_sample.included, "year"], strict=True,
    ))
    assert recipe_members == python_members
    assert recipe_sample.included.sum() == int(python_result["nobs"].iloc[0])

    estimates = replay["tables"]["regression_estimates"]
    fit = next(row for row in replay["tables"]["regression_fit"]
               if row["analysis"] == spec.model and row["variant"] == "base")
    for python_row in python_result.to_dict(orient="records"):
        recipe_row = next(row for row in estimates
                          if row["analysis"] == spec.model and row["variant"] == "base"
                          and row["term"] == python_row["term"])
        assert recipe_row["estimate"] == pytest.approx(python_row["estimate"], abs=1e-10, rel=1e-8)
        assert fit["n"] == python_row["nobs"]
        assert fit["n_clusters"] == python_row["clusters"]
        # statsmodels and RecipeV2 both apply CR1's G/(G-1)*(N-1)/(N-rank)
        # covariance correction here. Check the observed SE ratio explicitly.
        assert recipe_row["se"] / python_row["std_error"] == pytest.approx(1.0, rel=1e-8)
        statistic = python_row["estimate"] / python_row["std_error"]
        cluster_df = fit["n_clusters"] - 1
        assert recipe_row["df"] == cluster_df
        assert python_row["p_value"] == pytest.approx(
            2 * stats.norm.sf(abs(statistic)), rel=1e-8
        )
        assert recipe_row["p"] == pytest.approx(
            2 * stats.t.sf(abs(statistic), df=cluster_df), rel=1e-8
        )
