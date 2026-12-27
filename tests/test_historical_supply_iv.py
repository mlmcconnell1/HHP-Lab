"""Private Results recipe roundtrip for the retained supply-IV panel."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import pandas as pd
import pytest
import statsmodels.api as sm

from hhplab.analysis.contracts import ResolvedSampleFrame
from hhplab.analysis.iv import anderson_rubin_resolved_sample
from tests.test_historical_prepared_regressions import _run_case

VINTAGE_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_SUPPLY_OUTPUTS"
PANEL_RELATIVE = "supply_iv/top50_msa_supply_iv_longdiff.parquet"
PANEL_SOURCE_ID = "hhplab/supply_iv_longdiff"
PINNED_PANEL_SHA256 = "ca74f6c1ce93a3a8df71e65514b0c40d0d026514b91afc3e2f2765fd3e8c584c"
HISTORICAL_IV = {"estimate": 0.949, "first_stage_f": 17.5,
                 "first_stage_loading": 0.091}
RECIPE_IV = {"estimate": 0.9475680818596599, "first_stage_f": 17.474022912818597,
             "first_stage_loading": 0.09132624787104607}
TOP150_RECIPE = {
    "ols": 0.5882620600708287,
    "iv": -1.3296742019062995,
    "first_stage_f": 36.67257367377295,
    "first_stage_loading": 0.06300786051735677,
    "reduced_form": -0.028299272633882433,
}
TOP150_PANEL_SHA256 = "351e5900968b0bc075a398f0fc7ca3befffddacbd5bf93af3c77657809a05a4e"


def _members(frame: pd.DataFrame, required: list[str]) -> set[tuple[str, int]]:
    sample = frame.dropna(subset=required)
    return set(zip(sample.msa_id.astype(str), sample.year.astype(int), strict=True))


def test_private_supply_iv_longdiff_2sls_prepared_recipe_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    vintage_value = os.environ.get(VINTAGE_ENV)
    outputs_value = os.environ.get(OUTPUTS_ENV)
    if not vintage_value or not outputs_value:
        pytest.skip(f"set {VINTAGE_ENV} and fresh {OUTPUTS_ENV}")

    source = Path(vintage_value).resolve() / PANEL_RELATIVE
    assert source.is_file(), f"missing retained panel: {source}"
    assert hashlib.sha256(source.read_bytes()).hexdigest() == PINNED_PANEL_SHA256
    frame = pd.read_parquet(source)
    assert len(frame) == 50
    assert frame.msa_id.is_unique
    assert frame[["d_log_unshelt_rate_15_25", "d_log_zori_15_25"]].notna().all().all()
    assert frame.supply_constraint_bps.mean() == pytest.approx(0.0, abs=1e-12)
    assert frame.supply_constraint_bps.std(ddof=0) == pytest.approx(1.0, abs=1e-12)
    frame["year"] = 2025

    analysis = {
        "id": "supply-longdiff-iv", "estimator": "2sls",
        "method": "regression",
        "input": "panels.panel",
        "sample": {"require": ["d_log_unshelt_rate_15_25", "d_log_zori_15_25",
                                 "d_log_pop_15_25", "supply_constraint_bps"]},
        "outcome": "d_log_unshelt_rate_15_25",
        "predictors": ["d_log_zori_15_25"],
        "endogenous": ["d_log_zori_15_25"],
        "instruments": ["supply_constraint_bps"],
        "controls": ["d_log_pop_15_25"],
        "fixed_effects": [],
        "inference": {"method": "classical"},
    }
    members = set(zip(frame.msa_id.astype(str), frame.year.astype(int), strict=True))
    expected = {
        "supply-longdiff-iv": (members, RECIPE_IV["estimate"], "d_log_zori_15_25"),
        "supply-longdiff-saiz-inverse": (
            _members(frame, ["d_log_unshelt_rate_15_25", "d_log_zori_15_25",
                             "d_log_pop_15_25", "saiz_inv_elasticity_z"]),
            -130.0425756563136,
            "d_log_zori_15_25",
        ),
        "supply-longdiff-saiz-unavailable": (
            _members(frame, ["d_log_unshelt_rate_15_25", "d_log_zori_15_25",
                             "d_log_pop_15_25", "saiz_unaval_z"]),
            -78.54404589400988,
            "d_log_zori_15_25",
        ),
        "supply-longdiff-bps-reduced-form": (
            members,
            0.08653783751860691,
            "supply_constraint_bps",
        ),
    }
    analyses = [analysis, *[
        {
            "id": "supply-longdiff-saiz-inverse", "estimator": "2sls",
            "method": "regression", "input": "panels.panel",
            "sample": {"require": ["d_log_unshelt_rate_15_25", "d_log_zori_15_25",
                                     "d_log_pop_15_25", "saiz_inv_elasticity_z"]},
            "outcome": "d_log_unshelt_rate_15_25",
            "predictors": ["d_log_zori_15_25"], "endogenous": ["d_log_zori_15_25"],
            "instruments": ["saiz_inv_elasticity_z"], "controls": ["d_log_pop_15_25"],
            "fixed_effects": [], "inference": {"method": "classical"},
        },
        {
            "id": "supply-longdiff-saiz-unavailable", "estimator": "2sls",
            "method": "regression", "input": "panels.panel",
            "sample": {"require": ["d_log_unshelt_rate_15_25", "d_log_zori_15_25",
                                     "d_log_pop_15_25", "saiz_unaval_z"]},
            "outcome": "d_log_unshelt_rate_15_25",
            "predictors": ["d_log_zori_15_25"], "endogenous": ["d_log_zori_15_25"],
            "instruments": ["saiz_unaval_z"], "controls": ["d_log_pop_15_25"],
            "fixed_effects": [], "inference": {"method": "classical"},
        },
        {
            "id": "supply-longdiff-bps-reduced-form", "method": "regression",
            "input": "panels.panel",
            "sample": {"require": ["d_log_unshelt_rate_15_25", "d_log_pop_15_25",
                                     "supply_constraint_bps"]},
            "outcome": "d_log_unshelt_rate_15_25",
            "predictors": ["supply_constraint_bps"], "controls": ["d_log_pop_15_25"],
            "fixed_effects": [], "inference": {"method": "classical"},
        },
    ]]
    _run_case(
        Path(outputs_value).resolve(),
        monkeypatch,
        name="supply-iv-longdiff-2sls",
        frame=frame,
        parents=[(source, PANEL_SOURCE_ID)],
        measures=["d_log_unshelt_rate_15_25", "d_log_zori_15_25",
                  "d_log_pop_15_25", "supply_constraint_bps", "saiz_inv_elasticity_z",
                  "saiz_unaval_z"],
        analyses=analyses,
        expected=expected,
        reference_period=[2015, 2025],
    )
    bundles = list((Path(outputs_value).resolve() / "supply-iv-longdiff-2sls/results"
                    / "supply-iv-longdiff-2sls").glob("*/results/iv.json"))
    assert len(bundles) == 1
    evidence = json.loads(bundles[0].read_text(encoding="utf-8"))["supply-longdiff-iv@base"]
    assert evidence["first_stage"]["f_statistic"] == pytest.approx(
        RECIPE_IV["first_stage_f"], abs=1e-8
    )
    assert evidence["first_stage"]["coefficients"]["supply_constraint_bps"] == pytest.approx(
        RECIPE_IV["first_stage_loading"], abs=1e-10
    )
    saiz_evidence = json.loads(bundles[0].read_text(encoding="utf-8"))
    assert saiz_evidence["supply-longdiff-saiz-inverse@base"]["first_stage"][
        "f_statistic"
    ] == pytest.approx(0.0035084483694112698, abs=1e-12)
    assert saiz_evidence["supply-longdiff-saiz-unavailable@base"]["first_stage"][
        "f_statistic"
    ] == pytest.approx(0.010089019638754403, abs=1e-12)
    resolved = frame.rename(columns={"msa_id": "geo_id"})
    sample = ResolvedSampleFrame(
        resolved,
        tuple(zip(resolved.geo_id, resolved.year, strict=True)),
        "geo_id",
        "year",
    )
    ar = anderson_rubin_resolved_sample(
        sample,
        outcome="d_log_unshelt_rate_15_25",
        predictors=("d_log_zori_15_25",),
        endogenous="d_log_zori_15_25",
        instruments=("supply_constraint_bps",),
        controls=("d_log_pop_15_25",),
        inference_method="classical",
        grid_min=-5,
        grid_max=5,
        grid_step=0.05,
    )
    assert ar["confidence_set"][0]["lower"] == pytest.approx(-3.45, abs=1e-12)
    assert ar["confidence_set"][-1]["upper"] == pytest.approx(4.80, abs=1e-12)
    ar_zero = next(point for point in ar["tests"] if point["beta"] == 0)
    assert ar_zero["p_value"] == pytest.approx(0.61, abs=0.01)

    independent_first_stage = sm.OLS(
        frame.d_log_zori_15_25,
        sm.add_constant(frame[["supply_constraint_bps", "d_log_pop_15_25"]]),
    ).fit()
    independent_f = float(independent_first_stage.f_test("supply_constraint_bps=0").fvalue)
    assert independent_first_stage.params["supply_constraint_bps"] == pytest.approx(
        RECIPE_IV["first_stage_loading"], abs=1e-10
    )
    assert independent_f == pytest.approx(RECIPE_IV["first_stage_f"], abs=1e-8)
    assert round(independent_f, 1) == HISTORICAL_IV["first_stage_f"]
    loading = independent_first_stage.params["supply_constraint_bps"]
    assert round(loading, 3) == HISTORICAL_IV["first_stage_loading"]
    reduced_form = sm.OLS(
        frame.d_log_unshelt_rate_15_25,
        sm.add_constant(frame[["supply_constraint_bps", "d_log_pop_15_25"]]),
    ).fit()
    independent_iv = reduced_form.params["supply_constraint_bps"] / loading
    assert independent_iv == pytest.approx(RECIPE_IV["estimate"], abs=1e-10)
    # The retained integer-count panel remains below the fractional-count benchmark.
    assert round(independent_iv, 3) != HISTORICAL_IV["estimate"]


def test_private_supply_iv_top150_prepared_recipe_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    vintage_value = os.environ.get(VINTAGE_ENV)
    outputs_value = os.environ.get(OUTPUTS_ENV)
    if not vintage_value or not outputs_value:
        pytest.skip(f"set {VINTAGE_ENV} and fresh {OUTPUTS_ENV}")

    source = (
        Path(vintage_value).resolve()
        / "supply_iv/top150_msa_supply_iv_longdiff_completecase.parquet"
    )
    assert source.is_file(), f"missing retained panel: {source}"
    assert hashlib.sha256(source.read_bytes()).hexdigest() == TOP150_PANEL_SHA256
    frame = pd.read_parquet(source)
    assert len(frame) == 146
    frame["year"] = 2025
    required_iv = ["d_log_unshelt_rate_15_25", "d_log_zori_15_25",
                   "d_log_pop_15_25", "supply_constraint_bps"]
    iv_members = _members(frame, required_iv)
    assert len(iv_members) == 136
    reduced_form_members = _members(
        frame, ["d_log_unshelt_rate_15_25", "d_log_pop_15_25", "supply_constraint_bps"]
    )
    assert len(reduced_form_members) == 145
    ols_members = _members(
        frame, ["d_log_unshelt_rate_15_25", "d_log_zori_15_25", "d_log_pop_15_25"]
    )
    assert ols_members == iv_members

    analyses = [
        {
            "id": "supply-top150-ols", "method": "regression", "input": "panels.panel",
            "sample": {"require": ["d_log_unshelt_rate_15_25", "d_log_zori_15_25",
                                     "d_log_pop_15_25"]},
            "outcome": "d_log_unshelt_rate_15_25", "predictors": ["d_log_zori_15_25"],
            "controls": ["d_log_pop_15_25"], "fixed_effects": [],
            "inference": {"method": "classical"},
        },
        {
            "id": "supply-top150-iv", "estimator": "2sls", "method": "regression",
            "input": "panels.panel",
            "sample": {"require": required_iv},
            "outcome": "d_log_unshelt_rate_15_25", "predictors": ["d_log_zori_15_25"],
            "endogenous": ["d_log_zori_15_25"], "instruments": ["supply_constraint_bps"],
            "controls": ["d_log_pop_15_25"], "fixed_effects": [],
            "inference": {"method": "classical"},
        },
        {
            "id": "supply-top150-bps-reduced-form", "method": "regression",
            "input": "panels.panel",
            "sample": {"require": ["d_log_unshelt_rate_15_25", "d_log_pop_15_25",
                                     "supply_constraint_bps"]},
            "outcome": "d_log_unshelt_rate_15_25", "predictors": ["supply_constraint_bps"],
            "controls": ["d_log_pop_15_25"], "fixed_effects": [],
            "inference": {"method": "classical"},
        },
    ]
    expected = {
        "supply-top150-ols": (ols_members, TOP150_RECIPE["ols"], "d_log_zori_15_25"),
        "supply-top150-iv": (iv_members, TOP150_RECIPE["iv"], "d_log_zori_15_25"),
        "supply-top150-bps-reduced-form": (
            reduced_form_members, TOP150_RECIPE["reduced_form"], "supply_constraint_bps"
        ),
    }
    _run_case(
        Path(outputs_value).resolve(), monkeypatch, name="supply-iv-top150-longdiff",
        frame=frame, parents=[(source, "hhplab/supply_iv_top150_longdiff_completecase")],
        measures=["d_log_unshelt_rate_15_25", "d_log_zori_15_25", "d_log_pop_15_25",
                  "supply_constraint_bps"],
        analyses=analyses, expected=expected, reference_period=[2015, 2025],
    )
    bundle = next((Path(outputs_value).resolve() / "supply-iv-top150-longdiff/results"
                   / "supply-iv-top150-longdiff").glob("*/results/iv.json"))
    evidence = json.loads(bundle.read_text(encoding="utf-8"))["supply-top150-iv@base"]
    assert evidence["first_stage"]["f_statistic"] == pytest.approx(
        TOP150_RECIPE["first_stage_f"], abs=1e-8
    )
    assert evidence["first_stage"]["coefficients"]["supply_constraint_bps"] == pytest.approx(
        TOP150_RECIPE["first_stage_loading"], abs=1e-10
    )

    resolved = frame.rename(columns={"msa_id": "geo_id"}).dropna(subset=required_iv)
    sample = ResolvedSampleFrame(
        resolved,
        tuple(zip(resolved.geo_id.astype(str), resolved.year.astype(int), strict=True)),
        "geo_id", "year",
    )
    ar = anderson_rubin_resolved_sample(
        sample, outcome="d_log_unshelt_rate_15_25", predictors=("d_log_zori_15_25",),
        endogenous="d_log_zori_15_25", instruments=("supply_constraint_bps",),
        controls=("d_log_pop_15_25",), inference_method="classical",
        grid_min=-5, grid_max=5, grid_step=0.25,
    )
    assert ar["confidence_set"] == [{"lower": -4.5, "upper": 1.25}]
