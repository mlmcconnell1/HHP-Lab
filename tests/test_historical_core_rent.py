"""Opt-in model and Results checks for reconstructed historical rent panels.

Set ``HHPLAB_HISTORICAL_CORE_RENT_DIR`` to a directory containing
``poverty_longitudinal_levels.parquet`` and
``poverty_longitudinal_fd.parquet``. Set
``HHPLAB_HISTORICAL_CORE_RENT_OUTPUTS`` to a new or empty private directory
for generated Results bundles and comparison evidence.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import statsmodels.api as sm
from scipy import stats

from hhplab.recipe.loader import load_recipe
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle
from hhplab.results.workflows._paths import DATA_ROOT

PANEL_DIR_ENV = "HHPLAB_HISTORICAL_CORE_RENT_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_CORE_RENT_OUTPUTS"
LEVELS_NAME = "poverty_longitudinal_levels.parquet"
FD_NAME = "poverty_longitudinal_fd.parquet"
EXPECTED_ROWS = {"levels": 1364, "fd": 1090}
# Independent explicit-dummy OLS and Results reference runs on identical keys.
# Each tuple contains Results SE, explicit SE and explicit normal-tail p.
EXPECTED_INFERENCE = {
    "levels_msa_id_year_population": (0.4178410, 0.4405880, 0.0336885),
    "levels_msa_id_year_population_poverty": (0.4534567, 0.4781624, 0.0677808),
    "fd_year_population": (0.4252620, 0.4252620, 0.0000063),
    "fd_year_population_poverty": (0.4528500, 0.4528500, 0.0000186),
    "fd_primary_state_year_unadjusted": (0.6954467, 0.6954467, 0.0101651),
    "fd_primary_state_year_population": (0.6922940, 0.6922940, 0.0094961),
    "fd_primary_state_year_population_poverty": (0.7152786, 0.7152786, 0.0114496),
}
EXPECTED_RENT_SLOPES = {
    "levels_msa_id_year_population": 0.9357123,
    "levels_msa_id_year_population_poverty": 0.8733451,
    "fd_year_population": 1.9206273,
    "fd_year_population_poverty": 1.9389159,
    "fd_primary_state_year_unadjusted": 1.7874097,
    "fd_primary_state_year_population": 1.7955733,
    "fd_primary_state_year_population_poverty": 1.8087038,
}


def _recipe_data(panel_kind: str) -> dict[str, object]:
    analyses: list[dict[str, object]] = []
    for kind, outcome, rent, population, poverty in (
        ("levels", "log_unshelt_rate", "log_zori", "log_pop", "poverty_rate"),
        ("fd", "d_log_unshelt_rate", "d_log_zori", "d_log_pop", "d_poverty_rate"),
    ):
        if kind != panel_kind:
            continue
        effect_sets = (
            (("msa_id", "year"),)
            if kind == "levels"
            else (
                ("year",),
                ("primary_state_year",),
            )
        )
        for effect_set in effect_sets:
            effect_id = "_".join(effect_set)
            specifications = [
                ("population", (rent, population)),
                ("population_poverty", (rent, population, poverty)),
            ]
            if effect_id == "primary_state_year":
                specifications.append(("unadjusted", (rent,)))
            for controls, predictors in specifications:
                analyses.append(
                    {
                        "id": f"{kind}_{effect_id}_{controls}",
                        "method": "regression",
                        "input": "panels.panel",
                        "sample": {
                            "require": [outcome, *predictors, "msa_id", "year", *effect_set],
                            "drop_singletons": False,
                        },
                        "outcome": outcome,
                        "predictors": list(predictors),
                        "fixed_effects": list(effect_set),
                        "inference": {"method": "clustered", "cluster_by": "msa_id"},
                    }
                )
    return {
        "version": 2,
        "id": f"historical-core-rent-{panel_kind}",
        "title": "Reconstructed historical core rent checks",
        "authors": ["HHP-Lab"],
        "universe": {"range": "2010-2025"},
        "targets": [{"id": "target", "geometry": {"type": "msa", "source": "census_msa_2023"}}],
        "datasets": {},
        "pipelines": [{"id": "build", "target": "target", "steps": []}],
        "panels": {
            "panel": {
                "ref": {"pipeline": "build", "output": "panel"},
                "geo_key": "msa_id",
                "time_key": "year",
            }
        },
        "analyses": analyses,
        "variants": [],
        "diagnostics": [],
        "findings": [],
        "results": {
            "bundle_dir": "results/{id}/{run_id}",
            "include_panels": ["panel"],
            "report": {"title": "Reconstructed historical core rent checks"},
        },
    }


def _review_paths() -> tuple[Path, Path]:
    panel_dir = os.environ.get(PANEL_DIR_ENV)
    outputs_value = os.environ.get(OUTPUTS_ENV)
    if not panel_dir or not outputs_value:
        pytest.skip(f"set {PANEL_DIR_ENV} and {OUTPUTS_ENV} for private historical comparison")
    panel_root, outputs = Path(panel_dir), Path(outputs_value)
    for name in (LEVELS_NAME, FD_NAME):
        if not (panel_root / name).is_file():
            pytest.fail(f"historical panel is missing: {panel_root / name}")
    if outputs.exists() and any(outputs.iterdir()):
        pytest.fail(f"private output root must be new or empty: {outputs}")
    outputs.mkdir(mode=0o700, parents=True, exist_ok=True)
    return panel_root, outputs


def _sample_members(frame: pd.DataFrame, required: list[str]) -> set[tuple[str, int]]:
    sample = frame.dropna(subset=required)
    return set(zip(sample["msa_id"].astype(str), sample["year"].astype(int), strict=True))


def _explicit_ols(
    frame: pd.DataFrame, *, kind: str, effects: tuple[str, ...], controls: tuple[str, ...]
) -> dict[str, float | int]:
    outcome = "log_unshelt_rate" if kind == "levels" else "d_log_unshelt_rate"
    rent = "log_zori" if kind == "levels" else "d_log_zori"
    required = [outcome, rent, *controls, "msa_id", "year", *effects]
    sample = frame.dropna(subset=required).copy()
    fixed_effect_columns = [
        pd.get_dummies(sample[effect].astype(str), prefix=effect, drop_first=True)
        for effect in effects
    ]
    x = pd.concat([sample[[rent, *controls]], *fixed_effect_columns], axis=1).astype(float)
    fit = sm.OLS(sample[outcome].astype(float), sm.add_constant(x)).fit(
        cov_type="cluster", cov_kwds={"groups": sample["msa_id"].astype(str)}, use_t=False
    )
    return {
        "n": int(fit.nobs),
        "estimate": float(fit.params[rent]),
        "se": float(fit.bse[rent]),
        "normal_p": float(fit.pvalues[rent]),
        "clusters": int(sample["msa_id"].nunique()),
    }


def test_count_precision_sensitivity_on_fixed_rent_sample():
    """Reconstruct the printed targets without adopting mixed count precision."""
    configured = os.environ.get(PANEL_DIR_ENV)
    if not configured:
        pytest.skip(f"set {PANEL_DIR_ENV} for the private count precision comparison")
    levels = pd.read_parquet(Path(configured) / LEVELS_NAME)
    levels = levels.dropna(subset=["log_zori", "log_unshelt_rate"])
    keys = ["msa_id", "year"]
    allocations = []
    for year in sorted(levels.year.unique()):
        boundary = 2018 if year < 2020 else 2020 if year == 2020 else 2024
        name = f"pit__msa__P{year}@Mcensusmsa2023xB{boundary}xC2023.parquet"
        allocations.append(pd.read_parquet(DATA_ROOT / "curated/pit" / name,
                                           columns=[*keys, "pit_unsheltered"]))
    raw = pd.concat(allocations).rename(columns={"pit_unsheltered": "allocated"})
    raw["msa_id"] = raw.msa_id.astype(str)
    frame = levels.merge(raw, on=keys, validate="1:1").sort_values(keys)
    assert len(frame) == len(levels) == EXPECTED_ROWS["levels"]
    np.testing.assert_array_equal(frame.pit_unsheltered, np.floor(frame.allocated))
    top = frame.cohort.eq("top50")
    assert top.sum() == 500
    counts = frame.pit_unsheltered.where(~top, frame.allocated)
    frame["log_unshelt_rate"] = np.log(1000 * counts / frame.population).astype(float)
    grouped = frame.groupby("msa_id")
    frame["d_log_unshelt_rate"] = grouped.log_unshelt_rate.diff()
    frame["d_log_zori"] = grouped.log_zori.diff()
    frame["d_log_pop"] = grouped.log_pop.diff()
    frame["primary_state_year"] = frame.primary_state + "_" + frame.year.astype(str)
    sample = frame.loc[grouped.year.diff().eq(1)]
    original = pd.read_parquet(Path(configured) / FD_NAME)
    original = original.dropna(subset=["d_log_unshelt_rate", "d_log_zori", "d_log_pop"])
    assert set(map(tuple, sample[keys].values)) == set(map(tuple, original[keys].values))
    assert len(sample) == EXPECTED_ROWS["fd"]
    year_fit = _explicit_ols(sample, kind="fd", effects=("year",), controls=("d_log_pop",))
    state_fit = _explicit_ols(
        sample, kind="fd", effects=("primary_state_year",), controls=("d_log_pop",)
    )
    assert round(year_fit["estimate"], 3) == 1.921
    assert round(year_fit["se"], 3) == .425
    assert year_fit["normal_p"] < .0001
    assert round(state_fit["estimate"], 3) == 1.795
    assert round(state_fit["se"], 3) == .693
    assert round(state_fit["normal_p"], 4) == .0095


def test_reconstructed_core_rent_models_and_prepared_results_roundtrip() -> None:
    panel_root, outputs_root = _review_paths()
    frames = {
        kind: pd.read_parquet(panel_root / name)
        for kind, name in (("levels", LEVELS_NAME), ("fd", FD_NAME))
    }
    for frame in frames.values():
        assert not frame.duplicated(["msa_id", "year"]).any()
        frame["primary_state_year"] = (
            frame["primary_state"].astype(str) + "_" + frame["year"].astype(str)
        )

    evidence: dict[str, object] = {"panels": {}, "models": []}
    for kind, frame in frames.items():
        recipe_data = _recipe_data(kind)
        bundle = run_results(
            load_recipe(recipe_data),
            original_recipe_bytes=json.dumps(recipe_data, sort_keys=True).encode(),
            outputs_root=outputs_root,
            project_root=Path(__file__).resolve().parents[1],
            private=True,
            panel_frames={"panel": frame},
        )
        bundle_path = Path(bundle["bundle_path"])
        verification = verify_bundle(bundle_path)
        assert verification.integrity == "pass"
        assert verification.reproducibility == "pass"
        assert bundle["statuses"]["execution_status"] == "complete"
        tables = json.loads((bundle_path / "results/results.json").read_text(encoding="utf-8"))
        panel_path = panel_root / (LEVELS_NAME if kind == "levels" else FD_NAME)
        evidence["panels"][kind] = {
            "path": str(panel_path),
            "sha256": hashlib.sha256(panel_path.read_bytes()).hexdigest(),
            "rows": len(frame),
            "msas": int(frame.msa_id.nunique()),
            "bundle": str(bundle_path),
            "verification": {
                "integrity": verification.integrity,
                "reproducibility": verification.reproducibility,
            },
        }
        for analysis in recipe_data["analyses"]:
            analysis_id = str(analysis["id"])
            predictors = analysis["predictors"]
            rent, *controls = predictors
            outcome = analysis["outcome"]
            required = [outcome, *predictors, "msa_id", "year", *analysis["fixed_effects"]]
            expected_members = _sample_members(frame, required)
            expected = _explicit_ols(
                frame,
                kind=kind,
                effects=tuple(analysis["fixed_effects"]),
                controls=tuple(controls),
            )
            estimate = next(
                row
                for row in tables["regression_estimates"]
                if row["analysis"] == analysis_id
                and row["variant"] == "base"
                and row["term"] == rent
            )
            fit = next(
                row
                for row in tables["regression_fit"]
                if row["analysis"] == analysis_id and row["variant"] == "base"
            )
            sample = pd.read_parquet(bundle_path / f"samples/{analysis_id}@base.parquet")
            actual_members = set(
                zip(
                    sample.loc[sample.included, "msa_id"].astype(str),
                    sample.loc[sample.included, "year"].astype(int),
                    strict=True,
                )
            )
            assert actual_members == expected_members
            assert len(expected_members) == expected["n"] == fit["n"]
            assert len(expected_members) == EXPECTED_ROWS[kind]
            assert fit["n_clusters"] == expected["clusters"]
            assert estimate["estimate"] == pytest.approx(expected["estimate"], abs=1e-10, rel=1e-8)
            # The legacy explicit-dummy fit and Results use distinct CR1
            # finite-sample corrections, so retain each SE with its own p-value.
            result_se, explicit_se, normal_p = EXPECTED_INFERENCE[analysis_id]
            assert estimate["se"] == pytest.approx(result_se, abs=5e-8)
            assert expected["se"] == pytest.approx(explicit_se, abs=5e-8)
            assert expected["normal_p"] == pytest.approx(normal_p, abs=5e-8)
            assert estimate["p"] == pytest.approx(
                2
                * stats.t.sf(abs(estimate["estimate"] / estimate["se"]), expected["clusters"] - 1),
                rel=1e-8,
            )
            assert estimate["estimate"] == pytest.approx(
                EXPECTED_RENT_SLOPES[analysis_id], abs=5e-8
            )
            if analysis_id == "fd_primary_state_year_population":
                assert expected["normal_p"] < .01 < estimate["p"]
            if analysis_id == "fd_primary_state_year_unadjusted":
                assert .01 < expected["normal_p"] < estimate["p"]
            evidence["models"].append(
                {
                    "analysis": analysis_id,
                    "n": fit["n"],
                    "clusters": fit["n_clusters"],
                    "rent": estimate["estimate"],
                    "se": estimate["se"],
                    "results_cluster_t_p": estimate["p"],
                    "explicit_cluster_normal_p": expected["normal_p"],
                    "membership_matches": True,
                }
            )

    assert {row["analysis"] for row in evidence["models"]} == set(EXPECTED_RENT_SLOPES)
    (outputs_root / "historical-core-rent-comparison.json").write_text(
        json.dumps(evidence, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8"
    )
