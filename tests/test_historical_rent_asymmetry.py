"""Opt-in private CLI parity for the historical core rent asymmetry models."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
from pathlib import Path

import pandas as pd
import pytest
import yaml
from scipy import stats

from hhplab.results.workflows import analyze_core_rent_shock_state_year_fe as core_rent
from hhplab.results.workflows._paths import write_result_parquet
from tests.test_historical_prepared_cli import _cli
from tests.test_historical_prepared_regressions import DEFINITIONS, _recipe

VINTAGE_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_RENT_ASYMMETRY_OUTPUTS"
APPROVED_TOP150_SHA256 = "24b4d4ac4259524cc1be9cacfea5bd29ff6664e976d43b490fb8dd618f046802"


def _source_id(path: Path) -> str:
    slug = re.sub(r"[^a-z0-9_-]+", "_", path.stem.lower()).strip("_")
    return f"hhplab/{slug}"


def _members(frame: pd.DataFrame, cohort: str, coverage_sample: str) -> set[tuple[str, int]]:
    sample = frame
    if cohort != "pooled":
        sample = sample.loc[sample.cohort.eq(cohort)]
    if coverage_sample == "zori_coverage_80":
        sample = sample.loc[sample.zori_coverage_ratio.ge(0.8)]
    required = [
        "msa_id", "year", "primary_state", "d_log_unsheltered_rate",
        "d_log_zori", "d_log_population",
    ]
    sample = sample.dropna(subset=required)
    return set(zip(sample.msa_id.astype(str), sample.year.astype(int), strict=True))


def test_private_rent_asymmetry_prepared_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    vintage_value = os.environ.get(VINTAGE_ENV)
    outputs_value = os.environ.get(OUTPUTS_ENV)
    if not vintage_value or not outputs_value:
        pytest.skip(f"set {VINTAGE_ENV} and {OUTPUTS_ENV}")
    vintage = Path(vintage_value).resolve()
    outputs = Path(outputs_value).resolve()
    if outputs.exists() and any(outputs.iterdir()):
        pytest.fail(f"private output root must be new or empty: {outputs}")
    outputs.mkdir(mode=0o700, parents=True, exist_ok=True)

    source = vintage / (
        "msa_rank51_150_longitudinal_2015_2025_source_top150/"
        "panel__msa__Y2015-2025@Mcensusmsa2023.parquet"
    )
    assert source.is_file(), f"approved top-150 input is missing: {source}"
    assert hashlib.sha256(source.read_bytes()).hexdigest() == APPROVED_TOP150_SHA256
    pooled = core_rent.build_pooled_fd_panel(pd.read_parquet(source))
    pooled["primary_state_year"] = (
        pooled.primary_state.astype("string") + "_" + pooled.year.astype("string")
    )
    pooled["rent_increase"] = pooled.d_log_zori.clip(lower=0)
    pooled["rent_decrease"] = pooled.d_log_zori.clip(upper=0)
    pooled["top50_eligible"] = pooled.year.where(pooled.cohort.eq("top50"))
    pooled["rank51_150_eligible"] = pooled.year.where(pooled.cohort.eq("rank51_150"))
    pooled["zori_coverage_80_eligible"] = pooled.zori_coverage_ratio.where(
        pooled.zori_coverage_ratio.ge(0.8)
    )

    reference_path = vintage / (
        "core_rent_shock_state_year_fe/core_rent_shock_asymmetry_regressions.parquet"
    )
    assert reference_path.is_file(), f"historical asymmetry reference is missing: {reference_path}"
    reference = pd.read_parquet(reference_path)
    analyses = []
    expected: dict[str, dict[str, object]] = {}
    baseline_path = vintage / (
        "core_rent_shock_state_year_fe/core_rent_shock_state_year_fe_regressions.parquet"
    )
    assert baseline_path.is_file(), f"historical rent-shock reference is missing: {baseline_path}"
    baseline_reference = pd.read_parquet(baseline_path)
    required_baseline = [
        "msa_id", "year", "primary_state", "d_log_unsheltered_rate", "d_log_zori"
    ]
    baseline_members = set(zip(
        pooled.dropna(subset=required_baseline).msa_id.astype(str),
        pooled.dropna(subset=required_baseline).year.astype(int), strict=True,
    ))
    for spec in core_rent.REGRESSION_SPECS:
        analysis_id = spec.model
        row = baseline_reference.loc[baseline_reference.model.eq(analysis_id)].iloc[0]
        analyses.append({
            "id": analysis_id,
            "method": "regression",
            "input": "panels.panel",
            "sample": {"require": ["d_log_unsheltered_rate", "d_log_zori", "primary_state",
                                      spec.fixed_effect], "drop_singletons": False},
            "outcome": "d_log_unsheltered_rate",
            "predictors": ["d_log_zori"],
            "fixed_effects": [spec.fixed_effect],
            "inference": {"method": "clustered", "cluster_by": "geo_id"},
        })
        expected[analysis_id] = {
            "members": baseline_members,
            "terms": {"d_log_zori": float(row.estimate)},
            "standard_errors": {"d_log_zori": float(row.std_error)},
            "legacy_p_values": {"d_log_zori": float(row.p_value)},
            "contrast": False,
        }
    for cohort in core_rent.ASYMMETRY_COHORTS:
        for coverage_sample in core_rent.ASYMMETRY_COVERAGE_SAMPLES:
            for spec in core_rent.REGRESSION_SPECS:
                analysis_id = f"rent_asymmetry_{cohort}_{coverage_sample}_{spec.fixed_effect}"
                require = [
                    "d_log_unsheltered_rate", "rent_increase", "rent_decrease",
                    "d_log_population",
                    "primary_state_year" if spec.fixed_effect == "primary_state_year" else "year",
                ]
                if cohort != "pooled":
                    require.append(f"{cohort}_eligible")
                if coverage_sample == "zori_coverage_80":
                    require.append("zori_coverage_80_eligible")
                analyses.append({
                    "id": analysis_id,
                    "method": "regression",
                    "input": "panels.panel",
                    "sample": {"require": require, "drop_singletons": False},
                    "outcome": "d_log_unsheltered_rate",
                    "predictors": ["rent_increase", "rent_decrease", "d_log_population"],
                    "fixed_effects": [spec.fixed_effect],
                    "inference": {"method": "clustered", "cluster_by": "geo_id"},
                    "checks": [{
                        "kind": "contrast",
                        "coefficients": {"rent_increase": 1.0, "rent_decrease": -1.0},
                    }],
                })
                model = f"rent_asymmetry_{cohort}_{coverage_sample}_{spec.fixed_effect}"
                row = reference.loc[reference.model.eq(model)].iloc[0]
                expected[analysis_id] = {
                    "members": _members(pooled, cohort, coverage_sample),
                    "terms": {
                        "rent_increase": float(row.rent_increase_estimate),
                        "rent_decrease": float(row.rent_decrease_estimate),
                    },
                    "standard_errors": {
                        "rent_increase": float(row.rent_increase_std_error),
                        "rent_decrease": float(row.rent_decrease_std_error),
                    },
                    "legacy_p_values": {
                        "rent_increase": float(row.rent_increase_p_value),
                        "rent_decrease": float(row.rent_decrease_p_value),
                    },
                    "legacy_contrast_p": float(row.slope_equality_p_value),
                    "contrast": True,
                }

    case_root = outputs / "rent-asymmetry"
    case_root.mkdir(mode=0o700, exist_ok=False)
    (case_root / "inputs").mkdir()
    (case_root / DEFINITIONS).parent.mkdir(parents=True)
    shutil.copyfile(DEFINITIONS, case_root / DEFINITIONS)
    prepared = case_root / "inputs/base.parquet"
    copied_parent = case_root / "inputs/parent.parquet"
    shutil.copyfile(source, copied_parent)
    source_id = _source_id(source)
    measures = sorted(({
        column for item in analyses
        for column in [item["outcome"], *item["predictors"], *item["fixed_effects"],
                       "primary_state", "cohort", "zori_coverage_ratio",
                       "top50_eligible", "rank51_150_eligible", "zori_coverage_80_eligible"]
    }) - {"msa_id", "year"})
    metadata = {
        "preparation": "core-rent-asymmetry-panel/v1",
        "parents": [{
            "path": "inputs/parent.parquet",
            "sha256": hashlib.sha256(copied_parent.read_bytes()).hexdigest(),
            "source_id": source_id,
        }],
        "source_lineage": {measure: [source_id] for measure in measures},
    }
    write_result_parquet(pooled, prepared, index=False, extra={"prepared_panel": metadata})
    metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()
    years = sorted(map(int, pooled.year.unique()))
    recipe = _recipe("rent-asymmetry", years, analyses, metadata)
    recipe["title"] = "Private historical rent asymmetry checks"
    recipe["results"]["report"]["title"] = recipe["title"]
    recipe_path = case_root / "recipe.yaml"
    recipe_path.write_text(yaml.safe_dump(recipe, sort_keys=False), encoding="utf-8")

    monkeypatch.chdir(case_root)
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(case_root))
    _cli("check", "--recipe", str(recipe_path))
    _cli("lock", "--recipe", str(recipe_path))
    run = _cli("run", "--private", "--recipe", str(recipe_path))
    assert run["statuses"]["execution_status"] == "complete", run
    assert run["lock_status"]["status"] == "matched"
    bundle = Path(run["bundle_path"])
    verified = _cli("verify", str(bundle))
    assert verified["integrity"] == verified["reproducibility"] == "pass"
    permission_sources = json.loads((bundle / "permissions.json").read_text())["sources"]
    assert source_id in permission_sources

    tables = json.loads((bundle / "results/results.json").read_text())
    estimates = tables["regression_estimates"]
    fits = tables["regression_fit"]
    checks = json.loads((bundle / "results/research.json").read_text())
    for analysis_id, reference_row in expected.items():
        sample = pd.read_parquet(bundle / f"samples/{analysis_id}@base.parquet")
        actual_members = set(zip(
            sample.loc[sample.included, "geo_id"].astype(str),
            sample.loc[sample.included, "year"].astype(int), strict=True,
        ))
        assert actual_members == reference_row["members"]
        fit = next(
            row for row in fits if row["analysis"] == analysis_id and row["variant"] == "base"
        )
        assert fit["n"] == len(actual_members)
        for term, expected_slope in reference_row["terms"].items():
            observed = next(row for row in estimates if row["analysis"] == analysis_id
                            and row["variant"] == "base" and row["term"] == term)
            assert observed["estimate"] == pytest.approx(expected_slope, abs=1e-9)
            assert observed["se"] == pytest.approx(
                reference_row["standard_errors"][term], abs=1e-8
            )
            expected_t_p = 2 * stats.t.sf(
                abs(observed["estimate"] / observed["se"]), observed["df"]
            )
            assert observed["p"] == pytest.approx(expected_t_p, rel=1e-10)
            expected_normal_p = 2 * stats.norm.sf(
                abs(expected_slope / reference_row["standard_errors"][term])
            )
            assert reference_row["legacy_p_values"][term] == pytest.approx(
                expected_normal_p, rel=1e-8
            )
            assert (observed["p"] < 0.05) == (reference_row["legacy_p_values"][term] < 0.05)
        if reference_row["contrast"]:
            contrast = checks[f"{analysis_id}@base"][0]["result"]
            expected_difference = (
                reference_row["terms"]["rent_increase"]
                - reference_row["terms"]["rent_decrease"]
            )
            assert contrast["estimate"] == pytest.approx(expected_difference, abs=1e-9)
            expected_t_p = 2 * stats.t.sf(
                abs(contrast["estimate"] / contrast["se"]), contrast["df"]
            )
            assert contrast["p"] == pytest.approx(expected_t_p, rel=1e-10)
            assert reference_row["legacy_contrast_p"] == pytest.approx(
                2 * stats.norm.sf(
                    abs(contrast["estimate"] / contrast["se"])
                ), rel=1e-7
            )
            assert (contrast["p"] < 0.05) == (reference_row["legacy_contrast_p"] < 0.05)
