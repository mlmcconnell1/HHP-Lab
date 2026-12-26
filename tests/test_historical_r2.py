"""Opt-in RecipeV2 parity check for the historical rent-growth R-squared models.

Set ``HHPLAB_HISTORICAL_R2_DIR`` to the private historical-vintage directory
and ``HHPLAB_HISTORICAL_R2_OUTPUTS`` to a new or empty private output directory.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from hhplab.recipe.loader import load_recipe
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle
from hhplab.results.workflows import analyze_rent_growth_r2_decomposition as decomposition

DATA_DIR_ENV = "HHPLAB_HISTORICAL_R2_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_R2_OUTPUTS"
SUMMARY_NAME = "rent_growth_r2_decomposition/rent_growth_r2_decomposition_summary.json"
MODELS_NAME = "rent_growth_r2_decomposition/rent_growth_r2_decomposition_models.parquet"
TOLERANCE = 1e-8
REPORTED_R2 = {
    "year_fe_only": 0.067,
    "population": 0.242,
    "original_covariates": 0.492,
    "plus_roadmap_tier1": 0.526,
    "everything_tested": 0.589,
}


def _recipe_data() -> dict[str, object]:
    analyses: list[dict[str, object]] = []
    for model, predictors in decomposition.MODEL_BLOCKS:
        # RecipeV2 requires a predictor, so encode the baseline's year effects
        # directly as year indicators instead of declaring absorbed effects.
        recipe_predictors = ("year_2017", "year_2018") if model == "year_fe_only" else predictors
        fixed_effects = [] if model == "year_fe_only" else ["year"]
        analyses.append(
            {
                "id": model,
                "method": "regression",
                "input": "panels.panel",
                "sample": {
                    "require": [
                        decomposition.OUTCOME,
                        *decomposition.ALL_PREDICTORS,
                        "msa_id",
                        "year",
                    ],
                    "drop_singletons": False,
                },
                "outcome": decomposition.OUTCOME,
                "predictors": list(recipe_predictors),
                "fixed_effects": fixed_effects,
            }
        )
    return {
        "version": 2,
        "id": "historical-rent-growth-r2-decomposition",
        "title": "Historical rent-growth R-squared decomposition parity",
        "authors": ["HHP-Lab"],
        "universe": {"range": "2016-2018"},
        "targets": [{"id": "target", "geometry": {"type": "msa", "vintage": 2023}}],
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
            "report": {"title": "Historical rent-growth R-squared decomposition parity"},
        },
    }


def _private_paths() -> tuple[Path, Path]:
    data_value = os.environ.get(DATA_DIR_ENV)
    outputs_value = os.environ.get(OUTPUTS_ENV)
    if not data_value or not outputs_value:
        pytest.skip(f"set {DATA_DIR_ENV} and {OUTPUTS_ENV} for private historical comparison")
    data_root, outputs_root = Path(data_value), Path(outputs_value)
    for relative in (SUMMARY_NAME, MODELS_NAME):
        if not (data_root / relative).is_file():
            pytest.fail(f"historical R-squared reference is missing: {data_root / relative}")
    if outputs_root.exists() and any(outputs_root.iterdir()):
        pytest.fail(f"private output root must be new or empty: {outputs_root}")
    outputs_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    return data_root, outputs_root


def test_historical_r2_models_match_recipev2_bundle() -> None:
    data_root, outputs_root = _private_paths()
    frames = {
        spec.name: decomposition.load_source(spec, data_root) for spec in decomposition.SOURCES
    }
    merged, _coverage = decomposition.merge_sources(frames)
    merged["year_2017"] = merged["year"].eq(2017).astype(float)
    merged["year_2018"] = merged["year"].eq(2018).astype(float)
    sample = decomposition.common_sample(merged)
    expected = decomposition.fit_models(sample)
    reference = pd.read_parquet(data_root / MODELS_NAME).sort_values("model_order")
    summary = json.loads((data_root / SUMMARY_NAME).read_text(encoding="utf-8"))
    assert len(expected) == len(reference) == len(decomposition.MODEL_BLOCKS) == 5
    assert len(sample) == summary["intersection_rows"] == int(reference.iloc[0]["nobs"]) == 281
    assert sample["msa_id"].nunique() == summary["intersection_msas"] == 106
    assert (
        sorted(sample["year"].unique().tolist())
        == summary["intersection_years"]
        == [2016, 2017, 2018]
    )

    recipe_data = _recipe_data()
    assert [item["id"] for item in recipe_data["analyses"]] == list(REPORTED_R2)
    bundle = run_results(
        load_recipe(recipe_data),
        original_recipe_bytes=json.dumps(recipe_data, sort_keys=True).encode(),
        outputs_root=outputs_root,
        project_root=Path(__file__).resolve().parents[1],
        private=True,
        panel_frames={"panel": merged},
    )
    bundle_path = Path(bundle["bundle_path"])
    verification = verify_bundle(bundle_path)
    assert verification.integrity == "pass"
    assert verification.reproducibility == "pass"
    assert bundle["statuses"]["execution_status"] == "complete"
    tables = json.loads((bundle_path / "results/results.json").read_text(encoding="utf-8"))
    fit_rows = tables["regression_fit"]
    assert len(fit_rows) == 5

    sample_evidence: list[dict[str, object]] = []
    for order, (model, _predictors) in enumerate(decomposition.MODEL_BLOCKS):
        ref = reference.iloc[order]
        computed = expected.iloc[order]
        fit = next(row for row in fit_rows if row["analysis"] == model and row["variant"] == "base")
        model_sample = pd.read_parquet(bundle_path / f"samples/{model}@base.parquet")
        included = model_sample.loc[model_sample.included]
        actual_members = set(
            zip(included["msa_id"].astype(str), included["year"].astype(int), strict=True)
        )
        expected_members = set(
            zip(sample["msa_id"].astype(str), sample["year"].astype(int), strict=True)
        )
        assert actual_members == expected_members
        assert int(ref["model_order"]) == order
        assert ref["model"] == computed["model"] == model
        assert fit["n"] == len(expected_members) == int(ref["nobs"])
        assert round(fit["r2"], 3) == REPORTED_R2[model]
        assert fit["r2"] == pytest.approx(float(ref["r_squared"]), abs=5e-8, rel=5e-8)
        assert fit["r2"] == pytest.approx(
            float(computed["r_squared"]), abs=TOLERANCE, rel=TOLERANCE
        )
        predictor_columns = (
            ["year_2017", "year_2018"]
            if model == "year_fe_only"
            else list(_predictors)
        )
        design = np.column_stack(
            [
                np.ones(len(sample)),
                sample[predictor_columns].to_numpy(dtype=float),
                *(
                    [
                        sample["year"].eq(year).to_numpy(dtype=float)
                        for year in sorted(sample["year"].unique())[1:]
                    ]
                    if model != "year_fe_only"
                    else []
                ),
            ]
        )
        design_rank = int(np.linalg.matrix_rank(design))
        adjusted_r2 = 1.0 - (1.0 - float(fit["r2"])) * (len(sample) - 1) / (
            len(sample) - design_rank
        )
        assert adjusted_r2 == pytest.approx(
            float(ref["adjusted_r_squared"]), abs=5e-8, rel=5e-8
        )
        if "adjusted_r_squared" in fit:
            assert fit["adjusted_r_squared"] == pytest.approx(
                float(ref["adjusted_r_squared"]), abs=TOLERANCE, rel=TOLERANCE
            )
        sample_evidence.append({"model": model, "order": order, "n": fit["n"], "r2": fit["r2"]})

    (outputs_root / "historical-r2-recipev2-evidence.json").write_text(
        json.dumps(
            {
                "source_models": str(data_root / MODELS_NAME),
                "bundle": str(bundle_path),
                "integrity": verification.integrity,
                "reproducibility": verification.reproducibility,
                "adjusted_r2_supported_by_recipe_fit": "adjusted_r_squared" in fit_rows[0],
                "models": sample_evidence,
            },
            indent=2,
            sort_keys=True,
            allow_nan=False,
        )
        + "\n",
        encoding="utf-8",
    )
