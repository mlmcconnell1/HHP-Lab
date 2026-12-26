"""Opt-in independent roundtrip for the retained non-compositional study.

Set HHPLAB_NONCOMPOSITIONAL_REAL_DATA=1 to compare the retained panel with a
private RecipeV2 bundle. Inputs are read from HHPLAB_OUTPUT_ROOT; bundle output
is written only beneath HHPLAB_NONCOMPOSITIONAL_PRIVATE_ROOT.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import pandas as pd
import pytest
from scipy import stats

from hhplab.recipe.loader import load_recipe
from hhplab.recipe.results_plan import plan_results
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle
from hhplab.results.workflows import (
    analyze_noncompositional_rent_population_robustness as robustness,
)
from tests.test_analyze_noncompositional_rent_population_robustness import (
    _rent_recipe_data,
)


@pytest.mark.skipif(
    os.environ.get("HHPLAB_NONCOMPOSITIONAL_REAL_DATA") != "1",
    reason="set HHPLAB_NONCOMPOSITIONAL_REAL_DATA=1 for the private retained-data roundtrip",
)
def test_retained_noncompositional_roundtrip() -> None:
    output_root = Path(os.environ["HHPLAB_OUTPUT_ROOT"])
    private_root = Path(os.environ["HHPLAB_NONCOMPOSITIONAL_PRIVATE_ROOT"])
    private_root.mkdir(mode=0o700, exist_ok=False)
    source = output_root / "noncompositional_rent_population"
    panel_path = source / "noncompositional_rent_population_fd.parquet"
    panel = pd.read_parquet(panel_path)
    reference_path = source / "noncompositional_rent_population_robustness_regressions.parquet"
    reference = pd.read_parquet(reference_path)
    assert not panel.duplicated(["msa_id", "year"]).any()
    panel["primary_state_year"] = robustness._effect_series(panel, "primary_state_year")
    panel["region_year"] = robustness._effect_series(panel, "region_year")
    recipe_data = dict(_rent_recipe_data())
    recipe_data["id"] = "historical-noncompositional-roundtrip"
    recipe_data["title"] = "Non-compositional rent and population changes"
    recipe_data["results"]["report"]["title"] = recipe_data["title"]
    recipe_data["authors"] = ["HHP-Lab"]
    recipe_data["universe"]["range"] = "2015-2025"
    recipe_data["targets"][0]["geometry"] = {"type": "msa", "source": "census_msa_2023"}
    recipe = load_recipe(recipe_data)
    recipe_bytes = json.dumps(recipe_data, sort_keys=True).encode()
    plan = plan_results(recipe, original_recipe_bytes=recipe_bytes)
    result = run_results(
        recipe, original_recipe_bytes=recipe_bytes, outputs_root=private_root,
        panel_frames={"panel": panel}, private=True,
    )
    assert result["statuses"]["execution_status"] == "complete", result
    bundle = Path(result["bundle_path"])
    verified = verify_bundle(bundle)
    assert verified.integrity == "pass", verified
    assert verified.reproducibility == "pass", verified

    tables = json.loads((bundle / "results/results.json").read_text())
    estimates = tables["regression_estimates"]
    sample_files = json.loads((bundle / "recipe/execution.json").read_text())["samples"]
    comparisons = []
    for spec in robustness.STATE_YEAR_FE_SPECS:
        python_fit = reference.loc[reference.model == spec.model]
        assert not python_fit.empty
        key = f"{spec.model}@base"
        recipe_sample = pd.read_parquet(bundle / sample_files[key])
        required = [spec.outcome, *spec.predictors, "msa_id", "primary_state", "year"]
        keys = ["msa_id", "year"]
        expected_keys = set(map(tuple, panel.dropna(subset=required)[keys].to_numpy()))
        included = recipe_sample.loc[recipe_sample.included, keys]
        actual_keys = set(map(tuple, included.to_numpy()))
        assert actual_keys == expected_keys
        fit = next(row for row in tables["regression_fit"] if row["analysis"] == spec.model)
        assert recipe_sample.included.sum() == len(actual_keys) == fit["n"]
        assert fit["n_clusters"] == len({msa for msa, _ in expected_keys})
        model_rows = [row for row in estimates if row["analysis"] == spec.model]
        assert len(model_rows) == len(python_fit)
        for python_row in python_fit.to_dict(orient="records"):
            recipe_row = next(row for row in model_rows if row["term"] == python_row["term"])
            assert recipe_row["estimate"] == pytest.approx(
                python_row["estimate"], abs=1e-10, rel=1e-8
            )
            assert recipe_row["se"] == pytest.approx(python_row["std_error"], abs=1e-10, rel=1e-8)
            assert fit["n"] == python_row["nobs"]
            assert fit["n_clusters"] == python_row["clusters"]
            assert recipe_row["df"] == fit["n_clusters"] - 1
            assert recipe_row["p"] == pytest.approx(
                2 * stats.t.sf(abs(python_row["t_stat"]), recipe_row["df"])
            )
            comparisons.append({
                "model": spec.model, "term": python_row["term"],
                "n": int(python_row["nobs"]), "clusters": int(python_row["clusters"]),
                "estimate": float(python_row["estimate"]), "se": float(python_row["std_error"]),
                "legacy_p": float(python_row["p_value"]), "recipe_p": float(recipe_row["p"]),
                "p_delta_recipe_minus_legacy": float(recipe_row["p"] - python_row["p_value"]),
                "legacy_below_0_05": bool(python_row["p_value"] < 0.05),
                "recipe_below_0_05": bool(recipe_row["p"] < 0.05),
            })
    assert len(comparisons) == len(reference) == len(estimates)
    evidence = {
        "panel_sha256": hashlib.sha256(panel_path.read_bytes()).hexdigest(),
        "reference_regressions_sha256": hashlib.sha256(reference_path.read_bytes()).hexdigest(),
        "bundle_manifest_sha256": hashlib.sha256(
            (bundle / "manifest.json").read_bytes()
        ).hexdigest(),
        "plan_sha256": plan.plan_sha256,
        "memberships_and_estimates_match": True,
        "comparisons": comparisons,
    }
    (private_root / "noncompositional-roundtrip-evidence.json").write_text(
        json.dumps(evidence, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    assert plan.plan_sha256
