"""Opt-in independent roundtrip for the retained non-compositional study.

Set HHPLAB_NONCOMPOSITIONAL_REAL_DATA=1 to compare the retained panel with a
private RecipeV2 bundle. Inputs are read from HHPLAB_OUTPUT_ROOT; bundle output
is written only beneath HHPLAB_NONCOMPOSITIONAL_PRIVATE_ROOT.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from pathlib import Path

import pandas as pd
import pytest
import yaml
from scipy import stats

from hhplab.recipe.loader import load_recipe
from hhplab.recipe.results_plan import plan_results
from hhplab.results.verify import verify_bundle
from hhplab.results.workflows import (
    analyze_noncompositional_rent_population_robustness as robustness,
)
from hhplab.results.workflows import (
    build_noncompositional_rent_population_panel as builder,
)
from hhplab.results.workflows._paths import write_result_parquet
from tests.test_analyze_noncompositional_rent_population_robustness import (
    _rent_recipe_data,
)
from tests.test_historical_prepared_cli import _cli
from tests.test_historical_prepared_regressions import DEFINITIONS, _recipe, _source_metadata


@pytest.mark.skipif(
    os.environ.get("HHPLAB_NONCOMPOSITIONAL_REAL_DATA") != "1",
    reason="set HHPLAB_NONCOMPOSITIONAL_REAL_DATA=1 for the private retained-data roundtrip",
)
def test_retained_noncompositional_roundtrip(monkeypatch: pytest.MonkeyPatch) -> None:
    output_root = Path(os.environ["HHPLAB_OUTPUT_ROOT"])
    private_root = Path(os.environ["HHPLAB_NONCOMPOSITIONAL_PRIVATE_ROOT"])
    private_root.mkdir(mode=0o700, exist_ok=False)
    source = output_root / "noncompositional_rent_population"
    panel_path = source / "noncompositional_rent_population_fd.parquet"
    panel = pd.read_parquet(panel_path)
    reference_path = source / "noncompositional_rent_population_robustness_regressions.parquet"
    primary_path = source / "noncompositional_rent_population_fd_regressions.parquet"
    reference = pd.concat([pd.read_parquet(reference_path), pd.read_parquet(primary_path)])
    levels = builder.build_levels_panel()
    keys = ["msa_id", "year"]
    pd.testing.assert_frame_equal(
        levels.sort_values(keys).reset_index(drop=True),
        pd.read_parquet(source / "noncompositional_rent_population_levels.parquet")
        .sort_values(keys).reset_index(drop=True), check_exact=True,
    )
    pd.testing.assert_frame_equal(
        levels.loc[levels.year_gap.eq(1)].sort_values(keys).reset_index(drop=True),
        panel.sort_values(keys).reset_index(drop=True), check_exact=True,
    )
    assert not panel.duplicated(["msa_id", "year"]).any()
    panel["primary_state_year"] = robustness._effect_series(panel, "primary_state_year")
    panel["region_year"] = robustness._effect_series(panel, "region_year")
    analyses = _rent_recipe_data()["analyses"]
    for model in builder._model_specs():
        analyses.append({
            "id": model.name, "method": "regression", "input": "panels.panel",
            "sample": {"require": [model.outcome, *model.predictors], "drop_singletons": False},
            "outcome": model.outcome, "predictors": list(model.predictors),
            "fixed_effects": ["year"], "inference": {"method": "clustered", "cluster_by": "geo_id"},
        })
    measures = sorted({
        col for analysis in analyses for col in analysis["sample"]["require"]
    } - set(keys))
    (private_root / DEFINITIONS).parent.mkdir(parents=True)
    shutil.copyfile(DEFINITIONS, private_root / DEFINITIONS)
    prepared = private_root / "inputs/base.parquet"
    prepared.parent.mkdir()
    metadata = _source_metadata(
        prepared, [(panel_path, "hhplab/noncompositional_rent_population_fd")], measures
    )
    write_result_parquet(panel, prepared, extra={"prepared_panel": dict(metadata)})
    metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()
    recipe_data = _recipe(
        "noncompositional", sorted(map(int, panel.year.unique())), analyses, metadata
    )
    recipe_path = private_root / "recipe.yaml"
    recipe_path.write_text(yaml.safe_dump(recipe_data, sort_keys=False))
    recipe = load_recipe(recipe_path)
    recipe_bytes = recipe_path.read_bytes()
    plan = plan_results(recipe, original_recipe_bytes=recipe_bytes)
    monkeypatch.chdir(private_root)
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(private_root))
    _cli("check", "--recipe", str(recipe_path))
    _cli("lock", "--recipe", str(recipe_path))
    result = _cli("run", "--recipe", str(recipe_path), "--private")
    assert result["lock_status"]["status"] == "matched"
    assert result["statuses"]["execution_status"] == "complete", result
    bundle = Path(result["bundle_path"])
    verified = verify_bundle(bundle)
    assert verified.integrity == "pass", verified
    assert verified.reproducibility == "pass", verified

    tables = json.loads((bundle / "results/results.json").read_text())
    estimates = tables["regression_estimates"]
    sample_files = json.loads((bundle / "recipe/execution.json").read_text())["samples"]
    comparisons = []
    for analysis in analyses:
        model_id = analysis["id"]
        python_fit = reference.loc[reference.model == model_id]
        assert not python_fit.empty
        key = f"{model_id}@base"
        recipe_sample = pd.read_parquet(bundle / sample_files[key])
        required = [*analysis["sample"]["require"], *keys]
        expected_keys = set(map(tuple, panel.dropna(subset=required)[keys].to_numpy()))
        included = recipe_sample.loc[recipe_sample.included, ["geo_id", "year"]]
        actual_keys = set(map(tuple, included.to_numpy()))
        assert actual_keys == expected_keys
        fit = next(row for row in tables["regression_fit"] if row["analysis"] == model_id)
        assert recipe_sample.included.sum() == len(actual_keys) == fit["n"]
        assert fit["n_clusters"] == len({msa for msa, _ in expected_keys})
        model_rows = [row for row in estimates if row["analysis"] == model_id]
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
                "model": model_id, "term": python_row["term"],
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
        "primary_regressions_sha256": hashlib.sha256(primary_path.read_bytes()).hexdigest(),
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
