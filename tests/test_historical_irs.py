"""Opt-in prepared-panel comparison for the pooled IRS migration screen.

Set ``HHPLAB_HISTORICAL_IRS_DIR`` to the retained private
``irs_migration_pooled`` directory and ``HHPLAB_HISTORICAL_IRS_OUTPUTS`` to a
new or empty private output directory. The test runs the core year and
state-year regression families through Results using prepared frames.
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
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle

PANEL_DIR_ENV = "HHPLAB_HISTORICAL_IRS_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_IRS_OUTPUTS"
PANEL_NAME = "irs_migration_pooled_fd.parquet"
REFERENCE_NAME = "irs_migration_pooled_regressions.parquet"
EFFECTS = {
    "year": ("year", "year_fe"),
    "region_year": ("region_year", "region_year_fe"),
    "state_year": ("primary_state_year", "state_year_fe"),
}
SINGLES = (
    "inflow_agi_per_return_k",
    "outflow_agi_per_return_k",
    "churn_agi_per_return_k",
    "inflow_outflow_agi_gap_k",
)
JOINT = ("inflow_agi_per_return_k", "outflow_agi_per_return_k")
REFERENCE_ABS_TOLERANCE = 1e-10  # parquet stores full precision
EXPECTED_STATE_YEAR_ESTIMATES = {
    ("state_year_outflow_agi_per_return_k", "outflow_agi_per_return_k"): -0.000143,
    ("state_year_joint", "inflow_agi_per_return_k"): 0.000063,
    ("state_year_joint", "outflow_agi_per_return_k"): -0.000205,
}


def _recipe_data() -> dict[str, object]:
    analyses: list[dict[str, object]] = []
    for effect_id, (effect_column, _) in EFFECTS.items():
        for predictor in SINGLES:
            analyses.append(
                _analysis(
                    f"{effect_id}_{predictor}",
                    ["d_log_pop", predictor],
                    [effect_column],
                )
            )
        analyses.append(_analysis(f"{effect_id}_joint", ["d_log_pop", *JOINT], [effect_column]))
    return {
        "version": 2,
        "id": "historical-irs-migration-pooled",
        "title": "Historical pooled IRS migration comparison",
        "authors": ["HHP-Lab"],
        "universe": {"range": "2016-2025"},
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
            "report": {"title": "Historical pooled IRS migration comparison"},
        },
    }


def _analysis(analysis_id: str, predictors: list[str], effects: list[str]) -> dict[str, object]:
    return {
        "id": analysis_id,
        "method": "regression",
        "input": "panels.panel",
        "sample": {
            "require": ["d_log_zori", *predictors, "msa_id", "year", *effects],
            "drop_singletons": False,
        },
        "outcome": "d_log_zori",
        "predictors": predictors,
        "fixed_effects": effects,
        "inference": {"method": "clustered", "cluster_by": "msa_id"},
    }


def _private_paths() -> tuple[Path, Path]:
    configured, output_value = os.environ.get(PANEL_DIR_ENV), os.environ.get(OUTPUTS_ENV)
    if not configured or not output_value:
        pytest.skip(f"set {PANEL_DIR_ENV} and {OUTPUTS_ENV} for private historical comparison")
    panel_root, outputs = Path(configured), Path(output_value)
    for name in (PANEL_NAME, REFERENCE_NAME):
        if not (panel_root / name).is_file():
            pytest.fail(f"historical IRS input is missing: {panel_root / name}")
    if outputs.exists() and any(outputs.iterdir()):
        pytest.fail(f"private output root must be new or empty: {outputs}")
    outputs.mkdir(mode=0o700, parents=True, exist_ok=True)
    return panel_root, outputs


def test_prepared_irs_models_match_reference_and_replay() -> None:
    panel_root, outputs_root = _private_paths()
    panel_path = panel_root / PANEL_NAME
    reference_path = panel_root / REFERENCE_NAME
    frame = pd.read_parquet(panel_path)
    reference = pd.read_parquet(reference_path)
    assert len(reference) == 33 and not reference.duplicated(["model", "term"]).any()
    assert not frame.duplicated(["msa_id", "year"]).any()
    assert len(frame) == 1050

    recipe_data = _recipe_data()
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

    evidence: dict[str, object] = {
        "panel": {
            "path": str(panel_path),
            "sha256": hashlib.sha256(panel_path.read_bytes()).hexdigest(),
            "rows": len(frame),
            "bundle": str(bundle_path),
            "verification": {
                "integrity": verification.integrity,
                "reproducibility": verification.reproducibility,
            },
        },
        "models": [],
    }
    for analysis in recipe_data["analyses"]:
        analysis_id = str(analysis["id"])
        predictors = analysis["predictors"]
        effects = analysis["fixed_effects"]
        required = ["d_log_zori", *predictors, "msa_id", "year", *effects]
        expected_keys = set(
            zip(
                frame.dropna(subset=required)["msa_id"].astype(str),
                frame.dropna(subset=required)["year"].astype(int),
                strict=True,
            )
        )
        sample = pd.read_parquet(bundle_path / f"samples/{analysis_id}@base.parquet")
        actual_keys = set(
            zip(
                sample.loc[sample.included, "msa_id"].astype(str),
                sample.loc[sample.included, "year"].astype(int),
                strict=True,
            )
        )
        assert actual_keys == expected_keys
        fit = next(
            row
            for row in tables["regression_fit"]
            if row["analysis"] == analysis_id and row["variant"] == "base"
        )
        assert fit["n"] == len(expected_keys) == 959
        assert fit["n_clusters"] == 137

        fe_label = next(label for column, label in EFFECTS.values() if column == effects[0])
        if len(predictors) == 2:
            reference_model = f"rent_fd_{predictors[-1]}_{fe_label}"
        else:
            reference_model = f"rent_fd_inflow_outflow_agi_per_return_joint_{fe_label}"
        for term in predictors:
            result_row = next(
                row
                for row in tables["regression_estimates"]
                if row["analysis"] == analysis_id
                and row["variant"] == "base"
                and row["term"] == term
            )
            old_row = reference.loc[
                reference.model.eq(reference_model) & reference.term.eq(term)
            ].iloc[0]
            assert result_row["estimate"] == pytest.approx(
                old_row.estimate, abs=REFERENCE_ABS_TOLERANCE, rel=0
            )
            assert result_row["se"] == pytest.approx(
                old_row.std_error, abs=REFERENCE_ABS_TOLERANCE, rel=0
            )
            explicit_target = EXPECTED_STATE_YEAR_ESTIMATES.get((analysis_id, term))
            if explicit_target is not None:
                assert round(result_row["estimate"], 6) == explicit_target
            legacy_p = float(old_row.p_value)
            results_cluster_t_p = 2 * stats.t.sf(
                abs(float(result_row["estimate"]) / float(result_row["se"])), 136
            )
            assert result_row["p"] == pytest.approx(results_cluster_t_p, rel=1e-8)
            if effects[0] == "primary_state_year" and term in {
                "inflow_agi_per_return_k",
                "outflow_agi_per_return_k",
            }:
                # The legacy normal tail and Results cluster-t tail differ
                # slightly, while these headline 5% decisions remain stable.
                assert (legacy_p < 0.05) == (results_cluster_t_p < 0.05)
            evidence["models"].append(
                {
                    "analysis": analysis_id,
                    "term": term,
                    "n": fit["n"],
                    "clusters": fit["n_clusters"],
                    "estimate": result_row["estimate"],
                    "se": result_row["se"],
                    "legacy_normal_p": legacy_p,
                    "results_cluster_t_p": result_row["p"],
                    "sample_keys_match": True,
                }
            )

    assert len(tables["regression_fit"]) == 15
    assert len(evidence["models"]) == len(reference)
    (outputs_root / "historical-irs-comparison.json").write_text(
        json.dumps(evidence, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8"
    )
