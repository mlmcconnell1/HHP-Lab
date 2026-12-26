"""Opt-in real panel roundtrip for the historical overdose PSH models.

The regular synthetic parity tests remain in
``test_analyze_overdose_psh_state_year_robustness.py``. Set both environment
variables below to run this review against the recovered private panel.
"""

from __future__ import annotations

import hashlib
import json
import os
from math import sqrt
from pathlib import Path

import pandas as pd
import pytest
from scipy import stats

from hhplab.recipe.loader import load_recipe
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle
from hhplab.results.workflows import analyze_overdose_psh_state_year_robustness as legacy


def _recipe_data() -> dict:
    analyses = []
    for spec in legacy.SPECS:
        required = ["coverage_eligible"]
        if spec.sample == "fd_lag1":
            required.append("fd_consecutive_eligible")
        analyses.append({
            "id": spec.model,
            "method": "regression",
            "input": "panels.panel",
            "sample": {"require": required, "drop_singletons": False},
            "outcome": spec.outcome,
            "predictors": list(spec.predictors),
            "fixed_effects": list(spec.fixed_effects),
            "inference": {"method": "clustered", "cluster_by": "msa_id"},
        })
    return {
        "version": 2,
        "id": "historical-overdose-psh-roundtrip",
        "title": "Historical overdose PSH roundtrip",
        "authors": ["HHP-Lab"],
        "universe": {"range": "2020-2025"},
        "targets": [{"id": "target", "geometry": {"type": "msa", "source": "census_msa_2023"}}],
        "datasets": {},
        "pipelines": [{"id": "build", "target": "target", "steps": []}],
        "panels": {"panel": {"ref": {"pipeline": "build", "output": "panel"},
                              "geo_key": "msa_id", "time_key": "year"}},
        "analyses": analyses,
        "variants": [],
        "diagnostics": [],
        "findings": [],
        "results": {"bundle_dir": "results/{id}/{run_id}", "include_panels": ["panel"],
                    "report": {"title": "Historical overdose PSH roundtrip"}},
    }


def _review_paths() -> tuple[Path, Path]:
    panel_path = os.environ.get("HHPLAB_HISTORICAL_OVERDOSE_PANEL")
    outputs_path = os.environ.get("HHPLAB_HISTORICAL_OVERDOSE_OUTPUTS")
    if not panel_path or not outputs_path:
        pytest.skip("set private historical overdose panel and fresh output-root paths")
    panel = Path(panel_path)
    outputs = Path(outputs_path)
    if not panel.is_file():
        pytest.fail(f"historical overdose panel is missing: {panel}")
    if outputs.exists() and any(outputs.iterdir()):
        pytest.fail(f"private output root must be new or empty: {outputs}")
    outputs.mkdir(parents=True, exist_ok=True)
    return panel, outputs


def test_real_historical_overdose_roundtrip() -> None:
    panel_path, outputs_root = _review_paths()
    frame = pd.read_parquet(panel_path)
    assert not frame.duplicated(["msa_id", "year"]).any()

    # The lag-one PSH value and first differences are already materialized by
    # the retained legacy panel builder; only the recipe masks are derived.
    frame = frame.copy()
    if "primary_state" not in frame.columns:
        frame["primary_state"] = frame["msa_name"].map(legacy.primary_state)
    frame["primary_state_year"] = (
        frame["primary_state"].astype("string") + "_" + frame["year"].astype("string")
    )
    frame["coverage_eligible"] = frame["overdose_coverage_ratio"].where(
        frame["overdose_coverage_ratio"].ge(legacy.MIN_COVERAGE)
    )
    consecutive = frame["year_gap"].eq(1) & frame["lag1_year_gap"].eq(1)
    frame["fd_consecutive_eligible"] = consecutive.where(consecutive, pd.NA)

    recipe = load_recipe(_recipe_data())
    recipe_bytes = json.dumps(_recipe_data(), sort_keys=True, separators=(",", ":")).encode()
    bundle = run_results(
        recipe,
        original_recipe_bytes=recipe_bytes,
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
    tables = json.loads((bundle_path / "results/results.json").read_text())
    estimates = tables["regression_estimates"]
    fits = tables["regression_fit"]
    rows = []
    for spec in legacy.SPECS:
        old = legacy.fit_spec(frame, spec)
        key = f"{spec.model}@base"
        old_sample = legacy.prepare_sample(frame, spec)
        old_members = set(zip(old_sample["msa_id"].astype(str),
                              old_sample["year"].astype(int), strict=True))
        estimate = next((row for row in estimates if row["analysis"] == spec.model
                         and row["variant"] == "base" and row["term"] == spec.focal_term), None)
        fit = next(
            (row for row in fits if row["analysis"] == spec.model and row["variant"] == "base"),
            None,
        )
        assert estimate is not None and fit is not None
        sample = pd.read_parquet(bundle_path / f"samples/{key}.parquet")
        new_members = set(zip(
            sample.loc[sample.included, "msa_id"].astype(str),
            sample.loc[sample.included, "year"].astype(int), strict=True,
        ))
        assert new_members == old_members
        assert len(new_members) == sample.included.sum() == old["nobs"] == fit["n"]
        groups = fit["n_clusters"]
        assert groups == old["clusters"] == old_sample.msa_id.nunique()
        assert estimate["estimate"] == pytest.approx(old["estimate"], abs=1e-10, rel=1e-8)
        correction = groups / (groups - 1) * (fit["n"] - 1) / (fit["n"] - fit["k_dof"])
        assert estimate["se"] == pytest.approx(
            old["std_error"] * sqrt(correction), abs=1e-10, rel=1e-8
        )
        assert estimate["df"] == groups - 1
        assert estimate["p"] == pytest.approx(
            2 * stats.t.sf(abs(estimate["estimate"] / estimate["se"]), groups - 1)
        )
        rows.append({
            "model": spec.model,
            "recipe_status": bundle["analysis_statuses"].get(key),
            "members_sha256": hashlib.sha256("\n".join(
                f"{msa}|{year}" for msa, year in sorted(old_members)
            ).encode()).hexdigest(),
            "membership_matches": True,
            "n": len(old_members),
            "clusters_legacy": old["clusters"],
            "clusters_recipe": groups,
            "estimate_legacy": old["estimate"],
            "estimate_recipe": estimate["estimate"],
            "se_legacy": old["std_error"],
            "se_recipe": estimate["se"],
            "p_legacy": old["p_value"],
            "p_recipe": estimate["p"],
            "p_delta_recipe_minus_legacy": estimate["p"] - old["p_value"],
            "claim_legacy_p_lt_05": old["p_value"] < 0.05,
            "claim_recipe_p_lt_05": estimate["p"] < 0.05,
            "claim_changed": (old["p_value"] < 0.05) != (estimate["p"] < 0.05),
        })
    evidence = {
        "panel": str(panel_path),
        "panel_sha256": hashlib.sha256(panel_path.read_bytes()).hexdigest(),
        "panel_rows": len(frame),
        "panel_key_duplicates": int(frame.duplicated(["msa_id", "year"]).sum()),
        "bundle": str(bundle_path),
        "manifest_sha256": hashlib.sha256((bundle_path / "manifest.json").read_bytes()).hexdigest(),
        "verification": {"integrity": verification.integrity,
                         "reproducibility": verification.reproducibility},
        "models": rows,
    }
    (outputs_root / "roundtrip-evidence.json").write_text(
        json.dumps(evidence, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8"
    )
