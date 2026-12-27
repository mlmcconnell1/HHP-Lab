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
import shutil
from pathlib import Path

import pandas as pd
import pytest
import yaml
from scipy import stats

from hhplab.results.workflows import build_irs_migration_pooled_panel as builder
from hhplab.results.workflows._paths import write_result_parquet
from tests.test_historical_prepared_cli import _cli

PANEL_DIR_ENV = "HHPLAB_HISTORICAL_IRS_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_IRS_OUTPUTS"
PANEL_NAME = "irs_migration_pooled_fd.parquet"
REFERENCE_NAME = "irs_migration_pooled_regressions.parquet"
OUTFLOW_REFERENCE_NAME = "irs_migration_pooled_outflow_robustness.parquet"
DEFINITIONS = Path("data/curated/msa/msa_definitions__census_msa_2023.parquet")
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
        "targets": [{"id": "msa", "geometry": {"type": "msa", "source": "census_msa_2023"},
                     "outputs": ["panel"]}],
        "datasets": {},
        "pipelines": [{"id": "build", "target": "msa", "steps": []}],
        "panels": {
            "panel": {
                "ref": {"pipeline": "build", "output": "panel"},
                "geo_key": "geo_id",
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
            "require": ["d_log_zori", *predictors, "geo_id", "year", *effects],
            "drop_singletons": False,
        },
        "outcome": "d_log_zori",
        "predictors": predictors,
        "fixed_effects": effects,
        "inference": {"method": "clustered", "cluster_by": "geo_id"},
    }


def _private_paths() -> tuple[Path, Path]:
    vintage = os.environ.get("HHPLAB_HISTORICAL_VINTAGE_DIR")
    configured = os.environ.get(PANEL_DIR_ENV) or (
        str(Path(vintage) / "irs_migration_pooled") if vintage else None
    )
    output_value = os.environ.get(OUTPUTS_ENV)
    if not configured or not output_value:
        pytest.skip(f"set {PANEL_DIR_ENV} and {OUTPUTS_ENV} for private historical comparison")
    panel_root, outputs = Path(configured), Path(output_value)
    for name in (PANEL_NAME, REFERENCE_NAME, OUTFLOW_REFERENCE_NAME):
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
    levels = builder.build_levels_panel()
    pd.testing.assert_frame_equal(
        levels, pd.read_parquet(panel_root / "irs_migration_pooled_levels.parquet"),
        check_exact=True,
    )
    pd.testing.assert_frame_equal(
        levels.loc[levels.year_gap == 1].reset_index(drop=True),
        frame.reset_index(drop=True), check_exact=True,
    )

    recipe_data = _recipe_data()
    recipe_years = sorted(map(int, frame["year"].unique()))
    recipe_data["universe"] = {"years": recipe_years}
    project = outputs_root / "project"
    project.mkdir(mode=0o700)
    (project / "inputs").mkdir()
    (project / DEFINITIONS).parent.mkdir(parents=True)
    shutil.copyfile(Path(__file__).resolve().parents[1] / DEFINITIONS, project / DEFINITIONS)
    original = project / "inputs/parent.parquet"
    shutil.copyfile(panel_path, original)
    parent_source = "hhplab/irs_migration_pooled"
    measure_columns = ["d_log_zori", "d_log_pop", *SINGLES, *JOINT,
                       "region_year", "primary_state_year"]
    main_analyses = list(recipe_data["analyses"])
    spec = builder.OUTFLOW_ROBUSTNESS_MODEL
    base = builder._complete_model_sample(frame, spec)
    filtered = {}
    for rule in builder.OUTFLOW_ROBUSTNESS_FILTERS:
        eligible = builder.apply_outflow_robustness_filter(base, rule)
        filtered[rule.name] = eligible
        indicator = f"eligible_{rule.name}"
        frame[indicator] = 1.0
        frame.loc[~frame.index.isin(eligible.index), indicator] = float("nan")
        measure_columns.append(indicator)
        analysis = _analysis(rule.name, list(spec.predictors), list(spec.fixed_effects))
        analysis["sample"]["require"].append(indicator)
        recipe_data["analyses"].append(analysis)
    metadata = {
        "preparation": "historical-irs-pooled-differences/v1",
        "parents": [{"path": "inputs/parent.parquet",
                     "sha256": hashlib.sha256(original.read_bytes()).hexdigest(),
                     "source_id": parent_source}],
        "source_lineage": {column: [parent_source] for column in measure_columns},
    }
    prepared = project / "inputs/prepared.parquet"
    write_result_parquet(frame, prepared, extra={"prepared_panel": metadata})
    metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()
    recipe_data["datasets"] = {"base": {
        "provider": "hhplab", "product": "prepared_panel", "version": 1,
        "native_geometry": {"type": "msa", "source": "census_msa_2023"},
        "geo_column": "msa_id", "year_column": "year", "path": "inputs/prepared.parquet",
        "years": {"years": recipe_years}, "params": metadata,
    }}
    recipe_data["pipelines"][0]["steps"] = [
        {"resample": {"dataset": "base", "to_geometry":
         {"type": "msa", "source": "census_msa_2023"}, "method": "identity",
         "measures": measure_columns}},
        {"join": {"datasets": ["base"], "join_on": ["geo_id", "year"]}},
    ]
    recipe_path = project / "recipe.yaml"
    recipe_path.write_text(yaml.safe_dump(recipe_data, sort_keys=False), encoding="utf-8")
    previous = Path.cwd()
    previous_output_root = os.environ.get("HHPLAB_OUTPUT_ROOT")
    try:
        os.chdir(project)
        os.environ["HHPLAB_OUTPUT_ROOT"] = str(project)
        _cli("check", "--recipe", str(recipe_path))
        _cli("lock", "--recipe", str(recipe_path))
        bundle = _cli("run", "--private", "--recipe", str(recipe_path))
        bundle_path = Path(bundle["bundle_path"])
        assert bundle["statuses"]["execution_status"] == "complete"
        assert bundle["lock_status"]["status"] == "matched"
        verification = _cli("verify", str(bundle_path))
    finally:
        os.chdir(previous)
        if previous_output_root is None:
            os.environ.pop("HHPLAB_OUTPUT_ROOT", None)
        else:
            os.environ["HHPLAB_OUTPUT_ROOT"] = previous_output_root
    assert verification["integrity"] == verification["reproducibility"] == "pass"
    assert bundle["statuses"]["execution_status"] == "complete"
    tables = json.loads((bundle_path / "results/results.json").read_text(encoding="utf-8"))

    evidence: dict[str, object] = {
        "panel": {
            "path": str(panel_path),
            "sha256": hashlib.sha256(panel_path.read_bytes()).hexdigest(),
            "rows": len(frame),
            "bundle": str(bundle_path),
            "verification": {
                "integrity": verification["integrity"],
                "reproducibility": verification["reproducibility"],
            },
        },
        "models": [],
    }
    for analysis in main_analyses:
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
                sample.loc[sample.included, "geo_id"].astype(str),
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

    assert len(tables["regression_fit"]) == 15 + len(filtered)
    assert len(evidence["models"]) == len(reference)
    permissions = json.loads((bundle_path / "permissions.json").read_text(encoding="utf-8"))
    assert parent_source in permissions["sources"]
    assert "hhplab/prepared_panel" not in permissions["sources"]
    robustness_path = panel_root / OUTFLOW_REFERENCE_NAME
    robustness = pd.read_parquet(robustness_path)
    assert len(robustness) == 12
    assert robustness["sample_filter"].nunique() == 6
    assert set(robustness["term"]) == {"d_log_pop", "outflow_agi_per_return_k"}
    outflow_rows = robustness.loc[robustness.term.eq("outflow_agi_per_return_k")]
    assert len(outflow_rows) == 6
    robustness_evidence = []
    for row in robustness.itertuples(index=False):
        expected = filtered[row.sample_filter]
        sample = pd.read_parquet(bundle_path / f"samples/{row.sample_filter}@base.parquet")
        included = sample.loc[sample.included]
        assert set(zip(included.geo_id, included.year, strict=True)) == set(
            zip(expected.msa_id.astype(str), expected.year, strict=True)
        )
        assert len(included) == row.nobs and included.geo_id.nunique() == row.clusters
        current = next(
            item for item in tables["regression_estimates"]
            if item["analysis"] == row.sample_filter and item["term"] == row.term
        )
        assert current["estimate"] == pytest.approx(row.estimate, abs=1e-10, rel=0)
        assert current["se"] == pytest.approx(row.std_error, abs=1e-10, rel=0)
        statistic = abs(row.estimate / row.std_error)
        assert 2 * stats.norm.sf(statistic) == pytest.approx(row.p_value, abs=1e-10)
        assert current["df"] == row.clusters - 1
        assert current["p"] == pytest.approx(2 * stats.t.sf(statistic, current["df"]))
        robustness_evidence.append({
            "term": row.term, "results_cluster_t_p": current["p"],
            "sample_filter": row.sample_filter,
            "n": int(row.nobs),
            "clusters": int(row.clusters),
            "estimate": float(row.estimate),
            "se": float(row.std_error),
            "legacy_normal_p": float(row.p_value),
            "significant_at_5pct": bool(row.p_value < 0.05),
            "source_sha256": hashlib.sha256(robustness_path.read_bytes()).hexdigest(),
        })
    evidence["outflow_robustness_reference"] = robustness_evidence
    (outputs_root / "historical-irs-comparison.json").write_text(
        json.dumps(evidence, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8"
    )
