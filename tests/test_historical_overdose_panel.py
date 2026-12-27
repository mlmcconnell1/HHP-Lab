"""Opt-in rebuild and comparison of the retained overdose lag panel."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from hhplab.results.workflows import analyze_overdose_psh_state_year_robustness as overdose
from hhplab.results.workflows import build_household_size_composition_panel as pooled_builder
from hhplab.results.workflows import build_overdose_lag_panel as builder
from tests import test_historical_prepared_regressions as prepared_regressions

VINTAGE_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUT_ENV = "HHPLAB_HISTORICAL_LAG_OUTPUTS"


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_private_historical_overdose_panel_rebuild(monkeypatch: pytest.MonkeyPatch) -> None:
    vintage_text = os.environ.get(VINTAGE_ENV)
    output_text = os.environ.get(OUTPUT_ENV)
    if not vintage_text or not output_text:
        pytest.skip(f"set {VINTAGE_ENV} and {OUTPUT_ENV}")
    vintage = Path(vintage_text).resolve()
    output = Path(output_text).resolve()
    if output.exists() and any(output.iterdir()):
        pytest.fail(f"choose a fresh, empty private output directory: {output}")
    output.mkdir(mode=0o700, parents=True, exist_ok=True)
    assert output.stat().st_mode & 0o077 == 0, "private output directory must be mode 0700"

    retained = vintage / "overdose_lag"
    expected_levels = retained / "overdose_lag_levels.parquet"
    expected_fd = retained / "overdose_lag_fd.parquet"
    hic = retained / "hic_by_category"
    assert expected_levels.is_file() and expected_fd.is_file()
    retained_hic = list(hic.glob("panel__msa-rollup-hic__*.parquet"))
    assert len(retained_hic) >= 5

    pooled_path = vintage / (
        "msa_rank51_150_longitudinal_2015_2025_source_top150/"
        "panel__msa__Y2015-2025@Mcensusmsa2023.parquet"
    )
    def load_pooled() -> pd.DataFrame:
        return pooled_builder.load_pooled_base_panel(pooled_path)

    monkeypatch.setattr(builder, "load_pooled_base_panel", load_pooled)
    monkeypatch.setattr(builder, "OUT", output)
    monkeypatch.setattr(
        builder, "HIC_BY_CATEGORY_GLOB", str(hic / "panel__msa-rollup-hic__*.parquet")
    )
    result = builder.run()
    actual_levels = output / "overdose_lag_levels.parquet"
    actual_fd = output / "overdose_lag_fd.parquet"
    assert result["levels_rows"] == 750
    assert result["fd_rows_year_gap_1"] == 450
    assert actual_levels.stat().st_mode & 0o077 == 0
    assert actual_fd.stat().st_mode & 0o077 == 0

    comparisons = []
    for actual, expected in [(actual_levels, expected_levels), (actual_fd, expected_fd)]:
        actual_frame = (
            pd.read_parquet(actual).sort_values(["msa_id", "year"]).reset_index(drop=True)
        )
        expected_frame = (
            pd.read_parquet(expected).sort_values(["msa_id", "year"]).reset_index(drop=True)
        )
        assert set(actual_frame.columns) - set(expected_frame.columns) == {"primary_state"}
        assert set(expected_frame.columns) <= set(actual_frame.columns)
        assert_frame_equal(
            actual_frame[expected_frame.columns], expected_frame,
            check_dtype=True, check_exact=True,
        )
        comparisons.append({"path": actual.name, "rows": len(actual_frame),
                            "retained_sha256": _digest(expected), "rebuilt_sha256": _digest(actual),
                            "logical_match": True})
    evidence = {"inputs": "read-only retained HIC rollups and configured curated/source panels",
                "results": result, "comparisons": comparisons}
    (output / "rebuild-evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")

    frame = pd.read_parquet(actual_levels)
    frame["primary_state"] = frame.msa_name.map(overdose.primary_state)
    frame["primary_state_year"] = (
        frame.primary_state.astype("string") + "_" + frame.year.astype("string")
    )
    frame["coverage_eligible"] = frame.overdose_coverage_ratio.where(
        frame.overdose_coverage_ratio.ge(overdose.MIN_COVERAGE)
    )
    consecutive = frame.year_gap.eq(1) & frame.lag1_year_gap.eq(1)
    frame["fd_consecutive_eligible"] = frame.year_gap.where(consecutive)
    reference_path = vintage / (
        "overdose_psh_state_year_robustness/"
        "overdose_psh_state_year_robustness_regressions.parquet"
    )
    reference = pd.read_parquet(reference_path)
    analyses = []
    expected_models = {}
    for spec in overdose.SPECS:
        required = ["coverage_eligible"]
        if spec.sample == "fd_lag1":
            required.append("fd_consecutive_eligible")
        analyses.append({
            "id": spec.model, "method": "regression", "input": "panels.panel",
            "sample": {"require": required, "drop_singletons": False},
            "outcome": spec.outcome, "predictors": list(spec.predictors),
            "fixed_effects": list(spec.fixed_effects),
            "inference": {"method": "clustered", "cluster_by": "geo_id"},
        })
        model = overdose.prepare_sample(frame, spec)
        source_row = reference.loc[reference.model.eq(spec.model)].iloc[0]
        expected_models[spec.model] = (
            set(zip(model.msa_id.astype(str), model.year.astype(int), strict=True)),
            float(source_row.estimate), spec.focal_term,
        )
    measures = sorted(({
        column for spec in overdose.SPECS
        for column in [spec.outcome, *spec.predictors, *spec.fixed_effects]
    } | {"coverage_eligible", "fd_consecutive_eligible"}) - {"msa_id", "year"})
    prepared_regressions._run_case(
        output, monkeypatch, name="overdose-psh-levels-lag",
        frame=frame, parents=[(actual_levels, "hhplab/overdose_lag_levels")],
        measures=measures, analyses=analyses, expected=expected_models,
    )
