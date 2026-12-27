"""Opt-in private CLI parity checks for the retained QCEW workflow."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import pandas as pd
import pytest

from hhplab.results.workflows import build_household_size_composition_panel as base
from hhplab.results.workflows import build_qcew_labor_market_panel as builder
from tests.test_historical_prepared_regressions import check_fd_screen
from tests.test_historical_stock import TOP150_RELATIVE, TOP150_SHA256

VINTAGE_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_QCEW_OUTPUTS"
RELATIVE = Path("qcew_labor_market")
ARTIFACTS = (
    "qcew_labor_market_levels.parquet",
    "qcew_labor_market_fd.parquet",
    "qcew_labor_market_regressions.parquet",
)


def _canonical(frame: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    return frame.sort_values(keys).reset_index(drop=True)


def test_private_qcew_panel_and_regressions_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    vintage_value = os.environ.get(VINTAGE_ENV)
    outputs_value = os.environ.get(OUTPUTS_ENV)
    if not vintage_value or not outputs_value:
        pytest.skip(f"set {VINTAGE_ENV} and fresh {OUTPUTS_ENV}")

    vintage = Path(vintage_value).resolve()
    outputs = Path(outputs_value).resolve()
    outputs.mkdir(mode=0o700, parents=True, exist_ok=False)
    retained_dir = vintage / RELATIVE
    for name in ARTIFACTS:
        assert (retained_dir / name).is_file()

    # Keep the retained source read-only and regenerate into an isolated directory.
    qcew_panel = Path(builder.QCEW_PANEL_PATH).resolve()
    assert qcew_panel.is_file()
    source = vintage / TOP150_RELATIVE
    assert hashlib.sha256(source.read_bytes()).hexdigest() == TOP150_SHA256
    monkeypatch.setattr(
        builder, "load_pooled_base_panel", lambda: base.load_pooled_base_panel(source)
    )
    monkeypatch.setenv(builder.QCEW_PANEL_PATH_ENV, str(qcew_panel))
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(outputs))
    monkeypatch.setenv("HHPLAB_NON_INTERACTIVE", "1")
    monkeypatch.setattr(builder, "OUT", outputs / RELATIVE)
    builder.run()

    comparisons = []
    for name in ARTIFACTS:
        actual_path = outputs / RELATIVE / name
        retained_path = retained_dir / name
        actual = pd.read_parquet(actual_path)
        retained = pd.read_parquet(retained_path)
        keys = ["msa_id", "year"] if name != ARTIFACTS[2] else ["model", "term"]
        actual = _canonical(actual, keys)
        retained = _canonical(retained, keys)
        assert actual.columns.tolist() == retained.columns.tolist(), name
        assert actual.shape == retained.shape, name
        pd.testing.assert_frame_equal(actual, retained, check_exact=True, check_dtype=True)
        comparisons.append({
            "artifact": name,
            "rows": len(actual),
            "sha256_actual": hashlib.sha256(actual_path.read_bytes()).hexdigest(),
            "sha256_retained": hashlib.sha256(retained_path.read_bytes()).hexdigest(),
            "logical_frame_exact": True,
        })

    summary = json.loads((outputs / RELATIVE / "qcew_labor_market_summary.json").read_text())
    assert summary["levels_rows"] == 1500
    assert summary["fd_rows_year_gap_1"] == 1200
    assert summary["qcew_msa_year_rows_dropped_for_partial_county_coverage"] == 10
    assert summary["regression_count"] == 18
    assert summary["complete_fd_rows_for_qcew_screens"] == 1096
    assert summary["years"] == [2015, 2016, 2017, 2018, 2019, 2020, 2022, 2023, 2024, 2025]
    models = [
        (s.model, s.outcome, s.predictors, s.fixed_effects[0]) for s in builder._model_specs()
    ]
    check_fd_screen(
        outputs / "project", "qcew", outputs / RELATIVE / ARTIFACTS[1], models,
        pd.read_parquet(retained_dir / ARTIFACTS[2]), builder._effect_series, monkeypatch,
    )
    (outputs / "historical-qcew-comparison.json").write_text(
        json.dumps({"comparisons": comparisons, "summary": summary}, indent=2) + "\n",
        encoding="utf-8",
    )
