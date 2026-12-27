"""Opt-in CLI parity checks for the retained subsidized-housing stock baseline."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from pathlib import Path

import pandas as pd
import pytest

from hhplab.results.workflows import build_household_size_composition_panel as base
from hhplab.results.workflows import build_subsidized_housing_stock_panel as builder
from tests.test_historical_prepared_regressions import check_fd_screen

VINTAGE_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUT_ENV = "HHPLAB_HISTORICAL_STOCK_OUTPUTS"
TOP150_RELATIVE = Path(
    "msa_rank51_150_longitudinal_2015_2025_source_top150/"
    "panel__msa__Y2015-2025@Mcensusmsa2023.parquet"
)
STOCK_RELATIVE = Path("subsidized_housing_stock")
ARTIFACTS = (
    "subsidized_housing_stock_levels.parquet",
    "subsidized_housing_stock_fd.parquet",
    "subsidized_housing_stock_fd_regressions.parquet",
    "subsidized_housing_stock_summary.json",
)
TOP150_SHA256 = "24b4d4ac4259524cc1be9cacfea5bd29ff6664e976d43b490fb8dd618f046802"


def _keys(frame: pd.DataFrame) -> set[tuple[str, int]]:
    return set(zip(frame.msa_id.astype(str), frame.year.astype(int), strict=True))


def test_private_subsidized_housing_stock_cli_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    vintage_value = os.environ.get(VINTAGE_ENV)
    outputs_value = os.environ.get(OUTPUT_ENV)
    if not vintage_value or not outputs_value:
        pytest.skip(f"set {VINTAGE_ENV} and fresh {OUTPUT_ENV}")

    vintage = Path(vintage_value).resolve()
    outputs = Path(outputs_value).resolve()
    baseline_dir = vintage / STOCK_RELATIVE
    source = vintage / TOP150_RELATIVE
    assert all((baseline_dir / artifact).is_file() for artifact in ARTIFACTS)
    assert source.is_file()
    assert hashlib.sha256(source.read_bytes()).hexdigest() == TOP150_SHA256

    outputs.mkdir(mode=0o700, parents=True, exist_ok=False)
    staged_source = outputs / TOP150_RELATIVE
    staged_source.parent.mkdir(parents=True)
    shutil.copyfile(source, staged_source)
    assert hashlib.sha256(staged_source.read_bytes()).hexdigest() == TOP150_SHA256
    generated_dir = outputs / STOCK_RELATIVE
    monkeypatch.setattr(builder, "OUT", generated_dir)
    monkeypatch.setattr(builder, "load_pooled_base_panel", lambda: base.load_pooled_base_panel(
        staged_source
    ))
    builder.run()
    for artifact in ARTIFACTS:
        assert (generated_dir / artifact).is_file()

    baseline_levels = pd.read_parquet(baseline_dir / ARTIFACTS[0])
    actual_levels = pd.read_parquet(generated_dir / ARTIFACTS[0])
    baseline_fd = pd.read_parquet(baseline_dir / ARTIFACTS[1])
    actual_fd = pd.read_parquet(generated_dir / ARTIFACTS[1])
    baseline_regressions = pd.read_parquet(baseline_dir / ARTIFACTS[2])
    actual_regressions = pd.read_parquet(generated_dir / ARTIFACTS[2])

    assert _keys(actual_levels) == _keys(baseline_levels)
    assert _keys(actual_fd) == _keys(baseline_fd)
    pd.testing.assert_frame_equal(actual_levels, baseline_levels, check_exact=True)
    pd.testing.assert_frame_equal(actual_fd, baseline_fd, check_exact=True)
    pd.testing.assert_frame_equal(actual_regressions, baseline_regressions, check_exact=True)
    assert len(actual_levels) == 1500
    assert len(actual_fd) == 1200
    assert len(actual_regressions) == 12

    baseline_summary = json.loads((baseline_dir / ARTIFACTS[3]).read_text(encoding="utf-8"))
    generated_summary = json.loads((generated_dir / ARTIFACTS[3]).read_text(encoding="utf-8"))
    assert generated_summary == baseline_summary
    assert generated_summary["complete_fd_rows_for_subsidized_housing_screens"] == 1096
    models = [(s.name, s.outcome, s.predictors, s.fixed_effects) for s in builder._model_specs()]
    check_fd_screen(
        outputs / "project", "stock", generated_dir / ARTIFACTS[1], models,
        baseline_regressions, builder._effect_series, monkeypatch,
    )
