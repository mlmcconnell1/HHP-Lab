"""Opt-in roundtrip checks for the historical Eviction Lab timing workflow."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import pytest

from hhplab.results.workflows import build_eviction_rate_timing_panel as eviction
from tests.test_historical_prepared_regressions import check_fd_screen

VINTAGE_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_EVICT_OUTPUTS"
WORKFLOW = "eviction_rate_timing"
ARTIFACTS = (
    "eviction_rate_timing_levels.parquet",
    "eviction_rate_timing_fd.parquet",
    "eviction_rate_timing_regressions.parquet",
    "eviction_rate_timing_summary.json",
)
CURATED_EVICTION_INPUT = Path(
    "data/curated/covariates/"
    "covariate_panel__eviction_lab_national__Y2000-2018.parquet"
)


def test_private_eviction_timing_rebuild_and_results_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rebuild timing samples and verify exact historical estimates and replay."""
    vintage = os.environ.get(VINTAGE_ENV)
    outputs = os.environ.get(OUTPUTS_ENV)
    if not vintage or not outputs:
        pytest.skip(f"set {VINTAGE_ENV} and {OUTPUTS_ENV}")

    vintage_root = Path(vintage).resolve()
    output_root = Path(outputs).resolve()
    assert not output_root.exists(), f"fresh private output path already exists: {output_root}"
    reference_dir = vintage_root / WORKFLOW
    reference_paths = [reference_dir / name for name in ARTIFACTS]
    assert all(path.is_file() for path in reference_paths), "incomplete eviction baseline"

    eviction_input = CURATED_EVICTION_INPUT.resolve()
    assert eviction_input.is_file(), f"curated Eviction Lab input is missing: {eviction_input}"
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(vintage_root))
    monkeypatch.setenv(eviction.EVICTION_PANEL_PATH_ENV, str(eviction_input))
    levels = eviction.build_levels_panel()
    fd = levels.loc[levels["year_gap"].eq(1)].reset_index(drop=True)
    regressions = eviction.fit_clustered_fd_models(fd)
    summary = eviction.summarize_panel(levels, fd)

    expected_levels = pd.read_parquet(reference_paths[0])
    expected_fd = pd.read_parquet(reference_paths[1])
    expected_regressions = pd.read_parquet(reference_paths[2])
    expected_summary = json.loads(reference_paths[3].read_text(encoding="utf-8"))
    pd.testing.assert_frame_equal(levels, expected_levels, check_dtype=False, check_exact=True)
    pd.testing.assert_frame_equal(fd, expected_fd, check_dtype=False, check_exact=True)
    pd.testing.assert_frame_equal(
        regressions.sort_values(["model", "term"]).reset_index(drop=True),
        expected_regressions.sort_values(["model", "term"]).reset_index(drop=True),
        check_dtype=False,
        atol=1e-10,
        rtol=1e-8,
    )
    assert summary["timing_sample_sizes"] == expected_summary["timing_sample_sizes"]

    specs = list(eviction._model_specs())
    check_fd_screen(
        output_root,
        "eviction-rate-timing",
        reference_paths[1],
        [(spec.name, spec.outcome, spec.predictors, spec.fixed_effects) for spec in specs],
        expected_regressions,
        eviction._effect_series,
        monkeypatch,
    )
