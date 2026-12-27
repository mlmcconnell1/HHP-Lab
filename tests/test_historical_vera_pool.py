"""Opt-in pooled Vera/HIC/PIT panel and Results roundtrip check."""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
import pytest

from hhplab.results.workflows import build_vera_hic_pit_longitudinal_pooled as builder
from tests.test_historical_composition import COHORTS
from tests.test_historical_vera_top import HIC_RELATIVE, VINTAGE_ENV, _run_table

OUTPUTS_ENV = "HHPLAB_HISTORICAL_POOL_OUTPUTS"
STUDY = "vera_hic_pit_longitudinal_pooled"
JAIL_COVERAGE = {
    2015: 144, 2016: 144, 2017: 144, 2018: 144, 2019: 144, 2020: 144, 2022: 142, 2023: 143,
}


def test_vera_pooled_tables_results_cli_roundtrip(monkeypatch: pytest.MonkeyPatch) -> None:
    vintage_value = os.environ.get(VINTAGE_ENV)
    output_value = os.environ.get(OUTPUTS_ENV)
    if not vintage_value or not output_value:
        pytest.skip(f"set {VINTAGE_ENV} and fresh {OUTPUTS_ENV}")
    vintage = Path(vintage_value).resolve()
    outputs = Path(output_value).resolve()
    outputs.mkdir(mode=0o700, parents=True, exist_ok=False)
    rebuilt = outputs / "rebuild"
    monkeypatch.setattr(builder, "TOP50_PANEL", vintage / COHORTS["top50"])
    monkeypatch.setattr(builder, "RANK51_150_PANEL", vintage / COHORTS["rank51_150"])
    monkeypatch.setattr(builder, "HIC_BY_CATEGORY_DIR", vintage / HIC_RELATIVE)
    monkeypatch.setattr(builder, "OUT", rebuilt)
    summary = builder.run()
    assert summary["levels_rows"] == 1200
    assert summary["fd_rows_year_gap_1"] == 900
    for name in ("levels", "fd"):
        filename = f"{STUDY}_{name}.parquet"
        actual = pd.read_parquet(rebuilt / filename)
        expected = pd.read_parquet(vintage / STUDY / filename)
        pd.testing.assert_frame_equal(actual, expected, check_exact=True)
        if name == "levels":
            assert actual.groupby("year").size().to_dict() == dict.fromkeys(JAIL_COVERAGE, 150)
            assert actual.groupby("year").total_jail_pop.count().to_dict() == JAIL_COVERAGE
        else:
            assert actual.year_gap.eq(1).all()
        with monkeypatch.context() as isolated:
            _run_table(outputs, rebuilt / filename, name, isolated)
