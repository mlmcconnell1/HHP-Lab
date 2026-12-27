"""Private prepared-panel CLI replay for Vera/PIT correlations."""

from __future__ import annotations

import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from tests.test_historical_partial import (
    TOLERANCE,
    _analysis,
    _p_from_r,
    _row,
    _run_cli,
    _verify_exact_membership,
)

VINTAGE_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_PIT_OUTPUTS"
VERA_DIR = Path("vera_hic_pit")
PIT_CATEGORIES = {
    "Unsheltered PIT": ("log_unshelt_rate", "unsheltered"),
    "Total PIT": ("log_total_rate", "total"),
    "Sheltered PIT": ("log_shelt_rate", "sheltered"),
}


def test_private_vera_pit_correlations_prepared_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    vintage = os.environ.get(VINTAGE_ENV)
    outputs = os.environ.get(OUTPUTS_ENV)
    if not vintage or not outputs:
        pytest.skip(f"set {VINTAGE_ENV} and {OUTPUTS_ENV}")

    vintage_dir = Path(vintage).expanduser().resolve()
    output_root = Path(outputs).expanduser().resolve()
    parent = vintage_dir / VERA_DIR / "vera_hic_pit_levels.parquet"
    annual_path = vintage_dir / VERA_DIR / "vera_pit_correlations_by_year.csv"
    pooled_path = vintage_dir / VERA_DIR / "vera_pit_correlations_pooled.csv"
    for path in (parent, annual_path, pooled_path):
        assert path.is_file(), f"Missing retained Vera/PIT input: {path}"
    assert not output_root.exists(), f"Private output already exists: {output_root}"

    panel = pd.read_parquet(parent)
    annual_reference = pd.read_csv(annual_path)
    pooled_reference = pd.read_csv(pooled_path)
    assert len(annual_reference) == 24
    assert len(pooled_reference) == 3
    assert set(annual_reference.category) == set(PIT_CATEGORIES)
    assert set(pooled_reference.category) == set(PIT_CATEGORIES)
    assert not annual_reference.duplicated(["category", "year"]).any()
    assert not pooled_reference.duplicated(["category"]).any()
    reference_years = set(annual_reference.year.astype(int))
    assert len(reference_years) == 8
    assert set(map(tuple, annual_reference[["category", "year"]].itertuples(
        index=False, name=None
    ))) == {
        (category, year) for category in PIT_CATEGORIES for year in reference_years
    }

    measures = ["log_pop", "log_jail_rate", *(item[0] for item in PIT_CATEGORIES.values())]
    prepared_panel = panel[["msa_id", "year", *measures]].copy()
    analyses: list[dict[str, object]] = []
    expected_pairs: dict[str, pd.DataFrame] = {}
    for category, (measure, code) in PIT_CATEGORIES.items():
        pair = panel.dropna(subset=[measure, "log_jail_rate", "log_pop"]).copy()
        x_log, y_log = measure, "log_jail_rate"
        pooled_raw = f"pit_{code}_pooled_raw"
        pooled_partial = f"pit_{code}_pooled_partial"
        analyses.extend([
            _analysis(pooled_raw, x_log, y_log),
            _analysis(pooled_partial, x_log, y_log, partial_controls=["log_pop"]),
        ])
        expected_pairs[pooled_raw] = pair
        expected_pairs[pooled_partial] = pair
        for year in annual_reference.loc[annual_reference.category.eq(category), "year"]:
            analysis_id = f"pit_{code}_y{int(year)}"
            analyses.append(_analysis(analysis_id, x_log, y_log, year=int(year)))
            expected_pairs[analysis_id] = pair[pair.year.eq(year)]

    bundle = _run_cli(prepared_panel, output_root / "vera-pit", analyses, parent, monkeypatch)

    rows = json.loads((bundle / "results/results.json").read_text(encoding="utf-8"))["correlations"]
    for reference in annual_reference.itertuples(index=False):
        analysis_id = f"pit_{PIT_CATEGORIES[reference.category][1]}_y{int(reference.year)}"
        _verify_exact_membership(bundle, analysis_id, expected_pairs[analysis_id])
        row = _row(rows, analysis_id)
        assert row["n"] == int(reference.n)
        assert row["r"] == pytest.approx(float(reference.r), abs=TOLERANCE, rel=TOLERANCE)
        assert row["p"] == pytest.approx(float(reference.p), abs=TOLERANCE, rel=TOLERANCE)
    for reference in pooled_reference.itertuples(index=False):
        code = PIT_CATEGORIES[reference.category][1]
        for suffix, expected_r, expected_p in (
            ("raw", reference.r_log_log, reference.p_log_log),
            ("partial", reference.r_partial_pop, None),
        ):
            analysis_id = f"pit_{code}_pooled_{suffix}"
            _verify_exact_membership(bundle, analysis_id, expected_pairs[analysis_id])
            row = _row(rows, analysis_id)
            assert row["n"] == int(reference.n)
            assert row["r"] == pytest.approx(float(expected_r), abs=TOLERANCE, rel=TOLERANCE)
            if suffix == "raw":
                assert row["partial_controls"] == []
                assert row["control_rank"] == 0 and row["df"] == int(reference.n) - 2
                assert row["p"] == pytest.approx(float(expected_p), abs=TOLERANCE, rel=TOLERANCE)
            else:
                assert row["partial_controls"] == ["log_pop"]
                assert row["control_rank"] == 1 and row["df"] == int(reference.n) - 3
                assert row["p_status"] == "evaluated" and row["p_reason"] is None
                legacy_p = _p_from_r(float(row["r"]), int(row["n"]), residualized=False)
                assert legacy_p == pytest.approx(float(reference.p_partial_pop), abs=TOLERANCE)
                correct_p = _p_from_r(float(row["r"]), int(row["n"]), residualized=True)
                assert row["p"] == pytest.approx(correct_p, abs=TOLERANCE)
                assert np.isfinite(row["p"])
