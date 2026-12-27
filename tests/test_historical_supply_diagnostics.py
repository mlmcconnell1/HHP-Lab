"""Private supply panel reconstruction, annual estimates and PIT sensitivity."""

import json
import os
from dataclasses import replace
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import statsmodels.api as sm
from scipy.stats import t

from hhplab.results.workflows import build_supply_iv_panel as builder
from tests.test_historical_prepared_regressions import _run_case

RENT = "d_log_zori"
OUTCOME = "d_log_unshelt_rate"
BPS = "supply_constraint_bps"
ANNUAL = (
    # Model, excluded instrument, exposure main effect, last year, sample count.
    ("annual-ols", None, None, 2025, 400),
    ("permits", "bartik_bps", BPS, 2025, 400),
    ("invalid-omitted-main", "bartik_bps", None, 2025, 400),
    ("long-window", "bartik_bps_long", "supply_constraint_bps_long", 2025, 400),
    ("saiz", "bartik_saiz", "saiz_inv_elasticity_z", 2025, 392),
    ("unavailable-land", "bartik_unaval", "saiz_unaval_z", 2025, 392),
    ("reduced", None, BPS, 2025, 400),
    ("early-ols", None, None, 2020, 250),
    ("early-permits", "bartik_bps", BPS, 2020, 250),
)


@pytest.fixture(scope="module")
def supply_inputs():
    vintage = os.getenv("HHPLAB_HISTORICAL_VINTAGE_DIR")
    outputs = os.getenv("HHPLAB_HISTORICAL_DIAGNOSTICS_OUTPUTS")
    if not vintage or not outputs:
        pytest.skip("set historical VINTAGE_DIR and fresh DIAGNOSTICS_OUTPUTS")
    root = Path(outputs).resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    return Path(vintage).resolve(), root


@pytest.mark.parametrize("cohort", ["top50", "top150", "completecase"])
def test_rebuild_supply_tables(supply_inputs, cohort):
    vintage, root = supply_inputs
    spec = builder.TOP50_SPEC if cohort == "top50" else builder.TOP150_SPEC
    base = spec.base_panel.relative_to(builder.OUTPUTS_ROOT)
    restricted = cohort == "completecase"
    out = root / cohort
    _, _, manifest = builder.build_supply_iv_panel(
        replace(spec, base_panel=vintage / base), out_dir=out,
        suffix="_completecase" if restricted else "",
        exclude_msa_ids=spec.complete_case_exclusions if restricted else (),
    )
    for key in ("fd_path", "longdiff_path"):
        path = Path(manifest[key])
        pd.testing.assert_frame_equal(
            pd.read_parquet(path), pd.read_parquet(vintage / "supply_iv" / path.name),
            check_exact=True,
        )
    if spec.include_saiz:
        pd.testing.assert_frame_equal(
            pd.read_csv(out / "saiz_match_audit.csv"),
            pd.read_csv(vintage / "supply_iv/saiz_match_audit.csv"), check_exact=True,
        )


@pytest.mark.parametrize("prefix,ols,iv", [
    ("top50", 1.605, 0.949), ("top150", 0.589, -1.329),
])
def test_historical_precision_sensitivity(supply_inputs, prefix, ols, iv):
    """Restore fractional top-50 counts only to diagnose the printed coefficients."""
    vintage, _ = supply_inputs
    suffix = "_completecase" if prefix == "top150" else ""
    source = vintage / "supply_iv" / f"{prefix}_msa_supply_iv_longdiff{suffix}.parquet"
    frame = pd.read_parquet(source).set_index("msa_id")
    top = pd.read_parquet(vintage / "top50_msa_longitudinal_2015_2025.parquet")
    changes = {}
    for year, boundary in ((2015, 2018), (2025, 2024)):
        name = f"pit__msa__P{year}@Mcensusmsa2023xB{boundary}xC2023.parquet"
        raw = pd.read_parquet(builder.DATA_ROOT / "curated/pit" / name).set_index("msa_id")
        retained = top.loc[top.year.eq(year)].set_index("msa_id")
        allocated = raw.loc[retained.index, "pit_unsheltered"].astype(float)
        np.testing.assert_array_equal(np.floor(allocated), retained.pit_unsheltered)
        changes[year] = np.log(allocated / retained.pit_unsheltered.astype(float))
    outcome, rent, population = (f"{name}_15_25" for name in (OUTCOME, RENT, "d_log_pop"))
    shift = changes[2025] - changes[2015]
    assert len(shift) == 50 and np.isfinite(shift).all()
    frame[outcome] += shift.reindex(frame.index, fill_value=0)
    sample = frame.dropna(subset=[outcome, rent, population, BPS])
    x = sm.add_constant(sample[[rent, population]]).to_numpy(dtype=float)
    z = sm.add_constant(sample[[BPS, population]]).to_numpy(dtype=float)
    y = sample[outcome].to_numpy(dtype=float)
    assert round(np.linalg.lstsq(x, y, rcond=None)[0][1], 3) == ols
    assert round(np.linalg.solve(z.T @ x, z.T @ y)[1], 3) == iv


def _annual_reference(frame, term, controls, instrument, *, corrected=True):
    """Exactly identified IV with explicit year dummies and clustered sandwich."""
    effects = pd.get_dummies(frame.year, dtype=float)
    exogenous = np.column_stack([frame[controls], effects]).astype(float)
    x = np.column_stack([frame[term], exogenous]).astype(float)
    z = np.column_stack([frame[instrument or term], exogenous]).astype(float)
    y = frame[OUTCOME].to_numpy(dtype=float)
    inverse = np.linalg.inv(z.T @ x)
    beta = inverse @ z.T @ y
    scores = pd.DataFrame(z * (y - x @ beta)[:, None]).groupby(frame.msa_id.to_numpy()).sum()
    n, k = x.shape
    groups = len(scores)
    correction = groups / (groups - 1) * (n - 1) / (n - k) if corrected else 1
    se = np.linalg.norm(scores.to_numpy() @ inverse[0]) * np.sqrt(correction)
    first_f = None
    if instrument:
        first = sm.OLS(x[:, 0], z).fit(
            cov_type="cluster", cov_kwds={"groups": frame.msa_id, "use_correction": corrected}
        )
        first_f = first.tvalues[0] ** 2
    return beta[0], se, groups - 1, first_f


# devdocs/supply_instrument_iv.md, annual table in ANNUAL order.
PRINTED = (
    (1.580, .545, .006, None), (-11.43, 7.94, .156, 13.3),
    (4.86, 2.42, .050, 26.7), (-18.60, 15.36, .232, 1.9),
    (1.05, 11.83, .930, 1.3), (6.23, 11.62, .594, 2.0),
    (2.78, 2.03, .178, None), (1.09, .74, .149, None), (-5.29, 17.12, .759, 2.6),
)


def test_historical_annual_sensitivity(supply_inputs):
    vintage, _ = supply_inputs
    top = pd.read_parquet(vintage / "top50_msa_longitudinal_2015_2025.parquet")
    allocations = []
    for year in top.year.unique():
        boundary = 2018 if year < 2020 else 2020 if year == 2020 else 2024
        name = f"pit__msa__P{year}@Mcensusmsa2023xB{boundary}xC2023.parquet"
        allocations.append(pd.read_parquet(
            builder.DATA_ROOT / "curated/pit" / name, columns=["msa_id", "year", "pit_unsheltered"]
        ))
    keys = ["msa_id", "year"]
    merged = top.merge(pd.concat(allocations), on=keys, suffixes=("", "_raw"),
                       validate="1:1", how="left").sort_values(keys)
    allocated = merged.pit_unsheltered_raw.astype(float)
    np.testing.assert_array_equal(np.floor(allocated), merged.pit_unsheltered)
    merged["shift"] = np.log(allocated / merged.pit_unsheltered.astype(float)).groupby(
        merged.msa_id
    ).diff()
    frame = pd.read_parquet(vintage / "supply_iv/top50_msa_supply_iv_fd.parquet")
    frame = frame.merge(merged[keys + ["shift"]], on=keys, validate="1:1")
    frame[OUTCOME] += frame["shift"]
    for (model, instrument, exposure, end, count), printed in zip(ANNUAL, PRINTED, strict=True):
        term = "bartik_bps" if model == "reduced" else RENT
        controls = ["d_log_pop"] + ([exposure] if exposure else [])
        required = [term, *controls, OUTCOME, instrument or term]
        sample = frame.loc[frame.year <= end].dropna(subset=required)
        assert len(sample) == count
        b, se, df, first = _annual_reference(sample, term, controls, instrument, corrected=False)
        # Two cells are consistent with intermediate rounding to three decimals.
        precision = Decimal(".001" if model == "annual-ols" else ".01")
        displayed = tuple(
            float(Decimal(f"{value:.3f}").quantize(precision, rounding=ROUND_HALF_UP))
            for value in (b, se)
        )
        assert displayed == printed[:2]
        # Allow half a unit at each display step (four decimals then three).
        assert 2 * t.sf(abs(b / se), df) == pytest.approx(printed[2], abs=.00055)
        assert (round(first, 1) if first is not None else None) == printed[3]


def test_annual_supply_cli(supply_inputs, monkeypatch):
    vintage, root = supply_inputs
    source = vintage / "supply_iv/top50_msa_supply_iv_fd.parquet"
    frame = pd.read_parquet(source)
    assert frame.year_gap.eq(1).all()
    expected, checks, analyses, measures = {}, {}, [], set()
    for model, instrument, exposure, end, count in ANNUAL:
        term = "bartik_bps" if model == "reduced" else RENT
        controls = ["d_log_pop"] + ([exposure] if exposure else [])
        required = [OUTCOME, term, *controls] + ([instrument] if instrument else [])
        measures.update(required)
        years = sorted(int(y) for y in frame.year.unique() if y <= end)
        sample = frame.loc[frame.year.isin(years)].dropna(subset=required)
        assert len(sample) == count
        keys = set(zip(sample.msa_id.astype(str), sample.year, strict=True))
        slope, se, df, first = _annual_reference(sample, term, controls, instrument)
        expected[model] = keys, slope, term
        checks[model] = se, df, first
        analysis = {
            "id": model, "input": "panels.panel", "method": "regression",
            "outcome": OUTCOME, "predictors": [term], "controls": controls,
            "fixed_effects": ["year"], "sample": {"require": required, "years": years},
            "inference": {"method": "clustered", "cluster_by": "geo_id"},
        }
        if instrument:
            analysis.update(estimator="2sls", endogenous=[term], instruments=[instrument])
        analyses.append(analysis)
    name = "annual-supply"
    _run_case(
        root, monkeypatch, name=name, frame=frame, parents=[(source, f"hhplab/{source.stem}")],
        measures=sorted(measures), analyses=analyses, expected=expected,
    )
    bundle, = (root / name / "results" / name).iterdir()
    evidence = json.loads((bundle / "results/iv.json").read_text())
    rows = json.loads((bundle / "results/results.json").read_text())["regression_estimates"]
    for model, (se, df, first) in checks.items():
        _, slope, term = expected[model]
        row = next(r for r in rows if r["analysis"] == model and r["term"] == term)
        assert row["df"] == df
        assert row["se"] == pytest.approx(se, rel=1e-8)
        assert row["p"] == pytest.approx(2 * t.sf(abs(slope / se), df), rel=1e-8)
        if first is not None:
            stage = evidence[f"{model}@base"]["first_stage"]
            assert stage["f_statistic"] == pytest.approx(first, rel=1e-8)
