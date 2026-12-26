"""Opt-in RecipeV2 parity checks for retained partial correlations.

The historical partial estimates are Pearson correlations of log-rate residuals
after regressing each side on log population. Results validates the correlation
and exact sample membership; p-values are checked independently because native
Results correlation output does not expose p-values or residual degrees of freedom.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from scipy.stats import t as student_t

from hhplab.recipe.loader import load_recipe
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle

EVIDENCE_DIR_ENV = "HHPLAB_HISTORICAL_PARTIAL_DIR"
OUTPUT_ROOT_ENV = "HHPLAB_HISTORICAL_PARTIAL_OUTPUT_ROOT"
PANEL_ID = "panel"
TOLERANCE = 1e-12
MIN_OVERDOSE_COVERAGE = 0.8
P_THRESHOLD = 0.05
CATEGORIES = {
    "Emergency Shelter": "es",
    "Transitional Housing": "th",
    "Safe Haven": "sh",
    "Rapid Re-Housing": "rrh",
    "Permanent Supportive Housing": "psh",
    "Other Permanent Housing": "oph",
    "All HIC beds": "total_beds",
}
OVERDOSE_DIR = Path("overdose_lag")
VERA_DIR = Path("vera_hic_pit")


def _recipe_data(analyses: list[dict[str, object]], years: list[int]) -> dict[str, object]:
    title = "Historical overdose and Vera population partial correlations"
    return {
        "version": 2,
        "id": "historical-overdose-vera-partial-correlations",
        "title": title,
        "authors": ["HHP-Lab test"],
        "universe": {"range": f"{min(years)}-{max(years)}"},
        "targets": [{"id": "target", "geometry": {"type": "msa", "vintage": 2023}}],
        "datasets": {},
        "pipelines": [{"id": "build", "target": "target", "steps": []}],
        "panels": {
            PANEL_ID: {
                "ref": {"pipeline": "build", "output": "panel"},
                "geo_key": "msa_id",
                "time_key": "year",
            }
        },
        "analyses": analyses,
        "variants": [],
        "findings": [],
        "results": {
            "bundle_dir": "results/{id}/{run_id}",
            "include_panels": [PANEL_ID],
            "report": {"title": title},
        },
    }


def _run(panel: pd.DataFrame, output_root: Path, analyses: list[dict[str, object]]) -> Path:
    years = sorted(int(year) for year in panel["year"].dropna().unique())
    data = _recipe_data(analyses, years)
    result = run_results(
        load_recipe(data),
        original_recipe_bytes=json.dumps(data, sort_keys=True).encode(),
        outputs_root=output_root,
        panel_frames={PANEL_ID: panel},
        private=True,
    )
    return Path(result["bundle_path"])


def _residual_pair(
    frame: pd.DataFrame, x_column: str, y_column: str, *, prefix: str
) -> tuple[pd.DataFrame, str, str]:
    """Return pairwise complete positive log rates residualized on log population."""
    subset = frame.dropna(subset=[x_column, y_column, "log_pop"]).copy()
    subset = subset[(subset[x_column] > 0) & (subset[y_column] > 0)]
    log_x = np.log(subset[x_column].to_numpy(dtype=float))
    log_y = np.log(subset[y_column].to_numpy(dtype=float))
    design = np.column_stack([np.ones(len(subset)), subset["log_pop"].to_numpy(dtype=float)])
    x_coefficients, *_ = np.linalg.lstsq(design, log_x, rcond=None)
    y_coefficients, *_ = np.linalg.lstsq(design, log_y, rcond=None)
    x_resid_column = f"{prefix}_x_resid"
    y_resid_column = f"{prefix}_y_resid"
    subset[x_resid_column] = log_x - design @ x_coefficients
    subset[y_resid_column] = log_y - design @ y_coefficients
    return subset, x_resid_column, y_resid_column


def _analysis(
    analysis_id: str, x_column: str, y_column: str, *, year: int | None = None
) -> dict[str, object]:
    return {
        "id": analysis_id,
        "method": "correlation",
        "input": f"panels.{PANEL_ID}",
        "sample": {} if year is None else {"years": [year]},
        "columns": [x_column, y_column],
        "kind": "pearson",
    }


def _row(rows: list[dict[str, object]], analysis_id: str) -> dict[str, object]:
    return next(item for item in rows if item["analysis"] == analysis_id)


def _verify_exact_membership(
    bundle: Path, analysis_id: str, expected: pd.DataFrame
) -> None:
    sample = pd.read_parquet(bundle / f"samples/{analysis_id}@base.parquet")
    keys = ["msa_id", "year"]
    actual = set(
        zip(
            sample.loc[sample["included"], "msa_id"].astype(str),
            sample.loc[sample["included"], "year"].astype(int),
            strict=True,
        )
    )
    expected_keys = set(
        zip(expected["msa_id"].astype(str), expected["year"].astype(int), strict=True)
    )
    assert actual == expected_keys, f"{analysis_id}: exact (msa_id, year) membership differs"
    assert sample[keys].duplicated().sum() == 0


def _p_from_r(r: float, n: int, *, residualized: bool) -> float:
    degrees_of_freedom = n - (3 if residualized else 2)
    assert degrees_of_freedom > 0
    statistic = abs(r) * np.sqrt(degrees_of_freedom / max(1e-300, 1.0 - r * r))
    return float(2.0 * student_t.sf(statistic, degrees_of_freedom))


@pytest.mark.parametrize(
    ("values", "reason", "count"),
    [
        ([2.0, 2.0, 2.0], "constant_input", 3),
        ([np.nan, np.nan, np.nan], "no_valid_observations", 0),
    ],
    ids=["constant", "all-missing"],
)
def test_undefined_year_has_no_correlation(tmp_path, values, reason, count):
    frame = pd.DataFrame({
        "msa_id": ["A", "B", "C"], "year": 2020,
        "x": values, "y": [1.0, 2.0, 4.0],
    })
    bundle = _run(frame, tmp_path, [_analysis("screen", "x", "y", year=2020)])
    report = verify_bundle(bundle)
    assert report.integrity == report.reproducibility == "pass", report
    rows = json.loads((bundle / "results/results.json").read_text())["correlations"]
    row = _row(rows, "screen")
    assert row["r"] is None and row["n"] == count
    assert row["status"] == "not_evaluated" and row["reason"] == reason


def test_opt_in_private_historical_overdose_vera_partial_correlations() -> None:
    configured = os.environ.get(EVIDENCE_DIR_ENV)
    if not configured:
        pytest.skip(f"set {EVIDENCE_DIR_ENV} to the retained private evidence directory")
    configured_output = os.environ.get(OUTPUT_ROOT_ENV)
    if not configured_output:
        pytest.skip(f"set {OUTPUT_ROOT_ENV} to a fresh private output directory")

    evidence_dir = Path(configured).expanduser().resolve()
    output_root = Path(configured_output).expanduser().resolve()
    overdose_path = evidence_dir / OVERDOSE_DIR / "overdose_lag_levels.parquet"
    overdose_annual_path = evidence_dir / OVERDOSE_DIR / "hic_category_correlations_by_year.csv"
    overdose_pooled_path = evidence_dir / OVERDOSE_DIR / "hic_category_correlations_pooled.csv"
    vera_path = evidence_dir / VERA_DIR / "vera_hic_pit_levels.parquet"
    vera_pooled_path = evidence_dir / VERA_DIR / "vera_hic_correlations_pooled.csv"
    input_paths = (
        overdose_path,
        overdose_annual_path,
        overdose_pooled_path,
        vera_path,
        vera_pooled_path,
    )
    for path in input_paths:
        assert path.is_file(), f"Missing retained historical input: {path}"
    assert not output_root.exists(), f"Private evidence output already exists: {output_root}"

    overdose = pd.read_parquet(overdose_path)
    overdose = overdose[overdose["overdose_coverage_ratio"] >= MIN_OVERDOSE_COVERAGE].copy()
    overdose_annual_reference = pd.read_csv(overdose_annual_path)
    overdose_pooled_reference = pd.read_csv(overdose_pooled_path)
    vera = pd.read_parquet(vera_path)
    vera_pooled_reference = pd.read_csv(vera_pooled_path)
    for reference in (vera_pooled_reference, overdose_pooled_reference):
        assert len(reference) == 7 and set(reference.category) == set(CATEGORIES)
    assert len(overdose_annual_reference) == 35
    assert not overdose_annual_reference.duplicated(["category", "year"]).any()

    overdose_panel = overdose[["msa_id", "year"]].copy()
    overdose_analyses: list[dict[str, object]] = []
    overdose_pairs: dict[str, pd.DataFrame] = {}
    for category, code in CATEGORIES.items():
        x_rate, y_rate = f"{code}_per_1000", "overdose_per_1000"
        pair, x_resid, y_resid = _residual_pair(overdose, x_rate, y_rate, prefix=f"od_{code}")
        for column in (x_rate, y_rate, x_resid, y_resid):
            overdose_panel[column] = np.nan
            overdose_panel.loc[pair.index, column] = (
                np.log(pair[column]) if column in (x_rate, y_rate) else pair[column]
            )
        pooled_raw_id = f"od_{code}_pooled_raw"
        pooled_partial_id = f"od_{code}_pooled_partial"
        overdose_analyses.extend(
            [
                _analysis(pooled_raw_id, x_rate, y_rate),
                _analysis(pooled_partial_id, x_resid, y_resid),
            ]
        )
        overdose_pairs[pooled_raw_id] = pair
        overdose_pairs[pooled_partial_id] = pair
        annual_references = overdose_annual_reference[
            overdose_annual_reference["category"] == category
        ]
        for reference in annual_references.itertuples(index=False):
            year = int(reference.year)
            annual_pair = pair[pair["year"] == year]
            analysis_id = f"od_{code}_y{year}"
            overdose_analyses.append(_analysis(analysis_id, x_rate, y_rate, year=year))
            overdose_pairs[analysis_id] = annual_pair

    vera_panel = vera[["msa_id", "year"]].copy()
    vera_analyses: list[dict[str, object]] = []
    vera_pairs: dict[str, pd.DataFrame] = {}
    for code in CATEGORIES.values():
        pair, x_resid, y_resid = _residual_pair(
            vera, f"{code}_per_1000", "jail_per_1000", prefix=f"vera_{code}"
        )
        vera_panel[x_resid] = np.nan
        vera_panel[y_resid] = np.nan
        vera_panel.loc[pair.index, x_resid] = pair[x_resid]
        vera_panel.loc[pair.index, y_resid] = pair[y_resid]
        analysis_id = f"vera_{code}_pooled_partial"
        vera_analyses.append(_analysis(analysis_id, x_resid, y_resid))
        vera_pairs[analysis_id] = pair

    overdose_bundle = _run(overdose_panel, output_root / "overdose", overdose_analyses)
    vera_bundle = _run(vera_panel, output_root / "vera", vera_analyses)
    for bundle in (overdose_bundle, vera_bundle):
        report = verify_bundle(bundle)
        assert report.integrity == report.reproducibility == "pass", report
    overdose_rows = json.loads(
        (overdose_bundle / "results/results.json").read_text()
    )["correlations"]
    vera_rows = json.loads((vera_bundle / "results/results.json").read_text())["correlations"]

    threshold_rows: list[dict[str, object]] = []
    for reference in overdose_annual_reference.itertuples(index=False):
        code = next(code for category, code in CATEGORIES.items() if category == reference.category)
        analysis_id = f"od_{code}_y{int(reference.year)}"
        row = _row(overdose_rows, analysis_id)
        expected = overdose_pairs[analysis_id]
        _verify_exact_membership(overdose_bundle, analysis_id, expected)
        assert row["n"] == int(reference.n)
        assert row["r"] == pytest.approx(float(reference.r), abs=TOLERANCE, rel=TOLERANCE)
        assert _p_from_r(row["r"], row["n"], residualized=False) == pytest.approx(
            reference.p, abs=TOLERANCE
        )

    for reference in overdose_pooled_reference.itertuples(index=False):
        code = next(code for category, code in CATEGORIES.items() if category == reference.category)
        expected_correlations = (
            ("raw", reference.r_log_log),
            ("partial", reference.r_partial_pop),
        )
        for suffix, expected_r in expected_correlations:
            analysis_id = f"od_{code}_pooled_{suffix}"
            row = _row(overdose_rows, analysis_id)
            expected = overdose_pairs[analysis_id]
            _verify_exact_membership(overdose_bundle, analysis_id, expected)
            assert row["n"] == int(reference.n)
            assert row["r"] == pytest.approx(float(expected_r), abs=TOLERANCE, rel=TOLERANCE)
            if suffix == "partial":
                legacy_p = _p_from_r(float(row["r"]), int(row["n"]), residualized=False)
                assert legacy_p == pytest.approx(reference.p_partial_pop, abs=TOLERANCE)
                correct_p = _p_from_r(float(row["r"]), int(row["n"]), residualized=True)
                threshold_rows.append({"study": "overdose", "category": reference.category,
                                       "legacy_p": legacy_p, "correct_residual_df_p": correct_p})
            else:
                assert _p_from_r(row["r"], row["n"], residualized=False) == pytest.approx(
                    reference.p_log_log, abs=TOLERANCE
                )

    for reference in vera_pooled_reference.itertuples(index=False):
        code = next(code for category, code in CATEGORIES.items() if category == reference.category)
        analysis_id = f"vera_{code}_pooled_partial"
        row = _row(vera_rows, analysis_id)
        expected = vera_pairs[analysis_id]
        _verify_exact_membership(vera_bundle, analysis_id, expected)
        assert row["n"] == int(reference.n)
        assert row["r"] == pytest.approx(
            float(reference.r_partial_pop), abs=TOLERANCE, rel=TOLERANCE
        )
        legacy_p = _p_from_r(float(row["r"]), int(row["n"]), residualized=False)
        assert legacy_p == pytest.approx(reference.p_partial_pop, abs=TOLERANCE)
        correct_p = _p_from_r(float(row["r"]), int(row["n"]), residualized=True)
        threshold_rows.append({"study": "vera", "category": reference.category,
                               "legacy_p": legacy_p, "correct_residual_df_p": correct_p})

    threshold_summary = {
        "threshold": P_THRESHOLD,
        "partial_correlations_checked": len(threshold_rows),
        "legacy_significant": sum(row["legacy_p"] < P_THRESHOLD for row in threshold_rows),
        "correct_residual_df_significant": sum(
            row["correct_residual_df_p"] < P_THRESHOLD for row in threshold_rows
        ),
        "classification_changes": sum(
            (row["legacy_p"] < P_THRESHOLD) != (row["correct_residual_df_p"] < P_THRESHOLD)
            for row in threshold_rows
        ),
        "p_value_method": (
            "independent two-sided t approximation; df=n-2 legacy, "
            "df=n-3 after one population control"
        ),
        "native_results_p_values": False,
        "rows": threshold_rows,
    }
    assert threshold_summary["partial_correlations_checked"] == 14
    assert threshold_summary["legacy_significant"] == 11
    assert threshold_summary["classification_changes"] == 0
    (output_root / "partial-correlation-threshold-summary.json").write_text(
        json.dumps(threshold_summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
