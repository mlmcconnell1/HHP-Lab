"""RecipeV2 parity checks for the retained Vera/HIC correlation study.

The routine test exercises year-scoped Pearson correlation and listwise sample
membership with a small synthetic panel. The opt-in private test replays the
same supported estimands on the retained prepared MSA panel and checks the
retained annual and pooled reference coefficients and sample sizes.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from scipy.stats import pearsonr

from hhplab.recipe.loader import load_recipe
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle

HISTORICAL_VERA_DIR_ENV = "HHPLAB_HISTORICAL_VERA_DIR"
HISTORICAL_VERA_ROOT_ENV = "HHPLAB_HISTORICAL_VERA_OUTPUT_ROOT"
PANEL_ID = "panel"
TOLERANCE = 1e-12

# Reference labels are stable study output labels; values are the prepared
# positive per-capita measures logged before the Pearson correlation.
HIC_CATEGORIES = {
    "Emergency Shelter": "es_per_1000",
    "Transitional Housing": "th_per_1000",
    "Safe Haven": "sh_per_1000",
    "Rapid Re-Housing": "rrh_per_1000",
    "Permanent Supportive Housing": "psh_per_1000",
    "Other Permanent Housing": "oph_per_1000",
    "All HIC beds": "total_beds_per_1000",
}
JAIL_RATE_COLUMN = "jail_per_1000"
ANNUAL_REFERENCE = Path("vera_hic_pit/vera_hic_correlations_by_year.csv")
POOLED_REFERENCE = Path("vera_hic_pit/vera_hic_correlations_pooled.csv")
PREPARED_PANEL = Path("vera_hic_pit/vera_hic_pit_levels.parquet")


def _log_positive(values: pd.Series) -> pd.Series:
    numeric = values.to_numpy(dtype=float, na_value=np.nan)
    logged = np.full(numeric.shape, np.nan, dtype=float)
    positive = np.isfinite(numeric) & (numeric > 0)
    logged[positive] = np.log(numeric[positive])
    return pd.Series(logged, index=values.index)


def _prepared_panel(panel: pd.DataFrame) -> pd.DataFrame:
    result = panel.copy()
    result["log_jail_rate"] = _log_positive(result[JAIL_RATE_COLUMN])
    for column in HIC_CATEGORIES.values():
        result[f"log_{column}"] = _log_positive(result[column])
    return result


def _recipe_data(years: list[int], *, pooled: bool) -> dict[str, object]:
    analyses: list[dict[str, object]] = []
    for category, rate_column in HIC_CATEGORIES.items():
        scope = [None] if pooled else years
        for year in scope:
            analysis_id = f"{list(HIC_CATEGORIES).index(category)}_pooled" if year is None else (
                f"{list(HIC_CATEGORIES).index(category)}_y{year}"
            )
            analyses.append(
                {
                    "id": analysis_id,
                    "method": "correlation",
                    "input": f"panels.{PANEL_ID}",
                    "sample": {} if year is None else {"years": [year]},
                    "columns": [f"log_{rate_column}", "log_jail_rate"],
                    "kind": "pearson",
                }
            )
    title = "Historical Vera jail and HIC correlation parity"
    return {
        "version": 2,
        "id": "historical-vera-hic-correlations",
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


def _run(panel: pd.DataFrame, output_root: Path, years: list[int], *, pooled: bool) -> Path:
    data = _recipe_data(years, pooled=pooled)
    run = run_results(
        load_recipe(data),
        original_recipe_bytes=json.dumps(data, sort_keys=True).encode(),
        outputs_root=output_root,
        panel_frames={PANEL_ID: panel},
        private=True,
    )
    return Path(run["bundle_path"])


def _synthetic_panel() -> pd.DataFrame:
    panel = pd.DataFrame(
        {
            "msa_id": ["A", "B", "C", "D", "A", "B", "C", "D"],
            "year": [2015] * 4 + [2016] * 4,
            JAIL_RATE_COLUMN: [1.0, 2.0, 4.0, 8.0, 1.5, 2.5, 5.0, 10.0],
        }
    )
    for index, column in enumerate(HIC_CATEGORIES.values()):
        panel[column] = [1.0 + index, 2.0 + index, 4.0 + index, 8.0 + index] * 2
    panel.loc[3, "es_per_1000"] = 0.0
    return _prepared_panel(panel)


def test_recipe_correlation_records_year_scope_and_positive_pair_membership(tmp_path) -> None:
    bundle = _run(_synthetic_panel(), tmp_path, [2015, 2016], pooled=False)
    report = verify_bundle(bundle)
    assert report.integrity == report.reproducibility == "pass", report

    samples = pd.read_parquet(bundle / "samples/0_y2015@base.parquet")
    included_keys = set(
        zip(
            samples.loc[samples["included"], "msa_id"].astype(str),
            samples.loc[samples["included"], "year"].astype(int),
            strict=True,
        )
    )
    excluded_keys = set(
        zip(
            samples.loc[~samples["included"], "msa_id"].astype(str),
            samples.loc[~samples["included"], "year"].astype(int),
            strict=True,
        )
    )
    assert included_keys == {("A", 2015), ("B", 2015), ("C", 2015)}
    assert excluded_keys == {
        ("D", 2015),
        ("A", 2016),
        ("B", 2016),
        ("C", 2016),
        ("D", 2016),
    }
    rows = json.loads((bundle / "results/results.json").read_text(encoding="utf-8"))["correlations"]
    row = next(item for item in rows if item["analysis"] == "0_y2015")
    expected = _synthetic_panel().query("year == 2015").dropna(
        subset=["log_es_per_1000", "log_jail_rate"]
    )
    assert row["n"] == 3
    assert row["r"] == pytest.approx(
        expected["log_es_per_1000"].corr(expected["log_jail_rate"]), abs=TOLERANCE, rel=TOLERANCE
    )


def _assert_pair(panel, bundle, analysis_id, category, p_value, year=None):
    x, y = HIC_CATEGORIES[category], JAIL_RATE_COLUMN
    eligible = panel[x].gt(0) & panel[y].gt(0)
    if year is not None:
        eligible &= panel.year.eq(year)
    pair = panel.loc[eligible.fillna(False)]
    sample = pd.read_parquet(bundle / f"samples/{analysis_id}@base.parquet")
    assert not sample.duplicated(["msa_id", "year"]).any()

    def keys(frame):
        return set(zip(frame.msa_id.astype(str), frame.year, strict=True))

    assert keys(sample) == keys(panel)
    assert keys(sample.loc[sample.included]) == keys(pair)
    # Results emits r and n. Independently check the reference's two-sided p.
    check = pearsonr(np.log(pair[x].astype(float)), np.log(pair[y].astype(float)))
    assert check.pvalue == pytest.approx(p_value, abs=TOLERANCE, rel=TOLERANCE)


def test_opt_in_private_historical_vera_hic_correlations() -> None:
    configured = os.environ.get(HISTORICAL_VERA_DIR_ENV)
    if not configured:
        pytest.skip(f"set {HISTORICAL_VERA_DIR_ENV} to run private historical parity")
    configured_root = os.environ.get(HISTORICAL_VERA_ROOT_ENV)
    if not configured_root:
        pytest.skip(f"set {HISTORICAL_VERA_ROOT_ENV} to a fresh private output directory")

    evidence_dir = Path(configured).expanduser().resolve()
    output_root = Path(configured_root).expanduser().resolve()
    panel_path = evidence_dir / PREPARED_PANEL
    annual_path = evidence_dir / ANNUAL_REFERENCE
    pooled_path = evidence_dir / POOLED_REFERENCE
    for path in (panel_path, annual_path, pooled_path):
        assert path.is_file(), f"Missing retained historical input: {path}"
    assert not output_root.exists(), f"Private evidence output already exists: {output_root}"

    panel = _prepared_panel(pd.read_parquet(panel_path))
    annual_reference = pd.read_csv(annual_path)
    pooled_reference = pd.read_csv(pooled_path)
    years = sorted(int(year) for year in annual_reference["year"].unique())
    assert years == [2015, 2016, 2017, 2018, 2019, 2020, 2022, 2023]
    assert len(annual_reference) == 56 and len(pooled_reference) == 7
    assert not annual_reference.duplicated(["category", "year"]).any()
    assert set(pooled_reference.category) == set(HIC_CATEGORIES)
    annual_bundle = _run(panel, output_root / "annual", years, pooled=False)
    pooled_bundle = _run(panel, output_root / "pooled", years, pooled=True)
    for bundle in (annual_bundle, pooled_bundle):
        report = verify_bundle(bundle)
        assert report.integrity == report.reproducibility == "pass", report

    annual_rows = json.loads(
        (annual_bundle / "results/results.json").read_text(encoding="utf-8")
    )["correlations"]
    for reference in annual_reference.itertuples(index=False):
        analysis_id = f"{list(HIC_CATEGORIES).index(reference.category)}_y{reference.year}"
        row = next(item for item in annual_rows if item["analysis"] == analysis_id)
        _assert_pair(panel, annual_bundle, analysis_id, reference.category,
                     reference.p, reference.year)
        assert row["n"] == reference.n
        assert row["r"] == pytest.approx(reference.r, abs=TOLERANCE, rel=TOLERANCE)

    pooled_rows = json.loads(
        (pooled_bundle / "results/results.json").read_text(encoding="utf-8")
    )["correlations"]
    for reference in pooled_reference.itertuples(index=False):
        analysis_id = f"{list(HIC_CATEGORIES).index(reference.category)}_pooled"
        row = next(item for item in pooled_rows if item["analysis"] == analysis_id)
        _assert_pair(panel, pooled_bundle, analysis_id, reference.category, reference.p_log_log)
        assert row["n"] == reference.n
        assert row["r"] == pytest.approx(reference.r_log_log, abs=TOLERANCE, rel=TOLERANCE)
