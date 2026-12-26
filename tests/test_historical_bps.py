"""Synthetic and opt-in historical parity checks for BPS distinctness.

The routine fixture tests the Results correlation and membership contract. The
private historical test runs only when ``HHPLAB_HISTORICAL_BPS_DIR`` points to
an existing retained BPS valuation benchmark output directory.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from hhplab.recipe.loader import load_recipe
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle

HISTORICAL_BPS_DIR_ENV = "HHPLAB_HISTORICAL_BPS_DIR"
HISTORICAL_BPS_OUTPUT_ROOT_ENV = "HHPLAB_HISTORICAL_BPS_OUTPUT_ROOT"
ANALYSIS_ID = "bps_distinctness"
PANEL_ID = "panel"
X_COLUMN = "supply_constraint_bps"
Y_COLUMN = "log_mean_mix_adjusted_value_per_unit_1014"
CORRELATION_ATOL = 1e-12
CORRELATION_RTOL = 1e-12
PREPARED_CROSS_SECTION_YEAR = 2014
PRIVATE_BASELINE_RELATIVE_PATH = Path("bps_valuation_distinctness.parquet")
PRIVATE_SUMMARY_RELATIVE_PATH = Path("bps_valuation_benchmark_summary.json")


def _recipe_data() -> dict[str, object]:
    return {
        "version": 2,
        "id": "historical-bps-distinctness-parity",
        "title": "Historical BPS distinctness parity fixture",
        "authors": ["HHP-Lab test"],
        "universe": {"range": "2010-2014"},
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
        "analyses": [
            {
                "id": ANALYSIS_ID,
                "method": "correlation",
                "input": f"panels.{PANEL_ID}",
                "sample": {},
                "columns": [X_COLUMN, Y_COLUMN],
                "kind": "pearson",
            }
        ],
        "variants": [],
        "findings": [],
        "results": {
            "bundle_dir": "results/{id}/{run_id}",
            "include_panels": [PANEL_ID],
            "report": {"title": "Historical BPS distinctness parity fixture"},
        },
    }


def _synthetic_panel() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "msa_id": ["A", "B", "C", "D"],
            "year": [2014, 2014, 2014, 2014],
            X_COLUMN: [0.0, 1.0, 2.0, 3.0],
            Y_COLUMN: [2.0, 1.0, 4.0, np.nan],
        }
    )


def _run_bundle(panel: pd.DataFrame, outputs_root: Path) -> Path:
    prepared_panel = panel.copy()
    if "year" not in prepared_panel:
        prepared_panel["year"] = PREPARED_CROSS_SECTION_YEAR
    recipe_data = _recipe_data()
    recipe = load_recipe(recipe_data)
    result = run_results(
        recipe,
        original_recipe_bytes=json.dumps(recipe_data, sort_keys=True).encode(),
        outputs_root=outputs_root,
        panel_frames={PANEL_ID: prepared_panel},
        private=True,
    )
    return Path(result["bundle_path"])


def _membership(sample: pd.DataFrame) -> tuple[set[str], set[str]]:
    included = set(sample.loc[sample["included"], "msa_id"].astype(str))
    excluded = set(sample.loc[~sample["included"], "msa_id"].astype(str))
    return included, excluded


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _check_annual_changes(baseline_dir: Path, output_root: Path, summary: dict) -> dict:
    source = baseline_dir / "bps_valuation_ppi_benchmark.parquet"
    panel = pd.read_parquet(source).assign(series="US")
    assert panel.year.is_unique
    first, last = summary["benchmark_year_range"]
    assert set(panel.year) == set(range(first, last + 1))
    data = _recipe_data()
    data["id"] = "bps-annual-changes"
    data["title"] = data["results"]["report"]["title"] = "Annual BPS and PPI changes"
    data["universe"]["range"] = f"{first}-{last}"
    data["targets"][0]["geometry"] = {"type": "national"}
    data["panels"][PANEL_ID]["geo_key"] = "series"
    data["analyses"][0].update(
        id="annual", columns=["d_log_bps_index", "d_log_ppi_index"]
    )
    run = run_results(
        load_recipe(data),
        original_recipe_bytes=json.dumps(data, sort_keys=True).encode(),
        outputs_root=output_root,
        panel_frames={PANEL_ID: panel},
        private=True,
    )
    bundle = Path(run["bundle_path"])
    report = verify_bundle(bundle)
    assert report.integrity == report.reproducibility == "pass", report
    sample = pd.read_parquet(bundle / "samples/annual@base.parquet")
    assert set(sample.loc[sample.included, "year"]) == set(range(first + 1, last + 1))
    assert sample.loc[~sample.included, "year"].tolist() == [first]
    tables = json.loads((bundle / "results/results.json").read_text())
    (row,) = tables["correlations"]
    assert row["n"] == summary["annual_log_change_rows"] == last - first
    assert row["r"] == pytest.approx(
        summary["annual_log_change_correlation"], abs=CORRELATION_ATOL, rel=CORRELATION_RTOL
    )
    return {
        "input_sha256": _sha256(source),
        "manifest_sha256": _sha256(bundle / "manifest.json"),
        "sample_sha256": _sha256(bundle / "samples/annual@base.parquet"),
        "n": row["n"],
        "r": row["r"],
        "reference_r": summary["annual_log_change_correlation"],
    }


def test_synthetic_bps_correlation_records_exact_membership_and_replays(tmp_path: Path) -> None:
    panel = _synthetic_panel()
    bundle = _run_bundle(panel, tmp_path / "results")

    report = verify_bundle(bundle)

    assert report.integrity == "pass"
    assert report.reproducibility == "pass", report
    sample = pd.read_parquet(bundle / f"samples/{ANALYSIS_ID}@base.parquet")
    included, excluded = _membership(sample)
    assert included == {"A", "B", "C"}
    assert excluded == {"D"}
    result = json.loads((bundle / "results/results.json").read_text(encoding="utf-8"))[
        "correlations"
    ][0]
    expected = panel.dropna(subset=[X_COLUMN, Y_COLUMN])
    assert result["n"] == len(expected)
    assert result["r"] == pytest.approx(
        expected[X_COLUMN].corr(expected[Y_COLUMN]),
        abs=CORRELATION_ATOL,
        rel=CORRELATION_RTOL,
    )


def test_opt_in_private_historical_bps_distinctness_comparison() -> None:
    configured = os.environ.get(HISTORICAL_BPS_DIR_ENV)
    if not configured:
        pytest.skip(f"set {HISTORICAL_BPS_DIR_ENV} to run the private historical comparison")
    configured_output_root = os.environ.get(HISTORICAL_BPS_OUTPUT_ROOT_ENV)
    if not configured_output_root:
        pytest.skip(
            f"set {HISTORICAL_BPS_OUTPUT_ROOT_ENV} to a fresh private output directory"
        )

    baseline_dir = Path(configured).expanduser().resolve()
    output_root = Path(configured_output_root).expanduser().resolve()
    baseline_path = baseline_dir / PRIVATE_BASELINE_RELATIVE_PATH
    summary_path = baseline_dir / PRIVATE_SUMMARY_RELATIVE_PATH
    assert baseline_path.is_file(), f"Missing retained baseline input: {baseline_path}"
    assert summary_path.is_file(), f"Missing retained baseline summary: {summary_path}"
    assert not output_root.exists(), f"Private evidence output already exists: {output_root}"
    panel = pd.read_parquet(baseline_path)
    summary = json.loads(summary_path.read_text(encoding="utf-8"))

    bundle = _run_bundle(panel, output_root)
    report = verify_bundle(bundle)

    assert report.integrity == "pass"
    assert report.reproducibility == "pass", report
    sample_path = bundle / f"samples/{ANALYSIS_ID}@base.parquet"
    sample = pd.read_parquet(sample_path)
    included, excluded = _membership(sample)
    finite_expected = panel[X_COLUMN].notna() & panel[Y_COLUMN].notna()
    expected_included = set(panel.loc[finite_expected, "msa_id"].astype(str))
    expected_excluded = set(panel.loc[~finite_expected, "msa_id"].astype(str))
    assert included == expected_included
    assert excluded == expected_excluded

    correlation = json.loads((bundle / "results/results.json").read_text(encoding="utf-8"))[
        "correlations"
    ][0]
    assert correlation["n"] == summary["distinctness_msa_count"] == len(expected_included)
    assert correlation["r"] == pytest.approx(
        summary["distinctness_correlation"],
        abs=CORRELATION_ATOL,
        rel=CORRELATION_RTOL,
    )

    included_digest = hashlib.sha256(
        ("\n".join(sorted(included)) + "\n").encode("utf-8")
    ).hexdigest()
    excluded_digest = hashlib.sha256(
        ("\n".join(sorted(excluded)) + "\n").encode("utf-8")
    ).hexdigest()
    evidence = {
        "annual_changes": _check_annual_changes(baseline_dir, output_root, summary),
        "comparison": "historical_bps_distinctness_prepared_correlation",
        "baseline_directory_env": HISTORICAL_BPS_DIR_ENV,
        "evidence_output_root_env": HISTORICAL_BPS_OUTPUT_ROOT_ENV,
        "input_sha256": {
            PRIVATE_BASELINE_RELATIVE_PATH.name: _sha256(baseline_path),
            PRIVATE_SUMMARY_RELATIVE_PATH.name: _sha256(summary_path),
        },
        "bundle_manifest_sha256": _sha256(bundle / "manifest.json"),
        "bundle_result_sha256": _sha256(bundle / "results/results.json"),
        "analysis_key": f"{ANALYSIS_ID}@base",
        "method": "pearson",
        "included_count": len(included),
        "included_key_sha256": included_digest,
        "excluded_count": len(excluded),
        "excluded_key_sha256": excluded_digest,
        "n": int(correlation["n"]),
        "r": float(correlation["r"]),
        "reference_n": int(summary["distinctness_msa_count"]),
        "reference_r": float(summary["distinctness_correlation"]),
        "reproducibility": report.reproducibility,
        "tolerance": {"atol": CORRELATION_ATOL, "rtol": CORRELATION_RTOL},
    }
    (output_root / "historical-comparison-evidence.json").write_text(
        json.dumps(evidence, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
