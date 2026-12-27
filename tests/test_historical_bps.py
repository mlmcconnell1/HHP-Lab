"""Synthetic and opt-in historical parity checks for BPS benchmark outputs.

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
import yaml
from typer.testing import CliRunner

from hhplab.cli.results import results_app
from hhplab.recipe.loader import load_recipe
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle
from hhplab.results.workflows import build_bps_valuation_benchmark as benchmark
from hhplab.results.workflows._paths import write_result_parquet

HISTORICAL_BPS_DIR_ENV = "HHPLAB_HISTORICAL_BPS_DIR"
HISTORICAL_BPS_OUTPUT_ROOT_ENV = "HHPLAB_HISTORICAL_BPS_OUTPUT_ROOT"
HISTORICAL_BPS_MANIFEST_ENV = "HHPLAB_HISTORICAL_BPS_MANIFEST"
ANALYSIS_ID = "bps_distinctness"
PANEL_ID = "panel"
X_COLUMN = "supply_constraint_bps"
Y_COLUMN = "log_mean_mix_adjusted_value_per_unit_1014"
CORRELATION_ATOL = 1e-12
CORRELATION_RTOL = 1e-12
PREPARED_CROSS_SECTION_YEAR = 2014
PRIVATE_BASELINE_RELATIVE_PATH = Path("bps_valuation_distinctness.parquet")
PRIVATE_SUMMARY_RELATIVE_PATH = Path("bps_valuation_benchmark_summary.json")
PRIVATE_PPI_RELATIVE_PATH = Path("bps_valuation_ppi_benchmark.parquet")
PRIVATE_MANIFEST_PATH = Path.home() / "HHP-Output/historical-baseline-bps-20261226/manifest.json"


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


def _cli(*args: str) -> dict:
    result = CliRunner().invoke(results_app, [*args, "--json"])
    assert result.exit_code == 0, (result.output, result.exception)
    return json.loads(result.stdout)


def _run_locked_benchmark_cli(
    baseline_dir: Path, output_root: Path, summary: dict, manifest: dict
) -> dict:
    """Replay both retained benchmark correlations with bound prepared inputs."""
    assert not output_root.exists(), f"Private CLI output already exists: {output_root}"
    inputs = output_root / "inputs"
    inputs.mkdir(parents=True)
    msa_definitions = Path("data/curated/msa/msa_definitions__census_msa_2023.parquet")
    copied_definitions = inputs / "msa_definitions.parquet"
    copied_definitions.write_bytes(msa_definitions.read_bytes())

    ppi_source = baseline_dir / PRIVATE_PPI_RELATIVE_PATH
    distinctness_source = baseline_dir / PRIVATE_BASELINE_RELATIVE_PATH
    ppi = pd.read_parquet(ppi_source)
    ppi["series"] = "US"
    distinctness = pd.read_parquet(distinctness_source)
    distinctness["year"] = PREPARED_CROSS_SECTION_YEAR
    prepared_sources = {
        "annual": (ppi, ppi_source, "inputs/annual.parquet", "bps-ppi-benchmark"),
        "distinctness": (
            distinctness,
            distinctness_source,
            "inputs/distinctness.parquet",
            "bps-distinctness",
        ),
    }
    datasets: dict[str, dict] = {}
    for key, (frame, parent, relative_path, source_id) in prepared_sources.items():
        parent_relative = f"inputs/{key}.parent.parquet"
        parent_path = inputs / f"{key}.parent.parquet"
        parent_path.write_bytes(parent.read_bytes())
        columns = (
            ["d_log_bps_index", "d_log_ppi_index"] if key == "annual" else [X_COLUMN, Y_COLUMN]
        )
        metadata = {
            "preparation": "bps-period-end/v1"
            if key == "distinctness"
            else "bps-annual-changes/v1",
            "parents": [
                {
                    "path": parent_relative,
                    "sha256": _sha256(parent_path),
                    "source_id": f"hhplab/{source_id}",
                }
            ],
            "source_lineage": {column: [f"hhplab/{source_id}"] for column in columns},
        }
        prepared_path = output_root / relative_path
        write_result_parquet(
            frame,
            prepared_path,
            extra={"prepared_panel": metadata},
        )
        metadata["sha256"] = _sha256(prepared_path)
        geometry = (
            {"type": "national"}
            if key == "annual" else {"type": "msa", "source": "census_msa_2023"}
        )
        datasets[key] = {
            "provider": "hhplab",
            "product": "prepared_panel",
            "version": 1,
            "native_geometry": geometry,
            "geo_column": "series" if key == "annual" else "msa_id",
            "year_column": "year",
            "path": relative_path,
            "years": {"years": list(range(2000, 2025))}
            if key == "annual"
            else {"years": [PREPARED_CROSS_SECTION_YEAR]},
            "params": metadata,
        }
    (output_root / "data/curated/msa").mkdir(parents=True)
    (output_root / msa_definitions).write_bytes(copied_definitions.read_bytes())
    previous_cwd = Path.cwd()
    previous_output = os.environ.get("HHPLAB_OUTPUT_ROOT")
    correlations: dict[str, dict] = {}
    run_records: list[dict] = []
    try:
        os.chdir(output_root)
        os.environ["HHPLAB_OUTPUT_ROOT"] = str(output_root)
        for key, analysis_id, measures, years in (
            (
                "annual",
                "annual_log_changes",
                ["d_log_bps_index", "d_log_ppi_index"],
                list(range(2000, 2025)),
            ),
            (
                "distinctness",
                ANALYSIS_ID,
                [X_COLUMN, Y_COLUMN],
                [PREPARED_CROSS_SECTION_YEAR],
            ),
        ):
            one_dataset = {key: datasets[key]}
            target_geometry = datasets[key]["native_geometry"]
            pipeline_id = "build"
            panel_id = "panel"
            recipe_data = {
                "version": 2,
                "id": f"bps-{key}-locked-replay",
                "title": "BPS valuation benchmark locked replay",
                "authors": ["HHP-Lab test"],
                "universe": {"years": years},
                "targets": [{"id": "target", "geometry": target_geometry, "outputs": ["panel"]}],
                "datasets": one_dataset,
                "pipelines": [
                    {
                        "id": pipeline_id,
                        "target": "target",
                        "steps": [
                            {
                                "resample": {
                                    "dataset": key,
                                    "to_geometry": target_geometry,
                                    "method": "identity",
                                    "measures": measures,
                                }
                            },
                            {"join": {"datasets": [key], "join_on": ["geo_id", "year"]}},
                        ],
                    }
                ],
                "panels": {
                    panel_id: {
                        "ref": {"pipeline": pipeline_id, "output": "panel"},
                        "geo_key": "geo_id",
                        "time_key": "year",
                    }
                },
                "analyses": [
                    {
                        "id": analysis_id,
                        "method": "correlation",
                        "input": f"panels.{panel_id}",
                        "sample": {},
                        "columns": measures,
                        "kind": "pearson",
                    }
                ],
                "variants": [],
                "findings": [],
                "results": {
                    "bundle_dir": "results/{id}/{run_id}",
                    "include_panels": [panel_id],
                    "report": {"title": "BPS valuation benchmark locked replay"},
                },
            }
            recipe = output_root / f"{key}.yaml"
            recipe.write_text(yaml.safe_dump(recipe_data, sort_keys=False), encoding="utf-8")
            _cli("check", "--recipe", str(recipe))
            _cli("lock", "--recipe", str(recipe))
            run = _cli("run", "--private", "--recipe", str(recipe))
            assert run["statuses"]["execution_status"] == "complete", run
            assert run["lock_status"]["status"] == "matched", run
            bundle = Path(run["bundle_path"])
            verified = _cli("verify", str(bundle))
            assert verified["integrity"] == verified["reproducibility"] == "pass", verified
            permissions = json.loads((bundle / "permissions.json").read_text())["sources"]
            source_id = f"hhplab/{'bps-ppi-benchmark' if key == 'annual' else 'bps-distinctness'}"
            assert source_id in permissions
            tables = json.loads((bundle / "results/results.json").read_text())
            row = tables["correlations"][0]
            sample = pd.read_parquet(bundle / f"samples/{analysis_id}@base.parquet")
            included = sample.loc[sample["included"]]
            if key == "annual":
                assert set(included["geo_id"]) == {"US"}
                assert set(included["year"].astype(int)) == set(range(2001, 2025))
                assert len(included) == 24
            else:
                assert set(included["geo_id"].astype(str)) == set(
                    distinctness.loc[
                        distinctness[X_COLUMN].notna() & distinctness[Y_COLUMN].notna(), "msa_id"
                    ].astype(str)
                )
                assert len(included) == summary["distinctness_msa_count"]
            correlations[key] = row
            run_records.append(
                {
                    "lock_status": run["lock_status"]["status"],
                    "manifest_sha256": _sha256(bundle / "manifest.json"),
                    "permissions_sources": sorted(permissions),
                }
            )
    finally:
        os.chdir(previous_cwd)
        if previous_output is None:
            os.environ.pop("HHPLAB_OUTPUT_ROOT", None)
        else:
            os.environ["HHPLAB_OUTPUT_ROOT"] = previous_output

    annual = correlations["annual"]
    cross = correlations["distinctness"]
    assert annual["n"] == summary["annual_log_change_rows"] == 24
    assert annual["r"] == pytest.approx(
        summary["annual_log_change_correlation"], abs=CORRELATION_ATOL, rel=CORRELATION_RTOL
    )
    assert cross["n"] == summary["distinctness_msa_count"] == 316
    assert cross["r"] == pytest.approx(
        summary["distinctness_correlation"], abs=CORRELATION_ATOL, rel=CORRELATION_RTOL
    )
    assert manifest["expected_claims"]["msa_panel_rows"] == 9675
    assert manifest["expected_claims"]["msa_panel_non_null_mix_adjusted_rows"] == 6642
    assert manifest["expected_claims"]["lowest_year_non_null_share"] == {
        "year": 2011, "share": pytest.approx(0.5503875968992248, abs=1e-15)
    }
    return {
        "runs": run_records,
        "annual_n": annual["n"],
        "annual_r": annual["r"],
        "distinctness_n": cross["n"],
        "distinctness_r": cross["r"],
    }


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
    data["analyses"][0].update(id="annual", columns=["d_log_bps_index", "d_log_ppi_index"])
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


def test_opt_in_private_historical_bps_distinctness_comparison(monkeypatch) -> None:
    configured = os.environ.get(HISTORICAL_BPS_DIR_ENV)
    if not configured:
        pytest.skip(f"set {HISTORICAL_BPS_DIR_ENV} to run the private historical comparison")
    configured_output_root = os.environ.get(HISTORICAL_BPS_OUTPUT_ROOT_ENV)
    if not configured_output_root:
        pytest.skip(f"set {HISTORICAL_BPS_OUTPUT_ROOT_ENV} to a fresh private output directory")

    baseline_dir = Path(configured).expanduser().resolve()
    output_root = Path(configured_output_root).expanduser().resolve()
    baseline_path = baseline_dir / PRIVATE_BASELINE_RELATIVE_PATH
    summary_path = baseline_dir / PRIVATE_SUMMARY_RELATIVE_PATH
    assert baseline_path.is_file(), f"Missing retained baseline input: {baseline_path}"
    assert summary_path.is_file(), f"Missing retained baseline summary: {summary_path}"
    assert not output_root.exists(), f"Private evidence output already exists: {output_root}"
    panel = pd.read_parquet(baseline_path)
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    manifest_path = (
        Path(os.environ.get(HISTORICAL_BPS_MANIFEST_ENV, str(PRIVATE_MANIFEST_PATH)))
        .expanduser()
        .resolve()
    )
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    expected_artifacts = manifest["output_sha256"]
    for relative in (
        "run-1/bps_valuation_benchmark/bps_valuation_benchmark_summary.json",
        "run-1/bps_valuation_benchmark/bps_valuation_distinctness.csv",
        "run-1/bps_valuation_benchmark/bps_valuation_distinctness.parquet",
        "run-1/bps_valuation_benchmark/bps_valuation_ppi_benchmark.csv",
        "run-1/bps_valuation_benchmark/bps_valuation_ppi_benchmark.parquet",
    ):
        artifact = manifest_path.parent / relative
        assert _sha256(artifact) == expected_artifacts[relative], artifact
    for retained_input in manifest["inputs"]:
        source_path = Path(retained_input["path"])
        expected_sha256 = retained_input.get("sha256")
        if (
            source_path.as_posix() == "hhplab/results/workflows/build_bps_valuation_benchmark.py"
            and expected_sha256 == "recorded by code revision; not a data input"
        ):
            continue
        if source_path.as_posix() == "embedded BLS PPI series WPUSI012011 in the workflow module":
            assert retained_input["vintage"] == (
                "Annual averages documented as fetched 2026-07-09, 2000–2024"
            )
            continue
        assert isinstance(expected_sha256, str) and len(expected_sha256) == 64, retained_input
        assert _sha256(source_path) == expected_sha256, source_path
    for diagnostic in ("msa_panel_rows", "msa_panel_non_null_mix_adjusted_rows"):
        assert summary[diagnostic] == manifest["expected_claims"][diagnostic]
    assert summary["msa_nan_rate_log_units_correlation"] == pytest.approx(-0.5668129442981906)
    assert summary["msa_panel_mix_adjusted_non_null_share"] == pytest.approx(
        manifest["expected_claims"]["msa_panel_mix_adjusted_non_null_share"], abs=1e-9
    )
    assert summary["msa_panel_mix_adjusted_non_null_share"] == pytest.approx(
        summary["msa_panel_non_null_mix_adjusted_rows"] / summary["msa_panel_rows"],
        abs=1e-15,
    )
    assert (
        summary["lowest_year_non_null_share"]
        == manifest["expected_claims"]["lowest_year_non_null_share"]
    )

    bundle = _run_bundle(panel, output_root)
    # Validate the retained preparation before attributing either correlation.
    rebuilt = output_root / "rebuild"
    monkeypatch.setattr(benchmark, "OUT", rebuilt)
    county, msa = manifest["inputs"][:2]
    benchmark.run_benchmark(bps_county_path=county["path"], bps_msa_panel_path=msa["path"])
    for retained in (baseline_path, baseline_dir / PRIVATE_PPI_RELATIVE_PATH):
        pd.testing.assert_frame_equal(
            pd.read_parquet(rebuilt / retained.name), pd.read_parquet(retained), check_exact=True
        )
        csv = retained.with_suffix(".csv")
        assert _sha256(rebuilt / csv.name) == _sha256(csv)
    assert json.loads((rebuilt / summary_path.name).read_text()) == summary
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
        "locked_cli": _run_locked_benchmark_cli(
            baseline_dir, output_root / "locked-cli", summary, manifest
        ),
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
        "manifest_sha256": _sha256(manifest_path),
        "coverage_diagnostics": {
            "msa_panel_rows": int(summary["msa_panel_rows"]),
            "non_null_rows": int(summary["msa_panel_non_null_mix_adjusted_rows"]),
            "non_null_share": float(summary["msa_panel_mix_adjusted_non_null_share"]),
            "lowest_year_non_null_share": summary["lowest_year_non_null_share"],
            "missingness_log_units_correlation": float(
                summary["msa_nan_rate_log_units_correlation"]
            ),
        },
        "reproducibility": report.reproducibility,
        "tolerance": {"atol": CORRELATION_ATOL, "rtol": CORRELATION_RTOL},
    }
    (output_root / "historical-comparison-evidence.json").write_text(
        json.dumps(evidence, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
