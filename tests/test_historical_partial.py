"""Opt-in RecipeV2 replay checks for retained partial correlations."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml
from scipy.stats import t as student_t

from hhplab.analysis.contracts import ResolvedSampleFrame
from hhplab.analysis.correlation import correlate_resolved_sample
from hhplab.recipe.loader import load_recipe
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle
from hhplab.results.workflows._paths import write_result_parquet
from tests.test_historical_prepared_cli import _cli

EVIDENCE_DIR_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUT_ROOT_ENV = "HHPLAB_HISTORICAL_CORR_OUTPUTS"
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
    data["universe"] = {"years": years}
    result = run_results(
        load_recipe(data),
        original_recipe_bytes=json.dumps(data, sort_keys=True).encode(),
        outputs_root=output_root,
        panel_frames={PANEL_ID: panel},
        private=True,
    )
    return Path(result["bundle_path"])


def _run_cli(
    panel: pd.DataFrame,
    project_root: Path,
    analyses: list[dict[str, object]],
    retained_parent: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Path:
    project_root.mkdir(mode=0o700, parents=True, exist_ok=False)
    geometry = {"type": "msa", "source": "census_msa_2023"}
    definitions = Path("data/curated/msa/msa_definitions__census_msa_2023.parquet")
    (project_root / definitions).parent.mkdir(parents=True)
    shutil.copyfile(definitions, project_root / definitions)
    parent = project_root / "inputs/parent.parquet"
    prepared = project_root / "inputs/prepared.parquet"
    parent.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(retained_parent, parent)
    source_id = f"hhplab/{retained_parent.stem}"
    measures = [column for column in panel.columns if column not in {"msa_id", "year"}]
    metadata = {
        "preparation": "historical-correlation-panel/v1",
        "parents": [{
            "path": "inputs/parent.parquet",
            "sha256": hashlib.sha256(parent.read_bytes()).hexdigest(),
            "source_id": source_id,
        }],
        "source_lineage": {measure: [source_id] for measure in measures},
    }
    write_result_parquet(panel, prepared, extra={"prepared_panel": metadata})
    metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()
    years = sorted(int(year) for year in panel["year"].dropna().unique())
    data = _recipe_data(analyses, years)
    data["universe"] = {"years": years}
    data["targets"] = [{"id": "msa", "geometry": geometry, "outputs": ["panel"]}]
    data["datasets"] = {"base": {
        "provider": "hhplab", "product": "prepared_panel", "version": 1,
        "native_geometry": geometry, "geo_column": "msa_id", "year_column": "year",
        "path": "inputs/prepared.parquet", "years": {"years": years}, "params": metadata,
    }}
    data["pipelines"] = [{"id": "build", "target": "msa", "steps": [
        {"resample": {"dataset": "base", "to_geometry": geometry,
                      "method": "identity", "measures": measures}},
        {"join": {"datasets": ["base"], "join_on": ["geo_id", "year"]}},
    ]}]
    data["panels"][PANEL_ID] = {
        "ref": {"pipeline": "build", "output": "panel"},
        "geo_key": "geo_id", "time_key": "year",
    }
    recipe = project_root / "recipe.yaml"
    recipe.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    results_root = project_root / "outputs"
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(results_root))
    previous_cwd = Path.cwd()
    try:
        os.chdir(project_root)
        _cli("check", "--recipe", str(recipe))
        _cli("lock", "--recipe", str(recipe))
        run = _cli("run", "--private", "--recipe", str(recipe))
        assert run["statuses"]["execution_status"] == "complete", run
        bundle = Path(run["bundle_path"])
        assert run["lock_status"]["status"] == "matched"
        verification = _cli("verify", str(bundle))
        assert verification["integrity"] == verification["reproducibility"] == "pass"
        permissions = json.loads((bundle / "permissions.json").read_text())
        assert source_id in permissions["sources"]
        assert "hhplab/prepared_panel" not in permissions["sources"]
        return bundle
    finally:
        os.chdir(previous_cwd)


def _logged_pair(
    frame: pd.DataFrame, x_column: str, y_column: str, *, prefix: str
) -> tuple[pd.DataFrame, str, str]:
    """Keep each pair independent and let Results fit the population control."""
    subset = frame.dropna(subset=[x_column, y_column, "log_pop"]).copy()
    subset = subset[(subset[x_column] > 0) & (subset[y_column] > 0)]
    log_x = np.log(subset[x_column].to_numpy(dtype=float))
    log_y = np.log(subset[y_column].to_numpy(dtype=float))
    x_name, y_name = f"{prefix}_log_{x_column}", f"{prefix}_log_{y_column}"
    subset[x_name], subset[y_name] = log_x, log_y
    return subset, x_name, y_name


def _analysis(
    analysis_id: str,
    x_column: str,
    y_column: str,
    *,
    year: int | None = None,
    partial_controls: list[str] | None = None,
) -> dict[str, object]:
    return {
        "id": analysis_id,
        "method": "correlation",
        "input": f"panels.{PANEL_ID}",
        "sample": {} if year is None else {"years": [year]},
        "columns": [x_column, y_column],
        "kind": "pearson",
        "partial_controls": partial_controls or [],
    }


def _row(rows: list[dict[str, object]], analysis_id: str) -> dict[str, object]:
    return next(item for item in rows if item["analysis"] == analysis_id)


def _verify_exact_membership(
    bundle: Path, analysis_id: str, expected: pd.DataFrame
) -> None:
    sample = pd.read_parquet(bundle / f"samples/{analysis_id}@base.parquet")
    keys = ["geo_id", "year"]
    actual = set(
        zip(
            sample.loc[sample["included"], "geo_id"].astype(str),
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
    if count == 0:
        row = _row(rows, "screen")
        assert row["n"] == 0 and row["reason"] == reason
        return
    row = _row(rows, "screen")
    assert row["r"] is None and row["n"] == count
    assert row["status"] == "not_evaluated" and row["reason"] == reason


@pytest.mark.parametrize("control_scale", [1e-120, 1.0, 1e120], ids=["tiny", "unit", "huge"])
def test_partial_correlation_is_undefined_when_control_explains_variable(control_scale):
    control = np.array([-2.0, -1.0, 0.0, 1.0, 2.0]) * control_scale
    frame = pd.DataFrame(
        {
            "geo_id": list("ABCDE"),
            "year": [2020] * 5,
            "x": 7.0 + 3.0 * (control / control_scale),
            "y": [4.0, 1.0, 3.0, 0.0, 2.0],
            "control": control,
        }
    )
    sample = ResolvedSampleFrame(
        frame=frame,
        row_keys=tuple(zip(frame.geo_id, frame.year, strict=True)),
        geo_key="geo_id",
        time_key="year",
    )
    row = correlate_resolved_sample(
        sample,
        analysis_id="controlled",
        variant_id="base",
        columns=["x", "y"],
        partial_controls=["control"],
    ).iloc[0]
    assert row["control_rank"] == 1
    assert row["df"] == 2
    assert row["r"] is None
    assert row["status"] == "not_evaluated"
    assert row["reason"] == "constant_residual"
    assert row["p"] is None and row["p_status"] == "not_evaluated"


def test_partial_correlation_does_not_emit_nonpositive_degrees_of_freedom():
    frame = pd.DataFrame(
        {"geo_id": ["A", "B"], "year": [2020] * 2,
         "x": [1.0, 2.0], "y": [4.0, 1.0]}
    )
    sample = ResolvedSampleFrame(
        frame=frame,
        row_keys=tuple(zip(frame.geo_id, frame.year, strict=True)),
        geo_key="geo_id",
        time_key="year",
    )
    row = correlate_resolved_sample(
        sample, analysis_id="few", variant_id="base", columns=["x", "y"],
    ).iloc[0]
    assert row["df"] is None
    assert row["p"] is None
    assert row["p_reason"] == "insufficient_degrees_of_freedom"


@pytest.mark.parametrize(
    ("y", "expected_r"),
    [([1.0, 2.0, 3.0], 1.0), ([3.0, 2.0, 1.0], -1.0)],
    ids=["positive-perfect", "negative-perfect"],
)
def test_perfect_pearson_correlation_has_exact_zero_p_value(y, expected_r):
    frame = pd.DataFrame(
        {"geo_id": ["A", "B", "C"], "year": [2020] * 3,
         "x": [1.0, 2.0, 3.0], "y": y}
    )
    sample = ResolvedSampleFrame(
        frame=frame,
        row_keys=tuple(zip(frame.geo_id, frame.year, strict=True)),
        geo_key="geo_id",
        time_key="year",
    )
    row = correlate_resolved_sample(
        sample, analysis_id="perfect", variant_id="base", columns=["x", "y"]
    ).iloc[0]
    assert row["r"] == expected_r
    assert row["df"] == 1
    assert row["p"] == 0.0 and row["p_status"] == "evaluated"


def test_partial_correlation_reports_rank_deficiency_and_spearman_p_unavailable():
    frame = pd.DataFrame(
        {
            "geo_id": list("ABCD"),
            "year": [2020] * 4,
            "x": [1.0, 2.0, 4.0, 3.0],
            "y": [4.0, 1.0, 3.0, 2.0],
            "control_a": [0.0, 1.0, 2.0, 3.0],
            "control_b": [0.0, 2.0, 4.0, 6.0],
        }
    )
    sample = ResolvedSampleFrame(
        frame=frame,
        row_keys=tuple(zip(frame.geo_id, frame.year, strict=True)),
        geo_key="geo_id",
        time_key="year",
    )
    partial = correlate_resolved_sample(
        sample,
        analysis_id="rank-deficient",
        variant_id="base",
        columns=["x", "y"],
        partial_controls=["control_a", "control_b"],
    ).iloc[0]
    assert partial["control_rank"] == 1
    assert partial["status"] == "not_evaluated"
    assert partial["reason"] == "rank_deficient_controls"

    spearman = correlate_resolved_sample(
        sample,
        analysis_id="spearman",
        variant_id="base",
        columns=["x", "y"],
        kind="spearman",
    ).iloc[0]
    assert spearman["status"] == "evaluated"
    assert spearman["df"] is None and spearman["p"] is None
    assert spearman["p_reason"] == "spearman_p_unavailable"


def test_opt_in_private_historical_overdose_vera_partial_correlations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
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
    vera_annual = pd.read_csv(evidence_dir / VERA_DIR / "vera_hic_correlations_by_year.csv")
    assert len(vera_annual) == 56 and not vera_annual.duplicated(["category", "year"]).any()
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

    overdose_panel = overdose[["msa_id", "year", "log_pop"]].copy()
    overdose_analyses: list[dict[str, object]] = []
    overdose_pairs: dict[str, pd.DataFrame] = {}
    for category, code in CATEGORIES.items():
        x_rate, y_rate = f"{code}_per_1000", "overdose_per_1000"
        pair, x_rate, y_rate = _logged_pair(overdose, x_rate, y_rate, prefix=f"od_{code}")
        overdose_panel[[x_rate, y_rate]] = pair[[x_rate, y_rate]]
        pooled_raw_id = f"od_{code}_pooled_raw"
        pooled_partial_id = f"od_{code}_pooled_partial"
        overdose_analyses.extend(
            [
                _analysis(pooled_raw_id, x_rate, y_rate),
                _analysis(
                    pooled_partial_id, x_rate, y_rate, partial_controls=["log_pop"]
                ),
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

    vera_panel = vera[["msa_id", "year", "log_pop"]].copy()
    vera_analyses: list[dict[str, object]] = []
    vera_pairs: dict[str, pd.DataFrame] = {}
    for category, code in CATEGORIES.items():
        pair, x_log, y_log = _logged_pair(
            vera, f"{code}_per_1000", "jail_per_1000", prefix=f"vera_{code}"
        )
        vera_panel[[x_log, y_log]] = pair[[x_log, y_log]]
        raw_id = f"vera_{code}_pooled_raw"
        vera_analyses.append(_analysis(raw_id, x_log, y_log))
        vera_pairs[raw_id] = pair
        for year in vera_annual.loc[vera_annual.category == category, "year"]:
            annual_id = f"vera_{code}_y{year}"
            vera_analyses.append(_analysis(annual_id, x_log, y_log, year=int(year)))
            vera_pairs[annual_id] = pair[pair.year == year]
        analysis_id = f"vera_{code}_pooled_partial"
        vera_analyses.append(
            _analysis(analysis_id, x_log, y_log, partial_controls=["log_pop"])
        )
        vera_pairs[analysis_id] = pair

    overdose_bundle = _run_cli(
        overdose_panel, output_root / "overdose", overdose_analyses, overdose_path, monkeypatch
    )
    vera_bundle = _run_cli(
        vera_panel, output_root / "vera", vera_analyses, vera_path, monkeypatch
    )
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
        assert row["partial_controls"] == []
        assert row["control_rank"] == 0 and row["df"] == int(reference.n) - 2
        assert row["p_status"] == "evaluated" and row["p_reason"] is None
        assert row["p"] == pytest.approx(reference.p, abs=TOLERANCE)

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
                assert row["partial_controls"] == ["log_pop"]
                assert row["control_rank"] == 1
                assert row["df"] == int(reference.n) - 3
                assert row["p_status"] == "evaluated" and row["p_reason"] is None
                legacy_p = _p_from_r(float(row["r"]), int(row["n"]), residualized=False)
                assert legacy_p == pytest.approx(reference.p_partial_pop, abs=TOLERANCE)
                correct_p = _p_from_r(float(row["r"]), int(row["n"]), residualized=True)
                assert row["p"] == pytest.approx(correct_p, abs=TOLERANCE)
                threshold_rows.append({"study": "overdose", "category": reference.category,
                                       "legacy_p": legacy_p, "correct_residual_df_p": correct_p})
            else:
                assert row["p"] == pytest.approx(reference.p_log_log, abs=TOLERANCE)
                assert _p_from_r(row["r"], row["n"], residualized=False) == pytest.approx(
                    reference.p_log_log, abs=TOLERANCE
                )

    for reference in vera_annual.itertuples(index=False):
        annual_id = f"vera_{CATEGORIES[reference.category]}_y{reference.year}"
        _verify_exact_membership(vera_bundle, annual_id, vera_pairs[annual_id])
        row = _row(vera_rows, annual_id)
        assert row["n"] == reference.n
        assert row["r"] == pytest.approx(reference.r, abs=TOLERANCE)
        assert row["p"] == pytest.approx(reference.p, abs=TOLERANCE)
    for reference in vera_pooled_reference.itertuples(index=False):
        code = next(code for category, code in CATEGORIES.items() if category == reference.category)
        raw_id = f"vera_{code}_pooled_raw"
        _verify_exact_membership(vera_bundle, raw_id, vera_pairs[raw_id])
        raw = _row(vera_rows, raw_id)
        assert raw["n"] == reference.n
        assert raw["r"] == pytest.approx(reference.r_log_log, abs=TOLERANCE)
        assert raw["p"] == pytest.approx(reference.p_log_log, abs=TOLERANCE)
        analysis_id = f"vera_{code}_pooled_partial"
        row = _row(vera_rows, analysis_id)
        expected = vera_pairs[analysis_id]
        _verify_exact_membership(vera_bundle, analysis_id, expected)
        assert row["n"] == int(reference.n)
        assert row["r"] == pytest.approx(
            float(reference.r_partial_pop), abs=TOLERANCE, rel=TOLERANCE
        )
        assert row["partial_controls"] == ["log_pop"]
        assert row["control_rank"] == 1 and row["df"] == int(reference.n) - 3
        legacy_p = _p_from_r(float(row["r"]), int(row["n"]), residualized=False)
        assert legacy_p == pytest.approx(reference.p_partial_pop, abs=TOLERANCE)
        correct_p = _p_from_r(float(row["r"]), int(row["n"]), residualized=True)
        assert row["p_status"] == "evaluated" and row["p_reason"] is None
        assert row["p"] == pytest.approx(correct_p, abs=TOLERANCE)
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
        "native_results_p_values": True,
        "rows": threshold_rows,
    }
    assert threshold_summary["partial_correlations_checked"] == 14
    assert threshold_summary["legacy_significant"] == 11
    assert threshold_summary["classification_changes"] == 0
    (output_root / "partial-correlation-threshold-summary.json").write_text(
        json.dumps(threshold_summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
