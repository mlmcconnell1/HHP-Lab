"""Private CLI checks for pinned historical regression panels.

These opt-in cases exercise the real check, lock, run, and verify CLI path. The
panel inputs and parent fingerprints come from a retained private vintage.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
from pathlib import Path

import pandas as pd
import pytest
import yaml
from scipy.stats import t as student_t

from hhplab.results.workflows import analyze_overdose_psh_state_year_robustness as overdose
from hhplab.results.workflows import analyze_sanctuary_longdiff_robustness as sanctuary
from hhplab.results.workflows._paths import write_result_parquet
from tests import test_historical_core_rent as core
from tests.test_historical_prepared_cli import _cli

VINTAGE_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_PREPARED_REGRESSION_OUTPUTS"
GEOMETRY = {"type": "msa", "source": "census_msa_2023"}
DEFINITIONS = Path("data/curated/msa/msa_definitions__census_msa_2023.parquet")
CORE_SOURCE = "poverty_longitudinal/poverty_longitudinal_fd.parquet"
OVERDOSE_SOURCE = "overdose_lag/overdose_lag_levels.parquet"


def _source_metadata(
    prepared: Path,
    parents: list[tuple[Path, str]],
    measures: list[str],
    lineage: dict[str, list[str]] | None = None,
) -> dict:
    parent_rows = []
    for index, (path, source_id) in enumerate(parents):
        copied = prepared.parent / f"parent-{index}.parquet"
        shutil.copyfile(path, copied)
        parent_rows.append({
            "path": f"inputs/parent-{index}.parquet",
            "sha256": hashlib.sha256(copied.read_bytes()).hexdigest(),
            "source_id": source_id,
        })
    return {
        "preparation": "historical-regression-panel/v1",
        "parents": parent_rows,
        "source_lineage": lineage or {
            measure: [source_id for _, source_id in parents] for measure in measures
        },
    }


def _recipe(name: str, years: list[int], analyses: list[dict], metadata: dict,
            variants: list[dict] | None = None) -> dict:
    title = f"Private historical {name} regression check"
    return {
        "version": 2,
        "id": name,
        "title": title,
        "authors": ["HHP-Lab"],
        "universe": {"years": years},
        "targets": [{"id": "msa", "geometry": GEOMETRY, "outputs": ["panel"]}],
        "datasets": {"base": {
            "provider": "hhplab", "product": "prepared_panel", "version": 1,
            "native_geometry": GEOMETRY, "geo_column": "msa_id", "year_column": "year",
            "path": "inputs/base.parquet", "years": {"years": years}, "params": metadata,
        }},
        "pipelines": [{"id": "build", "target": "msa", "steps": [
            {"resample": {"dataset": "base", "to_geometry": GEOMETRY,
                           "method": "identity", "measures": list(metadata["source_lineage"])}},
            {"join": {"datasets": ["base"], "join_on": ["geo_id", "year"]}},
        ]}],
        "panels": {"panel": {"ref": {"pipeline": "build", "output": "panel"},
                               "geo_key": "geo_id", "time_key": "year"}},
        "analyses": analyses,
        "variants": variants or [], "diagnostics": [], "findings": [],
        "results": {"bundle_dir": "results/{id}/{run_id}", "include_panels": ["panel"],
                    "report": {"title": title}},
    }


def _run_case(root: Path, monkeypatch: pytest.MonkeyPatch, *, name: str,
              frame: pd.DataFrame, parents: list[tuple[Path, str]], measures: list[str],
              analyses: list[dict], expected: dict[str, tuple[set[tuple[str, int]], float, str]],
              variants: list[dict] | None = None,
              lineage: dict[str, list[str]] | None = None,
              reference_period: list[int] | None = None) -> None:
    case_root = root / name
    case_root.mkdir(mode=0o700, parents=True, exist_ok=False)
    (case_root / "inputs").mkdir()
    (case_root / DEFINITIONS).parent.mkdir(parents=True)
    shutil.copyfile(DEFINITIONS, case_root / DEFINITIONS)
    prepared = case_root / "inputs/base.parquet"
    metadata = _source_metadata(prepared, parents, measures, lineage)
    if reference_period is not None:
        metadata["reference_period"] = reference_period
    write_result_parquet(frame, prepared, index=False,
                         extra={"prepared_panel": dict(metadata)})
    metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()
    recipe_path = case_root / "recipe.yaml"
    recipe_data = _recipe(
        name, sorted(map(int, frame.year.unique())), analyses, metadata, variants
    )
    recipe_path.write_text(yaml.safe_dump(recipe_data, sort_keys=False), encoding="utf-8")
    monkeypatch.chdir(case_root)
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(case_root))
    _cli("check", "--recipe", str(recipe_path))
    _cli("lock", "--recipe", str(recipe_path))
    run = _cli("run", "--private", "--recipe", str(recipe_path))
    assert run["statuses"]["execution_status"] == "complete", run
    assert run["lock_status"]["status"] == "matched"
    bundle = Path(run["bundle_path"])
    verification = _cli("verify", str(bundle))
    assert verification["integrity"] == verification["reproducibility"] == "pass"
    permissions = json.loads((bundle / "permissions.json").read_text(encoding="utf-8"))
    expected_source_ids = {source_id for _, source_id in parents}
    assert expected_source_ids <= set(permissions["sources"])
    assert "bundle-metadata" in permissions["sources"]
    for result_key, (members, slope, term) in expected.items():
        if "@" in result_key:
            analysis_id, variant_id = result_key.split("@", 1)
        else:
            analysis_id, variant_id = result_key, "base"
        sample = pd.read_parquet(bundle / f"samples/{analysis_id}@{variant_id}.parquet")
        included = sample.loc[sample.included]
        actual_members = set(
            zip(included.geo_id.astype(str), included.year.astype(int), strict=True)
        )
        assert actual_members == members
        estimates = json.loads((bundle / "results/results.json").read_text(encoding="utf-8"))[
            "regression_estimates"
        ]
        estimate = next(row for row in estimates if row["analysis"] == analysis_id
                        and row["variant"] == variant_id and row["term"] == term)
        if analysis_id in core.EXPECTED_INFERENCE:
            # Core comparison constants retain seven decimal places.
            assert estimate["estimate"] == pytest.approx(slope, abs=5e-8)
            expected_se = core.EXPECTED_INFERENCE[analysis_id][0]
            assert estimate["se"] == pytest.approx(expected_se, abs=5e-8)
        else:
            assert estimate["estimate"] == pytest.approx(slope, abs=1e-10, rel=1e-8)


def _members(frame: pd.DataFrame, required: list[str]) -> set[tuple[str, int]]:
    sample = frame.dropna(subset=required)
    return set(zip(sample.msa_id.astype(str), sample.year.astype(int), strict=True))


def check_fd_screen(
    project: Path, name: str, parent: Path, models: list[tuple[str, str, tuple, str]],
    reference: pd.DataFrame, effect_series, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Check annual differences with one fixed effect and MSA-clustered errors."""
    frame = pd.read_parquet(parent)
    assert frame["year_gap"].eq(1).all()
    analyses = []
    expected = {}
    measures = set()
    for model, outcome, predictors, effect in models:
        if effect != "year":
            frame[effect] = effect_series(frame, effect)
        required = [outcome, *predictors, effect]
        expected[model] = _members(frame, required)
        measures.update(required)
        analyses.append({
            "id": model, "method": "regression", "input": "panels.panel",
            "sample": {"require": required, "drop_singletons": False},
            "outcome": outcome, "predictors": list(predictors), "fixed_effects": [effect],
            "inference": {"method": "clustered", "cluster_by": "geo_id"},
        })
    assert set(expected) == set(reference.model)
    (project / DEFINITIONS).parent.mkdir(parents=True)
    shutil.copyfile(DEFINITIONS, project / DEFINITIONS)
    prepared = project / "inputs/base.parquet"
    prepared.parent.mkdir()
    source = f"hhplab/{parent.stem}"
    metadata = _source_metadata(prepared, [(parent, source)], sorted(measures - {"year"}))
    write_result_parquet(frame, prepared, index=False, extra={"prepared_panel": dict(metadata)})
    metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()
    data = _recipe(name, sorted(map(int, frame.year.unique())), analyses, metadata)
    path = project / "recipe.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    monkeypatch.chdir(project)
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(project))
    _cli("check", "--recipe", str(path))
    _cli("lock", "--recipe", str(path))
    run = _cli("run", "--private", "--recipe", str(path))
    assert run["statuses"]["execution_status"] == "complete", run
    assert run["lock_status"]["status"] == "matched"
    bundle = Path(run["bundle_path"])
    report = _cli("verify", str(bundle))
    assert report["integrity"] == report["reproducibility"] == "pass"
    assert source in json.loads((bundle / "permissions.json").read_text())["sources"]
    results = json.loads((bundle / "results/results.json").read_text())
    estimates = {(r["analysis"], r["term"]): r for r in results["regression_estimates"]}
    for model, keys in expected.items():
        sample = pd.read_parquet(bundle / f"samples/{model}@base.parquet")
        included = sample.loc[sample.included]
        assert set(zip(included.geo_id.astype(str), included.year, strict=True)) == keys
    for row in reference.itertuples():
        observed = estimates[row.model, row.term]
        assert len(expected[row.model]) == row.nobs
        assert observed["estimate"] == pytest.approx(row.estimate, rel=1e-8, abs=1e-10)
        assert observed["se"] == pytest.approx(row.std_error, rel=1e-8, abs=1e-10)
        assert observed["df"] == row.clusters - 1
        statistic = abs(row.estimate / row.std_error)
        assert observed["p"] == pytest.approx(
            2 * student_t.sf(statistic, row.clusters - 1), rel=1e-7, abs=1e-12
        )


def test_private_core_rent_fd_prepared_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    vintage = os.environ.get(VINTAGE_ENV)
    outputs = os.environ.get(OUTPUTS_ENV)
    if not vintage or not outputs:
        pytest.skip(f"set {VINTAGE_ENV} and {OUTPUTS_ENV}")
    source = Path(vintage).resolve() / CORE_SOURCE
    frame = pd.read_parquet(source)
    frame["primary_state_year"] = frame.primary_state.astype(str) + "_" + frame.year.astype(str)
    analyses = core._recipe_data("fd")["analyses"]
    expected = {}
    measures = set()
    for analysis in analyses:
        analysis_id = analysis["id"]
        required = list(dict.fromkeys(analysis["sample"]["require"]))
        measures.update(required)
        expected[analysis_id] = (
            _members(frame, required), core.EXPECTED_RENT_SLOPES[analysis_id], "d_log_zori"
        )
        analysis["sample"]["require"] = [
            "geo_id" if key == "msa_id" else key for key in required
        ]
        analysis["inference"]["cluster_by"] = "geo_id"
    _run_case(Path(outputs).resolve(), monkeypatch, name="core-rent-fd", frame=frame,
              parents=[(source, "hhplab/poverty_longitudinal_fd")],
              measures=sorted(measures - {"msa_id", "year"}),
              analyses=analyses, expected=expected)


def test_private_overdose_psh_levels_lag_prepared_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    vintage = os.environ.get(VINTAGE_ENV)
    outputs = os.environ.get(OUTPUTS_ENV)
    if not vintage or not outputs:
        pytest.skip(f"set {VINTAGE_ENV} and {OUTPUTS_ENV}")
    source = Path(vintage).resolve() / OVERDOSE_SOURCE
    frame = pd.read_parquet(source)
    frame["primary_state"] = frame.msa_name.map(overdose.primary_state)
    frame["primary_state_year"] = (
        frame.primary_state.astype("string") + "_" + frame.year.astype("string")
    )
    frame["coverage_eligible"] = frame.overdose_coverage_ratio.where(
        frame.overdose_coverage_ratio.ge(overdose.MIN_COVERAGE)
    )
    analyses = []
    expected = {}
    reference = pd.read_parquet(Path(vintage).resolve() /
        "overdose_psh_state_year_robustness/overdose_psh_state_year_robustness_regressions.parquet")
    consecutive = frame["year_gap"].eq(1) & frame["lag1_year_gap"].eq(1)
    frame["fd_consecutive_eligible"] = frame["year_gap"].where(consecutive)
    for spec in overdose.SPECS:
        analysis_id = spec.model
        required = ["coverage_eligible"]
        if spec.sample == "fd_lag1":
            required.append("fd_consecutive_eligible")
        analyses.append({"id": analysis_id, "method": "regression", "input": "panels.panel",
                         "sample": {"require": required, "drop_singletons": False},
                         "outcome": spec.outcome, "predictors": list(spec.predictors),
                         "fixed_effects": list(spec.fixed_effects),
                         "inference": {"method": "clustered", "cluster_by": "geo_id"}})
        model = overdose.prepare_sample(frame, spec)
        source_row = reference.loc[reference.model.eq(analysis_id)].iloc[0]
        expected[analysis_id] = (
            set(zip(model.msa_id.astype(str), model.year.astype(int), strict=True)),
            float(source_row.estimate),
            spec.focal_term,
        )
    measures = sorted(({
        column for spec in overdose.SPECS
        for column in [spec.outcome, *spec.predictors, *spec.fixed_effects]
    } | {"coverage_eligible", "fd_consecutive_eligible"}) - {"msa_id", "year"})
    _run_case(Path(outputs).resolve(), monkeypatch, name="overdose-psh-levels-lag", frame=frame,
              parents=[(source, "hhplab/overdose_lag_levels")], measures=measures,
              analyses=analyses, expected=expected)


def test_private_sanctuary_longdiff_prepared_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    vintage = os.environ.get(VINTAGE_ENV)
    outputs = os.environ.get(OUTPUTS_ENV)
    if not vintage or not outputs:
        pytest.skip(f"set {VINTAGE_ENV} and {OUTPUTS_ENV}")
    vintage_root = Path(vintage).resolve()
    base_path = vintage_root / "top50_msa_longitudinal_2015_2025.parquet"
    msa_panel_path = vintage_root / (
        "msa_rank51_150_longitudinal_2015_2025_source_top150/"
        "panel__msa__Y2015-2025@Mcensusmsa2023.parquet"
    )
    hic_root = vintage_root / "overdose_lag/hic_by_category"
    hic_paths = [path for path in sorted(hic_root.glob("panel__msa-rollup-hic__*.parquet"))
                 if "Y2015-2015" in path.name or "Y2025-2025" in path.name]
    sanctuary_path = sanctuary.SANCTUARY_INPUT
    assert base_path.is_file() and msa_panel_path.is_file() and sanctuary_path.is_file()
    assert len(hic_paths) == 2
    original_loader = sanctuary.load_pooled_base_panel
    monkeypatch.setattr(sanctuary, "load_pooled_base_panel",
                        lambda: original_loader(base_path))
    monkeypatch.setattr(sanctuary, "HIC_ROLLUP_GLOB",
                        str(hic_root / "panel__msa-rollup-hic__*.parquet"))
    homelessness, beds, _ = sanctuary.build_longdiff_inputs()
    frame = homelessness.merge(
        beds, on=["msa_id", "msa_name", "sanctuary"], how="outer", validate="one_to_one"
    )
    frame = sanctuary.add_primary_state(frame, pd.read_parquet(msa_panel_path))
    frame["year"] = sanctuary.LONGDIFF_YEARS[-1]
    frame["is_california"] = frame.primary_state.eq("CA").astype(int)
    reference_path = vintage_root / "sanctuary_longdiff_robustness/"
    reference = pd.read_parquet(
        reference_path / "sanctuary_longdiff_robustness_regressions.parquet"
    )
    analyses = []
    expected = {}
    for outcome in sanctuary.OUTCOMES:
        for specification in sanctuary.SPECIFICATIONS:
            analysis_id = f"{outcome.name}_{specification}"
            analyses.append({
                "id": analysis_id, "method": "regression", "input": "panels.panel",
                "sample": {
                    "require": [outcome.column, "sanctuary", "primary_state", "is_california"],
                           "drop_singletons": False},
                "outcome": outcome.column, "predictors": ["sanctuary"],
                "inference": ({"method": "clustered", "cluster_by": "primary_state"}
                              if specification == "state_clustered" else {"method": "hc1"}),
            })
            selected = frame.dropna(
                subset=[outcome.column, "sanctuary", "primary_state", "is_california"]
            )
            reference_specification = (
                "hc1" if specification == "exclude_california_hc1" else specification
            )
            row = reference.loc[reference.outcome.eq(outcome.name)
                                & reference.specification.eq(reference_specification)].iloc[0]
            expected[f"{analysis_id}@base"] = (
                set(zip(selected.msa_id.astype(str), selected.year.astype(int), strict=True)),
                float(row.estimate), "sanctuary",
            )
    excluded_analyses = [f"{outcome.name}_exclude_california_hc1" for outcome in sanctuary.OUTCOMES]
    variants = [{
        "id": "exclude_california", "applies_to": excluded_analyses,
        "override": {"sample.geographies": {"exclude": {"column": "is_california", "equals": 1}}},
    }]
    for outcome in sanctuary.OUTCOMES:
        analysis_id = f"{outcome.name}_exclude_california_hc1"
        selected = frame.dropna(
            subset=[outcome.column, "sanctuary", "primary_state", "is_california"]
        )
        selected = selected.loc[selected.is_california.ne(1)]
        row = reference.loc[reference.outcome.eq(outcome.name)
                            & reference.specification.eq("exclude_california_hc1")].iloc[0]
        expected[f"{analysis_id}@exclude_california"] = (
            set(zip(selected.msa_id.astype(str), selected.year.astype(int), strict=True)),
            float(row.estimate), "sanctuary",
        )
    def safe_source_id(path: Path) -> str:
        slug = re.sub(r"[^a-z0-9_-]+", "_", path.stem.lower()).strip("_")
        return f"hhplab/{slug}"

    parents = [(base_path, safe_source_id(base_path)),
               *[(path, safe_source_id(path)) for path in hic_paths],
               (sanctuary_path, safe_source_id(sanctuary_path)),
               (msa_panel_path, safe_source_id(msa_panel_path))]
    base_source = safe_source_id(base_path)
    hic_sources = [safe_source_id(path) for path in hic_paths]
    sanctuary_source = safe_source_id(sanctuary_path)
    msa_source = safe_source_id(msa_panel_path)
    measures = sorted({column for analysis in analyses
                       for column in [analysis["outcome"], *analysis["predictors"],
                                          "primary_state", "is_california"]})
    lineage = {
        "d_log_unshelt_rate_15_25": [base_source],
        "d_log_shelt_rate_15_25": [base_source],
        "d_log_beds_15_25": [base_source, *hic_sources],
        "sanctuary": [sanctuary_source],
        "primary_state": [msa_source],
        "is_california": [msa_source],
    }
    _run_case(Path(outputs).resolve(), monkeypatch, name="sanctuary-longdiff", frame=frame,
              parents=parents, measures=measures, analyses=analyses, expected=expected,
              variants=variants, lineage=lineage, reference_period=[2015, 2025])
