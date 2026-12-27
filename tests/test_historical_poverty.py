"""Opt-in file-backed Results CLI comparison for historical poverty models.

Set HHPLAB_HISTORICAL_VINTAGE_DIR to the retained private input root and
HHPLAB_HISTORICAL_POVERTY_OUTPUTS to a fresh private output directory.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from pathlib import Path

import pandas as pd
import pytest
import yaml

from hhplab.results.workflows import build_poverty_longitudinal_panel as builder
from hhplab.results.workflows._paths import write_result_parquet
from tests import test_historical_core_rent as core
from tests.test_historical_prepared_cli import _cli

VINTAGE_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUT_ENV = "HHPLAB_HISTORICAL_POVERTY_OUTPUTS"
GEOMETRY = {"type": "msa", "source": "census_msa_2023"}
DEFINITIONS = Path("data/curated/msa/msa_definitions__census_msa_2023.parquet")
YEARS = [2015, 2016, 2017, 2018, 2019, 2020, 2022, 2023, 2024, 2025]
PANELS = {
    "levels": "poverty_longitudinal/poverty_longitudinal_levels.parquet",
    "fd": "poverty_longitudinal/poverty_longitudinal_fd.parquet",
}
APPROVED_COHORT_SHA256 = {
    "top50": "4b8539c529f2374ec9da5f13807a2f9eec70cd56726e38412882321d3b0b991e",
    "rank51_150": "2655717aad26a258e20be9ead3642621c39536e5751d94cd5dd597c343a51bd3",
}


def _recipe(kind: str, prepared: Path, metadata: dict, years: list[int]) -> dict:
    data = core._recipe_data(kind)
    measures = sorted({column for analysis in data["analyses"]
                       for column in analysis["sample"]["require"]} - {"msa_id", "year"})
    return {
        "version": 2, "id": f"historical-poverty-{kind}",
        "title": f"Historical poverty {kind} comparison", "authors": ["HHP-Lab"],
        "universe": {"years": years},
        "targets": [{"id": "msa", "geometry": GEOMETRY, "outputs": ["panel"]}],
        "datasets": {"base": {
            "provider": "hhplab", "product": "prepared_panel", "version": 1,
            "native_geometry": GEOMETRY, "geo_column": "msa_id", "year_column": "year",
            "path": "inputs/base.parquet",
            "years": {"years": years}, "params": metadata,
        }},
        "pipelines": [{"id": "build", "target": "msa", "steps": [
            {"resample": {"dataset": "base", "to_geometry": GEOMETRY,
                           "method": "identity", "measures": measures}},
            {"join": {"datasets": ["base"], "join_on": ["geo_id", "year"]}},
        ]}],
        "panels": {"panel": {"ref": {"pipeline": "build", "output": "panel"},
                               "geo_key": "geo_id", "time_key": "year"}},
        "analyses": data["analyses"], "variants": [], "diagnostics": [], "findings": [],
        "results": {"bundle_dir": "results/{id}/{run_id}", "include_panels": ["panel"],
                    "report": {"title": f"Historical poverty {kind} comparison"}},
    }


def _members(frame: pd.DataFrame, required: list[str]) -> set[tuple[str, int]]:
    sample = frame.dropna(subset=required)
    return set(zip(sample.msa_id.astype(str), sample.year.astype(int), strict=True))


def test_private_historical_poverty_builder_matches_retained_panels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    vintage, outputs_value = os.environ.get(VINTAGE_ENV), os.environ.get(OUTPUT_ENV)
    if not vintage or not outputs_value:
        pytest.skip(f"set {VINTAGE_ENV} and fresh {OUTPUT_ENV}")
    vintage_root = Path(vintage).resolve()
    outputs = Path(outputs_value).resolve() / "workflow-rebuild"
    outputs.mkdir(mode=0o700, parents=True, exist_ok=False)
    top50 = vintage_root / "top50_msa_longitudinal_2010_2025.parquet"
    rank = vintage_root / "msa_rank51_150_replication" / (
        "panel__msa_rank51_150__Y2015-2025@Mcensusmsa2023.parquet"
    )
    assert hashlib.sha256(top50.read_bytes()).hexdigest() == APPROVED_COHORT_SHA256["top50"]
    assert hashlib.sha256(rank.read_bytes()).hexdigest() == APPROVED_COHORT_SHA256["rank51_150"]
    monkeypatch.setattr(builder, "TOP50_PANEL", top50)
    monkeypatch.setattr(builder, "RANK51_150_PANEL", rank)
    monkeypatch.setattr(builder, "OUT", outputs)
    summary = builder.run()
    assert summary["levels_rows"] == 1750
    assert summary["fd_rows_year_gap_1"] == 1450

    for kind in ("levels", "fd"):
        rebuilt_path = outputs / f"poverty_longitudinal_{kind}.parquet"
        retained_path = vintage_root / PANELS[kind]
        rebuilt = (
            pd.read_parquet(rebuilt_path)
            .sort_values(["msa_id", "year"])
            .reset_index(drop=True)
        )
        retained = pd.read_parquet(retained_path)
        retained = retained.loc[retained.year.isin(rebuilt.year.unique())]
        retained = retained.sort_values(["msa_id", "year"]).reset_index(drop=True)
        assert set(zip(rebuilt.msa_id.astype(str), rebuilt.year.astype(int), strict=True)) == set(
            zip(retained.msa_id.astype(str), retained.year.astype(int), strict=True)
        )
        compared_columns = [
            "msa_id", "year", "cohort", "primary_state", "population", "pit_unsheltered",
            "zori", "log_zori", "log_unshelt_rate", "log_pop", "poverty_rate",
            "year_gap", "d_log_zori", "d_log_unshelt_rate", "d_log_pop", "d_poverty_rate",
        ]
        pd.testing.assert_frame_equal(
            rebuilt[compared_columns], retained[compared_columns],
            check_dtype=False, check_exact=True,
        )


@pytest.mark.parametrize("kind", ["levels", "fd"])
def test_private_historical_poverty_file_backed_cli(kind: str,
                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    vintage, outputs_value = os.environ.get(VINTAGE_ENV), os.environ.get(OUTPUT_ENV)
    if not vintage or not outputs_value:
        pytest.skip(f"set {VINTAGE_ENV} and fresh {OUTPUT_ENV}")
    source = Path(vintage).resolve() / PANELS[kind]
    assert source.is_file(), f"historical panel is missing: {source}"
    outputs = Path(outputs_value).resolve()
    root = outputs / kind
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    definitions = root / DEFINITIONS
    definitions.parent.mkdir(parents=True)
    shutil.copyfile(DEFINITIONS, definitions)
    frame = pd.read_parquet(source)
    panel_years = YEARS if kind == "levels" else [year for year in range(2011, 2026)
                                                   if year != 2021]
    frame = frame.loc[frame.year.isin(panel_years)].copy()
    frame["primary_state_year"] = frame.primary_state.astype(str) + "_" + frame.year.astype(str)
    prepared = root / "inputs/base.parquet"
    prepared.parent.mkdir()
    parent = root / "inputs/parent.parquet"
    shutil.copyfile(source, parent)
    metadata = {
        "preparation": f"historical-poverty-{kind}/v1",
        "parents": [{"path": "inputs/parent.parquet",
                     "sha256": hashlib.sha256(parent.read_bytes()).hexdigest(),
                     "source_id": f"hhplab/poverty_longitudinal_{kind}"}],
        "source_lineage": {},
    }
    spec = _recipe(kind, prepared, metadata, sorted(map(int, frame.year.unique())))
    for measure in {key for a in spec["analyses"] for key in a["sample"]["require"]}:
        if measure not in {"msa_id", "year"}:
            metadata["source_lineage"][measure] = [metadata["parents"][0]["source_id"]]
    write_result_parquet(frame, prepared, extra={"prepared_panel": metadata})
    metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()
    recipe_path = root / "recipe.yaml"
    recipe_path.write_text(yaml.safe_dump(spec, sort_keys=False), encoding="utf-8")
    monkeypatch.chdir(root)
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(root))
    _cli("check", "--recipe", str(recipe_path))
    _cli("lock", "--recipe", str(recipe_path))
    run = _cli("run", "--private", "--recipe", str(recipe_path))
    assert run["statuses"]["execution_status"] == "complete", run
    assert run["lock_status"]["status"] == "matched"
    bundle = Path(run["bundle_path"])
    verified = _cli("verify", str(bundle))
    assert verified["integrity"] == verified["reproducibility"] == "pass"
    permissions = json.loads((bundle / "permissions.json").read_text(encoding="utf-8"))
    assert metadata["parents"][0]["source_id"] in permissions["sources"]
    assert "bundle-metadata" in permissions["sources"]
    tables = json.loads((bundle / "results/results.json").read_text(encoding="utf-8"))
    expected_rows = core.EXPECTED_ROWS[kind]
    for analysis in spec["analyses"]:
        analysis_id = analysis["id"]
        sample = pd.read_parquet(bundle / f"samples/{analysis_id}@base.parquet")
        included = sample.loc[sample.included]
        members = set(zip(included.geo_id.astype(str), included.year.astype(int), strict=True))
        expected = _members(frame, analysis["sample"]["require"])
        assert members == expected
        assert len(members) == expected_rows
        estimate = next(row for row in tables["regression_estimates"]
                        if row["analysis"] == analysis_id and row["term"] in
                        {"log_zori", "d_log_zori"})
        assert estimate["estimate"] == pytest.approx(core.EXPECTED_RENT_SLOPES[analysis_id],
                                                      abs=5e-8)
        assert estimate["se"] == pytest.approx(core.EXPECTED_INFERENCE[analysis_id][0], abs=5e-8)
