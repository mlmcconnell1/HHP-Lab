"""Opt-in Results CLI replay for the retained Vera top-50 panels."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest
import yaml

from hhplab.results.workflows import build_vera_hic_pit_longitudinal as workflow
from hhplab.results.workflows._paths import write_result_parquet
from tests.test_historical_prepared_cli import _cli
from tests.test_historical_prepared_regressions import DEFINITIONS, _recipe, _source_metadata

VINTAGE_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_TOP_OUTPUTS"
HIC_RELATIVE = Path("overdose_lag/hic_by_category")
# Whole allocated counts may be finalized as nullable integers.
WHOLE_PIT_COMPONENTS = ("pit_unsheltered", "pit_sheltered")
TABLES = {
    "levels": "vera_hic_pit_longitudinal/vera_hic_pit_longitudinal_levels.parquet",
    "fd": "vera_hic_pit_longitudinal/vera_hic_pit_longitudinal_fd.parquet",
}


def _run_table(
    root: Path, source: Path, name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    frame = pd.read_parquet(source)
    project = root / name
    project.mkdir(mode=0o700, parents=True, exist_ok=False)
    (project / "inputs").mkdir()
    (project / DEFINITIONS).parent.mkdir(parents=True)
    shutil.copyfile(DEFINITIONS, project / DEFINITIONS)
    prepared = project / "inputs/base.parquet"
    source_id = f"hhplab/{source.stem}"
    measures = [c for c in frame if c not in {"msa_id", "msa_name", "year"}]
    metadata = _source_metadata(prepared, [(source, source_id)], measures)
    write_result_parquet(frame, prepared, index=False, extra={"prepared_panel": dict(metadata)})
    metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()
    columns = ["log_jail_rate", "log_total_beds_rate"]
    analysis = {
        "id": "jail-bed-descriptive-correlation", "method": "correlation",
        "input": "panels.panel", "sample": {"require": columns},
        "columns": columns, "kind": "pearson",
    }
    years = sorted(map(int, frame.year.unique()))
    recipe = _recipe(source.stem.replace("_", "-"), years, [analysis], metadata)
    recipe_path = project / "recipe.yaml"
    recipe_path.write_text(yaml.safe_dump(recipe, sort_keys=False), encoding="utf-8")
    monkeypatch.chdir(project)
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(project))
    _cli("check", "--recipe", str(recipe_path))
    _cli("lock", "--recipe", str(recipe_path))
    run = _cli("run", "--private", "--recipe", str(recipe_path))
    assert run["statuses"]["execution_status"] == "complete", run
    assert run["lock_status"]["status"] == "matched"
    bundle = Path(run["bundle_path"])
    verification = _cli("verify", str(bundle))
    assert verification["integrity"] == verification["reproducibility"] == "pass"
    permissions = json.loads((bundle / "permissions.json").read_text(encoding="utf-8"))
    assert source_id in permissions["sources"]
    panel = pd.read_parquet(bundle / "panels/panel.parquet")
    expected_keys = set(zip(frame.msa_id.astype(str), frame.year.astype(int), strict=True))
    actual_keys = set(zip(panel.geo_id.astype(str), panel.year.astype(int), strict=True))
    assert actual_keys == expected_keys
    assert set(frame.columns) <= set(panel.columns) | {"msa_id", "msa_name"}
    actual = panel.copy()
    if "msa_id" not in actual.columns:
        actual = actual.rename(columns={"geo_id": "msa_id"})
    keys = ["msa_id", "year"]
    actual = actual.sort_values(keys).reset_index(drop=True)[frame.columns]
    expected = frame.sort_values(keys).reset_index(drop=True)
    for column in WHOLE_PIT_COMPONENTS:
        if actual[column].dtype == "Int64" and expected[column].dtype == "Float64":
            assert expected[column].dropna().mod(1).eq(0).all()
            actual[column] = actual[column].astype("Float64")
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)


def test_private_vera_top50_tables_results_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    vintage = os.environ.get(VINTAGE_ENV)
    outputs = os.environ.get(OUTPUTS_ENV)
    if not vintage or not outputs:
        pytest.skip(f"set {VINTAGE_ENV} and {OUTPUTS_ENV}")
    vintage_root, output_root = Path(vintage), Path(outputs)
    output_root = output_root.resolve()
    assert not output_root.exists(), f"fresh output path already exists: {output_root}"
    assert vintage_root.is_dir(), f"missing private vintage baseline: {vintage_root}"
    output_root.mkdir(mode=0o700, parents=True, exist_ok=False)
    panel_path = vintage_root / "top50_msa_longitudinal_2010_2025.parquet"
    hic_path = vintage_root / HIC_RELATIVE
    assert panel_path.is_file(), f"missing approved top-50 panel: {panel_path}"
    assert hic_path.is_dir(), f"missing approved HIC rollups: {hic_path}"
    rebuilt_root = output_root / "rebuilt"
    with patch.object(workflow, "OUT", rebuilt_root), \
         patch.object(workflow, "TOP50_PANEL", panel_path), \
         patch.object(workflow, "HIC_BY_CATEGORY_DIR", hic_path):
        summary = workflow.run()
    assert summary["levels_rows"] == 650
    assert summary["fd_rows_year_gap_1"] == 550
    for name, relative in TABLES.items():
        path = vintage_root / relative
        assert path.is_file(), f"missing vintage {name} table: {path}"
        table = pd.read_parquet(path)
        expected_rows = 650 if name == "levels" else 550
        assert len(table) == expected_rows
        assert table.msa_id.nunique() == 50
        rebuilt_name = f"vera_hic_pit_longitudinal_{name}.parquet"
        rebuilt = pd.read_parquet(rebuilt_root / rebuilt_name)
        pd.testing.assert_frame_equal(rebuilt, table, check_exact=True)
        with monkeypatch.context() as isolated:
            _run_table(output_root, rebuilt_root / rebuilt_name, name, isolated)
