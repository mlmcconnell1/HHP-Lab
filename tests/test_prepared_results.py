"""Prepared-panel lineage and offline replay integration coverage."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest
import yaml
from typer.testing import CliRunner

from hhplab.cli.results import results_app
from hhplab.recipe.loader import load_recipe
from hhplab.recipe.results_plan import plan_results
from hhplab.results.runner import _check_prepared_values, check_results
from hhplab.results.verify import _check_integrity, _verify_prepared_lineage
from hhplab.results.workflows._paths import write_result_parquet

GEOMETRY = {"type": "county", "vintage": 2020, "source": "synthetic"}
MEASURES = ["population", "pit_total"]
SOURCE_LINEAGE = {
    "population": ["census/acs5"],
    "pit_total": ["hud/pit"],
}
PANEL = pd.DataFrame(
    {
        "county_id": ["01001", "01001", "02013", "02013", "04013", "04013"],
        "year": [2020, 2021, 2020, 2021, 2020, 2021],
        "population": [100.0, 110.0, 200.0, 220.0, 300.0, 290.0],
        "pit_total": [10.0, 11.0, 18.0, 22.0, 36.0, 31.0],
    }
)
YEARS = [2020, 2021]


def _recipe(prepared_path: str, metadata: dict) -> dict:
    return {
        "version": 2,
        "id": "prepared-lineage-roundtrip",
        "title": "Prepared lineage roundtrip",
        "authors": ["test"],
        "universe": {"years": YEARS},
        "targets": [{"id": "counties", "geometry": GEOMETRY, "outputs": ["panel"]}],
        "datasets": {
            "base": {
                "provider": "hhplab",
                "product": "prepared_panel",
                "version": 1,
                "native_geometry": GEOMETRY,
                "geo_column": "county_id",
                "year_column": "year",
                "path": prepared_path,
                "years": {"years": YEARS},
                "params": metadata,
            }
        },
        "pipelines": [
            {
                "id": "build",
                "target": "counties",
                "steps": [
                    {
                        "resample": {
                            "dataset": "base",
                            "to_geometry": GEOMETRY,
                            "method": "identity",
                            "measures": MEASURES,
                        }
                    },
                    {"join": {"datasets": ["base"], "join_on": ["geo_id", "year"]}},
                ],
            }
        ],
        "panels": {
            "panel": {
                "ref": {"pipeline": "build", "output": "panel"},
                "geo_key": "geo_id",
                "time_key": "year",
            }
        },
        "analyses": [
            {
                "id": "association",
                "method": "correlation",
                "input": "panels.panel",
                "sample": {"require": MEASURES},
                "columns": MEASURES,
                "kind": "pearson",
            }
        ],
        "variants": [],
        "findings": [],
        "results": {
            "bundle_dir": "results/{id}/{run_id}",
            "include_panels": ["panel"],
            "report": {"title": "Prepared lineage roundtrip"},
        },
    }


def _invoke(*args: str):
    return CliRunner().invoke(results_app, [*args, "--json"])


def test_identity_join_rejects_fractional_count_truncation():
    from types import SimpleNamespace

    spec = SimpleNamespace(
        geo_column="msa_id", year_column="year",
        params={"source_lineage": {"pit_sheltered": ["hud/pit"]}},
    )
    prepared = pd.DataFrame({
        "msa_id": ["10001", "10002"], "year": [2020, 2020],
        "pit_sheltered": pd.Series([2.5, 4.0], dtype="Float64"),
    })
    result = prepared.rename(columns={"msa_id": "geo_id"})
    result["pit_sheltered"] = pd.Series([2, 4], dtype="Int64")
    _check_prepared_values(spec, prepared, result.iloc[1:])
    with pytest.raises(ValueError, match="changed 'pit_sheltered'"):
        _check_prepared_values(spec, prepared, result)


def test_prepared_results_preserve_lineage_permissions_and_offline_replay(tmp_path, monkeypatch):
    project = tmp_path / "project"
    output = tmp_path / "output"
    project.mkdir()
    inputs = project / "inputs"
    inputs.mkdir()
    parent_acs = inputs / "acs.csv"
    parent_pit = inputs / "pit.csv"
    parent_acs.write_text("synthetic acs source\n", encoding="utf-8")
    parent_pit.write_text("synthetic pit source\n", encoding="utf-8")
    parents = [
        {
            "path": "inputs/acs.csv",
            "sha256": hashlib.sha256(parent_acs.read_bytes()).hexdigest(),
            "source_id": "census/acs5",
        },
        {
            "path": "inputs/pit.csv",
            "sha256": hashlib.sha256(parent_pit.read_bytes()).hexdigest(),
            "source_id": "hud/pit",
        },
    ]
    prepared = inputs / "prepared.parquet"
    metadata = {
        "preparation": "synthetic-panel-join/v1",
        "parents": parents,
        "source_lineage": SOURCE_LINEAGE,
    }
    write_result_parquet(PANEL, prepared, extra={"prepared_panel": metadata})
    metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()

    recipe_path = project / "recipe.yaml"
    recipe_path.write_text(
        yaml.safe_dump(_recipe("inputs/prepared.parquet", metadata), sort_keys=False),
        encoding="utf-8",
    )
    monkeypatch.chdir(project)
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(output))

    check = _invoke("check", "--recipe", str(recipe_path))
    assert check.exit_code == 0, (check.output, check.exception)
    assert json.loads(check.stdout)["status"] == "ready"
    recipe = load_recipe(recipe_path)
    original_plan = plan_results(recipe, original_recipe_bytes=recipe_path.read_bytes())
    changed_parent_recipe = recipe.model_copy(deep=True)
    changed_parent_recipe.datasets["base"].params["parents"][0]["sha256"] = "f" * 64
    changed_parent_plan = plan_results(
        changed_parent_recipe,
        original_recipe_bytes=recipe_path.read_bytes(),
    )
    assert original_plan.panels[0].source_ids == ("census/acs5", "hud/pit")
    assert original_plan.panels[0].build_spec_hash != changed_parent_plan.panels[0].build_spec_hash
    lock = _invoke("lock", "--recipe", str(recipe_path))
    assert lock.exit_code == 0, (lock.output, lock.exception)
    run = _invoke("run", "--private", "--recipe", str(recipe_path))
    assert run.exit_code == 0, (run.output, run.exception)
    completed = json.loads(run.stdout)
    assert completed["statuses"]["execution_status"] == "complete"
    assert completed["lock_status"]["status"] == "matched"
    bundle = Path(completed["bundle_path"])

    permissions = json.loads((bundle / "permissions.json").read_text(encoding="utf-8"))
    assert {"census/acs5", "hud/pit"} <= set(permissions["sources"])
    for source_id in ("census/acs5", "hud/pit"):
        source = permissions["sources"][source_id]
        assert source["terms_origin"] == "catalog"
        assert any(item["url"].startswith("https://") for item in source["evidence"])

    measure_rows = json.loads((bundle / "measures.json").read_text(encoding="utf-8"))[
        "panels"
    ]["measures"]
    by_column = {row["column"]: row["source_lineage"] for row in measure_rows}
    assert by_column["population"] == ["census/acs5"]
    assert by_column["pit_total"] == ["hud/pit"]

    with parent_pit.open("a", encoding="utf-8") as parent_file:
        parent_file.write("changed synthetic pit source\n")
    verify = _invoke("verify", str(bundle))
    assert verify.exit_code == 0, (verify.output, verify.exception)
    report = json.loads(verify.stdout)
    assert report["integrity"] == report["reproducibility"] == "pass"

    # Swap two valid parent IDs in memory. The union of sources still matches,
    # so only a column-by-column comparison can detect the discrepancy.
    resolved = json.loads((bundle / "recipe/resolved.json").read_text(encoding="utf-8"))
    params = resolved["recipe"]["datasets"]["base"]["params"]
    params["source_lineage"] = {"population": ["hud/pit"], "pit_total": ["census/acs5"]}
    panel_path = bundle / "panels/panel.parquet"
    saved = pd.read_parquet(panel_path)
    saved.attrs["results_source_parquet_bytes"] = panel_path.read_bytes()
    errors, _, _, record = _check_integrity(bundle)
    assert not errors
    with pytest.raises(ValueError, match="source lineage differs"):
        _verify_prepared_lineage(bundle, resolved, {"panel": saved}, record)

    rerun = _invoke("run", "--private", "--recipe", str(recipe_path))
    assert rerun.exit_code != 0
    assert "digest mismatch" in rerun.output

    stale_check = check_results(
        recipe,
        original_recipe_bytes=recipe_path.read_bytes(),
        project_root=project,
    )
    assert stale_check["status"] == "failed"
    assert any("digest mismatch" in item["message"] for item in stale_check["issues"])

    frame_check = check_results(
        recipe,
        original_recipe_bytes=recipe_path.read_bytes(),
        project_root=project,
        panel_frames={"panel": PANEL},
    )
    assert frame_check["status"] == "failed"
    assert any("omit panel_frames" in item["message"] for item in frame_check["issues"])
