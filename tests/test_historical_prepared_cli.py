"""Private RecipeV2 CLI probes for an annual panel and an end-of-period cross-section.

These exercise identity resampling. They do not certify upstream lineage.
"""

import hashlib
import json
import os
import shutil
from pathlib import Path

import pandas as pd
import pytest
import yaml
from typer.testing import CliRunner

from hhplab.cli.results import results_app
from hhplab.results.workflows._paths import write_result_parquet

GEOMETRY = {"type": "msa", "source": "census_msa_2023"}
DEFINITIONS = Path("data/curated/msa/msa_definitions__census_msa_2023.parquet")
BPS = "bps_valuation_benchmark/bps_valuation_distinctness.parquet"
POVERTY = "poverty_longitudinal/poverty_longitudinal_levels.parquet"
PERIOD = (2010, 2014)
YEARS = [2015, 2016, 2017, 2018, 2019, 2020, 2022, 2023, 2024, 2025]
BPS_COLUMNS = ["supply_constraint_bps", "log_mean_mix_adjusted_value_per_unit_1014"]
LEVELS_COLUMNS = ["log_zori", "log_unshelt_rate", "log_pop", "poverty_rate"]


def _recipe(cross_section: bool, prepared: Path, metadata: dict) -> dict:
    name = "bps-period" if cross_section else "poverty-levels"
    years = {"years": [PERIOD[1]] if cross_section else YEARS}
    measures = BPS_COLUMNS if cross_section else LEVELS_COLUMNS
    analysis = {"id": "historical", "input": "panels.panel", "sample": {"require": measures}}
    if cross_section:
        analysis.update(method="correlation", columns=measures, kind="pearson")
    else:
        analysis.update(
            method="regression", outcome="log_unshelt_rate",
            predictors=["log_zori", "log_pop", "poverty_rate"],
            fixed_effects=["geo_id", "year"],
            inference={"method": "clustered", "cluster_by": "geo_id"},
        )
        analysis["sample"]["drop_singletons"] = False
    title = "BPS 2010–2014 period ending 2014" if cross_section else "Poverty levels"
    prepared_metadata = dict(metadata)
    prepared_metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()
    return {
        "version": 2, "id": name, "title": title, "authors": ["HHP-Lab"],
        "universe": years,
        "targets": [{"id": "msa", "geometry": GEOMETRY, "outputs": ["panel"]}],
        "datasets": {"base": {
            "provider": "hhplab", "product": "prepared_panel", "version": 1,
            "native_geometry": GEOMETRY, "geo_column": "msa_id", "year_column": "year",
            "path": "inputs/base.parquet", "years": years, "params": prepared_metadata,
        }},
        "pipelines": [{"id": "build", "target": "msa", "steps": [
            {"resample": {"dataset": "base", "to_geometry": GEOMETRY,
                          "method": "identity", "measures": measures}},
            {"join": {"datasets": ["base"], "join_on": ["geo_id", "year"]}},
        ]}],
        "panels": {"panel": {"ref": {"pipeline": "build", "output": "panel"},
                             "geo_key": "geo_id", "time_key": "year"}},
        "analyses": [analysis], "variants": [], "findings": [],
        "results": {"bundle_dir": "results/{id}/{run_id}", "include_panels": ["panel"],
                    "report": {"title": title}},
    }


def _cli(*args: str) -> dict:
    result = CliRunner().invoke(results_app, [*args, "--json"])
    assert result.exit_code == 0, (result.output, result.exception)
    return json.loads(result.stdout)


@pytest.mark.parametrize("source", [BPS, POVERTY], ids=["period", "levels"])
def test_private_prepared_cli(source, monkeypatch):
    base = os.environ.get("HHPLAB_HISTORICAL_VINTAGE_DIR")
    output = os.environ.get("HHPLAB_HISTORICAL_CLI_OUTPUTS")
    if not base or not output:
        pytest.skip("set HHPLAB_HISTORICAL_VINTAGE_DIR and HHPLAB_HISTORICAL_CLI_OUTPUTS")
    root = Path(output).resolve() / Path(source).stem
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    (root / DEFINITIONS).parent.mkdir(parents=True)
    shutil.copyfile(DEFINITIONS, root / DEFINITIONS)
    original = Path(base).resolve() / source
    frame = pd.read_parquet(original)
    cross_section = source == BPS
    prepared = root / "inputs/base.parquet"
    parent = root / "inputs/parent.parquet"
    prepared.parent.mkdir()
    shutil.copyfile(original, parent)
    source_id = f"hhplab/{Path(source).stem}"
    columns = BPS_COLUMNS if cross_section else LEVELS_COLUMNS
    metadata = {
        "preparation": "bps-period-end/v1" if cross_section else "poverty-rent-years/v1",
        "parents": [{"path": "inputs/parent.parquet",
                     "sha256": hashlib.sha256(parent.read_bytes()).hexdigest(),
                     "source_id": source_id}],
        "source_lineage": {measure: [source_id] for measure in columns},
    }
    if cross_section:
        assert frame.msa_id.is_unique and "year" not in frame
        frame["year"] = PERIOD[1]
        metadata["reference_period"] = list(PERIOD)
    else:
        frame = frame.loc[frame.year.isin(YEARS)].copy()
    write_result_parquet(frame, prepared, extra={"prepared_panel": metadata})
    spec = _recipe(cross_section, prepared, metadata)
    assert not frame.duplicated(["msa_id", "year"]).any()
    recipe = root / "recipe.yaml"
    recipe.write_text(yaml.safe_dump(spec, sort_keys=False), encoding="utf-8")
    monkeypatch.chdir(root)
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(root))
    _cli("check", "--recipe", str(recipe))
    _cli("lock", "--recipe", str(recipe))
    run = _cli("run", "--private", "--recipe", str(recipe))
    assert run["statuses"]["execution_status"] == "complete", run
    bundle = Path(run["bundle_path"])
    assert run["lock_status"]["status"] == "matched"
    verification = _cli("verify", str(bundle))
    assert verification["integrity"] == verification["reproducibility"] == "pass"
    sources = json.loads((bundle / "permissions.json").read_text())["sources"]
    assert source_id in sources and "hhplab/prepared_panel" not in sources
    sample = pd.read_parquet(bundle / "samples/historical@base.parquet")
    included = sample.loc[sample.included]
    expected = frame[frame.year.isin(spec["universe"]["years"])].dropna(
        subset=BPS_COLUMNS if cross_section else LEVELS_COLUMNS
    )
    assert len(included) == len(expected)
    assert set(zip(included.geo_id.astype(str), included.year, strict=True)) == set(
        zip(expected.msa_id.astype(str), expected.year, strict=True)
    )
    tables = json.loads((bundle / "results/results.json").read_text())
    if cross_section:
        summary = original.parent / "bps_valuation_benchmark_summary.json"
        reference = json.loads(summary.read_text())
        row = tables["correlations"][0]
        assert row["n"] == reference["distinctness_msa_count"]
        assert row["r"] == pytest.approx(reference["distinctness_correlation"], abs=1e-12)
    else:
        rent = next(row for row in tables["regression_estimates"] if row["term"] == "log_zori")
        assert rent["estimate"] == pytest.approx(0.8733450747795851, abs=1e-10)
