"""Opt-in private Results roundtrip for the three BPS lead rent models."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from pathlib import Path

import pandas as pd
import pytest
import yaml
from scipy.stats import norm, t

from hhplab.geographies.census.regions import census_region
from hhplab.results.workflows._paths import write_result_parquet
from tests.test_historical_prepared_cli import _cli

VINTAGE_ENV = "HHPLAB_HISTORICAL_WINDOW_DIR"
OUTPUTS_ENV = "HHPLAB_HISTORICAL_BPS_OUTPUTS"
RELATIVE_SOURCE = "bps_valuation_rent_channel/bps_valuation_rent_channel_levels.parquet"
GEOMETRY = {"type": "msa", "source": "census_msa_2023"}
DEFINITIONS = Path("data/curated/msa/msa_definitions__census_msa_2023.parquet")
MODELS = {
    "rent_fd_bps_leads_rent_year_fe": ("year", 0.004505932897745222, 0.006590173009840429,
                                        0.49414242657241514),
    "rent_fd_bps_leads_rent_state_year_fe": (
        "primary_state_year", 0.012805931510327372, 0.008135960534208304,
        0.11548944906029107,
    ),
    "rent_fd_bps_leads_rent_region_year_fe": (
        "region_year", 0.0023974184216085694, 0.007310071264377483, 0.7429411362146529,
    ),
}
MEASURES = ["d_log_zori", "d_log_pop", "d_log_bps_valuation_lag1", "year_gap", "lag1_year_gap",
            "primary_state_year", "region_year", "lead_fd_eligible"]


def _analysis(model: str, effect: str) -> dict:
    return {
        "id": model, "method": "regression", "input": "panels.panel",
        "sample": {"require": MEASURES, "drop_singletons": False},
        "outcome": "d_log_zori", "predictors": ["d_log_pop", "d_log_bps_valuation_lag1"],
        "fixed_effects": [effect],
        "inference": {"method": "clustered", "cluster_by": "geo_id"},
    }


def test_private_bps_lead_rent_channel_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    vintage_value, outputs_value = os.environ.get(VINTAGE_ENV), os.environ.get(OUTPUTS_ENV)
    if not vintage_value or not outputs_value:
        pytest.skip(f"set {VINTAGE_ENV} and fresh {OUTPUTS_ENV}")
    vintage, outputs = Path(vintage_value).resolve(), Path(outputs_value).resolve()
    outputs.mkdir(mode=0o700, parents=True, exist_ok=False)
    source = vintage / RELATIVE_SOURCE
    frame = pd.read_parquet(source)
    frame["primary_state_year"] = (
        frame["primary_state"].astype("string") + "_" + frame["year"].astype("string")
    )
    frame["region_year"] = (
        frame["primary_state"].map(census_region).astype("string")
        + "_" + frame["year"].astype("string")
    )
    eligible = frame["year_gap"].eq(1) & frame["lag1_year_gap"].eq(1)
    frame["lead_fd_eligible"] = eligible.astype("float64").where(eligible)
    assert frame["msa_id"].notna().all() and frame["year"].notna().all()
    assert not frame.duplicated(["msa_id", "year"]).any()
    root = outputs / "bps-lead-rent"
    root.mkdir(mode=0o700)
    (root / DEFINITIONS).parent.mkdir(parents=True)
    shutil.copyfile(DEFINITIONS, root / DEFINITIONS)
    (root / "inputs").mkdir()
    parent = root / "inputs/parent.parquet"
    shutil.copyfile(source, parent)
    source_id = "hhplab/bps_valuation_rent_channel_levels"
    parent_record = {"path": "inputs/parent.parquet",
                     "sha256": hashlib.sha256(parent.read_bytes()).hexdigest(),
                     "source_id": source_id}
    lineage = {column: [source_id] for column in MEASURES}
    prepared = root / "inputs/base.parquet"
    metadata = {"preparation": "bps-rent-channel-levels/v1", "parents": [parent_record],
                "source_lineage": lineage}
    write_result_parquet(frame, prepared, index=False,
                         extra={"prepared_panel": dict(metadata)})
    metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()
    years = sorted(map(int, frame.year.unique()))
    title = "Historical BPS lead rent channel"
    recipe = {
        "version": 2, "id": "historical-bps-lead-rent", "title": title,
        "authors": ["HHP-Lab"], "universe": {"years": years},
        "targets": [{"id": "msa", "geometry": GEOMETRY, "outputs": ["panel"]}],
        "datasets": {"base": {"provider": "hhplab", "product": "prepared_panel",
            "version": 1, "native_geometry": GEOMETRY, "geo_column": "msa_id",
            "year_column": "year", "path": "inputs/base.parquet",
            "years": {"years": years}, "params": metadata}},
        "pipelines": [{"id": "build", "target": "msa", "steps": [
            {"resample": {"dataset": "base", "to_geometry": GEOMETRY,
                           "method": "identity", "measures": MEASURES}},
            {"join": {"datasets": ["base"], "join_on": ["geo_id", "year"]}}]}],
        "panels": {"panel": {"ref": {"pipeline": "build", "output": "panel"},
                               "geo_key": "geo_id", "time_key": "year"}},
        "analyses": [_analysis(model, values[0]) for model, values in MODELS.items()],
        "variants": [], "diagnostics": [], "findings": [],
        "results": {"bundle_dir": "results/{id}/{run_id}", "include_panels": ["panel"],
                    "report": {"title": title}},
    }
    recipe_path = root / "recipe.yaml"
    recipe_path.write_text(yaml.safe_dump(recipe, sort_keys=False), encoding="utf-8")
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
    assert source_id in permissions["sources"] and "bundle-metadata" in permissions["sources"]
    tables = json.loads((bundle / "results/results.json").read_text(encoding="utf-8"))
    estimates = tables["regression_estimates"]
    for model, (_, expected_estimate, expected_se, historical_p) in MODELS.items():
        sample = pd.read_parquet(bundle / f"samples/{model}@base.parquet")
        included = sample.loc[sample.included]
        complete = frame.loc[frame.year_gap.eq(1)].dropna(
            subset=["d_log_zori", "d_log_pop", "d_log_bps_valuation_lag1", "year_gap",
                    "lag1_year_gap", "primary_state"]
        )
        complete = complete.loc[complete.lead_fd_eligible.notna()]
        expected_keys = set(
            zip(complete.msa_id.astype(str), complete.year.astype(int), strict=True)
        )
        actual_keys = set(
            zip(included.geo_id.astype(str), included.year.astype(int), strict=True)
        )
        assert actual_keys == expected_keys
        row = next(item for item in estimates if item["analysis"] == model
                   and item["term"] == "d_log_bps_valuation_lag1")
        assert row["estimate"] == pytest.approx(float(expected_estimate), abs=1e-10, rel=1e-8)
        assert row["se"] == pytest.approx(expected_se, abs=1e-10, rel=1e-8)
        statistic = abs(expected_estimate / expected_se)
        assert 2 * norm.sf(statistic) == pytest.approx(historical_p)
        assert len(included) == 660
        assert included.geo_id.nunique() == 131
        assert row["df"] == 130
        assert row["p"] == pytest.approx(2 * t.sf(statistic, row["df"]))
