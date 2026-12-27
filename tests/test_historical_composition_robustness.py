"""Private Results CLI roundtrips for composition robustness model groups."""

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
from scipy.stats import norm
from scipy.stats import t as student_t

from hhplab.results.workflows import analyze_composition_rent_population_robustness as workflow
from hhplab.results.workflows._paths import write_result_parquet
from tests.test_historical_prepared_cli import DEFINITIONS, _cli
from tests.test_historical_prepared_regressions import _recipe, _source_metadata

WINDOW_ENV = "HHPLAB_HISTORICAL_WINDOW_DIR"
OUTPUT_ENV = "HHPLAB_HISTORICAL_ROBUST_OUTPUTS"
COMPOSITION = "composition_rent_population"
FD_GROUPS = {
    "renter_household_share": workflow.FD_RENTER_SHARE_SPECS,
    "local_income": workflow.FD_LOCAL_INCOME_SPECS,
    "employment_labor_force": workflow.FD_EMPLOYMENT_LABOR_FORCE_SPECS,
    "income_inequality": workflow.FD_INCOME_INEQUALITY_SPECS,
}
GROUPS = {
    **{f"{key}-fd": (workflow.FD_INPUTS[key], specs) for key, specs in FD_GROUPS.items()},
    **{
        f"{key}-levels": (
            path, tuple(spec for spec in workflow.LEVEL_FE_SPECS if spec.family == key)
        )
        for key, path in workflow.LEVEL_INPUTS.items()
    },
}


def test_robustness_inventory():
    models = [spec.model for _, specs in GROUPS.values() for spec in specs]
    assert len(models) == len(set(models)) == 74


@pytest.mark.parametrize("group", GROUPS)
def test_private_composition_robustness_cli(group, monkeypatch):
    window = os.environ.get(WINDOW_ENV)
    outputs = os.environ.get(OUTPUT_ENV)
    if not window or not outputs:
        pytest.skip(f"set {WINDOW_ENV} and fresh {OUTPUT_ENV}")
    filename, specs = GROUPS[group]
    assert specs
    folder = Path(window).resolve() / COMPOSITION
    source = folder / filename.name
    reference = pd.read_parquet(folder / workflow.ROBUSTNESS_PARQUET.name)
    assert set(reference.model) == {
        s.model for _, group_specs in GROUPS.values() for s in group_specs
    }
    frame = pd.read_parquet(source)
    assert not frame.duplicated(["msa_id", "year"]).any()
    analyses = []
    expected = {}
    correction = {}
    measures = set()
    for spec in specs:
        sample = workflow._prepare_sample(frame, spec)
        expected[spec.model] = set(zip(sample.msa_id.astype(str), sample.year, strict=True))
        # Historical statsmodels counted every dummy. Results removes metro
        # effects nested in the cluster and counts independent columns.
        historical_width = workflow._design_matrix(sample, spec).shape[1]
        reduced = sample[list(spec.predictors)].astype(float)
        reduced["intercept"] = 1.0
        for effect in spec.fixed_effects:
            if effect != "msa_id":
                indicators = pd.get_dummies(
                    workflow._effect_series(sample, effect), drop_first=True, dtype=float
                )
                reduced = pd.concat([reduced, indicators], axis=1)
        k = np.linalg.matrix_rank(reduced.to_numpy())
        correction[spec.model] = k, np.sqrt((len(sample) - historical_width) / (len(sample) - k))
        for column in spec.derived_columns:
            if column.name in frame:
                pd.testing.assert_series_equal(
                    frame.loc[sample.index, column.name], sample[column.name]
                )
            frame[column.name] = sample[column.name]
        fixed = ["geo_id" if c == "msa_id" else c for c in spec.fixed_effects]
        for effect in fixed:
            if effect in {"region_year", "primary_state_year"}:
                frame[effect] = workflow._effect_series(frame, effect)
        required = [spec.outcome, *spec.predictors, *fixed]
        measures.update(required)
        analyses.append({
            "id": spec.model, "method": "regression", "input": "panels.panel",
            "sample": {"require": required, "drop_singletons": False},
            "outcome": spec.outcome, "predictors": list(spec.predictors),
            "fixed_effects": fixed,
            "inference": {"method": "clustered", "cluster_by": "geo_id"},
        })
    root = Path(outputs).resolve() / group
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    (root / "inputs").mkdir()
    (root / DEFINITIONS).parent.mkdir(parents=True)
    shutil.copyfile(DEFINITIONS, root / DEFINITIONS)
    prepared = root / "inputs/base.parquet"
    source_id = f"hhplab/{source.stem}"
    meta = _source_metadata(prepared, [(source, source_id)], sorted(measures - {"geo_id", "year"}))
    write_result_parquet(frame, prepared, index=False, extra={"prepared_panel": dict(meta)})
    meta["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()
    data = _recipe(group.replace("_", "-"), sorted(map(int, frame.year.unique())), analyses, meta)
    recipe = root / "recipe.yaml"
    recipe.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    monkeypatch.chdir(root)
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(root))
    _cli("check", "--recipe", str(recipe))
    _cli("lock", "--recipe", str(recipe))
    run = _cli("run", "--private", "--recipe", str(recipe))
    assert run["statuses"]["execution_status"] == "complete"
    assert run["lock_status"]["status"] == "matched"
    bundle = Path(run["bundle_path"])
    verified = _cli("verify", str(bundle))
    assert verified["integrity"] == verified["reproducibility"] == "pass"
    permissions = json.loads((bundle / "permissions.json").read_text())
    assert source_id in permissions["sources"]
    tables = json.loads((bundle / "results/results.json").read_text())
    estimates = {(r["analysis"], r["term"]): r for r in tables["regression_estimates"]}
    fits = {r["analysis"]: r for r in tables["regression_fit"]}
    for model, keys in expected.items():
        saved = pd.read_parquet(bundle / f"samples/{model}@base.parquet")
        actual = saved.loc[saved.included]
        assert set(zip(actual.geo_id.astype(str), actual.year, strict=True)) == keys
    rows = reference.loc[reference.model.isin(expected)]
    assert set(zip(rows.model, rows.term, strict=True)) == set(estimates)
    for row in rows.itertuples():
        found = estimates[row.model, row.term]
        assert len(expected[row.model]) == row.nobs
        assert found["estimate"] == pytest.approx(row.estimate, rel=1e-8, abs=1e-10)
        k, scale = correction[row.model]
        assert fits[row.model]["k_dof"] == k
        expected_se = row.std_error * scale
        assert found["se"] == pytest.approx(expected_se, rel=1e-8, abs=1e-10)
        assert found["df"] == row.clusters - 1
        assert row.p_value == pytest.approx(2 * norm.sf(abs(row.estimate / row.std_error)))
        statistic = abs(row.estimate / expected_se)
        assert found["p"] == pytest.approx(2 * student_t.sf(statistic, row.clusters - 1))
