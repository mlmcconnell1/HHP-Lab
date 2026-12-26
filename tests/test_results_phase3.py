"""Portable evidence for a generated IV specification and its downstream sample."""

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml
from scipy import stats
from typer.testing import CliRunner

from hhplab.cli.main import app
from hhplab.recipe.loader import load_recipe
from hhplab.results.runner import replay_results, run_results
from hhplab.results.verify import verify_bundle
from tests.test_results_runner import _recipe, _replay_inputs
from tests.test_results_verify import _refresh_inventory

CELL = "fit@sensitivity__early__cluster"
N_GEOS = 16
YEARS = [2020, 2021, 2022]
MISSING = (0, 2020)


def _inputs():
    data = _recipe().model_dump(mode="json", by_alias=True, exclude_none=True)
    fit = data["analyses"][0]
    downstream = {**fit, "id": "downstream", "sample_from": ["fit@base", CELL]}
    fit.update(estimator="2sls", endogenous=["x"], instruments=["z", "w"])
    data["analyses"] = [downstream, fit]
    data["variants"] = [
        {"id": "early", "applies_to": ["fit"], "override": {"sample.exclude_years": [2022]}},
        {"id": "cluster", "applies_to": ["fit"], "override": {
            "inference": {"method": "clustered", "cluster_by": "geo_id"}}},
        {"id": "check", "applies_to": ["fit"], "stack": ["early", "cluster"]},
    ]
    data["grids"] = [{"id": "sensitivity", "applies_to": ["fit"],
                      "axes": [["early"], ["cluster"]]}]
    data["findings"] = [{
        "id": "effect",
        "claim": "The synthetic coefficient is close to two.",
        "criteria_source": {"estimate": {"analysis": "fit", "term": "x"}},
        "bands": [{"label": "similar", "public_verdict": "supports_claim",
                   "equivalent_to": {"value": 2.0, "margin": 0.8}}],
        "robustness": {"variants": [CELL.split("@")[1]]},
    }]
    frame = pd.MultiIndex.from_product(
        [range(N_GEOS), YEARS], names=["geo_id", "year"]
    ).to_frame(index=False)
    rng = np.random.default_rng(130)
    frame["z"], frame["w"], shock, noise = rng.normal(size=(4, len(frame)))
    frame["x"] = frame.z + frame.w + shock
    frame["y"] = 2 * frame.x + shock + noise
    frame.loc[frame.geo_id.eq(MISSING[0]) & frame.year.eq(MISSING[1]), "z"] = np.nan
    frame["geo_id"] = frame.geo_id.astype(str)
    return data, frame


def _run(tmp_path, data, frame, *, private=True):
    result = run_results(
        load_recipe(data), original_recipe_bytes=yaml.safe_dump(data).encode(),
        outputs_root=tmp_path, panel_frames={"panel": frame}, private=private,
        allow_unknown_aggregates=False,
    )
    return Path(result["bundle_path"])


def test_generated_iv_replay_and_evidence(tmp_path):
    original = _run(tmp_path, *_inputs())
    root = original.rename(tmp_path / "portable")
    manifest = json.loads((root / "manifest.json").read_text())
    assert manifest["execution_status"] == "complete", manifest["analysis_statuses"]
    sample = pd.read_parquet(root / "samples/downstream@base.parquet")
    included = sample[sample.included]
    assert set(zip(included.geo_id, included.year, strict=True)) == {
        (str(i), year) for i in range(N_GEOS) for year in YEARS
        if year != 2022 and (i, year) != MISSING
    }
    path = root / "results/iv.json"
    evidence = json.loads(path.read_text())
    assert CELL in evidence and "fit@check" in evidence
    assert evidence[CELL]["result_key"] == CELL
    assert evidence[CELL]["schema_version"] == "1.0"
    finding = json.loads((root / "findings.json").read_text())["findings"][0]
    assert CELL.split("@")[1] in finding["variants"]
    report = verify_bundle(root)
    assert report.reproducibility == "pass", report
    evidence[CELL] = {}
    path.write_text(json.dumps(evidence))
    sample.loc[0, "reason"] = "changed_exclusion"
    sample.to_parquet(root / "samples/downstream@base.parquet", index=False)
    _refresh_inventory(root)
    tampered = verify_bundle(root)
    assert tampered.integrity == "pass"
    assert tampered.reproducibility == "fail"
    assert any("iv.json" in item["path"] for item in tampered.differences)
    assert any("downstream@base.parquet" in item["path"] for item in tampered.differences)


def test_public_wild_iv_keeps_full_set_and_declines_scalar_finding(tmp_path):
    data, frame = _inputs()
    fit = data["analyses"][1]
    fit["inference"] = {"method": "wild_cluster_bootstrap", "cluster_by": "geo_id",
                        "reps": 19, "seed": 37, "weight_type": "webb"}
    data["findings"][0].pop("robustness")
    data.update(analyses=[fit], variants=[], grids=[])
    frame.attrs["results_source_lineage_by_column"] = {col: ["hud/pit"] for col in frame}
    root = _run(tmp_path, data, frame, private=False)
    evidence = json.loads((root / "results/iv.json").read_text())["fit@base"]
    assert evidence["bootstrap"]["seed"] == 37
    first = evidence["first_stage"]
    assert first["denominator_df"] == N_GEOS - 1
    assert first["p_value"] == pytest.approx(
        stats.f.sf(first["f_statistic"], first["numerator_df"], N_GEOS - 1)
    )
    assert any(point["beta"] == 0 for point in evidence["anderson_rubin"]["tests"])
    assert evidence["anderson_rubin"]["tests"]
    assert "Anderson–Rubin" in (root / "report/index.html").read_text()
    finding = json.loads((root / "findings.json").read_text())["findings"][0]
    assert finding["base"]["status"] == "not_evaluated"
    report = verify_bundle(root)
    assert report.reproducibility == "pass", report


@pytest.mark.parametrize(("source", "restricted"), [
    ("zillow/zori", True), ("unregistered/instrument", False),
])
def test_instrument_restriction_follows_dependency(tmp_path, source, restricted):
    data, frame = _inputs()
    lineage = {column: ["hud/pit"] for column in frame if column != "z"}
    lineage["z"] = [source]
    frame.attrs["results_source_lineage_by_column"] = lineage
    root = _run(tmp_path, data, frame, private=False)
    withheld = json.loads((root / "withheld.json").read_text())["withheld"]
    affected = {"samples/downstream@base.parquet", f"samples/{CELL}.parquet"}
    hidden = {item["path"] for item in withheld}
    if restricted:
        assert affected <= hidden
    else:
        assert affected.isdisjoint(hidden)
        assert (root / "samples/downstream@base.parquet").is_file()
    report = verify_bundle(root)
    assert report.integrity == "pass", report
    assert report.reproducibility == ("partial" if restricted else "pass"), report


def test_check_json_preserves_grid_and_upstream_ids(tmp_path):
    data, _ = _inputs()
    path = tmp_path / "recipe.yaml"
    path.write_text(yaml.safe_dump(data))
    response = CliRunner().invoke(app, ["results", "check", "--recipe", str(path), "--json"])
    assert response.exit_code == 0, response.output
    plan = json.loads(response.output)["plan"]
    assert plan["grid_counts"] == {"sensitivity": 1}
    assert plan["analysis_dependencies"]["downstream@base"] == ["fit@base", CELL, "panel:panel"]
    locked = CliRunner().invoke(app, [
        "results", "lock", "--recipe", str(path), "--outputs-root", str(tmp_path), "--json"
    ])
    assert locked.exit_code == 0, locked.output
    record = json.loads(locked.output)["lock"]
    assert record["component_hashes"] == plan["component_hashes"]


def test_restricted_predicate_withholds_dependent_membership(tmp_path):
    data, frame = _inputs()
    upstream = {**data["analyses"][0], "id": "original", "sample_from": [],
                "sample": {"geographies": {"exclude": {"column": "flag", "equals": 1}}}}
    downstream = {**data["analyses"][0], "sample_from": ["original@base"]}
    data.update(analyses=[downstream, upstream], variants=[], grids=[], findings=[])
    frame["flag"] = frame.geo_id.eq("1").astype(int)
    frame.attrs["results_source_lineage_by_column"] = {
        column: ["zillow/zori" if column == "flag" else "hud/pit"] for column in frame
    }
    root = _run(tmp_path, data, frame, private=False)
    withheld = json.loads((root / "withheld.json").read_text())["withheld"]
    assert {"samples/original@base.parquet", "samples/downstream@base.parquet"} <= {
        item["path"] for item in withheld
    }
    assert verify_bundle(root).integrity == "pass"


def test_failed_iv_blocks_only_dependents():
    data, frame = _inputs()
    data["analyses"].append({**data["analyses"][0], "id": "independent", "sample_from": []})
    frame["w"] = frame.z
    resolved, execution = _replay_inputs(load_recipe(data))
    results = replay_results(resolved, execution, {"panel": frame})["analyses"]
    assert results["fit@base"]["status"] == "failed"
    assert results["downstream@base"]["error"]["code"] == "upstream_analysis_failed"
    assert results["independent@base"]["status"] == "complete"


def test_orthogonal_instrument_cannot_identify_a_single_predictor():
    data, frame = _inputs()
    fit = {**data["analyses"][1], "instruments": ["z"]}
    data.update(analyses=[fit], variants=[], grids=[], findings=[])
    design = np.random.default_rng(99).normal(size=(len(frame), 2))
    frame["z"], frame["x"] = np.linalg.qr(design - design.mean(axis=0))[0].T
    resolved, execution = _replay_inputs(load_recipe(data))
    result = replay_results(resolved, execution, {"panel": frame})["analyses"]["fit@base"]
    assert result["status"] == "failed"
    assert "underidentified" in result["error"]["message"]


@pytest.mark.parametrize("level", [0.8, 0.99])
def test_generated_cell_matches_explicit_variant(level):
    data, frame = _inputs()
    fit = {**data["analyses"][0], "id": "fit", "sample_from": []}
    data.update(analyses=[fit], parameters={"level": level}, findings=[])
    data["variants"][1]["override"] = {"ci_level": {"param": "level"}}
    generated, generated_execution = _replay_inputs(load_recipe(data))
    data.update(grids=[], variants=[{
        "id": CELL.split("@")[1], "applies_to": ["fit"],
        "override": {"sample.exclude_years": [2022], "ci_level": level},
    }])
    explicit, explicit_execution = _replay_inputs(load_recipe(data))
    assert generated["plan"]["analyses"][-1] == explicit["plan"]["analyses"][-1]
    left = replay_results(generated, generated_execution, {"panel": frame})
    right = replay_results(explicit, explicit_execution, {"panel": frame})
    pd.testing.assert_frame_equal(left["samples"][CELL], right["samples"][CELL])
    assert left["analyses"][CELL] == right["analyses"][CELL]


@pytest.mark.parametrize("target", ["binding", "grid_counts"])
def test_tampered_plan_rejected_before_estimation(target):
    data, frame = _inputs()
    resolved, execution = _replay_inputs(load_recipe(data))
    plan = resolved["plan"]
    if target == "binding":
        plan["analysis_dependencies"]["downstream@base"] = ["fit@base"]
    else:
        plan["grid_counts"]["sensitivity"] += 1
    with pytest.raises(ValueError, match="spec_hash"):
        replay_results(resolved, execution, {"panel": frame})


@pytest.mark.parametrize("instruments", [["z"], ["z", "w"]], ids=["just", "over"])
@pytest.mark.parametrize("method", ["classical", "hc1", "clustered"])
def test_iv_against_explicit_year_dummies(instruments, method):
    """Compare the absorbed estimator to a full dummy-variable projection."""
    data, frame = _inputs()
    fit = data["analyses"][1]
    fit.update(fixed_effects=["year"], instruments=instruments, inference={"method": method})
    if method == "clustered":
        fit["inference"]["cluster_by"] = "geo_id"
    data.update(analyses=[fit], variants=[], grids=[], findings=[])
    resolved, execution = _replay_inputs(load_recipe(data))
    replay = replay_results(resolved, execution, {"panel": frame})
    result = replay["analyses"]["fit@base"]
    assert result["status"] == "complete", result.get("error")
    row = next(item for item in result["regression_estimates"] if item["term"] == "x")
    complete = frame.dropna(subset=instruments)
    effects = pd.get_dummies(complete.year, dtype=float).to_numpy()
    z = np.column_stack((complete[instruments], effects))
    x = np.column_stack((complete.x, effects))
    y = complete.y.to_numpy()
    q, _ = np.linalg.qr(z)
    projected = q @ (q.T @ x)
    coefficients = np.linalg.lstsq(projected, y, rcond=None)[0]
    residual = y - x @ coefficients
    n, k = x.shape
    bread = np.linalg.inv(projected.T @ projected)
    scores = projected * residual[:, None]
    if method == "classical":
        covariance = bread * (residual @ residual) / (n - k)
    elif method == "hc1":
        covariance = bread @ scores.T @ scores @ bread * n / (n - k)
    else:
        grouped = pd.DataFrame(scores).groupby(complete.geo_id.to_numpy()).sum().to_numpy()
        correction = N_GEOS / (N_GEOS - 1) * (n - 1) / (n - k)
        covariance = bread @ grouped.T @ grouped @ bread * correction
    assert result["regression_fit"]["n"] == n
    assert row["estimate"] == pytest.approx(coefficients[0], abs=1e-10)
    assert row["se"] == pytest.approx(np.sqrt(covariance[0, 0]), abs=1e-10)


@pytest.mark.parametrize("weak", [True, False], ids=["disconnected", "empty"])
def test_ar_set_on_orthogonal_design(weak):
    """A weak first stage accepts both tails. A conflicting second IV rejects every point."""
    data, frame = _inputs()
    fit = data["analyses"][1]
    fit.update(inference={"method": "classical"}, instruments=["z"] if weak else ["z", "w"])
    data.update(analyses=[fit], variants=[], grids=[], findings=[])
    columns = np.random.default_rng(55).normal(size=(len(frame), 4))
    z, w, u, v = np.linalg.qr(columns - columns.mean(axis=0))[0].T
    frame["z"], frame["w"] = z, w
    frame["x"] = (0.01 if weak else 1.0) * z + u
    frame["y"] = z + v if weak else frame.x + 100 * w + v
    resolved, execution = _replay_inputs(load_recipe(data))
    replay = replay_results(resolved, execution, {"panel": frame})
    evidence = replay["analyses"]["fit@base"]["iv"]
    ar = evidence["anderson_rubin"]
    if weak:
        assert evidence["first_stage"]["f_statistic"] == pytest.approx((len(frame) - 2) * 0.01**2)
        assert ar["edge_censored"]
        left, right = ar["confidence_set"]
        assert left["upper"] < 0 < right["lower"]
        for test in ar["tests"]:
            beta = test["beta"]
            expected = (len(frame) - 2) * (1 - 0.01 * beta) ** 2 / (1 + beta**2)
            assert test["statistic"] == pytest.approx(expected)
    else:
        assert ar["status"] != "unavailable"
        assert ar["confidence_set"] == []
        assert not ar["edge_censored"]
