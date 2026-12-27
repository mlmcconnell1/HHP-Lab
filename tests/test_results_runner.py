"""Lifecycle and pure replay behavior for RecipeV2 results."""

from __future__ import annotations

import hashlib
import shutil
from pathlib import Path

import pandas as pd
import pytest

from hhplab.recipe.loader import load_recipe
from hhplab.recipe.results_plan import plan_results
from hhplab.results.runner import (
    ResultsRunError,
    check_results,
    replay_results,
    run_results,
)
from hhplab.storage.run_ledger import RunLedger

PANEL = pd.DataFrame(
    {
        "geo_id": ["a", "a", "a", "b", "b", "b"],
        "year": [2020, 2021, 2022, 2020, 2021, 2022],
        "x": [1.0, 2.0, 3.0, 2.0, 4.0, 7.0],
        "y": [3.0, 5.0, 8.0, 4.0, 9.0, 15.0],
    }
)


def _recipe(
    *,
    unresolved: bool = False,
    diagnostics=None,
    grouped: bool = False,
    add_predictor: bool = False,
):
    parameters = (
        {"delta": {"unresolved": "Researcher-supplied threshold"}} if unresolved else {}
    )
    return load_recipe(
        {
            "version": 2,
            "id": "runner-test",
            "title": "Runner test",
            "authors": ["test"],
            "universe": {"range": "2020-2022"},
            "targets": [{"id": "target", "geometry": {"type": "coc", "vintage": 2025}}],
            "datasets": {},
            "pipelines": [{"id": "build", "target": "target", "steps": []}],
            "panels": {
                "panel": {
                    "ref": {"pipeline": "build", "output": "panel"},
                    "geo_key": "geo_id",
                    "time_key": "year",
                }
            },
            "parameters": parameters,
            "sample_groups": (
                {"shared": {"sample": {"years": {"from": 2020, "to": 2022}}}}
                if grouped
                else {}
            ),
            "analyses": [
                {
                    "id": "fit",
                    "method": "regression",
                    "input": "panels.panel",
                    "sample": {"group": "shared"} if grouped else {},
                    "outcome": "y",
                    "predictors": ["x"],
                    "inference": {"method": "hc1"},
                }
            ]
            + (
                [
                    {
                        "id": "fit2",
                        "method": "regression",
                        "input": "panels.panel",
                        "sample": {"group": "shared"},
                        "outcome": "x",
                        "predictors": ["y"],
                        "inference": {"method": "hc1"},
                    }
                ]
                if grouped
                else []
            ),
            "variants": [
                {
                    "id": "added_predictor" if add_predictor else "classical",
                    "applies_to": (
                        ["fit"]
                        if add_predictor
                        else ["fit", "fit2"] if grouped else ["fit"]
                    ),
                    "override": (
                        {"predictors": ["x", "z"]}
                        if add_predictor
                        else {"inference": {"method": "classical"}}
                    ),
                }
            ],
            "diagnostics": diagnostics or [],
            "findings": [],
            "results": {
                "bundle_dir": "results/{id}/{run_id}",
                "include_panels": ["panel"],
                "report": {"title": "Runner test"},
            },
        }
    )


def _replay_inputs(recipe):
    plan = plan_results(recipe, original_recipe_bytes=b"test recipe bytes")
    return (
        {
            "recipe": recipe.model_dump(mode="json", by_alias=True, exclude_none=True),
            "plan": plan.to_dict(),
        },
        {"spec_hash": plan.plan_sha256},
    )


def test_recipe_matches_retired_panel_summaries_and_ols_point_estimate(tmp_path):
    """Compare the same complete panel. Inference conventions are study-specific."""
    from hhplab.analysis.analyze import (
        correlate_panel,
        describe_panel,
        lagged_associations_panel,
        regress_panel,
    )

    path = tmp_path / "panel.parquet"
    PANEL.to_parquet(path)
    source = _recipe().model_dump(mode="json", by_alias=True, exclude_none=True)
    source["variants"] = []
    common = {"input": "panels.panel", "sample": {}}
    source["analyses"].extend([
        {**common, "id": "summary", "method": "descriptive",
         "columns": ["x"], "stats": ["n", "mean"]},
        {**common, "id": "association", "method": "correlation", "columns": ["x", "y"]},
        {**common, "id": "lag", "method": "lagged_association",
         "outcome": "y", "predictors": ["x"], "years": 1},
    ])
    resolved, execution = _replay_inputs(load_recipe(source))
    tables = replay_results(resolved, execution, {"panel": PANEL})["tables"]

    summary = describe_panel(path, columns=["x"]).table.iloc[0]
    stats = {row["stat"]: row["value"] for row in tables["descriptive_stats"]}
    assert stats == pytest.approx({"n": summary["n"], "mean": summary["mean"]})

    pearson = correlate_panel(path, columns=["x", "y"]).table.iloc[0]
    associated, = tables["correlations"]
    assert associated["n"] == pearson["n"]
    assert associated["r"] == pytest.approx(pearson["correlation"])

    lag = lagged_associations_panel(path, outcome="y", predictors=["x"], lags=[1]).table.iloc[0]
    lagged, = tables["lagged_associations"]
    assert lagged["n"] == lag["n"]
    assert lagged["correlation"] == pytest.approx(lag["correlation"])

    fit = regress_panel(
        path, outcome="y", predictors=["x"], entity_fe=False, year_fe=False, cluster_by=None
    ).table.set_index("term")
    slope, = [row for row in tables["regression_estimates"] if row["term"] == "x"]
    assert slope["estimate"] == pytest.approx(fit.loc["x", "estimate"])


def test_replay_reconstructs_analysis_and_reuses_base_membership_for_inference_variant():
    resolved, execution = _replay_inputs(_recipe())

    replay = replay_results(resolved, execution, {"panel": PANEL})

    assert replay["analyses"]["fit@base"]["status"] == "complete"
    assert replay["analyses"]["fit@classical"]["status"] == "complete"
    pd.testing.assert_frame_equal(
        replay["samples"]["fit@base"], replay["samples"]["fit@classical"]
    )
    assert replay["tables"]["regression_estimates"]
    assert replay["diagnostics"]["diagnostics"] == []
    assert replay["findings"]["findings"] == []


def test_offline_replay_executes_variant_added_predictor_with_complete_cases():
    resolved, execution = _replay_inputs(_recipe(add_predictor=True))
    panel = PANEL.assign(z=[0.2, 0.4, float("nan"), 0.6, 0.3, 0.8])
    replay = replay_results(resolved, execution, {"panel": panel})

    assert replay["analyses"]["fit@base"]["status"] == "complete"
    assert replay["analyses"]["fit@added_predictor"]["status"] == "complete"
    assert len(replay["samples"]["fit@base"]) == len(PANEL)
    added_sample = replay["samples"]["fit@added_predictor"]
    assert added_sample["included"].sum() == len(PANEL) - 1
    assert added_sample.loc[~added_sample["included"], "geo_id"].tolist() == ["a"]
    added_coefficient = [
        row
        for row in replay["tables"]["regression_estimates"]
        if row["analysis"] == "fit"
        and row["variant"] == "added_predictor"
        and row["term"] == "z"
    ]
    assert len(added_coefficient) == 1
    assert added_coefficient[0]["base_term"] == "z"
    assert added_coefficient[0]["role"] == "predictor"


def test_group_inference_variant_reuses_context_membership_for_every_member():
    resolved, execution = _replay_inputs(_recipe(grouped=True))

    replay = replay_results(resolved, execution, {"panel": PANEL})

    assert replay["analyses"]["fit@classical"]["status"] == "complete"
    assert replay["analyses"]["fit2@classical"]["status"] == "complete"
    pd.testing.assert_frame_equal(
        replay["samples"]["fit@base"], replay["samples"]["fit@classical"]
    )
    pd.testing.assert_frame_equal(
        replay["samples"]["fit2@base"], replay["samples"]["fit2@classical"]
    )


def test_replay_rejects_changed_spec_hash_and_plan():
    resolved, execution = _replay_inputs(_recipe())
    with pytest.raises(ValueError, match="spec_hash"):
        replay_results(resolved, {"spec_hash": "wrong"}, {"panel": PANEL})

    resolved["plan"] = {**resolved["plan"], "recipe_id": "changed"}
    with pytest.raises(ValueError, match="canonical resolved plan"):
        replay_results(resolved, execution, {"panel": PANEL})


def test_replay_rejects_recipe_changed_behind_an_unchanged_plan():
    resolved, execution = _replay_inputs(_recipe())
    resolved["recipe"]["analyses"][0]["outcome"] = "z"

    with pytest.raises(ValueError, match="analysis plan does not match RecipeV2"):
        replay_results(resolved, execution, {"panel": PANEL})


def test_readiness_check_does_not_start_ledger_and_reports_frame_failures():
    recipe = _recipe()
    result = check_results(
        recipe,
        original_recipe_bytes=b"test recipe bytes",
        readiness=True,
        panel_frames={"panel": PANEL.drop(columns=["x"])},
    )

    assert result["status"] == "failed"
    assert any(issue.get("result_key") == "fit@base" for issue in result["issues"])


def test_unresolved_values_are_refused_before_ledger_start(tmp_path):
    recipe = _recipe(unresolved=True)
    checked = check_results(recipe, original_recipe_bytes=b"submitted bytes")
    assert checked["status"] == "failed"
    assert "unresolved_value at recipe.parameters.delta" in checked["issues"][0]["message"]
    assert checked["issues"][0]["remediation"]["hint"]

    with pytest.raises(ResultsRunError, match="before ledger start"):
        run_results(
            recipe,
            original_recipe_bytes=b"submitted bytes",
            outputs_root=tmp_path,
            panel_frames={"panel": PANEL},
        )

    assert RunLedger(tmp_path).read()["events"] == []


def test_diagnostic_failure_does_not_erase_estimates_or_findings(monkeypatch):
    from hhplab.results import runner

    def fail(*args, **kwargs):
        raise RuntimeError("injected diagnostic failure")

    monkeypatch.setattr(runner, "_evaluate_diagnostics", fail)
    resolved, execution = _replay_inputs(_recipe())
    replay = replay_results(resolved, execution, {"panel": PANEL})

    assert replay["analyses"]["fit@base"]["status"] == "complete"
    assert replay["tables"]["regression_estimates"]
    assert replay["findings"]["findings"] == []
    assert "injected diagnostic failure" in replay["diagnostics_error"]


def test_missing_panel_diagnostic_is_recorded_as_not_evaluated():
    recipe = _recipe(
        diagnostics=[
            {
                "id": "identity",
                "op": "column_identity",
                "panel": "panel",
                "lhs": "y",
                "rhs": ["x"],
                "rows": "unmasked",
            }
        ]
    )
    resolved, execution = _replay_inputs(recipe)

    replay = replay_results(resolved, execution, {})

    assert replay["diagnostics"]["diagnostics"][0]["status"] == "not_evaluated"
    assert replay["analyses"]["fit@base"]["error"]["code"] == "missing_panel"


def test_analysis_failure_does_not_suppress_independent_analysis():
    recipe = _recipe()
    data = recipe.model_dump(mode="json", by_alias=True, exclude_none=True)
    data["analyses"].append(
        {
            "id": "independent",
            "method": "regression",
            "input": "panels.panel",
            "sample": {},
            "outcome": "y",
            "predictors": ["z"],
            "inference": {"method": "hc1"},
        }
    )
    updated = load_recipe(data)
    frame = PANEL.assign(z=[1.0, 4.0, 2.0, 5.0, 3.0, 7.0]).drop(columns=["x"])
    resolved, execution = _replay_inputs(updated)

    replay = replay_results(resolved, execution, {"panel": frame})

    assert replay["analyses"]["fit@base"]["status"] == "failed"
    assert replay["analyses"]["independent@base"]["status"] == "complete"


def test_cached_panel_identity_receipt_is_content_bound(tmp_path):
    from hhplab.results.runner import (
        _identity_receipt_path,
        _receipt_matches,
        _write_identity_receipt,
    )

    panel_path = tmp_path / "panel.parquet"
    panel_path.write_bytes(b"panel bytes v1")
    build_hash = "a" * 64
    _write_identity_receipt(panel_path, build_hash)
    content_hash = hashlib.sha256(panel_path.read_bytes()).hexdigest()
    receipt = _identity_receipt_path(panel_path, build_hash, content_hash)

    assert _receipt_matches(
        receipt,
        panel_path=panel_path,
        build_spec_hash=build_hash,
        content_sha256=content_hash,
    )
    panel_path.write_bytes(b"panel bytes v2")
    assert not _receipt_matches(
        receipt,
        panel_path=panel_path,
        build_spec_hash=build_hash,
        content_sha256=hashlib.sha256(panel_path.read_bytes()).hexdigest(),
    )


def test_readiness_uses_matching_cached_panel_receipt_without_building(tmp_path):
    from hhplab.recipe.executor import _resolve_panel_output_file
    from hhplab.results.runner import _parquet_bytes, _write_identity_receipt
    from hhplab.storage.config import load_config

    project_root = tmp_path / "project"
    project_root.mkdir()
    (project_root / "hhplab.yaml").write_text("output_root: outputs\n")
    recipe = _recipe()
    plan = plan_results(recipe, original_recipe_bytes=b"test recipe bytes")
    output_path = _resolve_panel_output_file(
        recipe,
        "build",
        project_root,
        load_config(project_root=project_root),
    )
    output_path.parent.mkdir(parents=True)
    output_path.write_bytes(_parquet_bytes(PANEL, dataset_type="cached-test-panel"))
    _write_identity_receipt(output_path, plan.panels[0].build_spec_hash)

    result = check_results(
        recipe,
        original_recipe_bytes=b"test recipe bytes",
        readiness=True,
        project_root=project_root,
    )

    assert result["status"] == "ready"
    assert result["issues"] == []


def test_readiness_uses_resolved_outputs_root_for_cached_panels(tmp_path, monkeypatch):
    from hhplab.results import runner

    outputs_root = tmp_path / "selected-output-root"
    received = {}

    def load_cached_panels(_recipe, _plan, *, project_root, outputs_root):
        received["project_root"] = project_root
        received["outputs_root"] = outputs_root
        return {"panel": PANEL}, []

    monkeypatch.setattr(runner, "_load_cached_panels", load_cached_panels)
    result = check_results(
        _recipe(),
        original_recipe_bytes=b"test recipe bytes",
        readiness=True,
        project_root=tmp_path / "project",
        outputs_root=outputs_root,
    )

    assert result["status"] == "ready"
    assert received == {
        "project_root": tmp_path / "project",
        "outputs_root": outputs_root,
    }


def test_run_packages_bundle_and_terminal_ledger_event(tmp_path):
    recipe = _recipe()
    result = run_results(
        recipe,
        original_recipe_bytes=b"submitted bytes",
        outputs_root=tmp_path,
        panel_frames={"panel": PANEL},
        private=True,
    )

    assert result["statuses"]["execution_status"] == "complete"
    assert result["statuses"]["distribution_status"] == "private"
    assert (
        tmp_path / "results" / "runner-test" / result["run_id"] / "manifest.json"
    ).is_file()
    events = RunLedger(tmp_path).read()["events"]
    assert [event["event"] for event in events] == ["run_started", "run_finished"]
    assert events[-1]["run_id"] == result["run_id"]


def _bootstrap_panel(copies: int) -> pd.DataFrame:
    # Two clusters yield an unbounded set, four a disconnected one and six a
    # bounded single interval for the fixed 99-draw Webb fixture below.
    return pd.concat(
        [
            PANEL.assign(geo_id=PANEL.geo_id + str(i), y=PANEL.y + i * PANEL.x * 0.16)
            for i in range(copies)
        ],
        ignore_index=True,
    )


def test_phase_two_bundle_replays_weighted_lagged_and_bootstrap_results(tmp_path):
    import json

    from hhplab.results.verify import verify_bundle

    recipe = _recipe().model_dump(mode="json", by_alias=True, exclude_none=True)
    recipe["variants"] = []
    recipe["analyses"][0]["inference"] = {
        "method": "wild_cluster_bootstrap", "cluster_by": "geo_id", "seed": 17, "reps": 99,
    }
    recipe["analyses"].extend([
        {"id": "weighted", "method": "descriptive", "input": "panels.panel", "sample": {},
         "columns": ["y"], "stats": ["mean"], "weights": "x"},
        {"id": "lag", "method": "lagged_association", "input": "panels.panel", "sample": {},
         "outcome": "y", "predictors": ["x"], "years": 1},
    ])
    recipe["figures"] = [{"id": "slopes", "kind": "estimate_plot", "analysis": "fit"}]
    panel = _bootstrap_panel(3)
    result = run_results(
        load_recipe(recipe), original_recipe_bytes=json.dumps(recipe).encode(),
        outputs_root=tmp_path, panel_frames={"panel": panel}, private=True,
    )
    assert result["statuses"]["execution_status"] == "complete", result
    root = tmp_path / "results" / recipe["id"] / result["run_id"]
    assert (root / "figures/slopes.svg").is_file()
    assert (root / "figures/slopes.json").is_file()
    evidence = json.loads((root / "results/bootstrap.json").read_bytes())["fit@base"]
    assert evidence["seed"] == 17
    assert evidence["weight_type"] == "webb"
    tables = json.loads((root / "results/results.json").read_bytes())
    assert tables["lagged_associations"][0]["n"] == len(panel) - panel.geo_id.nunique()
    assert tables["descriptive_stats"][0]["value"] == pytest.approx(
        (panel.y * panel.x).sum() / panel.x.sum()
    )
    verified = verify_bundle(root)
    assert verified.reproducibility == "pass", verified
    changed = verify_bundle(root, current_environment={"python": "different"})
    assert changed.reproducibility == "partial", changed
    assert "environment_differs" in changed.partial_reasons


def test_disconnected_set_survives_bootstrap_bundle_and_replay(tmp_path):
    import json

    from hhplab.results.verify import verify_bundle

    panel = _bootstrap_panel(2)
    recipe = _recipe().model_dump(mode="json", by_alias=True, exclude_none=True)
    recipe["variants"] = []
    roster = [hashlib.sha256(value.encode()).hexdigest() for value in panel.geo_id.unique()]
    recipe["analyses"][0]["inference"] = {
        "method": "wild_cluster_bootstrap", "cluster_by": "geo_id",
        "seed": 17, "reps": 99, "cluster_roster": roster,
    }
    result = run_results(
        load_recipe(recipe), original_recipe_bytes=json.dumps(recipe).encode(),
        outputs_root=tmp_path, panel_frames={"panel": panel}, private=True,
    )
    root = tmp_path / "results" / recipe["id"] / result["run_id"]
    evidence = json.loads((root / "results/bootstrap.json").read_bytes())["fit@base"]
    assert evidence["roster_size"] == len(roster)
    assert evidence["grid"]["x"]["status"] == "disconnected"
    left, right = evidence["grid"]["x"]["components"]
    assert left[1] < right[0]
    tables = json.loads((root / "results/results.json").read_bytes())
    row = next(row for row in tables["regression_estimates"] if row["term"] == "x")
    assert row["ci_lo"] is row["ci_hi"] is None
    assert "results/bootstrap.json" in (root / "report/index.html").read_text()
    assert verify_bundle(root).reproducibility == "pass"


def test_research_checks_share_frozen_rows_and_replay(tmp_path):
    import json

    from hhplab.results.verify import verify_bundle

    panel = _bootstrap_panel(4)
    panel["lower"] = (panel.x > 3).astype(int)
    panel["upper"] = (panel.x >= 3).astype(int)
    raw = _recipe().model_dump(mode="json", by_alias=True, exclude_none=True)
    raw["variants"] = []
    fit = raw["analyses"][0]
    fit["inference"] = {"method": "clustered", "cluster_by": "geography"}
    fit["checks"] = [
        {"kind": "contrast", "coefficients": {"x": 2}},
        {"kind": "sensitivity", "term": "x", "ranking": "absolute_exposure", "counts": [1]},
        {"kind": "experiment", "term": "x", "draws": 31, "law": "normal",
         "alternatives": [0, -1], "seed": 82},
        {"kind": "threshold_scan", "term": "x", "thresholds": [3, 10], "min_geographies": 2},
    ]
    raw["analyses"].append({
        "id": "history", "method": "descriptive", "input": "panels.panel", "sample": {},
        "columns": ["lower", "upper"], "stats": ["mean"], "weights": "x",
        "checks": [{"kind": "coding_bounds", "lower": "lower", "upper": "upper"}],
    })
    result = run_results(
        load_recipe(raw), original_recipe_bytes=json.dumps(raw).encode(),
        outputs_root=tmp_path, panel_frames={"panel": panel}, private=True,
    )
    root = Path(result["bundle_path"])
    assert result["statuses"]["execution_status"] == "complete", result
    records = json.loads((root / "results/research.json").read_bytes())
    contrast, deletion, experiment, scan = [entry["result"] for entry in records["fit@base"]]
    assert contrast["estimate"] == pytest.approx(2 * deletion["baseline"]["estimate"])
    assert deletion["omissions"][0]["n"] == len(panel) - 1
    assert experiment["results"][0]["draws"] == 31
    candidate, unsupported = scan["candidates"]
    assert candidate["adjusted_p"] == pytest.approx(min(1, 2 * candidate["p"]))
    assert unsupported["status"] == "insufficient_support"
    bounds = records["history@base"][0]["result"]
    assert bounds["lower_share"] == pytest.approx((panel.lower * panel.x).sum() / panel.x.sum())
    assert bounds["upper_share"] == pytest.approx((panel.upper * panel.x).sum() / panel.x.sum())
    assert bounds["unresolved"] == (panel.x == 3).sum()
    assert verify_bundle(root).reproducibility == "pass"


FOREST_SPEC = {
    "id": "slopes",
    "kind": "forest_plot",
    "title": "Estimated slopes",
    "units": "Outcome per unit",
    "ticks": [-10, -5, 0, 5, 10],
    "references": [-5, 5],
    "directions": ["Decrease", "Increase"],
    "rows": [
        {"analysis": "fit", "variant": "alternative", "term": "x", "label": "Alternative"},
        {"analysis": "fit", "term": "x", "label": "Original"},
    ],
}


def test_forest_plot_replays_substituted_terms_in_recipe_order(tmp_path):
    import json

    from hhplab.results.verify import _compare_figures, verify_bundle

    source = _recipe().model_dump(mode="json", by_alias=True, exclude_none=True)
    source["variants"] = [
        {"id": "alternative", "applies_to": ["fit"], "substitute": {"x": "proxy"}}
    ]
    source["figures"] = [FOREST_SPEC]
    result = run_results(
        load_recipe(source),
        original_recipe_bytes=json.dumps(source).encode(),
        outputs_root=tmp_path,
        panel_frames={"panel": PANEL.assign(proxy=PANEL.x * 2)},
        private=True,
    )
    root = Path(result["bundle_path"])
    assert 'src="../figures/slopes.svg"' in (root / "report/index.html").read_text()
    metadata = json.loads((root / "figures/slopes.json").read_bytes())
    rows = metadata["rows"]
    tables = json.loads((root / "results/results.json").read_bytes())
    estimates = {row["term"]: row["estimate"] for row in tables["regression_estimates"]}
    assert [row["label"] for row in rows] == ["Alternative", "Original"]
    assert [row["term"] for row in rows] == ["proxy", "x"]
    assert [row["base_term"] for row in rows] == ["x", "x"]
    assert metadata["selectors"][0] == FOREST_SPEC["rows"][0]
    assert [row["estimate"] for row in rows] == [estimates["proxy"], estimates["x"]]
    verification = verify_bundle(root)
    assert verification.reproducibility == "pass", verification.to_dict()

    # Replaying against a different axis must reveal both mismatched artifacts.
    differences = []
    changed = {**FOREST_SPEC, "ticks": [-20, -5, 0, 5, 20]}
    paths = {"figures/slopes.svg", "figures/slopes.json"}
    _compare_figures(
        root, {"recipe": {"figures": [changed]}}, tables, set(), paths, set(), differences
    )
    assert {item["path"] for item in differences} == paths
    assert {item["reason"] for item in differences} == {"figure_differs_from_results"}


def test_public_bundle_withholds_sample_with_missing_identity_lineage(tmp_path):
    import json

    from hhplab.results.verify import verify_bundle

    panel = PANEL.copy()
    panel.attrs["results_source_lineage_by_column"] = {
        "geo_id": (),
        "year": (),
        "x": ("hud/pit",),
        "y": ("hud/hic",),
    }
    from hhplab.recipe.schema_results import ForestPlot, ResultFigure

    recipe = _recipe().model_copy(update={
        "figures": [ResultFigure.model_validate({
            "id": "private-estimates", "kind": "estimate_plot", "analysis": "fit",
        }), ForestPlot.model_validate({**FOREST_SPEC, "rows": FOREST_SPEC["rows"][1:]})]
    })
    result = run_results(
        recipe,
        original_recipe_bytes=b"strict public per-column lineage",
        outputs_root=tmp_path,
        panel_frames={"panel": panel},
        private=False,
        allow_unknown_aggregates=False,
    )

    assert result["statuses"]["distribution_status"] == "withheld"
    bundle_path = Path(result["bundle_path"])
    permissions = json.loads((bundle_path / "permissions.json").read_text())
    measure_records = json.loads((bundle_path / "measures.json").read_text())[
        "panels"
    ]["measures"]
    measure_lineage = {
        item["column"]: item["source_lineage"] for item in measure_records
    }
    assert {"hud/pit", "hud/hic"} <= set(permissions["sources"])
    assert measure_lineage["x"] == ["hud/pit"]
    assert measure_lineage["y"] == ["hud/hic"]
    withheld = json.loads((bundle_path / "withheld.json").read_text())["withheld"]
    assert "samples/fit@base.parquet" in {item["path"] for item in withheld}
    assert "hhplab/shelter_pilot_panel" not in permissions["sources"]
    verification = verify_bundle(bundle_path)
    assert verification.integrity == "pass"
    assert verification.reproducibility == "partial", verification.to_dict()
    assert verification.differences == ()
    assert {
        "figures/private-estimates.svg",
        "figures/private-estimates.json",
        "figures/slopes.svg",
        "figures/slopes.json",
    } <= {item["path"] for item in withheld}
    assert not (bundle_path / "figures/slopes.svg").exists()
    assert not (bundle_path / "figures/slopes.json").exists()


@pytest.mark.parametrize(("included", "withheld"), [
    (set(), set()),
    ({"figures/estimate-x.svg"}, {"figures/estimate-x.json"}),
    ({"figures/estimate-x.svg", "figures/estimate-x.json"}, {"figures/estimate-x.json"}),
], ids=["unexplained", "split-pair", "contradictory"])
def test_replay_rejects_inconsistent_figure_inventory(tmp_path, included, withheld):
    from hhplab.results.verify import _compare_figures

    differences = []
    _compare_figures(
        tmp_path,
        {"recipe": {"figures": [{
            "id": "estimate-x", "kind": "estimate_plot", "analysis": "fit",
        }]}},
        {"regression_estimates": []},
        set(),
        included,
        withheld,
        differences,
    )

    assert differences == [{
        "path": "figures/estimate-x",
        "reason": "figure_disposition_incomplete",
        "missing_or_mixed": ["figures/estimate-x.json", "figures/estimate-x.svg"],
    }]


def test_replay_accepts_figures_with_explicit_withheld_disposition(tmp_path):
    from hhplab.results.verify import _compare_figures

    differences = []
    _compare_figures(
        tmp_path,
        {"recipe": {"figures": [{
            "id": "estimate-x", "kind": "estimate_plot", "analysis": "fit",
        }]}},
        {"regression_estimates": []},
        set(),
        set(),
        {"figures/estimate-x.svg", "figures/estimate-x.json"},
        differences,
    )

    assert differences == []


def test_per_capita_zori_denominator_is_a_derived_lineage_input():
    from hhplab.recipe.schema_results import PerCapitaDerivation
    from hhplab.results.runner import _derive_inputs

    spec = PerCapitaDerivation.model_validate(
        {"id": "rate", "op": "per_capita", "of": "x", "pop": "population", "scale": 1000}
    )

    assert _derive_inputs(spec) == ("x", "population")


@pytest.mark.parametrize("failure", ["unmapped", "empty-model-source"])
def test_per_column_lineage_rejects_missing_model_sources(failure):
    from hhplab.results.runner import _validated_panel_source_lineage

    panel = PANEL.copy()
    panel.attrs["results_source_lineage_by_column"] = {
        "geo_id": (),
        "year": (),
        "x": (),
        "y": ("hud/hic",),
    }
    if failure == "unmapped":
        del panel.attrs["results_source_lineage_by_column"]["y"]
        error = "unmapped=.*'y'"
    else:
        error = "model value column 'x' has no source lineage"

    with pytest.raises(ValueError, match=error):
        _validated_panel_source_lineage(
            "panel", panel, fallback_sources=("opaque/source",),
            model_value_columns={"x", "y"},
        )


def test_relative_recipe_output_root_bundle_replays_without_origin_bundle(
    tmp_path, monkeypatch
):
    from hhplab.results.verify import verify_bundle

    recipe_base = tmp_path / "recipe-source"
    recipe_base.mkdir()
    recipe_data = _recipe().model_dump(
        mode="json", by_alias=True, exclude_none=True
    )
    recipe_data["output_root"] = "relative-output"
    recipe = load_recipe(recipe_data, source_base_dir=recipe_base)
    outputs_root = recipe_base / "relative-output"

    result = run_results(
        recipe,
        original_recipe_bytes=b"relative output root recipe",
        outputs_root=outputs_root,
        panel_frames={"panel": PANEL},
        allow_unknown_aggregates=True,
    )

    origin_bundle = Path(result["bundle_path"])
    portable_bundle = tmp_path / "portable-copy"
    shutil.copytree(origin_bundle, portable_bundle)
    original_read_bytes = Path.read_bytes

    def refuse_origin_bundle_reads(path):
        if path.resolve().is_relative_to(origin_bundle.resolve()):
            raise AssertionError("portable replay read the origin bundle")
        return original_read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", refuse_origin_bundle_reads)
    report = verify_bundle(portable_bundle)

    assert report.integrity == "pass"
    assert report.differences == ()
    manifest = outputs_root / "results" / recipe.id / result["run_id"] / "manifest.json"
    assert manifest.is_file()


def test_executor_built_panel_bytes_verify_after_bundle_move(tmp_path, monkeypatch):
    from hhplab.recipe import executor
    from hhplab.recipe.executor import PipelineResult, StepResult, _resolve_panel_output_file
    from hhplab.results.runner import _identity_receipt_path
    from hhplab.results.verify import verify_bundle
    from hhplab.storage.config import load_config
    from hhplab.storage.provenance import ProvenanceBlock, write_parquet_with_provenance

    project_root = tmp_path / "project"
    project_root.mkdir()
    (project_root / "hhplab.yaml").write_text("output_root: outputs\n")
    recipe = _recipe()

    def build(_recipe, *, project_root, quiet, storage_config):
        path = _resolve_panel_output_file(
            _recipe, "build", project_root, storage_config
        )
        write_parquet_with_provenance(
            PANEL,
            path,
            ProvenanceBlock(extra={"builder": "executor test"}),
        )
        return [
            PipelineResult(
                pipeline_id="build",
                steps=[StepResult(step_kind="persist", detail="panel", success=True)],
            )
        ]

    monkeypatch.setattr(executor, "execute_recipe", build)
    result = run_results(
        recipe,
        original_recipe_bytes=b"submitted bytes",
        outputs_root=tmp_path / "outputs",
        project_root=project_root,
        allow_unknown_aggregates=True,
    )

    source_panel = _resolve_panel_output_file(
        recipe,
        "build",
        project_root,
        load_config(output_root=tmp_path / "outputs", project_root=project_root),
    )
    source_hash = hashlib.sha256(source_panel.read_bytes()).hexdigest()
    receipt = _identity_receipt_path(
        source_panel,
        plan_results(recipe, original_recipe_bytes=b"submitted bytes")
        .panels[0]
        .build_spec_hash,
        source_hash,
    )
    assert receipt.is_file()

    moved_bundle = tmp_path / "portable-bundle"
    from pathlib import Path

    Path(result["bundle_path"]).rename(moved_bundle)
    report = verify_bundle(moved_bundle)

    assert report.integrity == "pass"
    assert report.reproducibility == "partial"
    assert report.partial_reasons == ("unavailable_inputs",)
    assert report.differences == ()
    assert report.errors == ()
    assert "panels/panel.parquet" in {item["path"] for item in report.unavailable}


def test_executor_failure_does_not_certify_existing_panel_output(tmp_path, monkeypatch):
    from hhplab.recipe import executor
    from hhplab.recipe.executor import (
        ExecutorError,
        PipelineResult,
        StepResult,
        _resolve_panel_output_file,
    )
    from hhplab.results.runner import _identity_receipt_path
    from hhplab.storage.config import load_config

    project_root = tmp_path / "project"
    project_root.mkdir()
    (project_root / "hhplab.yaml").write_text("output_root: outputs\n")
    recipe = _recipe()
    path = _resolve_panel_output_file(
        recipe,
        "build",
        project_root,
        load_config(project_root=project_root),
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"stale panel output")

    def fail(*args, **kwargs):
        raise ExecutorError(
            "build failed",
            partial_results=[
                PipelineResult(
                    pipeline_id="build",
                    steps=[StepResult(step_kind="persist", detail="failed", success=False)],
                )
            ],
        )

    monkeypatch.setattr(executor, "execute_recipe", fail)
    result = run_results(
        recipe,
        original_recipe_bytes=b"submitted bytes",
        outputs_root=tmp_path / "outputs",
        project_root=project_root,
    )

    build_hash = plan_results(
        recipe, original_recipe_bytes=b"submitted bytes"
    ).panels[0].build_spec_hash
    content_hash = hashlib.sha256(path.read_bytes()).hexdigest()
    assert not _identity_receipt_path(path, build_hash, content_hash).exists()
    assert result["statuses"]["execution_status"] == "partial"


def test_executor_cache_hit_without_panel_persist_does_not_certify_output(
    tmp_path, monkeypatch
):
    from hhplab.recipe import executor
    from hhplab.recipe.executor import PipelineResult, StepResult, _resolve_panel_output_file
    from hhplab.results.runner import _identity_receipt_path
    from hhplab.storage.config import load_config

    project_root = tmp_path / "project"
    project_root.mkdir()
    (project_root / "hhplab.yaml").write_text("output_root: outputs\n")
    recipe = _recipe()
    path = _resolve_panel_output_file(
        recipe,
        "build",
        project_root,
        load_config(output_root=tmp_path / "outputs", project_root=project_root),
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"unconfirmed cached panel")

    def cached(*args, **kwargs):
        return [
            PipelineResult(
                pipeline_id="build",
                steps=[StepResult(step_kind="join_cache", detail="cache hit", success=True)],
            )
        ]

    monkeypatch.setattr(executor, "execute_recipe", cached)
    result = run_results(
        recipe,
        original_recipe_bytes=b"submitted bytes",
        outputs_root=tmp_path / "outputs",
        project_root=project_root,
    )

    build_hash = plan_results(
        recipe, original_recipe_bytes=b"submitted bytes"
    ).panels[0].build_spec_hash
    content_hash = hashlib.sha256(path.read_bytes()).hexdigest()
    assert not _identity_receipt_path(path, build_hash, content_hash).exists()
    assert result["statuses"]["execution_status"] == "partial"


def test_small_group_descriptive_quantiles_are_withheld_even_when_aggregates_allowed(
    tmp_path,
):
    import json

    raw_recipe = _recipe().model_dump(
        mode="json", by_alias=True, exclude_none=True
    )
    raw_recipe["analyses"] = [
        {
            "id": "describe",
            "method": "descriptive",
            "input": "panels.panel",
            "sample": {},
            "columns": ["x"],
            "stats": ["min", "median", "p10", "p90", "max"],
            "by": ["geo_id"],
        }
    ]
    raw_recipe["variants"] = []
    recipe = load_recipe(raw_recipe)

    result = run_results(
        recipe,
        original_recipe_bytes=b"submitted bytes",
        outputs_root=tmp_path,
        panel_frames={"panel": PANEL},
        allow_unknown_aggregates=True,
    )

    bundle = tmp_path / "results" / recipe.id / result["run_id"]
    withheld = json.loads((bundle / "withheld.json").read_text())
    withheld_paths = {item["path"] for item in withheld["withheld"]}
    assert "results/descriptive_stats.parquet" in withheld_paths
    assert "report/index.html" not in withheld_paths
    manifest = json.loads((bundle / "manifest.json").read_text())
    assert "report/index.html" in {item["path"] for item in manifest["files"]}
    report = (bundle / "report" / "index.html").read_text()
    assert "Report values and claims are withheld by redistribution policy." in report
    assert "Withheld under source redistribution terms." in report
    assert not (bundle / "results" / "descriptive_stats.parquet").exists()
    if (bundle / "results" / "results.json").is_file():
        result_copy = json.loads((bundle / "results" / "results.json").read_text())
        assert "descriptive_stats" not in result_copy


@pytest.mark.parametrize(
    ("statistic", "row_count", "expected_scope"),
    [
        ("mean", 9, "row_level"),
        ("mean", 10, "aggregate"),
        ("n", 1, "aggregate"),
        ("min", 100, "row_level"),
        ("p90", 100, "row_level"),
    ],
)
def test_zori_descriptive_disclosure_scope_blocks_direct_and_small_group_values(
    statistic, row_count, expected_scope
):
    from types import SimpleNamespace

    from hhplab.results.runner import _descriptive_result_scope

    frame = pd.DataFrame({"geo_id": range(row_count)})
    plan = SimpleNamespace(analyses=[SimpleNamespace(
        result_key="describe@base",
        panel_name="panel",
        method="descriptive",
        effective_spec={"by": []},
    )])
    replay = {
        "tables": {"descriptive_stats": [{
            "analysis": "describe", "variant": "base", "stat": statistic,
        }]},
        "sample_results": {"describe@base": {
            "resolved": SimpleNamespace(frame=frame),
        }},
    }

    scope = _descriptive_result_scope(
        replay, plan, protect_all_small_groups=True
    )

    assert scope.value == expected_scope


@pytest.mark.parametrize(
    ("statistic", "by", "protected_columns", "missing_count", "expected_scope"),
    [
        ("mean", [], (), 2, "row_level"),
        ("n", ["x"], ("x",), 0, "row_level"),
        ("n", [], ("x",), 0, "aggregate"),
    ],
)
def test_zori_descriptive_scope_uses_effective_n_and_blocks_value_groups(
    statistic, by, protected_columns, missing_count, expected_scope
):
    from types import SimpleNamespace

    from hhplab.results.runner import _descriptive_result_scope

    values = [float(index) for index in range(10)]
    if missing_count:
        values[-missing_count:] = [None] * missing_count
    frame = pd.DataFrame({"geo_id": [f"g{index}" for index in range(10)], "x": values})
    plan = SimpleNamespace(analyses=[SimpleNamespace(
        result_key="describe@base",
        panel_name="panel",
        method="descriptive",
        effective_spec={"by": by},
    )])
    group = "{}" if not by else '{"x":0.0}'
    replay = {
        "tables": {"descriptive_stats": [{
            "analysis": "describe", "variant": "base", "column": "x",
            "group": group, "stat": statistic,
        }]},
        "sample_results": {"describe@base": {
            "resolved": SimpleNamespace(frame=frame),
        }},
    }

    scope = _descriptive_result_scope(
        replay,
        plan,
        protect_all_small_groups=True,
        protected_columns_by_panel={"panel": protected_columns},
    )

    assert scope.value == expected_scope


@pytest.mark.parametrize(
    ("fit", "expected_scope"),
    [
        ({"n": 10, "design_rank": 2, "df_resid": 8, "r2": 0.5}, "aggregate"),
        ({"n": 9, "design_rank": 2, "df_resid": 7, "r2": 0.5}, "row_level"),
        ({"n": 10, "design_rank": 10, "df_resid": 0, "r2": 0.5}, "row_level"),
        ({"n": 10, "design_rank": 2, "df_resid": 8, "r2": 1.0}, "row_level"),
        ({"n": 10, "design_rank": 2, "df_resid": 8, "r2": 0.9999999999995}, "row_level"),
    ],
)
def test_zori_regression_disclosure_scope_blocks_small_or_reconstructable_fits(
    fit, expected_scope
):
    from hhplab.results.runner import _zori_regression_scope

    scope = _zori_regression_scope({"tables": {"regression_fit": [fit]}})

    assert scope.value == expected_scope


@pytest.mark.parametrize(
    ("table_name", "rows", "expected_scope"),
    [
        ("correlations", [{"n": 9}], "row_level"),
        ("correlations", [{"n": 10}], "aggregate"),
        ("lagged_associations", [{"n": 8}], "row_level"),
        ("lagged_associations", [], "aggregate"),
    ],
)
def test_zori_association_disclosure_scope_requires_minimum_sample_size(
    table_name, rows, expected_scope
):
    from hhplab.results.runner import _zori_small_sample_table_scope

    scope = _zori_small_sample_table_scope({"tables": {table_name: rows}})

    assert scope.value == expected_scope


def test_zori_diagnostics_are_row_level_when_they_include_example_keys():
    from hhplab.results.runner import _zori_diagnostics_expose_keys

    assert _zori_diagnostics_expose_keys({
        "diagnostics": [{"details": {"example_keys": [["g1", 2020]]}}],
    })
    assert not _zori_diagnostics_expose_keys({
        "diagnostics": [{"details": {"example_keys": []}}],
    })


def test_zori_bundle_withholds_rows_but_keeps_safe_model_and_figure(tmp_path):
    import json

    frame = pd.DataFrame({
        "geo_id": [f"g{index}" for index in range(12)],
        "year": [2020] * 12,
        "x": [float(index) for index in range(12)],
        "y": [float(index * index + (index % 3)) for index in range(12)],
    })
    frame.attrs["results_source_lineage_by_column"] = {
        column: ("zillow/zori",) for column in frame.columns
    }
    raw_recipe = _recipe().model_dump(
        mode="json", by_alias=True, exclude_none=True
    )
    raw_recipe["figures"] = [{
        "id": "model", "kind": "estimate_plot", "analysis": "fit",
    }]
    recipe = load_recipe(raw_recipe)

    result = run_results(
        recipe,
        original_recipe_bytes=b"submitted bytes",
        outputs_root=tmp_path,
        panel_frames={"panel": frame},
    )

    bundle = tmp_path / "results" / recipe.id / result["run_id"]
    manifest = json.loads((bundle / "manifest.json").read_text())
    included = {item["path"] for item in manifest["files"]}
    withheld = json.loads((bundle / "withheld.json").read_text())
    withheld_paths = {item["path"] for item in withheld["withheld"]}
    assert "panels/panel.parquet" in withheld_paths
    assert "samples/fit@base.parquet" in withheld_paths
    assert "results/regression_estimates.parquet" in included
    assert "results/regression_fit.parquet" in included
    assert {"figures/model.svg", "figures/model.json"} <= included
    assert "results/results.json" in included


def test_zori_bundle_withholds_small_fit_and_figure_outputs(tmp_path):
    import json

    frame = PANEL.copy()
    frame.attrs["results_source_lineage_by_column"] = {
        column: ("zillow/zori",) for column in frame.columns
    }
    raw_recipe = _recipe().model_dump(
        mode="json", by_alias=True, exclude_none=True
    )
    raw_recipe["figures"] = [{
        "id": "small-model", "kind": "estimate_plot", "analysis": "fit",
    }]
    recipe = load_recipe(raw_recipe)

    result = run_results(
        recipe,
        original_recipe_bytes=b"submitted bytes",
        outputs_root=tmp_path,
        panel_frames={"panel": frame},
    )

    bundle = tmp_path / "results" / recipe.id / result["run_id"]
    manifest = json.loads((bundle / "manifest.json").read_text())
    included = {item["path"] for item in manifest["files"]}
    withheld = json.loads((bundle / "withheld.json").read_text())
    withheld_paths = {item["path"] for item in withheld["withheld"]}
    assert "results/regression_estimates.parquet" in withheld_paths
    assert "results/regression_fit.parquet" in withheld_paths
    assert {"figures/small-model.svg", "figures/small-model.json"} <= withheld_paths
    assert "report/index.html" in included
    assert "results/regression_estimates.parquet" not in included
    assert "figures/small-model.svg" not in included
    report = (bundle / "report" / "index.html").read_text()
    assert "Report values and claims are withheld by redistribution policy." in report


def test_run_scope_bundle_io_failure_writes_separate_failure_package(
    tmp_path, monkeypatch
):
    from hhplab.results import runner

    write = runner.write_bundle

    def fail_primary(destination, payload):
        if "failures" not in destination.parts:
            raise OSError("injected bundle failure")
        return write(destination, payload)

    monkeypatch.setattr(runner, "write_bundle", fail_primary)
    with pytest.raises(ResultsRunError, match="injected bundle failure"):
        run_results(
            _recipe(),
            original_recipe_bytes=b"submitted bytes",
            outputs_root=tmp_path,
            panel_frames={"panel": PANEL},
            private=True,
        )

    events = RunLedger(tmp_path).read()["events"]
    assert [event["event"] for event in events] == ["run_started", "run_failed"]
    assert events[-1]["failure_bundle_path"]
    assert (
        tmp_path / "failures" / "runner-test" / events[-1]["run_id"] / "manifest.json"
    ).is_file()


def test_run_start_ledger_failure_prevents_build(tmp_path, monkeypatch):
    from hhplab.storage import run_ledger

    def fail_start(*args, **kwargs):
        raise OSError("injected ledger failure")

    monkeypatch.setattr(run_ledger.RunLedger, "start", fail_start)
    built = False

    def build(*args, **kwargs):
        nonlocal built
        built = True

    with pytest.raises(OSError, match="injected ledger failure"):
        run_results(
            _recipe(),
            original_recipe_bytes=b"submitted bytes",
            outputs_root=tmp_path,
            build_callable=build,
        )

    assert not built
    assert not (tmp_path / "results").exists()


@pytest.mark.parametrize(
    ("column", "units", "semantics"),
    [
        ("rts_single_adults", "1", "extensive"),
        ("rts_families", "1", "extensive"),
        ("rts_pregnant_people_population_share", "share", "rate"),
        ("pit_total", "persons", "extensive"),
        ("hic_es_year_round_beds", "beds", "extensive"),
        ("median_gross_rent", "nominal_usd_per_month", "intensive"),
    ],
)
def test_native_registered_measures_without_dataframe_attrs(column, units, semantics):
    from hhplab.results.runner import _input_measures

    frame = pd.DataFrame({column: [0, 1]})
    metadata = _input_measures({"native": frame})["native"][column]

    assert metadata == {
        "units": units, "aggregation_semantics": semantics, "source_lineage": [column],
    }


def test_native_measure_resolution_preserves_explicit_units_and_rejects_unknown_guess():
    from hhplab.results.runner import _input_measures

    explicit = {
        "units": "custom_people", "aggregation_semantics": "intensive",
        "source_lineage": ["explicit_source"],
    }
    frame = pd.DataFrame({"pit_total": [1], "custom_numeric": [2]})
    frame.attrs["measures"] = {"pit_total": explicit}

    metadata = _input_measures({"native": frame})["native"]

    assert metadata["pit_total"] == explicit
    assert "custom_numeric" not in metadata


def test_source_identity_preserves_arrow_nulls_and_nonfinite_values():
    import pyarrow as pa

    from hhplab.results.runner import _frame_values_equal

    native = pa.table({"value": pa.array([None, float("nan"), 1.0], from_pandas=False)})
    frame = native.to_pandas(types_mapper=pd.ArrowDtype)

    assert _frame_values_equal(frame, frame.copy())
    changed = pa.table(
        {"value": pa.array([float("nan"), None, 1.0], from_pandas=False)}
    ).to_pandas(types_mapper=pd.ArrowDtype)
    assert not _frame_values_equal(frame, changed)
    assert not _frame_values_equal(pd.DataFrame({"value": [1]}), pd.DataFrame({"value": [1.0]}))


def test_numerical_view_uses_storage_nulls_and_retains_original_source_representation():
    from hhplab.results.runner import _panel_value_frame, _parquet_bytes

    frame = pd.DataFrame({"value": [None, 1.0]})
    original_dtype = frame["value"].dtype
    source = _parquet_bytes(frame, dataset_type="results_input_panel")
    frame.attrs["results_source_parquet_bytes"] = source

    values = _panel_value_frame(frame)

    assert values.loc[0, "value"] is pd.NA
    assert frame["value"].dtype == original_dtype
    assert frame.attrs["results_source_parquet_bytes"] == source
    assert values.attrs == {}
