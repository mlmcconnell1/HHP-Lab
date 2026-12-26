"""Typed upstream sample intersection and dependency graph planning tests."""

from __future__ import annotations

import pandas as pd
import pytest

from hhplab.analysis.sample import resolve_sample
from hhplab.recipe.loader import RecipeLoadError
from hhplab.recipe.results_plan import ResultsPlanningError, plan_results
from tests.test_results_plan import _recipe


def _analysis(analysis_id: str, *, sample_from: list[str] | None = None) -> dict[str, object]:
    return {
        "id": analysis_id,
        "method": "regression",
        "input": "panels.panel",
        "sample": {"years": {"from": 2020, "to": 2022}},
        "outcome": "y",
        "predictors": ["x"],
        "controls": [],
        "report": ["n"],
        **({"sample_from": sample_from} if sample_from is not None else {}),
    }


def _plan(analyses: list[dict[str, object]], *, extra_panels=None):
    recipe = _recipe(analyses=analyses, extra_panels=extra_panels)
    return plan_results(recipe, original_recipe_bytes=b"dependency fixture")


def test_forward_refs_and_chains_use_stable_upstream_first_order() -> None:
    planned = _plan([
        _analysis("downstream", sample_from=["middle@base"]),
        _analysis("independent"),
        _analysis("middle", sample_from=["upstream@base"]),
        _analysis("upstream"),
    ])

    assert [item.result_key for item in planned.analyses] == [
        "independent@base", "upstream@base", "middle@base", "downstream@base",
    ]
    assert planned.analysis_dependencies["middle@base"] == ("panel:panel", "upstream@base")
    assert planned.analysis_dependencies["downstream@base"] == ("middle@base", "panel:panel")
    upstream = next(item for item in planned.analyses if item.result_key == "upstream@base")
    downstream = next(item for item in planned.analyses if item.result_key == "downstream@base")
    assert upstream.component_hashes != downstream.component_hashes


def test_newly_ready_earlier_node_precedes_later_independent_node() -> None:
    planned = _plan([
        _analysis("upstream"),
        _analysis("downstream", sample_from=["upstream@base"]),
        _analysis("independent"),
    ])

    assert [item.result_key for item in planned.analyses] == [
        "upstream@base", "downstream@base", "independent@base",
    ]


def test_diamond_dependencies_plan_once_in_stable_order() -> None:
    planned = _plan([
        _analysis("final", sample_from=["left@base", "right@base"]),
        _analysis("left", sample_from=["root@base"]),
        _analysis("right", sample_from=["root@base"]),
        _analysis("root"),
    ])

    assert [item.result_key for item in planned.analyses] == [
        "root@base", "left@base", "right@base", "final@base",
    ]
    assert planned.analysis_dependencies["final@base"] == (
        "left@base", "panel:panel", "right@base",
    )


def test_cross_panel_sample_dependency_is_rejected() -> None:
    planned_recipe = _recipe(
        analyses=[
            {**_analysis("downstream", sample_from=["upstream@base"]), "input": "panels.other"},
            _analysis("upstream"),
        ],
        extra_panels={
            "other": {
                "ref": {"pipeline": "build2", "output": "panel"},
                "geo_key": "geo_id",
                "time_key": "year",
            }
        },
        extra_pipelines=[{"id": "build2", "target": "target", "steps": []}],
    )

    with pytest.raises(ResultsPlanningError, match="different panel or geography/time identity"):
        plan_results(planned_recipe, original_recipe_bytes=b"cross panel")


def test_upstream_changes_invalidate_descendants_but_not_independent_branches() -> None:
    first_recipe = _recipe(analyses=[
        _analysis("downstream", sample_from=["upstream@base"]),
        _analysis("upstream"),
        _analysis("independent"),
    ])
    changed_analyses = [
        _analysis("downstream", sample_from=["upstream@base"]),
        {**_analysis("upstream"), "predictors": ["changed_x"]},
        _analysis("independent"),
    ]
    first = plan_results(first_recipe, original_recipe_bytes=b"first")
    changed = plan_results(_recipe(analyses=changed_analyses), original_recipe_bytes=b"changed")
    first_by_key = {item.result_key: item for item in first.analyses}
    changed_by_key = {item.result_key: item for item in changed.analyses}

    assert (
        first_by_key["upstream@base"].component_hashes
        != changed_by_key["upstream@base"].component_hashes
    )
    assert (
        first_by_key["downstream@base"].component_hashes
        != changed_by_key["downstream@base"].component_hashes
    )
    assert (
        first_by_key["independent@base"].component_hashes
        == changed_by_key["independent@base"].component_hashes
    )


def test_cycle_has_a_concrete_path() -> None:
    with pytest.raises(ResultsPlanningError, match=r"cycle: a@base -> b@base -> a@base"):
        _plan([
            _analysis("a", sample_from=["b@base"]),
            _analysis("b", sample_from=["a@base"]),
        ])


@pytest.mark.parametrize("source", ["absent@base", "known@missing"])
def test_unknown_or_unavailable_upstream_key_is_rejected(source: str) -> None:
    analyses = [_analysis("downstream", sample_from=[source]), _analysis("known")]

    with pytest.raises(
        (RecipeLoadError, ResultsPlanningError), match="sample_from reference|variant"
    ):
        _plan(analyses)


def test_upstream_membership_intersects_and_records_source_reason() -> None:
    frame = pd.DataFrame(
        {"geo_id": ["a", "a"], "year": [2020, 2021], "y": [1.0, 2.0], "x": [3.0, 4.0]}
    )
    upstream = resolve_sample(frame, {
        "geo_key": "geo_id", "time_key": "year", "panel_identity": "panel-1",
        "required_columns": ["y", "x"], "numeric_columns": ["y", "x"],
        "sample": {}, "sample_source": "upstream@base", "result_key": "upstream@base",
    })
    upstream["membership"].loc[
        upstream["membership"]["year"] == 2021, ["included", "reason"]
    ] = [False, "missing:x"]
    base = resolve_sample(frame, {
        "geo_key": "geo_id", "time_key": "year", "panel_identity": "panel-1",
        "required_columns": ["y", "x"], "numeric_columns": ["y", "x"],
        "sample": {}, "sample_source": "base@base", "result_key": "base@base",
    })
    downstream = resolve_sample(frame, {
        "geo_key": "geo_id", "time_key": "year", "panel_identity": "panel-1",
        "required_columns": ["y", "x"], "numeric_columns": ["y", "x"],
        "sample": {}, "sample_source": "base@base", "base_membership_key": "base@base",
        "upstream_keys": ["upstream@base"],
    }, base_membership=base, upstream_memberships={"upstream@base": upstream})

    assert downstream["n_included"] == 1
    row = downstream["membership"].loc[downstream["membership"]["year"] == 2021].iloc[0]
    assert row["reason"] == "upstream:upstream@base:missing:x"
    assert downstream["upstream_keys"] == ("upstream@base",)


def test_upstream_intersection_precedes_fixed_point_pruning() -> None:
    frame = pd.DataFrame(
        {"geo_id": ["a", "a"], "year": [2020, 2021], "y": [1.0, 2.0], "x": [3.0, 4.0]}
    )
    upstream = resolve_sample(frame, {
        "geo_key": "geo_id", "time_key": "year", "panel_identity": "panel-1",
        "required_columns": ["y", "x"], "numeric_columns": ["y", "x"],
        "sample": {}, "sample_source": "upstream@base", "result_key": "upstream@base",
    })
    upstream["membership"].loc[
        upstream["membership"]["year"] == 2021, ["included", "reason"]
    ] = [False, "missing:x"]

    downstream = resolve_sample(frame, {
        "geo_key": "geo_id", "time_key": "year", "panel_identity": "panel-1",
        "required_columns": ["y", "x"], "numeric_columns": ["y", "x"],
        "sample": {"min_obs_per_geography": 2}, "sample_source": "downstream@base",
        "upstream_keys": ["upstream@base"],
    }, upstream_memberships={"upstream@base": upstream})

    assert downstream["n_included"] == 0
    assert downstream["exclusions"] == {
        "insufficient_obs": 1,
        "upstream:upstream@base:missing:x": 1,
    }
