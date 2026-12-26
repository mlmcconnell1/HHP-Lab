"""Schema level coverage for deterministic stacks and bounded robustness grids."""

from __future__ import annotations

import pytest

from hhplab.recipe.loader import RecipeLoadError, load_recipe
from hhplab.recipe.schema_results import RecipeV2


def _recipe() -> dict:
    return {
        "version": 2,
        "id": "variant-expansion",
        "title": "Variant expansion",
        "authors": ["HHP-Lab"],
        "universe": {"range": "2020-2022"},
        "targets": [{"id": "coc", "geometry": {"type": "coc", "vintage": 2025}}],
        "datasets": {},
        "panels": {"p": {"ref": {"unresolved": "later"}}},
        "analyses": [
            {
                "id": "fit",
                "method": "regression",
                "input": "p",
                "sample": {},
                "outcome": "y",
                "predictors": ["x"],
            }
        ],
        "results": {
            "bundle_dir": "results/{id}/{run_id}",
            "include_panels": ["p"],
            "report": {"title": "Report"},
        },
    }


def test_stack_then_grid_expand_in_declaration_and_cartesian_order() -> None:
    recipe = _recipe()
    recipe["variants"] = [
        {"id": "early", "applies_to": ["fit"], "override": {"sample.exclude_years": [2020]}},
        {"id": "late", "applies_to": ["fit"], "override": {"sample.exclude_years": [2022]}},
        {"id": "robust", "applies_to": ["fit"], "override": {"inference.method": "hc1"}},
        {"id": "cluster", "applies_to": ["fit"], "override": {"inference.method": "classical"}},
        {"id": "check", "applies_to": ["fit"], "stack": ["early", "robust"]},
    ]
    recipe["grids"] = [
        {
            "id": "sensitivity",
            "applies_to": ["fit"],
            "axes": [["early", "late"], ["robust", "cluster"]],
        }
    ]

    parsed = load_recipe(recipe)
    assert isinstance(parsed, RecipeV2)
    assert [item.id for item in parsed.expanded_variants()] == [
        "early", "late", "robust", "cluster", "check",
        "sensitivity__early__robust", "sensitivity__early__cluster",
        "sensitivity__late__robust", "sensitivity__late__cluster",
    ]
    assert parsed.expanded_variants()[4].override == {
        "sample.exclude_years": [2020], "inference.method": "hc1"
    }
    assert parsed.variant_expansions()[-1] == {
        "variant_id": "sensitivity__late__cluster",
        "grid_id": "sensitivity",
        "coordinates": ["late", "cluster"],
    }


def test_expanded_recipe_round_trips_as_ordinary_variants() -> None:
    recipe = _recipe()
    recipe["variants"] = [
        {"id": "a", "applies_to": ["fit"], "override": {"ci_level": 0.9}},
        {"id": "b", "applies_to": ["fit"], "stack": ["a"]},
    ]
    parsed = load_recipe(recipe)
    dumped = parsed.model_dump(mode="python", by_alias=True, exclude_none=True)
    dumped["variants"] = [
        item.model_dump(mode="python", exclude_none=True)
        for item in parsed.expanded_variants()
    ]
    dumped["grids"] = []
    round_tripped = load_recipe(dumped)
    assert [item.id for item in round_tripped.variants] == ["a", "b"]
    assert round_tripped.variants[1].override == {"ci_level": 0.9}


@pytest.mark.parametrize(
    ("variants", "grids", "message"),
    [
        (
            [
                {"id": "a", "applies_to": ["fit"], "override": {"sample": {"years": [2020]}}},
                {"id": "b", "applies_to": ["fit"], "override": {"sample.years": [2020]}},
                {"id": "stack", "applies_to": ["fit"], "stack": ["a", "b"]},
            ],
            [],
            "conflicting override",
        ),
        (
            [{"id": "a", "applies_to": ["fit"]}],
            [{"id": "grid", "applies_to": ["fit"], "axes": [["a", "a"]]}],
            "choices must be unique",
        ),
        (
            [{"id": "a", "applies_to": ["fit"]}],
            [{"id": "grid", "applies_to": ["fit"], "axes": [[]]}],
            "must not be empty",
        ),
        (
            [{"id": "a", "applies_to": ["fit"]}],
            [{"id": "grid", "applies_to": ["fit"], "axes": [["a"], ["a"]]}],
            "repeat an atomic variant across axes",
        ),
        (
            [{"id": "grid__a", "applies_to": ["fit"]}, {"id": "a", "applies_to": ["fit"]}],
            [{"id": "grid", "applies_to": ["fit"], "axes": [["a"]]}],
            "variant ID collision",
        ),
    ],
    ids=[
        "ancestor-path-conflict",
        "duplicate-axis-choice",
        "empty-axis",
        "repeated-choice-across-axes",
        "id-collision",
    ],
)
def test_invalid_compositions_and_grid_axes_are_rejected(
    variants: list, grids: list, message: str
) -> None:
    recipe = _recipe()
    recipe["variants"] = variants
    recipe["grids"] = grids
    with pytest.raises((ValueError, RecipeLoadError), match=message):
        parsed = load_recipe(recipe)
        parsed.expanded_variants()


def test_grid_expansion_limit_is_checked_before_expansion() -> None:
    recipe = _recipe()
    recipe["variants"] = [{"id": f"v{i}", "applies_to": ["fit"]} for i in range(34)]
    recipe["grids"] = [
        {
            "id": "large",
            "applies_to": ["fit"],
            "axes": [[f"v{i}" for i in range(17)], [f"v{i}" for i in range(17, 34)]],
        }
    ]
    with pytest.raises(RecipeLoadError, match="256 generated-cell"):
        load_recipe(recipe)
