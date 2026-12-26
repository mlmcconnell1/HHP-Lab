"""Recipe figure declarations retain Phase 1 serialization and stay closed."""

import pytest
from pydantic import ValidationError

from hhplab.recipe.schema_results import ForestPlot, RecipeV2, ResultFigure


def test_empty_figure_field_is_omitted_from_recipe_serialization():
    recipe = RecipeV2.model_construct(figures=[])

    assert "figures" not in recipe.model_dump(mode="json", by_alias=True, exclude_none=True)


def test_estimate_plot_declaration_is_closed_and_defaults_to_base_variant():
    figure = ResultFigure.model_validate(
        {"id": "fit-plot", "kind": "estimate_plot", "analysis": "model"}
    )

    assert figure.model_dump(exclude_none=True) == {
        "id": "fit-plot",
        "kind": "estimate_plot",
        "analysis": "model",
        "variant": "base",
    }
    with pytest.raises(ValidationError, match="extra_forbidden"):
        ResultFigure.model_validate(
            {"id": "fit-plot", "kind": "estimate_plot", "analysis": "model", "x": "term"}
        )


def test_forest_plot_declaration_is_closed_and_defaults_row_variant_and_references():
    figure = ForestPlot.model_validate(
        {
            "id": "forest-main",
            "kind": "forest_plot",
            "title": "Estimated effects",
            "units": "percentage points",
            "rows": [{"analysis": "model", "term": "x", "label": "Exposure"}],
            "ticks": [-2, 0, 2],
            "directions": ["Lower", "Higher"],
        }
    )

    assert figure.rows[0].variant == "base"
    assert figure.references == []
    assert figure.directions == ("Lower", "Higher")
    with pytest.raises(ValidationError, match="extra_forbidden"):
        ForestPlot.model_validate(
            {
                "id": "forest-main",
                "kind": "forest_plot",
                "title": "Estimated effects",
                "units": "points",
                "rows": [{"analysis": "model", "term": "x", "label": "Exposure"}],
                "ticks": [-1, 1],
                "ci_level": 95,
            }
        )


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("ticks", [-2, 0, 0, 2], "strictly increasing"),
        ("ticks", [0, 1, 2], "span zero"),
        ("ticks", [-2, 2], "at least 3 items"),
        ("references", [1, 1], "references must be unique"),
        ("references", [3], "references must be nonzero ticks"),
        ("references", [0], "references must be nonzero ticks"),
        ("id", "bad/id", "portable filename"),
    ],
    ids=[
        "repeated-tick",
        "zero-not-interior",
        "too-few-ticks",
        "duplicate-reference",
        "reference-outside-ticks",
        "zero-reference",
        "nonportable-id",
    ],
)
def test_forest_plot_rejects_invalid_renderer_contract(field, value, message):
    data = {
        "id": "forest-main",
        "kind": "forest_plot",
        "title": "Estimated effects",
        "units": "points",
        "rows": [{"analysis": "model", "term": "x", "label": "Exposure"}],
        "ticks": [-2, 0, 2],
    }
    data[field] = value

    with pytest.raises(ValidationError, match=message):
        ForestPlot.model_validate(data)


def test_forest_plot_rejects_duplicate_labels_and_selectors():
    base = {
        "id": "forest-main",
        "kind": "forest_plot",
        "title": "Estimated effects",
        "units": "points",
        "ticks": [-2, 0, 2],
    }
    duplicate_label = {
        **base,
        "rows": [
            {"analysis": "model", "term": "x", "label": "Exposure"},
            {"analysis": "model", "term": "z", "label": "Exposure"},
        ],
    }
    duplicate_selector = {
        **base,
        "rows": [
            {"analysis": "model", "term": "x", "label": "Exposure"},
            {"analysis": "model", "term": "x", "label": "Control"},
        ],
    }

    with pytest.raises(ValidationError, match="labels must be unique"):
        ForestPlot.model_validate(duplicate_label)
    with pytest.raises(ValidationError, match="selectors must be unique"):
        ForestPlot.model_validate(duplicate_selector)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("title", "Estimated\neffects"),
        ("units", "points\tunits"),
        ("directions", ["Lower", "Higher\n"]),
        ("rows", [{"analysis": "model", "term": "x", "label": "Exposure\n"}]),
    ],
    ids=["title", "units", "directions", "row-label"],
)
def test_forest_plot_requires_printable_chart_text(field, value):
    data = {
        "id": "forest-main",
        "kind": "forest_plot",
        "title": "Estimated effects",
        "units": "points",
        "rows": [{"analysis": "model", "term": "x", "label": "Exposure"}],
        "ticks": [-2, 0, 2],
    }
    data[field] = value

    with pytest.raises(ValidationError, match="printable"):
        ForestPlot.model_validate(data)
