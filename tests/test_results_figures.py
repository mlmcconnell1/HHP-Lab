"""Recipe figure declarations retain Phase 1 serialization and stay closed."""

import pytest
from pydantic import ValidationError

from hhplab.recipe.schema_results import RecipeV2, ResultFigure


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
