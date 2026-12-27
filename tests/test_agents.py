"""Tests for human and machine-readable agent workflow guidance."""

import json
from pathlib import Path

from typer.testing import CliRunner

from hhplab.cli.agents import AGENTS_GUIDANCE, AGENTS_INFO_TEXT
from hhplab.cli.main import app
from hhplab.recipe.loader import load_recipe
from hhplab.recipe.schema_results import RecipeV2

runner = CliRunner()


def test_human_guidance_prioritizes_recipe_and_results_workflows() -> None:
    assert "hhplab build recipe-preflight --recipe <file> --json" in AGENTS_INFO_TEXT
    assert "hhplab build recipe --recipe <file> --json" in AGENTS_INFO_TEXT
    assert "hhplab results check --recipe <recipe-v2-file> --json" in AGENTS_INFO_TEXT
    assert "hhplab results run --recipe <recipe-v2-file> --json" in AGENTS_INFO_TEXT
    assert "hhplab reference ledger list" in AGENTS_INFO_TEXT
    assert "partial-control correlations" in AGENTS_INFO_TEXT
    assert "--standardize predictors|all" in AGENTS_INFO_TEXT
    assert "docs/reference-study-workflows.md" in AGENTS_INFO_TEXT
    assert "docs/historical-comparison.md" in AGENTS_INFO_TEXT
    assert "PIT vintage" in AGENTS_INFO_TEXT
    assert "Pearson" in AGENTS_INFO_TEXT
    assert "does not specify a regression or controls" in AGENTS_INFO_TEXT
    assert "historical panel" in AGENTS_INFO_TEXT
    assert "analyze pipeline" not in AGENTS_INFO_TEXT


def test_cli_help_points_to_production_recipe_workflows() -> None:
    root_help = runner.invoke(app, ["--help"])
    build_help = runner.invoke(app, ["build", "--help"])
    results_help = runner.invoke(app, ["results", "--help"])
    aggregate_help = runner.invoke(app, ["aggregate", "--help"])
    panel_help = runner.invoke(app, ["panel", "--help"])

    assert root_help.exit_code == 0
    assert "results check/run" in root_help.output
    assert build_help.exit_code == 0
    assert "production builds" in build_help.output
    assert results_help.exit_code == 0
    assert "reproducible results" in results_help.output.lower()
    assert aggregate_help.exit_code == 0
    assert "production panel builds" in aggregate_help.output
    assert panel_help.exit_code == 0
    assert "low-level" in panel_help.output


def test_json_guidance_exposes_workflows_and_valid_recipe_example() -> None:
    result = runner.invoke(app, ["agents", "--json"])

    assert result.exit_code == 0
    payload = json.loads(result.output)
    workflows = payload["default_workflows"]
    assert workflows["production_panel_build"] == [
        "hhplab build recipe-preflight --recipe <file> --json",
        "hhplab build recipe --recipe <file> --json",
    ]
    assert workflows["results_study"] == [
        "hhplab results check --recipe <recipe-v2-file> --json",
        "hhplab results run --recipe <recipe-v2-file> --json",
        "hhplab results history --json",
        "hhplab results verify <bundle-path> --json",
    ]
    assert workflows["recipe_v2_example"] == "recipes/coc-pit-hic-results.yaml"
    example = workflows["recipe_v2_example_details"]
    assert example["prerequisites"] == [
        "data/curated/pit/pit_vintage__P2024.parquet",
        "data/curated/hic/hic__H2024.parquet",
        "2024 HUD CoC boundary geometry",
    ]
    assert example["descriptive"]["statistics"] == ["n", "mean", "median"]
    assert example["association"]["kind"] == "pearson"
    assert example["regression"] is False
    assert example["controls"] is False
    assert "Regression migration is separate" in workflows["migration"]
    assert "recipe pipeline" in AGENTS_GUIDANCE["measure_discovery"]["rule"]
    exceptions = payload["reference_exceptions"]
    assert exceptions["historical_study_lookup"] == "docs/reference-study-workflows.md"
    assert exceptions["historical_study_private_replay"] == "docs/historical-comparison.md"
    assert all(
        flag in exceptions["iv_ar"]
        for flag in ("--grid-min", "--grid-max", "--grid-step")
    )
    assert "--partial-controls COL[,COL]" in exceptions["correlate"]
    assert any("--standardize predictors" in item for item in exceptions["regress"])
    assert any("--inference wild-cluster" in item for item in exceptions["regress"])

    recipe = load_recipe(Path(__file__).parents[1] / workflows["recipe_v2_example"])
    assert isinstance(recipe, RecipeV2)
    assert recipe.id == "coc-pit-hic-results"
