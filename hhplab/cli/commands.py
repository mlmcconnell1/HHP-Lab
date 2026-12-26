"""Typer command registration for the hhplab CLI."""

import json

import typer

import hhplab.cli.build_cmds as build_commands
import hhplab.cli.diagnostics as diagnostics_commands
import hhplab.cli.generate as generate_commands
import hhplab.cli.ingest as ingest_commands
import hhplab.cli.list as list_commands
import hhplab.cli.migrate as migrate_commands
import hhplab.cli.registry as registry_commands
import hhplab.cli.show as show_commands
import hhplab.cli.validate as validate_commands
from hhplab.cli.agents import agents
from hhplab.cli.aggregate_cli import aggregate_app
from hhplab.cli.analyze import reference_app
from hhplab.cli.build_cmds.recipe import recipe_init_cmd
from hhplab.cli.build_cmds.results import build_result_cmd
from hhplab.cli.panel import panel_app
from hhplab.cli.results import results_app
from hhplab.cli.status import status_cmd


def _retired_command(ctx: typer.Context, command: str, guidance: str) -> None:
    """Reject old invocations before reading data or running a reference workflow."""
    message = f"'{command}' has been retired. {guidance}"
    if "--json" in ctx.args:
        typer.echo(json.dumps({"status": "error", "code": "command_retired", "error": message}))
    else:
        typer.echo(message, err=True)
    raise typer.Exit(2)


def _retired_analysis(ctx: typer.Context) -> None:
    if ctx.args[:1] == ["ledger"]:
        _retired_command(
            ctx,
            "hhplab analyze ledger",
            "Use hhplab reference ledger list or hhplab reference ledger show --manifest <file> "
            "for existing analysis manifests. Use hhplab results history for recipe runs.",
        )
    _retired_command(
        ctx,
        "hhplab analyze",
        "Use hhplab results check --recipe <file> and hhplab results run --recipe <file> "
        "for RecipeV2 analyses. See hhplab reference --help for historical manifests "
        "and specialized analyses.",
    )


def _retired_study(ctx: typer.Context) -> None:
    _retired_command(
        ctx,
        "hhplab build result",
        "Use hhplab results run --recipe <file> for new research. "
        "To reproduce a retained study, use hhplab reference study WORKFLOW.",
    )


def register_commands(
    *,
    app: typer.Typer,
    ingest_app: typer.Typer,
    list_app: typer.Typer,
    validate_app: typer.Typer,
    diagnostics_app: typer.Typer,
    migrate_app: typer.Typer,
    generate_app: typer.Typer,
    build_app: typer.Typer,
    recipe_app: typer.Typer,
    show_app: typer.Typer,
    registry_app: typer.Typer,
) -> None:
    """Register command groups and command functions on the root Typer app."""
    app.command(
        "agents",
        help="Information for agents who are using the hhplab package.",
    )(agents)
    app.command("status")(status_cmd)
    app.add_typer(ingest_app, name="ingest")
    app.add_typer(list_app, name="list")
    app.add_typer(validate_app, name="validate")
    app.add_typer(diagnostics_app, name="diagnostics")
    app.add_typer(generate_app, name="generate")
    app.add_typer(build_app, name="build")
    app.add_typer(recipe_app, name="recipe")
    app.add_typer(aggregate_app, name="aggregate")
    app.add_typer(show_app, name="show")
    app.add_typer(registry_app, name="registry")
    reference_app.command("study")(build_result_cmd)
    app.add_typer(reference_app, name="reference")
    app.add_typer(panel_app, name="panel")
    app.add_typer(results_app, name="results")
    app.add_typer(migrate_app, name="migrate")

    ingest_commands.register_commands(ingest_app)
    list_commands.register_commands(list_app)
    validate_commands.register_commands(validate_app)
    diagnostics_commands.register_commands(diagnostics_app)
    generate_commands.register_commands(generate_app)
    build_commands.register_commands(build_app)
    retired_options = {"allow_extra_args": True, "ignore_unknown_options": True}
    app.command(
        "analyze", hidden=True, add_help_option=False, context_settings=retired_options
    )(_retired_analysis)
    build_app.command(
        "result", hidden=True, add_help_option=False, context_settings=retired_options
    )(_retired_study)
    recipe_app.command("init")(recipe_init_cmd)
    show_commands.register_commands(show_app)
    registry_commands.register_commands(registry_app)
    migrate_commands.register_commands(migrate_app)
