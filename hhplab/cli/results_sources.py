"""CLI for source inventories and hash-verified source replay inputs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated

import typer

from hhplab.results.source_records import (
    ExternalSourceRecordError,
    fetch_recorded_source,
    verify_local_source,
    write_external_source_record,
)

sources_app = typer.Typer(
    name="sources",
    help="Record, acquire, and verify external release source files.",
    no_args_is_help=True,
)


@sources_app.command("record")
def record_cmd(
    manifest: Annotated[Path, typer.Option("--manifest", exists=True, dir_okay=False)],
    output_dir: Annotated[Path, typer.Option("--output-dir", file_okay=False)],
    registry: Annotated[Path | None, typer.Option("--registry", dir_okay=False)] = None,
    receipt: Annotated[
        list[Path] | None,
        typer.Option(
            "--receipt", exists=True, dir_okay=False,
            help="Verified fetch receipt. Repeat for multiple files.",
        ),
    ] = None,
    use_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Write external source records from a release manifest."""
    try:
        result = write_external_source_record(
            manifest, output_dir, registry_path=registry, receipts=tuple(receipt or ())
        )
    except (OSError, ExternalSourceRecordError) as exc:
        _emit({"status": "error", "error": str(exc)}, use_json)
        raise typer.Exit(2) from exc
    _emit(result, use_json)
    if result["status"] != "complete":
        raise typer.Exit(2)


@sources_app.command("fetch")
def fetch_cmd(
    record: Annotated[Path, typer.Option("--record", exists=True, dir_okay=False)],
    record_id: Annotated[str, typer.Option("--record-id")],
    output: Annotated[Path, typer.Option("--output", dir_okay=False)],
    use_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Fetch one source only when its bytes match the recorded hash."""
    try:
        result = fetch_recorded_source(record, record_id, output)
    except (OSError, ExternalSourceRecordError) as exc:
        _emit({"status": "error", "error": str(exc)}, use_json)
        raise typer.Exit(2) from exc
    _emit(result, use_json)
    if result["status"] != "verified":
        raise typer.Exit(1)


@sources_app.command("verify-local")
def verify_local_cmd(
    record: Annotated[Path, typer.Option("--record", exists=True, dir_okay=False)],
    record_id: Annotated[str, typer.Option("--record-id")],
    file: Annotated[Path, typer.Option("--file", exists=True, dir_okay=False)],
    finding: Annotated[list[str] | None, typer.Option("--finding")] = None,
    use_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Check a reader-owned file and report the dependent findings."""
    try:
        result = verify_local_source(
            record, record_id, file, affected_findings=tuple(finding or ())
        )
    except (OSError, ExternalSourceRecordError) as exc:
        _emit({"status": "error", "error": str(exc)}, use_json)
        raise typer.Exit(2) from exc
    _emit(result, use_json)
    if result["status"] != "verified":
        raise typer.Exit(1)


def _emit(value: dict, use_json: bool) -> None:
    if use_json:
        typer.echo(json.dumps(value, sort_keys=True))
    else:
        typer.echo(json.dumps(value, indent=2, sort_keys=True))
