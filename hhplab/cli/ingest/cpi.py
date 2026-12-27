"""CLI command for ingesting BLS CPI-U annual index data."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from hhplab.cli.shared.output import JsonOutput, cli_error, emit_result


def ingest_cpi_bulk(
    input_dir: Annotated[Path, typer.Option(help="Directory of retained BLS CPI files.")],
    pins: Annotated[Path, typer.Option(help="JSON release manifest with file SHA-256 pins.")],
    start_year: Annotated[int, typer.Option()],
    end_year: Annotated[int, typer.Option()],
    series: Annotated[
        list[str] | None, typer.Option("--series", help="Repeat for each CPI series ID.")
    ] = None,
    all_metros: Annotated[
        bool, typer.Option("--all-metros", help="Include national and all dated metro series.")
    ] = False,
    national_reference: Annotated[
        Path | None, typer.Option(help="Check M13 values against an existing cpi-u Parquet.")
    ] = None,
    output_dir: Annotated[Path, typer.Option()] = Path("data/curated/cpi"),
    json_output: JsonOutput = False,
) -> None:
    """Read pinned local CPI-U files offline and report published averages and gaps."""
    from hhplab.sources.bls.cpi.snapshot import ingest_cpi_bulk as ingest

    if all_metros:
        from hhplab.sources.bls.cpi.geography import area_versions
        from hhplab.sources.bls.cpi.ingest import CPI_U_ALL_ITEMS_SERIES_ID

        if series:
            cli_error("Choose either --series or --all-metros.", json_output)
        series = sorted({v.series_id for v in area_versions()} | {CPI_U_ALL_ITEMS_SERIES_ID})
    if not series:
        cli_error("Supply --series or --all-metros.", json_output)
    try:
        result = ingest(
            input_dir=input_dir, pins=pins, series_ids=tuple(series), start_year=start_year,
            end_year=end_year, output_dir=output_dir, national_reference=national_reference,
        )
    except Exception as exc:
        cli_error(exc, json_output)
    if not emit_result(result, json_output, indent=2):
        typer.echo(f"{result['rows']} CPI rows in {result['output_path']}")
        typer.echo(f"Observation status counts {result['counts']}")


def ingest_cpi_u(
    start_year: Annotated[
        int,
        typer.Option("--start-year", help="First CPI-U annual index year to ingest."),
    ],
    end_year: Annotated[
        int,
        typer.Option("--end-year", help="Last CPI-U annual index year to ingest."),
    ],
    api_key: Annotated[
        str | None,
        typer.Option("--api-key", help="BLS registration key. Falls back to BLS_API_KEY env var."),
    ] = None,
    json_output: JsonOutput = False,
) -> None:
    """Ingest BLS CPI-U annual-average index values for inflation adjustment."""
    import pandas as pd

    from hhplab.sources.bls import BlsQuotaExhausted
    from hhplab.sources.bls import ingest_cpi_u as _ingest

    try:
        path = _ingest(start_year=start_year, end_year=end_year, api_key=api_key)
        df = pd.read_parquet(path)
    except BlsQuotaExhausted as exc:
        cli_error(
            exc,
            json_output,
            human_prefix="BLS quota exhausted",
            json_payload={
                "status": "error",
                "reason": "bls_quota_exhausted",
                "error": str(exc),
            },
        )
    except Exception as exc:
        cli_error(exc, json_output, human_prefix="")

    if emit_result(
        {
            "status": "ok",
            "output_path": str(path),
            "start_year": int(df["year"].min()),
            "end_year": int(df["year"].max()),
            "rows": len(df),
            "columns": list(df.columns),
        },
        json_output,
        indent=2,
    ):
        return

    typer.echo(f"Wrote BLS CPI-U annual index to {path}")
    typer.echo(f"Years: {int(df['year'].min())}-{int(df['year'].max())} ({len(df)} rows)")
