"""CLI command for ingesting HUD Housing Inventory Count data."""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Annotated

import typer

from hhplab.cli.shared.output import JsonOutput, cli_error, emit_result
from hhplab.sources.hud.hic import get_canonical_output_path, parse_hic_file, write_hic_parquet
from hhplab.sources.hud.hic.hud_user import (
    HICManualDownloadRequired,
    discover_local_hic_file,
    download_hic_data,
    get_hic_source_url,
)
from hhplab.storage.paths import raw_root


def ingest_hic(
    year: Annotated[
        int,
        typer.Option("--year", "-y", help="HIC inventory year to ingest."),
    ],
    force: Annotated[
        bool,
        typer.Option("--force", help="Re-download and reprocess even if files exist."),
    ] = False,
    parse_only: Annotated[
        bool,
        typer.Option("--parse-only", help="Parse an existing file under data/raw/hic/<YEAR>/."),
    ] = False,
    receipt: Annotated[
        Path | None,
        typer.Option(
            "--receipt",
            help="Use a verified HUD retrieval receipt with --parse-only.",
        ),
    ] = None,
    json_output: JsonOutput = False,
) -> None:
    """Ingest HUD Housing Inventory Count data for one year."""
    raw_dir = raw_root() / "hic" / str(year)
    raw_sha256 = None
    downloaded_at = None
    verified_at = None

    try:
        if receipt is not None and not parse_only:
            raise ValueError("--receipt requires --parse-only.")
        if parse_only:
            raw_file = discover_local_hic_file(year, raw_dir)
            if raw_file is None:
                raise FileNotFoundError(
                    f"No HIC file found in {raw_dir}. Place a HUD HIC CSV/XLS/XLSX/XLSB "
                    f"file there and rerun `hhplab ingest hic --year {year} --parse-only`."
                )
            source_url = get_hic_source_url(year, raw_file)
            source_ref_kind = "inferred" if source_url else "local"

            if receipt is not None:
                from hhplab.sources.hud.retrieval import read_receipt

                with raw_file.open("rb") as stream:
                    raw_sha256 = hashlib.file_digest(stream, "sha256").hexdigest()
                evidence = read_receipt(receipt, raw_sha256, "hic")
                if evidence["file_size"] != raw_file.stat().st_size:
                    raise ValueError(
                        "HIC verification receipt file size does not match the raw file."
                    )
                source_url = evidence["source_url"]
                downloaded_at = evidence["downloaded_at"]
                verified_at = evidence["verified_at"]
                source_ref_kind = "verified"
        else:
            download = download_hic_data(year, raw_dir, force=force)
            raw_file = download.path
            source_url = download.source_url
            raw_sha256 = download.raw_sha256
            if download.downloaded_at is not None:
                downloaded_at = download.downloaded_at.isoformat().replace("+00:00", "Z")
                source_ref_kind = "downloaded"
            else:
                source_ref_kind = "inferred" if source_url else "local"

        source_ref = source_url or raw_file.resolve().name
        parse_result = parse_hic_file(raw_file, year=year, source_ref=source_ref)
        if raw_sha256 is not None and raw_sha256 != parse_result.raw_sha256:
            raise RuntimeError("Downloaded HIC hash changed before parsing completed.")

        output_path = get_canonical_output_path(year)
        write_hic_parquet(
            parse_result.df,
            output_path,
            raw_path=raw_file,
            raw_sha256=parse_result.raw_sha256,
            source_ref=source_ref,
            rows_read=parse_result.rows_read,
            rows_skipped=parse_result.rows_skipped,
            source_ref_kind=source_ref_kind,
            downloaded_at=downloaded_at,
            verified_at=verified_at,
        )
    except (OSError, HICManualDownloadRequired, RuntimeError, ValueError) as exc:
        cli_error(exc, json_output, human_prefix="Error ingesting HIC data")

    payload = {
        "status": "ok",
        "year": year,
        "raw_path": str(raw_file),
        "output_path": str(output_path),
        "row_count": len(parse_result.df),
        "rows_read": parse_result.rows_read,
        "rows_skipped": parse_result.rows_skipped,
        "raw_sha256": parse_result.raw_sha256,
        "source_ref": source_ref,
        "source_ref_kind": source_ref_kind,
        "downloaded_at": downloaded_at,
        "verified_at": verified_at,
    }
    if emit_result(payload, json_output):
        return

    typer.echo("HIC ingestion complete:")
    typer.echo(f"  Year: {year}")
    typer.echo(f"  CoCs: {len(parse_result.df)}")
    typer.echo(f"  Raw: {Path(raw_file)}")
    typer.echo(f"  Output: {output_path}")
