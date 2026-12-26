"""CLI for source inventories and hash-verified source replay inputs."""

from __future__ import annotations

import json
import os
from collections.abc import Callable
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
license_app = typer.Typer(
    name="license", help="Capture and review private source terms.", no_args_is_help=True
)


def _license_archive_dir(path: Path | None) -> Path:
    if path is not None:
        return path
    configured = os.environ.get("HHPLAB_LICENSE_ARCHIVE")
    if configured:
        return Path(configured).expanduser()
    return Path.home() / ".local" / "share" / "hhplab" / "license-archive"


def _license_emit(value: dict, use_json: bool) -> None:
    # License operations are automation-oriented and always emit JSON. Keep the
    # flag for consistency with sibling commands and future human formatting.
    del use_json
    typer.echo(json.dumps(value, ensure_ascii=False, sort_keys=True))


def _write_private_json_once(path: Path, value: dict) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        stream.write(json.dumps(value, indent=2, sort_keys=True) + "\n")


def _license_call(operation: Callable[..., dict], *args, **kwargs) -> dict:
    try:
        return operation(*args, **kwargs)
    except (OSError, ValueError) as exc:
        _license_emit({"status": "error", "error": str(exc)}, True)
        raise typer.Exit(2) from exc


@license_app.command("capture")
def license_capture_cmd(
    url: Annotated[str, typer.Option("--url")],
    provider: Annotated[str, typer.Option("--provider")],
    product: Annotated[list[str], typer.Option("--product")],
    archive_dir: Annotated[Path | None, typer.Option("--archive-dir", file_okay=False)] = None,
    acquisition_reference: Annotated[str | None, typer.Option("--acquisition-reference")] = None,
    effective_from: Annotated[str | None, typer.Option("--effective-from")] = None,
    use_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Capture URL terms and record redirects or retrieval failures."""
    from hhplab.sources.license_archive import capture_terms
    result = _license_call(
        capture_terms,
        archive_dir=_license_archive_dir(archive_dir), url=url, provider=provider, products=product,
        acquisition_reference=acquisition_reference, effective_from=effective_from,
    )
    _license_emit(result, use_json)
    if result["status"] != "captured":
        raise typer.Exit(1)


@license_app.command("import")
def license_import_cmd(
    file: Annotated[Path, typer.Option("--file", exists=True, dir_okay=False)],
    provider: Annotated[str, typer.Option("--provider")],
    product: Annotated[list[str], typer.Option("--product")],
    source_url: Annotated[str | None, typer.Option("--source-url")] = None,
    archive_dir: Annotated[Path | None, typer.Option("--archive-dir", file_okay=False)] = None,
    acquisition_reference: Annotated[str | None, typer.Option("--acquisition-reference")] = None,
    effective_from: Annotated[str | None, typer.Option("--effective-from")] = None,
    use_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Import local HTML, PDF, text, or written permission bytes."""
    from hhplab.sources.license_archive import import_terms
    try:
        result = import_terms(
            archive_dir=_license_archive_dir(archive_dir), file=file, provider=provider,
            products=product, source_url=source_url, acquisition_reference=acquisition_reference,
            effective_from=effective_from,
        )
    except (OSError, ValueError) as exc:
        _license_emit({"status": "error", "error": str(exc)}, use_json)
        raise typer.Exit(2) from exc
    _license_emit(result, use_json)


@license_app.command("inspect")
def license_inspect_cmd(
    sha256: Annotated[str | None, typer.Option("--sha256")] = None,
    product: Annotated[str | None, typer.Option("--product")] = None,
    archive_dir: Annotated[Path | None, typer.Option("--archive-dir", file_okay=False)] = None,
    use_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Inspect captured term versions and recorded fetch failures."""
    from hhplab.sources.license_archive import inspect_terms
    result = _license_call(inspect_terms, _license_archive_dir(archive_dir),
                           sha256=sha256, product=product)
    _license_emit(result, use_json)


@license_app.command("refresh")
def license_refresh_cmd(
    url: Annotated[str, typer.Option("--url")],
    provider: Annotated[str, typer.Option("--provider")],
    product: Annotated[list[str], typer.Option("--product")],
    archive_dir: Annotated[Path | None, typer.Option("--archive-dir", file_okay=False)] = None,
    acquisition_reference: Annotated[str | None, typer.Option("--acquisition-reference")] = None,
    effective_from: Annotated[str | None, typer.Option("--effective-from")] = None,
    use_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Capture a new terms version, retaining all previous versions."""
    from hhplab.sources.license_archive import refresh_terms
    result = _license_call(
        refresh_terms,
        archive_dir=_license_archive_dir(archive_dir), url=url, provider=provider, products=product,
        acquisition_reference=acquisition_reference, effective_from=effective_from,
    )
    _license_emit(result, use_json)
    if result["status"] != "captured":
        raise typer.Exit(1)


@license_app.command("verify")
def license_verify_cmd(
    archive_dir: Annotated[Path | None, typer.Option("--archive-dir", file_okay=False)] = None,
    use_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Verify each archived version against its SHA-256 address."""
    from hhplab.sources.license_archive import verify_archive
    result = _license_call(verify_archive, _license_archive_dir(archive_dir))
    _license_emit(result, use_json)
    if result["status"] != "verified":
        raise typer.Exit(1)


@license_app.command("diff")
def license_diff_cmd(
    before_sha256: Annotated[str, typer.Option("--before-sha256")],
    after_sha256: Annotated[str, typer.Option("--after-sha256")],
    archive_dir: Annotated[Path | None, typer.Option("--archive-dir", file_okay=False)] = None,
    use_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Compare captured versions and report all affected products."""
    from hhplab.sources.license_archive import diff_terms_versions
    try:
        result = diff_terms_versions(_license_archive_dir(archive_dir), before_sha256, after_sha256)
    except (OSError, ValueError) as exc:
        _license_emit({"status": "error", "error": str(exc)}, use_json)
        raise typer.Exit(2) from exc
    _license_emit(result, use_json)


@license_app.command("coverage")
def license_coverage_cmd(
    archive_dir: Annotated[Path | None, typer.Option("--archive-dir", file_okay=False)] = None,
    policy: Annotated[Path | None, typer.Option("--policy", exists=True, dir_okay=False)] = None,
    use_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """List source products with evidence, credit metadata, and capture gaps."""
    from hhplab.sources.license_archive import coverage_inventory
    result = _license_call(
        coverage_inventory, _license_archive_dir(archive_dir), policy_path=policy,
    )
    _license_emit(result, use_json)


@license_app.command("review-template")
def license_review_template_cmd(
    sha256: Annotated[str, typer.Option("--sha256")],
    source_id: Annotated[str, typer.Option("--source-id")],
    provider: Annotated[str, typer.Option("--provider")],
    product: Annotated[str, typer.Option("--product")],
    output: Annotated[Path, typer.Option("--output", dir_okay=False)],
    archive_dir: Annotated[Path | None, typer.Option("--archive-dir", file_okay=False)] = None,
    use_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Write the structured manual/assisted review form for archived evidence."""
    from hhplab.sources.license_archive import review_context
    try:
        payload = review_context(
            archive_dir=_license_archive_dir(archive_dir), sha256=sha256,
            source_id=source_id, provider=provider, product=product,
        )
        _write_private_json_once(output, payload)
    except (OSError, ValueError) as exc:
        _license_emit({"status": "error", "error": str(exc)}, use_json)
        raise typer.Exit(2) from exc
    _license_emit({"status": "review_packet_written", "evidence_sha256": sha256}, use_json)


@license_app.command("review-validate")
def license_review_validate_cmd(
    review: Annotated[Path, typer.Option("--review", exists=True, dir_okay=False)],
    archive_dir: Annotated[Path | None, typer.Option("--archive-dir", file_okay=False)] = None,
    output: Annotated[Path | None, typer.Option("--output", dir_okay=False)] = None,
    use_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Check exact quoted spans and optionally export a loadable policy JSON."""
    from hhplab.sources.license_archive import validate_review
    try:
        payload = validate_review(json.loads(review.read_text(encoding="utf-8")),
                                  archive_dir=_license_archive_dir(archive_dir))
        if output is not None:
            review_record_path = output.with_name(output.name + ".review.json")
            if output.exists() or review_record_path.exists():
                raise FileExistsError(
                    "policy or review output already exists; choose new output paths"
                )
            _write_private_json_once(output, payload["policy"])
            _write_private_json_once(review_record_path, payload["review_record"])
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        _license_emit({"status": "error", "error": str(exc)}, use_json)
        raise typer.Exit(2) from exc
    if output is not None:
        payload["policy_written"] = True
        payload["review_record_written"] = True
    _license_emit(payload, use_json)


@sources_app.command("record")
def record_cmd(
    manifest: Annotated[Path, typer.Option("--manifest", exists=True, dir_okay=False)],
    output_dir: Annotated[Path, typer.Option("--output-dir", file_okay=False)],
    registry: Annotated[Path | None, typer.Option("--registry", dir_okay=False)] = None,
    reference_review: Annotated[
        Path | None, typer.Option("--reference-review", exists=True, dir_okay=False,
                                   help="Candidate-bound external reference review JSON.")
    ] = None,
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
            manifest, output_dir, registry_path=registry, receipts=tuple(receipt or ()),
            reference_review=reference_review,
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


sources_app.add_typer(license_app, name="license")
