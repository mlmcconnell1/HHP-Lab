"""External-source records for reproducible release packages.

The release manifest names exact input files and hashes. The source registry
supplies the acquisition URL and access metadata for those files. Unmatched
manifest inputs are kept visible as unresolved records; this module does not
infer their publisher or terms.
"""

from __future__ import annotations

import hashlib
import json
import re
import shlex
import shutil
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import urlsplit

import pyarrow.parquet as pq

from hhplab.registry.source_registry import (
    SourceRegistryEntry,
    get_source_history,
    list_sources,
)
from hhplab.results.lineage import resolve_permission_sources
from hhplab.schema.redistribution import RedistributionStatus
from hhplab.schema.results import canonical_bytes

SCHEMA_VERSION = "external-sources/1"
RECEIPT_SCHEMA = "source-download/1"
RECEIPT_SUFFIX = ".receipt.json"
# Archived files retain the metadata key in use when the release was built.
PARQUET_PROVENANCE_KEYS = (b"hhplab_provenance", b"coclab_provenance")
SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
SOURCE_TYPE_IDS = {
    "acs1_poverty_tract": "acs1",
    "acs5_county": "acs5",
    "acs5_tract": "acs5",
    "boundary": "hud/coc_boundaries",
    "census_block_geometry": "census/blocks_2020",
    "census_county": "census/tiger_county",
    "census_tract": "census/tiger",
    "pep_county": "pep",
    "pit": "pit",
    "hic": "hic",
    "zori": "zori",
}


class ExternalSourceRecordError(ValueError):
    """Invalid release-manifest or source-registry evidence."""


@dataclass(frozen=True)
class ManifestSourceFile:
    """One source file explicitly named by a release manifest."""

    manifest: str
    file_id: str
    path: str
    sha256: str
    local_path: str

    @property
    def reference(self) -> str:
        return f"{self.manifest}/{self.file_id}"

    def to_dict(self) -> dict[str, str]:
        return {
            "reference": self.reference,
            "manifest": self.manifest,
            "file_id": self.file_id,
            "path": self.path,
            "sha256": self.sha256,
        }


def build_external_source_record(
    manifest_path: Path | str,
    *,
    registry_path: Path | str | None = None,
    receipts: tuple[Path, ...] = (),
) -> dict[str, Any]:
    """Build the public source record from a release manifest and source registry."""
    manifest_path = Path(manifest_path)
    try:
        manifest_bytes = manifest_path.read_bytes()
        manifest = json.loads(manifest_bytes)
    except (OSError, json.JSONDecodeError) as exc:
        raise ExternalSourceRecordError(f"cannot read release manifest: {manifest_path}") from exc
    if not isinstance(manifest, Mapping):
        raise ExternalSourceRecordError("release manifest must be a JSON object")

    input_block = manifest.get("inputs")
    if not isinstance(input_block, Mapping):
        raise ExternalSourceRecordError(
            "release manifest has no inputs object; use a release manifest with "
            "inputs.source_manifests"
        )
    source_manifests = input_block.get("source_manifests")
    if not isinstance(source_manifests, Mapping):
        raise ExternalSourceRecordError(
            "release manifest has no inputs.source_manifests mapping"
        )

    manifest_files = _manifest_source_files(source_manifests)
    registry_file = Path(registry_path) if registry_path else None
    entries = _registry_history(registry_file)

    records_by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    unresolved_inputs: list[dict[str, Any]] = []
    warnings: list[str] = []
    incomplete_reasons: list[str] = []
    for input_file in manifest_files:
        candidates, binding = _matching_registry_entries(input_file, entries, manifest_path)
        if not candidates:
            unresolved_inputs.append(
                {
                    **input_file.to_dict(),
                    "reason": (
                        "embedded download evidence is ambiguous or does not match the registry"
                        if binding == "embedded_raw_sha256"
                        else "no source-registry entry names this file or its SHA-256"
                    ),
                }
            )
            continue
        if len(candidates) > 1 and len({_entry_evidence_signature(c) for c in candidates}) != 1:
            unresolved_inputs.append(
                {
                    **input_file.to_dict(),
                    "reason": "multiple distinct source-registry entries match this file",
                }
            )
            continue
        entry = max(candidates, key=lambda item: _datetime_key(item.ingested_at))
        record = _record_for_entry(entry, input_file, binding=binding)
        key = (record["record_id"], record["sha256"], record["source_id"])
        if key in records_by_key:
            records_by_key[key]["manifest_inputs"].append(
                {**input_file.to_dict(), "binding": binding}
            )
        else:
            records_by_key[key] = record

    source_records = sorted(
        records_by_key.values(), key=lambda item: (item["source_id"], item["record_id"])
    )
    for path in receipts:
        _apply_receipt(path, source_records)
    for record in source_records:
        record["manifest_inputs"].sort(key=lambda item: (item["manifest"], item["file_id"]))
        if record["redistribution_status"] == "unknown":
            incomplete_reasons.append(
                f"{record['record_id']}: redistribution terms are unknown and "
                "treated as restricted."
            )
        if not record["terms_links"]:
            incomplete_reasons.append(f"{record['record_id']}: no terms link is recorded.")
        if not record["wayback_url"]:
            warnings.append(f"{record['record_id']}: no archive snapshot URL is recorded.")
        if not record["publisher"]:
            incomplete_reasons.append(f"{record['record_id']}: publisher is not recorded.")
        if not record["release_label"]:
            incomplete_reasons.append(f"{record['record_id']}: release or vintage is not recorded.")
        if not record["access_date"]:
            incomplete_reasons.append(
                f"{record['record_id']}: acquisition date is missing or invalid; "
                "registry registration time is not acquisition evidence."
            )
        try:
            _validate_http_url(record["url"])
        except ExternalSourceRecordError:
            record["url"] = ""
            record["acquisition_command"] = None
            incomplete_reasons.append(f"{record['record_id']}: no valid public publisher URL.")

    for item in unresolved_inputs:
        incomplete_reasons.append(f"{item['reference']}: {item['reason']}.")
    if not manifest_files:
        incomplete_reasons.append("release manifest contains no source-manifest input files.")
    if not source_records:
        incomplete_reasons.append("no external source records could be matched to the registry.")

    return {
        "schema_version": SCHEMA_VERSION,
        "status": "complete" if not incomplete_reasons else "incomplete",
        "incomplete_reasons": sorted(set(incomplete_reasons)),
        "release": {
            "release_id": _optional_text(manifest.get("release_id")),
            "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        },
        "source_records": source_records,
        "unresolved_inputs": sorted(
            unresolved_inputs, key=lambda item: (item["manifest"], item["file_id"])
        ),
        "warnings": sorted(set(warnings)),
    }


def write_external_source_record(
    manifest_path: Path | str,
    output_dir: Path | str,
    *,
    registry_path: Path | str | None = None,
    receipts: tuple[Path, ...] = (),
) -> dict[str, Any]:
    """Write ``external-sources.json`` and a readable Markdown inventory."""
    output_dir = Path(output_dir)
    record = build_external_source_record(
        manifest_path, registry_path=registry_path, receipts=receipts
    )
    output_dir.mkdir(parents=True, exist_ok=True)
    json_path = output_dir / "external-sources.json"
    markdown_path = output_dir / "external-sources.md"
    existing = [str(path) for path in (json_path, markdown_path) if path.exists()]
    if existing:
        raise ExternalSourceRecordError(
            "refusing to overwrite existing source-record files: " + ", ".join(existing)
        )
    with json_path.open("xb") as stream:
        stream.write(canonical_bytes(record))
    with markdown_path.open("x", encoding="utf-8") as markdown:
        markdown.write(render_external_sources_markdown(record))
    return {
        "status": record["status"],
        "external_sources_json": str(json_path),
        "external_sources_markdown": str(markdown_path),
        "source_record_count": len(record["source_records"]),
        "unresolved_input_count": len(record["unresolved_inputs"]),
        "incomplete_reasons": record["incomplete_reasons"],
        "warnings": record["warnings"],
    }


def render_external_sources_markdown(record: Mapping[str, Any]) -> str:
    """Render a source inventory without inventing missing metadata."""
    rows = [
        "# External source files",
        "",
        "The source records below link release inputs to the captured source registry. "
        "Unknown redistribution terms are treated as restricted.",
        "",
        "| Source | Publisher | Release / vintage | Access date | SHA-256 | Terms | Status |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for source in record.get("source_records", []):
        terms = ", ".join(
            f"[{_markdown_cell(url)}]({_markdown_url(url)})"
            for url in source.get("terms_links", [])
        ) or "not recorded"
        rows.append(
            (
                "| {source} | {publisher} | {release} | {access} | `{sha}` | "
                "{terms} | {status} |"
            ).format(
                source=_markdown_cell(source["source_id"]),
                publisher=_markdown_cell(source["publisher"]),
                release=_markdown_cell(source["release_label"]),
                access=_markdown_cell(source["access_date"] or "not recorded") + (
                    " (verified re-download)"
                    if source.get("access_date_basis") == "verified_redownload" else ""
                ),
                sha=source["sha256"],
                terms=terms,
                status=source["redistribution_status"],
            )
        )
    incomplete_reasons = record.get("incomplete_reasons", [])
    if incomplete_reasons:
        rows.extend(["", "## Incomplete record", ""])
        rows.extend(f"- {_markdown_cell(reason)}" for reason in incomplete_reasons)
    rows.extend(["", "## Exact release inputs", ""])
    for source in record.get("source_records", []):
        for input_file in source.get("manifest_inputs", []):
            rows.append(
                f"- `{_markdown_cell(input_file['reference'])}`: "
                f"`{_markdown_cell(input_file['path'])}` — SHA-256 `{input_file['sha256']}` "
                f"(recorded source file SHA-256 `{source['sha256']}`)."
            )
    unresolved = record.get("unresolved_inputs", [])
    if unresolved:
        rows.extend(["", "## Inputs needing source-record review", ""])
        for input_file in unresolved:
            rows.append(
                f"- `{_markdown_cell(input_file['reference'])}`: "
                f"`{_markdown_cell(input_file['path'])}` — SHA-256 `{input_file['sha256']}`; "
                f"{_markdown_cell(input_file['reason'])}."
            )
    rows.extend(
        [
            "",
            "Acquisition commands are stored in `external-sources.json`. "
            "The release input hashes above describe the exact files used; the source-file "
            "hashes describe the registry-captured downloads used to acquire them.",
            "",
        ]
    )
    return "\n".join(rows)


def _apply_receipt(path: Path, records: list[dict[str, Any]]) -> None:
    """Recheck the adjacent download and bind its timestamp to one source."""
    try:
        receipt = json.loads(path.read_bytes())
        if not isinstance(receipt, dict) or receipt.get("schema_version") != RECEIPT_SCHEMA:
            raise ValueError("unsupported receipt format")
        if not path.name.endswith(RECEIPT_SUFFIX) or path.name == RECEIPT_SUFFIX:
            raise ValueError(f"expected a file ending in {RECEIPT_SUFFIX}")
        download = path.with_name(path.name.removesuffix(RECEIPT_SUFFIX))
        matches = [
            row for row in records
            if row["record_id"] == receipt["record_id"] and row["url"] == receipt["url"]
            and row["sha256"] == receipt["sha256"]
        ]
        if len(matches) != 1 or _sha256_file(download) != receipt["sha256"]:
            raise ValueError("source identity or downloaded bytes do not match")
        when = datetime.fromisoformat(receipt["retrieved_at"])
        if when.tzinfo is None or when > datetime.now(UTC):
            raise ValueError("expected a dated retrieval with a timezone in the past")
    except (KeyError, OSError, TypeError, ValueError) as exc:
        raise ExternalSourceRecordError(
            f"Cannot verify {path}: {exc}. Fetch the source again into a new path."
        ) from exc

    source = matches[0]
    if not source["access_date"] or source.get("access_date_basis") == "verified_redownload":
        timestamp = when.astimezone(UTC).isoformat()
        if timestamp > source.get("verified_retrieved_at", ""):
            source["verified_retrieved_at"] = timestamp
            source["access_date"] = timestamp[:10]
            source["access_date_basis"] = "verified_redownload"


def fetch_recorded_source(
    record_path: Path | str,
    record_id: str,
    output_path: Path | str,
) -> dict[str, Any]:
    """Download a recorded source only when its bytes match the captured hash."""
    record = _read_record(record_path)
    matches = [
        item for item in record["source_records"] if item.get("record_id") == record_id
    ]
    if len(matches) != 1:
        raise ExternalSourceRecordError(f"source record id is missing or ambiguous: {record_id}")
    source = matches[0]
    _validate_http_url(source["url"])
    output_path = Path(output_path)
    receipt_path = output_path.with_name(output_path.name + RECEIPT_SUFFIX)
    for target in (output_path, receipt_path):
        if target.exists() or target.is_symlink():
            raise ExternalSourceRecordError(
                f"output already exists; choose a new path: {target}"
            )

    from urllib.request import Request, urlopen

    try:
        request = Request(source["url"], headers={"User-Agent": "HHP-Lab source-record/1"})
        with tempfile.TemporaryFile() as staged:
            digest = hashlib.sha256()
            with urlopen(request, timeout=60) as response:
                for chunk in iter(lambda: response.read(1024 * 1024), b""):
                    digest.update(chunk)
                    staged.write(chunk)
            actual_sha256 = digest.hexdigest()
            if actual_sha256 == source["sha256"]:
                retrieved_at = datetime.now(UTC).isoformat()
                output_path.parent.mkdir(parents=True, exist_ok=True)
                staged.seek(0)
                with output_path.open("xb") as output:
                    shutil.copyfileobj(staged, output)
                with receipt_path.open("xb") as stream:
                    stream.write(canonical_bytes({
                        "schema_version": RECEIPT_SCHEMA,
                        "record_id": record_id,
                        "url": source["url"],
                        "sha256": actual_sha256,
                        "retrieved_at": retrieved_at,
                    }))
    except (OSError, ValueError) as exc:
        raise ExternalSourceRecordError(f"source acquisition failed: {exc}") from exc
    expected_sha256 = source["sha256"]
    if actual_sha256 != expected_sha256:
        return {
            "status": "hash_mismatch",
            "record_id": record_id,
            "expected_sha256": expected_sha256,
            "actual_sha256": actual_sha256,
            "output_written": False,
            "explanation": (
                "The publisher returned different bytes. The source may be a revised vintage "
                "or the URL may have moved; the downloaded file was not written. Check the "
                "recorded archive URL or obtain the matching file from the publisher."
            ),
        }
    return {
        "status": "verified",
        "record_id": record_id,
        "sha256": actual_sha256,
        "output": str(output_path),
        "retrieved_at": retrieved_at,
        "receipt": str(receipt_path),
    }


def verify_local_source(
    record_path: Path | str,
    record_id: str,
    local_path: Path | str,
    *,
    affected_findings: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Verify a reader-supplied file and identify restricted replay dependency."""
    record = _read_record(record_path)
    matches = [
        item for item in record["source_records"] if item.get("record_id") == record_id
    ]
    if len(matches) != 1:
        raise ExternalSourceRecordError(f"source record id is missing or ambiguous: {record_id}")
    source = matches[0]
    local_path = Path(local_path)
    try:
        actual_sha256 = _sha256_file(local_path)
    except OSError as exc:
        raise ExternalSourceRecordError(f"cannot read local source file: {local_path}") from exc
    if actual_sha256 != source["sha256"]:
        return {
            "status": "hash_mismatch",
            "record_id": record_id,
            "expected_sha256": source["sha256"],
            "actual_sha256": actual_sha256,
            "dependency_label": None,
            "explanation": "The local copy does not match the released source record; "
            "do not use it for replay.",
        }
    restricted = source["redistribution_status"] != "allowed"
    return {
        "status": "verified",
        "record_id": record_id,
        "sha256": actual_sha256,
        "source_id": source["source_id"],
        "redistribution_status": source["redistribution_status"],
        "dependent_on_restricted_source": restricted,
        "affected_findings": list(affected_findings),
        "affected_findings_source": (
            "caller" if affected_findings else "not recorded in source manifest"
        ),
        "dependency_label": (
            f"Results depend on reader-supplied source {source['source_id']} ({record_id})."
            if restricted
            else None
        ),
    }


def _manifest_source_files(value: Mapping[str, Any]) -> tuple[ManifestSourceFile, ...]:
    files: list[ManifestSourceFile] = []
    for manifest_id, source_manifest in sorted(value.items()):
        if not isinstance(manifest_id, str) or not isinstance(source_manifest, Mapping):
            raise ExternalSourceRecordError("inputs.source_manifests must map names to objects")
        for section in ("source_files", "inputs"):
            section_files = source_manifest.get(section, {})
            if not isinstance(section_files, Mapping):
                raise ExternalSourceRecordError(
                    f"inputs.source_manifests.{manifest_id}.{section} must be an object"
                )
            for file_id, item in sorted(section_files.items()):
                if not isinstance(file_id, str) or not isinstance(item, Mapping):
                    raise ExternalSourceRecordError(
                        f"{section} entries for {manifest_id} must be objects"
                    )
                path = item.get("path")
                sha256 = item.get("sha256")
                if not isinstance(path, str) or not path.strip():
                    raise ExternalSourceRecordError(
                        f"{manifest_id}/{section}/{file_id} requires a path"
                    )
                if not isinstance(sha256, str) or not SHA256_PATTERN.fullmatch(sha256):
                    raise ExternalSourceRecordError(
                        f"{manifest_id}/{section}/{file_id} requires a lowercase SHA-256"
                    )
                files.append(
                    ManifestSourceFile(
                        manifest_id, f"{section}/{file_id}", _public_path(path), sha256, path
                    )
                )
    return tuple(files)


def _matching_registry_entries(
    source_file: ManifestSourceFile,
    entries: tuple[SourceRegistryEntry, ...] | list[SourceRegistryEntry],
    manifest_path: Path,
) -> tuple[list[SourceRegistryEntry], str | None]:
    matches = [entry for entry in entries if _file_digest(entry) == source_file.sha256]
    if matches:
        return matches, "source_sha256"
    path_matches = [
        entry
        for entry in entries
        if any(
            _registry_path_matches(source_file.local_path, candidate)
            for candidate in _curated_paths(entry.metadata)
        )
    ]
    if not path_matches and Path(source_file.local_path).suffix.lower() != ".parquet":
        return [], None
    verified = _verified_manifest_input(source_file, manifest_path)
    if verified is None:
        return [], None
    if verified.suffix.lower() == ".parquet":
        embedded = _embedded_download(verified)
        if embedded is not None:
            # Never fall back to a path when the exact upstream bytes are known.
            matches = [
                entry for entry in entries
                if entry.raw_sha256 == embedded.get("raw_sha256")
                and embedded.get("download_url", entry.source_url) == entry.source_url
            ]
            downloaded = _optional_text(embedded.get("downloaded_at"))
            if downloaded:
                # Apply the same date validation as for a raw registry match.
                # An invalid embedded date must not fall back to registration.
                matches = [
                    replace(entry, metadata={**entry.metadata, "download_date": downloaded})
                    for entry in matches
                ]
            return matches, "embedded_raw_sha256"
    return path_matches, "unique_curated_path" if path_matches else None


def _embedded_download(path: Path) -> Mapping[str, Any] | None:
    """Read single-download lineage, including archived CoC-Lab releases."""
    try:
        metadata = pq.read_metadata(path).metadata or {}
    except (OSError, ValueError):
        return None
    downloads = []
    for key in PARQUET_PROVENANCE_KEYS:
        if key not in metadata:
            continue
        try:
            block = json.loads(metadata[key])
        except ValueError:
            return {}
        if not isinstance(block, Mapping):
            return {}
        extra = block.get("extra", {})
        if not isinstance(extra, Mapping):
            return {}
        if "raw_sha256" in extra:
            downloads.append(extra)
    if not downloads:
        return None
    return downloads[0] if len(downloads) == 1 else {}


def _verified_manifest_input(source_file: ManifestSourceFile, manifest_path: Path) -> Path | None:
    raw_path = Path(source_file.local_path)
    candidates = [raw_path] if raw_path.is_absolute() else [Path.cwd() / raw_path]
    if not raw_path.is_absolute():
        candidates.append(manifest_path.parent / raw_path)
    for candidate in dict.fromkeys(candidates):
        try:
            if candidate.is_file() and _sha256_file(candidate) == source_file.sha256:
                return candidate
        except OSError:
            continue
    return None


def _file_digest(entry: SourceRegistryEntry) -> str:
    """A TIGER ZIP's stable content identity differs from its downloadable bytes."""
    if entry.source_type == "census_county" and "file_sha256" in entry.metadata:
        digest = entry.metadata["file_sha256"]
        if not isinstance(digest, str) or not SHA256_PATTERN.fullmatch(digest):
            raise ExternalSourceRecordError("Invalid TIGER county archive file SHA-256")
        return digest
    return entry.raw_sha256


def _record_for_entry(
    entry: SourceRegistryEntry,
    source_file: ManifestSourceFile,
    *,
    binding: str,
) -> dict[str, Any]:
    source_id = _source_id(entry)
    permission = resolve_permission_sources((source_id,), {source_id: entry})[source_id]
    terms = permission.terms
    status = _combined_status(terms.row_level, terms.aggregate)
    evidence = [item.to_dict() for item in permission.evidence]
    metadata = entry.metadata
    sha256 = _file_digest(entry)
    if not SHA256_PATTERN.fullmatch(sha256):
        raise ExternalSourceRecordError(
            f"source registry entry {source_id!r} has an invalid SHA-256"
        )
    release_label = _release_label(entry)
    # A retained download can be registered days after acquisition.
    access_date = _acquisition_date(entry)
    record_id = f"{source_id}:{sha256}"
    return {
        "record_id": record_id,
        "source_id": source_id,
        "publisher": entry.source_name.strip() or "",
        "url": entry.source_url,
        "release_label": release_label if release_label != "not recorded" else "",
        "access_date": access_date,
        "sha256": sha256,
        "file_name": Path(entry.local_path).name if entry.local_path else "not recorded",
        "wayback_url": _wayback_url(metadata),
        "terms_links": list(dict.fromkeys(item["url"] for item in evidence)),
        "redistribution_status": status,
        "row_level": terms.row_level.value,
        "aggregate": terms.aggregate.value,
        "terms_origin": permission.terms_origin.value,
        "terms_evidence": evidence,
        "acquisition_command": shlex.join(
            [
                "hhplab", "results", "sources", "fetch",
                "--record", "external-sources.json", "--record-id", record_id,
                "--output", f"./sources/{Path(entry.local_path).name or 'source-file'}",
            ]
        ),
        "manifest_inputs": [{**source_file.to_dict(), "binding": binding}],
    }


def _registry_history(registry_path: Path | None) -> list[SourceRegistryEntry]:
    current_entries = list_sources(registry_path=registry_path)
    source_types = sorted({entry.source_type for entry in current_entries})
    return [
        entry
        for source_type in source_types
        for entry in get_source_history(source_type, registry_path=registry_path)
    ]


def _curated_paths(metadata: Mapping[str, Any]) -> tuple[str, ...]:
    values: list[str] = []
    for key in ("curated_path", "curated_paths"):
        value = metadata.get(key)
        candidates = (value,) if isinstance(value, str) else value
        if isinstance(candidates, (tuple, list)):
            values.extend(item for item in candidates if isinstance(item, str) and item)
    return tuple(values)


def _registry_path_matches(manifest_path: str, registry_path: str) -> bool:
    manifest_value = manifest_path.replace("\\", "/").rstrip("/")
    registry_value = registry_path.replace("\\", "/").rstrip("/")
    if manifest_value == registry_value:
        return True
    if Path(manifest_value).name != Path(registry_value).name:
        return False
    return Path(manifest_value).resolve() == Path(registry_value).resolve()


def _source_id(entry: SourceRegistryEntry) -> str:
    metadata_source_id = entry.metadata.get("source_id")
    if isinstance(metadata_source_id, str) and metadata_source_id.strip():
        return metadata_source_id.strip()
    source_type = entry.source_type.strip()
    if source_type == "census_cbsa":
        definition_version = entry.metadata.get("definition_version")
        if definition_version == "census_msa_2023":
            return "census/msa_2023"
        if definition_version == "census_msa_2010":
            return "census/msa_2010"
    if source_type == "prism":
        return "prism/temperature"
    if source_type == "census_block_geometry":
        if entry.metadata.get("year") != 2020:
            return source_type
    if source_type == "census_county":
        if entry.metadata.get("year") != 2020:
            return source_type
    if source_type == "census_tract":
        vintage = entry.metadata.get("vintage")
        if vintage not in {"2010", "2020", 2010, 2020}:
            return source_type
    if source_type == "boundary" and entry.metadata.get("source") not in {
        "hud_exchange", "hud_opendata"
    }:
        return source_type
    mapped = SOURCE_TYPE_IDS.get(source_type)
    if mapped:
        return mapped
    return source_type or "unknown-source"


def _entry_evidence_signature(entry: SourceRegistryEntry) -> str:
    """Compare captured facts while ignoring registry-ingestion timestamps."""
    source_id = _source_id(entry)
    permission = resolve_permission_sources((source_id,), {source_id: entry})[source_id]
    return json.dumps(
        {
            "source_type": entry.source_type,
            "source_url": entry.source_url,
            "source_name": entry.source_name,
            "raw_sha256": entry.raw_sha256,
            "file_sha256": _file_digest(entry),
            "source_id": source_id,
            "release_label": _release_label(entry),
            "access_date": _acquisition_date(entry),
            "wayback_url": _wayback_url(entry.metadata),
            "redistribution": permission.terms.to_dict(),
            "terms_origin": permission.terms_origin.value,
            "redistribution_evidence": sorted(
                (item.to_dict() for item in permission.evidence),
                key=lambda value: json.dumps(value, sort_keys=True),
            ),
        },
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )


def _acquisition_date(entry: SourceRegistryEntry) -> str:
    """Return a date only when registry metadata explicitly records acquisition."""
    metadata = entry.metadata
    recorded = _optional_text(metadata.get("download_date")) or _optional_text(
        metadata.get("downloaded_at")
    )
    if not recorded:
        return ""
    try:
        return _date_text(recorded.strip())
    except (TypeError, ValueError):
        return ""


def _release_label(entry: SourceRegistryEntry) -> str:
    metadata = entry.metadata
    for key in (
        "source_release_date", "acs_vintage", "vintage", "boundary_vintage",
        "definition_version", "year", "pit_year", "download_date", "source_version",
    ):
        value = metadata.get(key)
        if value is not None and str(value).strip():
            return f"{key}={value}"
    return ""


def _wayback_url(metadata: Mapping[str, Any]) -> str | None:
    for key in ("wayback_url", "archive_url", "snapshot_url"):
        value = metadata.get(key)
        if isinstance(value, str) and value.strip():
            _validate_http_url(value)
            return value.strip()
    return None


def _combined_status(
    row_level: RedistributionStatus,
    aggregate: RedistributionStatus,
) -> str:
    values = {row_level, aggregate}
    if RedistributionStatus.RESTRICTED in values:
        return RedistributionStatus.RESTRICTED.value
    if RedistributionStatus.UNKNOWN in values:
        return RedistributionStatus.UNKNOWN.value
    return RedistributionStatus.ALLOWED.value


def _datetime_key(value: datetime | str) -> str:
    return value.isoformat() if isinstance(value, datetime) else str(value)


def _date_text(value: datetime | str) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return parsed.date().isoformat()


def _optional_text(value: Any) -> str | None:
    return value if isinstance(value, str) and value.strip() else None


def _public_path(path: str) -> str:
    candidate = PurePosixPath(path.replace("\\", "/"))
    if candidate.is_absolute() or ".." in candidate.parts or re.match(r"^[A-Za-z]:", path):
        return candidate.name
    return candidate.as_posix()


def _markdown_cell(value: str) -> str:
    return value.replace("|", "\\|").replace("\n", " ").replace("\r", " ")


def _markdown_url(value: str) -> str:
    return value.replace("(", "%28").replace(")", "%29").replace(" ", "%20")


def _validate_http_url(value: str) -> None:
    try:
        parts = urlsplit(value)
        host = parts.hostname
        _ = parts.port
    except ValueError as exc:
        raise ExternalSourceRecordError("source URL must be a valid HTTP(S) URL") from exc
    if parts.scheme not in {"http", "https"} or not host or parts.username or parts.password:
        raise ExternalSourceRecordError("source URL must be a valid HTTP(S) URL")


def _read_record(path: Path | str) -> dict[str, Any]:
    try:
        record = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ExternalSourceRecordError(f"cannot read external source record: {path}") from exc
    if not isinstance(record, dict) or record.get("schema_version") != SCHEMA_VERSION:
        raise ExternalSourceRecordError("unsupported external source record schema")
    if not isinstance(record.get("source_records"), list):
        raise ExternalSourceRecordError("external source record has no source_records list")
    for source in record["source_records"]:
        if not isinstance(source, dict) or not all(
            isinstance(source.get(key), str) and source[key].strip()
            for key in ("record_id", "source_id", "sha256", "redistribution_status", "url")
        ):
            raise ExternalSourceRecordError("external source record is missing required fields")
        if not SHA256_PATTERN.fullmatch(source["sha256"]) or source[
            "redistribution_status"
        ] not in {"unknown", "allowed", "restricted"}:
            raise ExternalSourceRecordError("invalid source SHA-256 or redistribution status")
    return record


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source_file:
        for chunk in iter(lambda: source_file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
