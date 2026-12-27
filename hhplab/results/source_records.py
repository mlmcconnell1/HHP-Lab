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
from urllib.parse import urlencode, urlsplit

import pyarrow.parquet as pq

from hhplab.registry.source_registry import (
    SourceRegistryEntry,
    get_source_history,
    list_sources,
)
from hhplab.results.lineage import RESEARCH_EVIDENCE, resolve_permission_sources
from hhplab.schema.redistribution import RedistributionStatus, validate_credit_url
from hhplab.schema.results import canonical_bytes

SCHEMA_VERSION = "external-sources/1"
SOURCE_CREDITS_SCHEMA = "source-credits/1"
KNOWN_CREDIT_PLACEMENTS = frozenset({
    "source_list", "download_metadata", "all_public_outputs", "tables_and_figures",
})
HONORED_CREDIT_PLACEMENTS = frozenset({"source_list", "download_metadata"})
NON_CITABLE_SOURCE_IDS = frozenset({
    "bundle-metadata", "environment/summary.json", "unknown-artifact",
})
RECEIPT_SCHEMA = "source-download/1"
RECEIPT_SUFFIX = ".receipt.json"
BLS_ENDPOINT = "https://api.bls.gov/publicAPI/v2/timeseries/data/"
HUD_ENDPOINT = (
    "https://services.arcgis.com/VTyQ9soqVukalItT/ArcGIS/rest/services/"
    "Continuum_of_Care_Grantee_Areas/FeatureServer/0/query"
)
HUD_PARAMS = {"f": "geojson", "outFields": "COCNUM,COCNAME,STUSAB,STATE_NAME",
              "outSR": "4326", "resultRecordCount": 50, "where": "1=1"}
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


def requires_original_value_guard(source_id: str) -> bool:
    """Whether publication must recheck a product against the current owner decision."""
    return source_id in RESEARCH_EVIDENCE


def requires_explicit_zori_credit(source_id: str) -> bool:
    """Require the owner-reviewed release terms for both Zillow product aliases."""
    from hhplab.sources.coverage import ZORI_SOURCE_IDS

    return source_id in ZORI_SOURCE_IDS


def build_public_source_credits(
    source_ids: Any,
    *,
    artifacts_by_source: Mapping[str, Any] | None = None,
    terms_by_source: Mapping[str, Mapping[str, Any]] | None = None,
    attribution_by_source: Mapping[str, Mapping[str, str]] | None = None,
) -> dict[str, Any]:
    """Build a portable, versioned citation handoff for contributing sources.

    Credit text comes from the reviewed public catalog when present. Missing
    optional metadata stays missing and produces a warning; it is never guessed.
    Permission evidence is intentionally excluded because it can contain private
    review details and is not needed by downstream renderers.
    """
    from hhplab.covariates.catalog import COVARIATE_SOURCE_SPECS
    from hhplab.sources.coverage import ZORI_SOURCE_IDS, source_credit

    if isinstance(source_ids, (str, bytes)):
        raise ExternalSourceRecordError("source_ids must be an iterable of source IDs")
    artifacts_by_source = artifacts_by_source or {}
    terms_by_source = terms_by_source or {}
    attribution_by_source = attribution_by_source or {}
    records = []
    warnings = []
    for source_id in sorted(set(source_ids) - NON_CITABLE_SOURCE_IDS):
        if source_id.startswith(("unknown-column:", "unknown-panel:")):
            continue
        if not isinstance(source_id, str) or not source_id.strip():
            raise ExternalSourceRecordError("source IDs must be non-empty strings")
        metadata = source_credit(source_id, catalog=COVARIATE_SOURCE_SPECS) or {}
        if not isinstance(metadata, Mapping):
            raise ExternalSourceRecordError(f"public credit metadata is invalid for {source_id}")
        attribution = attribution_by_source.get(source_id, {})
        if not isinstance(attribution, Mapping):
            raise ExternalSourceRecordError(
                f"license-rule attribution is invalid for {source_id}"
            )
        if metadata.get("credit_type") == "required" and any(
            field in attribution and attribution[field] != metadata.get(field)
            for field in ("credit_type", "credit", "placement", "license_url", "source_url")
        ):
            raise ExternalSourceRecordError(
                f"conflicting required source credit for {source_id}"
            )
        metadata = {**metadata, **attribution}
        cleaned: dict[str, str] = {}
        allowed = {
            "producer", "title", "version", "vintage", "distributor", "source_url",
            "doi", "access_date", "license_name", "license_version", "license_url",
            "credit", "credit_type", "modification_notice", "placement",
        }
        for key in allowed:
            value = metadata.get(key)
            if value is None:
                continue
            if not isinstance(value, str) or not value.strip():
                raise ExternalSourceRecordError(
                    f"public credit metadata {key} is invalid for {source_id}"
                )
            cleaned[key] = _safe_credit_text(value.strip(), field=key)
        for key in ("source_url", "license_url", "doi"):
            if key in cleaned:
                cleaned[key] = _safe_public_url(cleaned[key], field=key)
        credit_type = cleaned.get("credit_type", "courtesy")
        if credit_type not in {"required", "requested", "courtesy"}:
            raise ExternalSourceRecordError(f"invalid credit type for {source_id}")
        placement = cleaned.get("placement", "source_list")
        if placement not in KNOWN_CREDIT_PLACEMENTS:
            raise ExternalSourceRecordError(
                f"unsupported mandatory credit placement for {source_id}"
            )
        cleaned["placement"] = placement
        if credit_type == "required" and placement not in HONORED_CREDIT_PLACEMENTS:
            raise ExternalSourceRecordError(
                f"required credit placement cannot be honored for {source_id}"
            )
        producer = cleaned.get("producer")
        title = cleaned.get("title")
        if not cleaned.get("credit"):
            parts = [part for part in (producer, title) if part]
            cleaned["credit"] = ". ".join(parts) if parts else source_id
            if cleaned.get("version") or cleaned.get("vintage"):
                cleaned["credit"] += f" ({cleaned.get('version') or cleaned.get('vintage')})"
            if cleaned.get("source_url"):
                cleaned["credit"] += f". {cleaned['source_url']}"
            if credit_type != "courtesy":
                raise ExternalSourceRecordError(
                    f"required/requested credit text is missing for {source_id}"
                )
        artifacts = artifacts_by_source.get(source_id, ())
        if isinstance(artifacts, (str, bytes)):
            raise ExternalSourceRecordError(f"artifact references are invalid for {source_id}")
        artifact_refs = []
        for artifact in artifacts:
            if isinstance(artifact, str):
                artifact_refs.append({"id": artifact, "path": artifact})
            elif isinstance(artifact, Mapping):
                artifact_id, artifact_path = artifact.get("id"), artifact.get("path")
                if not isinstance(artifact_id, str) or not isinstance(artifact_path, str):
                    raise ExternalSourceRecordError(
                        f"artifact mapping is invalid for {source_id}"
                    )
                artifact_refs.append({"id": artifact_id, "path": _public_path(artifact_path)})
            else:
                raise ExternalSourceRecordError(f"artifact references are invalid for {source_id}")
        terms = terms_by_source.get(source_id, {})
        if not isinstance(terms, Mapping):
            terms = {}
        record = {
            "source_id": source_id,
            **cleaned,
            "credit_type": credit_type,
            "license_status": _public_license_status(terms),
            "artifacts": sorted(artifact_refs, key=lambda item: (item["id"], item["path"])),
        }
        if source_id in RESEARCH_EVIDENCE:
            scoped = resolve_permission_sources([source_id])[source_id].terms.to_dict()
            if terms.get("aggregate") == "restricted":
                scoped["aggregate"] = "restricted"
            record["license_status"] = "restricted"
            record["redistribution"] = scoped
            if source_id in ZORI_SOURCE_IDS and scoped["aggregate"] == "allowed":
                record["use_notice"] = (
                    "Withhold original or reconstructable ZORI observations. "
                    "Independent summaries, model results and figures require Zillow attribution."
                )
            else:
                record["use_notice"] = (
                    "Withhold original or reconstructable observations. "
                    + ("Independent statistics rely on assumed permission."
                       if scoped["aggregate"] == "unknown"
                       else "Aggregate distribution is also restricted.")
                )
        elif record["license_status"] == "unknown":
            record["permission_assumption"] = (
                "License terms are unknown; this uncertainty is recorded for review."
            )
            warnings.append(
                f"{source_id}: license terms are unclear; publication carries an assumption."
            )
        records.append(record)
        warnings.extend(_credit_warnings(record))
    return {
        "schema_version": SOURCE_CREDITS_SCHEMA,
        "status": "complete" if not warnings else "partial",
        "sources": records,
        "warnings": sorted(set(warnings)),
    }


def render_public_source_credits_markdown(
    record: Mapping[str, Any], *, embedded: bool = False,
) -> str:
    """Render ready-to-copy dataset credits without HHP-Lab lookups."""
    if record.get("schema_version") != SOURCE_CREDITS_SCHEMA:
        raise ExternalSourceRecordError("unsupported source credit record version")
    lines = [
        "# Dataset credits",
        "",
        "Copyable credits for the datasets contributing to this finding.",
        "",
    ]
    for source in record.get("sources", ()):
        heading = "###" if embedded else "##"
        lines.extend([f"{heading} {source.get('title') or source['source_id']}", ""])
        lines.append(source["credit"])
        lines.append("")
        if source.get("credit_type") == "required":
            lines.append("Credit type: required.")
        elif source.get("credit_type") == "requested":
            lines.append("Credit type: requested.")
        else:
            lines.append("Credit type: courtesy.")
        if source.get("modification_notice"):
            lines.append(f"Modification notice: {source['modification_notice']}")
        if source.get("placement"):
            lines.append(f"Placement: {source['placement']}")
        if source.get("permission_assumption"):
            lines.append(f"Permission assumption: {source['permission_assumption']}")
        if source.get("use_notice"):
            lines.append(source["use_notice"])
        for field, label in (
            ("source_url", "Dataset"), ("doi", "DOI"), ("version", "Version"),
            ("vintage", "Vintage"), ("access_date", "Accessed"),
        ):
            if source.get(field):
                lines.append(f"{label}: {source[field]}")
        if source.get("license_name") or source.get("license_url"):
            license_text = source.get("license_name") or "Terms"
            if source.get("license_version"):
                license_text += f" {source['license_version']}"
            if source.get("license_url"):
                license_text += f" — {source['license_url']}"
            lines.append(f"License: {license_text}")
        if not embedded:
            artifact_ids = ", ".join(
                f"`{item['id']}`" for item in source["artifacts"]
            )
            lines.append(f"Artifacts: {artifact_ids or 'not mapped'}")
        lines.append("")
    if not embedded and record.get("warnings"):
        lines.extend(["## Citation details to review", ""])
        lines.extend(f"- {warning}" for warning in record["warnings"])
        lines.append("")
    return "\n".join(lines)


def _public_license_status(terms: Mapping[str, Any]) -> str:
    statuses = [terms.get(name) for name in ("row_level", "aggregate")]
    if "restricted" in statuses:
        return "restricted"
    if "conditional" in statuses:
        return "conditional"
    if "unknown" in statuses:
        return "unknown"
    if "allowed" in statuses:
        return "allowed"
    return "unknown"


def _credit_warnings(record: Mapping[str, Any]) -> list[str]:
    source_id = record["source_id"]
    warnings = []
    for field, label in (
        ("source_url", "no public source URL is recorded"),
        ("license_name", "license name is not recorded"),
        ("license_url", "public license or terms link is not recorded"),
    ):
        if not record.get(field):
            warnings.append(f"{source_id}: {label}.")
    if not record.get("version") and not record.get("vintage"):
        warnings.append(f"{source_id}: version or vintage is not recorded.")
    if not record.get("producer") or not record.get("title"):
        warnings.append(f"{source_id}: producer or dataset title is incomplete.")
    if not record.get("artifacts"):
        warnings.append(f"{source_id}: no published artifact mapping is recorded.")
    if record.get("license_status") == "unknown":
        warnings.append(
            f"{source_id}: license terms are unclear; publication carries an assumption."
        )
    if record.get("placement") not in HONORED_CREDIT_PLACEMENTS:
        warnings.append(
            f"{source_id}: requested credit placement {record['placement']} "
            "is not available in this package."
        )
    return warnings


def _safe_public_url(value: str, *, field: str) -> str:
    try:
        validate_credit_url(value)
    except ValueError as exc:
        raise ExternalSourceRecordError(f"unsafe public {field}") from exc
    return value


def _safe_credit_text(value: str, *, field: str) -> str:
    if (any(ord(character) < 32 or ord(character) == 127 for character in value)
            or "\n" in value or "\r" in value or "](" in value or "<" in value
            or ">" in value or chr(96) in value or ".." in value.replace("...", "")):
        raise ExternalSourceRecordError(f"unsafe public credit {field}")
    for url in re.findall(r"https?://[^\s]+", value):
        trimmed = url.rstrip(".,;)")
        _safe_public_url(trimmed, field=field)
    return value


@dataclass(frozen=True)
class ManifestSourceFile:
    """One source file explicitly named by a release manifest."""

    manifest: str
    file_id: str
    path: str
    sha256: str
    local_path: str
    post: Mapping[str, Any] | None = None
    query: Mapping[str, Any] | None = None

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
    reference_review: Path | str | None = None,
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
    reviewed_references, review_metadata = _read_reference_review(
        reference_review, hashlib.sha256(manifest_bytes).hexdigest(), manifest_files
    )
    registry_file = Path(registry_path) if registry_path else None
    entries = [
        download for entry in _registry_history(registry_file)
        for download in _download_entries(entry)
    ]

    records_by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    unresolved_inputs: list[dict[str, Any]] = []
    warnings: list[str] = []
    incomplete_reasons: list[str] = []
    row_sources: dict[str, set[str]] = {}
    for entry in entries:
        tables = entry.metadata.get("row_source_tables", [])
        if not isinstance(tables, list) or not all(
            isinstance(t, str) and SHA256_PATTERN.fullmatch(t) for t in tables
        ):
            raise ExternalSourceRecordError("Invalid list of prepared source table hashes")
        for table in tables:
            row_sources.setdefault(table, set()).add(_file_digest(entry))
    prepared = []
    for input_file in manifest_files:
        if input_file.sha256 in row_sources:
            prepared.append(input_file)
            continue
        candidates, binding = _matching_registry_entries(input_file, entries, manifest_path)
        if not candidates:
            unresolved_inputs.append(
                {
                    **input_file.to_dict(),
                    **_reference_annotation(input_file, reviewed_references),
                    "reason": (
                        "embedded download evidence is ambiguous or does not match the registry"
                        if binding == "embedded_raw_sha256"
                        else "TIGER county entry matches only content identity; retained archive "
                        "file SHA-256 is missing, so downloadable bytes cannot be verified"
                        if binding == "missing_archive_file_sha256"
                        else "no source-registry entry names this file or its SHA-256"
                    ),
                }
            )
            continue
        shared_cpi = (
            binding == "source_sha256" and input_file.post is None and input_file.query is None
            and len(candidates) > 1 and _shared_cpi_download(candidates)
        )
        if binding == "file_acquisitions" or shared_cpi:
            if shared_cpi:
                candidates = list({_source_id(e): e for e in candidates}.values())
            for candidate in candidates:
                record = _record_for_entry(candidate, input_file, binding=binding)
                key = (record["record_id"], record["sha256"], record["source_id"])
                item = record["manifest_inputs"][0]
                item["input_class"] = "verified_download" if shared_cpi else "derived_input"
                item.update(_reference_annotation(input_file, reviewed_references))
                if key in records_by_key:
                    records_by_key[key]["manifest_inputs"].append(item)
                else:
                    records_by_key[key] = record
            continue
        if len(candidates) > 1 and len({_entry_evidence_signature(c) for c in candidates}) != 1:
            unresolved_inputs.append(
                {
                    **input_file.to_dict(),
                    "reason": "multiple distinct source-registry entries match this file",
                    **_reference_annotation(input_file, reviewed_references),
                }
            )
            continue
        entry = max(candidates, key=lambda item: _datetime_key(item.ingested_at))
        record = _record_for_entry(entry, input_file, binding=binding)
        if input_file.post is not None or entry.source_url == BLS_ENDPOINT:
            record.update(_verified_bls_capture(input_file, manifest_path, entry))
        key = (record["record_id"], record["sha256"], record["source_id"])
        if key in records_by_key:
            if records_by_key[key].get("request") != record.get("request"):
                raise ExternalSourceRecordError("Conflicting requests for one response hash")
            records_by_key[key]["manifest_inputs"].append(
                {**input_file.to_dict(), "binding": binding,
                 "input_class": _input_class(binding),
                 **_reference_annotation(input_file, reviewed_references)}
            )
        else:
            record["manifest_inputs"][0]["input_class"] = _input_class(binding)
            record["manifest_inputs"][0].update(
                _reference_annotation(input_file, reviewed_references)
            )
            records_by_key[key] = record

    source_records = sorted(
        records_by_key.values(), key=lambda item: (item["source_id"], item["record_id"])
    )
    for item in manifest_files:
        if item.query is None:
            continue
        for record in source_records:
            if any(m["reference"] == item.reference for m in record["manifest_inputs"]):
                record.update(_hud_capture(item, manifest_path, record))
    for table in prepared:
        expected = row_sources[table.sha256]
        bound = [r for r in source_records if r["sha256"] in expected]
        if (len(bound) != len(expected) or {r["sha256"] for r in bound} != expected
                or not _matches_row_sources(table, manifest_path, expected)):
            unresolved_inputs.append({
                **table.to_dict(), **_reference_annotation(table, reviewed_references),
                "input_class": "derived_input",
                "reason": "cannot verify all row-level source hashes",
            })
            continue
        for source in bound:
            source["manifest_inputs"].append({
                **table.to_dict(), "binding": "row_raw_sha256", "input_class": "derived_input",
                **_reference_annotation(table, reviewed_references),
            })
    for item in manifest_files:
        if not any(i.get("reference") == item.reference for source in source_records
                   for i in source.get("manifest_inputs", [])) and not any(
            i.get("reference") == item.reference for i in unresolved_inputs
        ):
            unresolved_inputs.append({**item.to_dict(),
                                      **_reference_annotation(item, reviewed_references),
                                      "input_class": "unmatched_input",
                                      "reason": "source could not be verified"})
    if review_metadata and review_metadata["hold"]:
        incomplete_reasons.append("The reference review places this candidate on hold.")
    for record in source_records:
        for item in record["manifest_inputs"]:
            evidence = item.get("reviewed_reference_evidence", {})
            if "reviewed_source_link_sha256" in evidence:
                matches = evidence["reviewed_source_link_sha256"] == record["sha256"]
                evidence["source_link_inventory_match"] = matches
                if not matches:
                    incomplete_reasons.append(
                        f"{item['reference']}: reviewed download hash differs."
                    )
            if item.get("review_disposition") == "comparison_limited_or_mismatch":
                incomplete_reasons.append(f"{item['reference']}: replay differs or is incomplete.")
    for path in receipts:
        _apply_receipt(path, source_records)
    for record in source_records:
        record["manifest_inputs"].sort(key=lambda item: (item["manifest"], item["file_id"]))
        if (record["redistribution_status"] == "unknown"
                or (requires_original_value_guard(record["source_id"])
                    and record["aggregate"] == "unknown")):
            warnings.append(
                f"{record['record_id']}: redistribution terms are unclear; "
                "the uncertainty is recorded as an assumption."
            )
        if not record["terms_links"]:
            warnings.append(f"{record['record_id']}: no public terms link is recorded.")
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

    source_credits = build_public_source_credits(
        [source["source_id"] for source in source_records],
        artifacts_by_source={
            source["source_id"]: [
                {"id": item["reference"], "path": item["path"]}
                for item in source.get("manifest_inputs", ())
            ]
            for source in source_records
        },
        terms_by_source={
            source["source_id"]: {
                "row_level": source["row_level"],
                "aggregate": source["aggregate"],
            }
            for source in source_records
        },
    )
    source_by_id = {source["source_id"]: source for source in source_records}
    for credit in source_credits["sources"]:
        source = source_by_id[credit["source_id"]]
        if source.get("release_label"):
            credit.setdefault("version", source["release_label"])
        if source.get("access_date"):
            credit.setdefault("access_date", source["access_date"])
        if not credit.get("source_url") and source.get("url"):
            credit["source_url"] = _safe_public_url(source["url"], field="source_url")
        if not credit.get("license_url"):
            public_terms = [
                _safe_public_url(url, field="license_url")
                for url in source.get("terms_links", ())
            ]
            if public_terms:
                credit["license_url"] = public_terms[0]
        if credit.get("license_status") == "unknown":
            warnings.append(
                f"{source['record_id']}: terms remain unknown for this release input."
            )
    source_credits["warnings"] = sorted({
        warning for credit in source_credits["sources"]
        for warning in _credit_warnings(credit)
    })
    source_credits["status"] = "complete" if not source_credits["warnings"] else "partial"

    return {
        "schema_version": SCHEMA_VERSION,
        "status": "complete" if not incomplete_reasons else "incomplete",
        "incomplete_reasons": sorted(set(incomplete_reasons)),
        "release": {
            "release_id": _optional_text(manifest.get("release_id")),
            "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        },
        **({"reference_review": review_metadata} if review_metadata else {}),
        "source_records": source_records,
        "source_credits": source_credits,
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
    reference_review: Path | str | None = None,
) -> dict[str, Any]:
    """Write ``external-sources.json`` and a readable Markdown inventory."""
    output_dir = Path(output_dir)
    record = build_external_source_record(
        manifest_path, registry_path=registry_path, receipts=receipts,
        reference_review=reference_review,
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
        "Unclear terms are recorded as assumptions and warnings.",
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
                source=_markdown_cell(source["source_id"]) + (
                    " (POST)" if source.get("method") == "POST" else ""
                ),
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
    if record.get("warnings"):
        rows.extend(["", "## Assumptions and warnings", ""])
        rows.extend(f"- {_markdown_cell(warning)}" for warning in record["warnings"])
    rows.extend(["", "## Exact release inputs", ""])
    for source in record.get("source_records", []):
        for input_file in source.get("manifest_inputs", []):
            rows.append(
                f"- `{_markdown_cell(input_file['reference'])}`: "
                f"`{_markdown_cell(input_file['path'])}` — SHA-256 `{input_file['sha256']}` "
                f"(recorded source file SHA-256 `{source['sha256']}`; "
                f"class: {input_file.get('input_class', 'verified_download')})."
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
    if record.get("reference_review"):
        review = record["reference_review"]
        rows.extend(["", "## Reviewed reference evidence", ""])
        rows.append(
            f"Review SHA-256 `{review['sha256']}`; candidate SHA-256 "
            f"`{review['candidate_sha256']}`; candidate hold: {review['hold']}."
        )
        rows.append(
            "Reference comparisons do not grant redistribution permission."
        )
        reviewed = {
            item["reference"]: item
            for item in [
                *unresolved,
                *(ref for source in record["source_records"] for ref in source["manifest_inputs"]),
            ]
            if item.get("reviewed_reference_evidence")
        }
        for reference, item in sorted(reviewed.items()):
            evidence = item["reviewed_reference_evidence"]
            label = item.get("input_class", "unmatched_input")
            disposition = item.get("review_disposition", "review only")
            scope = _markdown_cell(evidence.get("scope", "No comparison scope recorded."))
            rows.append(f"- `{_markdown_cell(reference)}` ({label}, {disposition}) — {scope}")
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
            and row.get("method", "GET") == receipt.get("method", "GET")
            and row.get("request") == receipt.get("request")
            and row.get("arcgis_query") == receipt.get("arcgis_query")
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


def _matches_row_sources(
    table: ManifestSourceFile, manifest_path: Path, expected: set[str],
) -> bool:
    path = _verified_manifest_input(table, manifest_path)
    if path is None or path.suffix.lower() != ".parquet" or _embedded_download(path) is not None:
        return False
    seen = set()
    try:
        parquet = pq.ParquetFile(path)
        if "raw_sha256" not in parquet.schema_arrow.names:
            return False
        for batch in parquet.iter_batches(columns=["raw_sha256"]):
            for value in batch.column(0).to_pylist():
                if not isinstance(value, str):
                    return False
                hashes = value.split(",")
                if not all(h in expected for h in hashes):
                    return False
                seen.update(hashes)
    except (ValueError, OSError):
        return False
    return seen == expected


def _validate_bls_request(url: str, body: Any) -> None:
    """Allow only anonymous LAUS queries. Never copy credentials into a release."""
    fields = {"seriesid", "startyear", "endyear", "annualaverage"}
    if url != BLS_ENDPOINT or not isinstance(body, dict) or set(body) != fields:
        raise ExternalSourceRecordError("Invalid BLS endpoint or request fields")
    series = body["seriesid"]
    if (
        not isinstance(series, list) or not 1 <= len(series) <= 25
        or not all(isinstance(s, str) and re.fullmatch(r"LAUCN[0-9]{15}", s) for s in series)
        or len(set(series)) != len(series)
        or not isinstance(body["annualaverage"], bool)
        or not all(isinstance(body[k], str) and re.fullmatch(r"[0-9]{4}", body[k])
                   for k in ("startyear", "endyear"))
        or body["startyear"] > body["endyear"]
    ):
        raise ExternalSourceRecordError("Invalid BLS county LAUS request")


def _verified_bls_capture(
    item: ManifestSourceFile, manifest: Path, entry: SourceRegistryEntry,
) -> dict[str, Any]:
    post = item.post
    path = _verified_manifest_input(item, manifest)
    if (not post or post["requires_post"] is not True or path is None
            or _source_id(entry) != "bls/laus"
            or post.get("source_id") != "bls/laus" or post.get("endpoint") != entry.source_url
            or item.sha256 != entry.raw_sha256):
        raise ExternalSourceRecordError("Missing or inconsistent BLS POST source evidence")
    _validate_bls_request(entry.source_url, post.get("request"))
    try:
        receipt = path.with_suffix(".meta.json").read_bytes()
        meta = json.loads(receipt)
        response = json.loads(path.read_bytes())
        when = datetime.fromisoformat(meta["retrieved_at"])
        if (
            when.tzinfo is None or when > datetime.now(UTC)
            or entry.metadata.get("receipt_sha256") != hashlib.sha256(receipt).hexdigest()
            or entry.metadata.get("downloaded_at") != meta["retrieved_at"]
            or any(meta[k] != post[k] for k in ("retrieved_at", "request", "endpoint"))
            or meta["raw_sha256"] != item.sha256
            or meta["response_status"] != "REQUEST_SUCCEEDED"
            or response["status"] != "REQUEST_SUCCEEDED"
            or sorted(s["seriesID"] for s in response["Results"]["series"])
            != sorted(post["request"]["seriesid"])
        ):
            raise ValueError("Inconsistent BLS receipt")
    except (OSError, KeyError, ValueError, TypeError) as exc:
        raise ExternalSourceRecordError("Cannot verify BLS POST receipt") from exc
    return {
        "method": "POST", "request": post["request"],
        "receipt_sha256": hashlib.sha256(receipt).hexdigest(),
        "retrieved_at": when.astimezone(UTC).isoformat(),
        "access_date": when.astimezone(UTC).date().isoformat(),
        "access_date_basis": "saved_post_receipt",
    }


def _hud_capture(
    item: ManifestSourceFile, manifest: Path, record: Mapping[str, Any],
) -> dict[str, Any]:
    evidence = item.query or {}
    path = _verified_manifest_input(item, manifest)
    if (path is None or record["source_id"] != "hud/coc_boundaries"
            or record["url"] != HUD_ENDPOINT or evidence.get("url") != HUD_ENDPOINT
            or record["sha256"] != item.sha256):
        raise ExternalSourceRecordError("Unsupported or unverified source query")
    try:
        query_path = Path(evidence["request_path"])
        if not query_path.is_absolute():
            query_path = manifest.parent / query_path
        query = json.loads(query_path.read_bytes())
        receipt = json.loads(path.with_name("manifest.json").read_bytes())
        when = datetime.fromisoformat(receipt["retrieved_at"])
        pages = receipt["page_count"]
        if (query != {"url": HUD_ENDPOINT, "params": HUD_PARAMS, "page_size": 50}
                or receipt["ndjson_sha256"] != item.sha256
                or receipt["ndjson_bytes"] != path.stat().st_size
                or when.tzinfo is None or when > datetime.now(UTC)
                or when.astimezone(UTC).date().isoformat() != record["access_date"]
                or type(pages) is not int or not 1 <= pages <= 100):
            raise ValueError("Invalid snapshot metadata")
        with path.open("rb") as stream:
            sizes = [len(json.loads(line)["features"]) for line in stream]
        if (len(sizes) != pages or sum(sizes) != receipt["record_count"]
                or sizes[:-1] != [50] * (pages - 1) or not 0 < sizes[-1] <= 50):
            raise ValueError("Inconsistent page counts")
    except (OSError, KeyError, TypeError, ValueError) as exc:
        raise ExternalSourceRecordError("Cannot verify HUD ArcGIS snapshot") from exc
    return {"arcgis_query": {"params": HUD_PARAMS, "pages": pages},
            "retrieved_at": when.astimezone(UTC).isoformat(), "access_date_basis": "snapshot"}


def _download_chunks(source: Mapping[str, Any]):
    from urllib.request import Request, urlopen

    headers = {"User-Agent": "HHP-Lab source-record/1"}
    if "arcgis_query" in source or source["url"] == HUD_ENDPOINT:
        query = source.get("arcgis_query")
        if (source["url"] != HUD_ENDPOINT or source.get("method", "GET") != "GET"
                or not isinstance(query, dict) or query.get("params") != HUD_PARAMS
                or type(query.get("pages")) is not int or not 1 <= query["pages"] <= 100):
            raise ExternalSourceRecordError("Missing or invalid HUD query")
        for page in range(query["pages"]):
            url = HUD_ENDPOINT + "?" + urlencode({**HUD_PARAMS, "resultOffset": 50 * page})
            with urlopen(Request(url, headers=headers), timeout=60) as response:
                # Match write_api_snapshot, including non-ASCII place names.
                page_data = json.load(response)
                yield json.dumps(page_data, sort_keys=True, ensure_ascii=False).encode() + b"\n"
        return
    data = None
    if source.get("method") == "POST":
        _validate_bls_request(source["url"], source.get("request"))
        headers["Content-Type"] = "application/json"
        data = json.dumps(source["request"]).encode()
    elif (source.get("method", "GET") != "GET" or "request" in source
          or source["url"] == BLS_ENDPOINT):
        raise ExternalSourceRecordError("Missing or unsupported source request method")
    with urlopen(Request(source["url"], data=data, headers=headers), timeout=60) as response:
        yield from iter(lambda: response.read(1024 * 1024), b"")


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

    try:
        with tempfile.TemporaryFile() as staged:
            digest = hashlib.sha256()
            for chunk in _download_chunks(source):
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
                        **{k: source[k] for k in ("method", "request", "arcgis_query")
                           if k in source},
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
                        manifest_id, f"{section}/{file_id}", _public_path(path), sha256, path,
                        item if item.get("requires_post") else None,
                        item if item.get("requires_specific_query") else None,
                    )
                )
    return tuple(files)


def _input_class(binding: str | None) -> str:
    if binding == "source_sha256":
        return "verified_download"
    if binding == "unique_curated_path":
        return "versioned_curation"
    if binding in {"embedded_raw_sha256", "row_raw_sha256"}:
        return "derived_input"
    return "unmatched_input"


def _read_reference_review(
    review_path: Path | str | None,
    candidate_sha256: str,
    manifest_files: tuple[ManifestSourceFile, ...],
) -> tuple[dict[str, dict[str, Any]], dict[str, Any] | None]:
    if review_path is None:
        return {}, None
    path = Path(review_path)
    try:
        raw = path.read_bytes()
        review = json.loads(raw)
    except (OSError, json.JSONDecodeError) as exc:
        raise ExternalSourceRecordError(f"cannot read reference review: {path}") from exc
    if not isinstance(review, Mapping) or review.get("candidate") != candidate_sha256:
        raise ExternalSourceRecordError(
            "reference review does not match the exact candidate manifest"
        )
    by_reference = {item.reference: item for item in manifest_files}
    reviewed: dict[str, dict[str, Any]] = {}
    inputs = review.get("inputs", {})
    if not isinstance(inputs, Mapping):
        raise ExternalSourceRecordError("reference review inputs must be an object")
    for reference, evidence in inputs.items():
        if (not isinstance(reference, str) or reference not in by_reference
                or not isinstance(evidence, Mapping)
                or evidence.get("sha256") != by_reference[reference].sha256):
            raise ExternalSourceRecordError(
                f"reference review input does not match candidate input bytes: {reference}"
            )
        allowed = {key: evidence[key] for key in ("scope", "rows", "sha256") if key in evidence}
        source = evidence.get("source")
        if isinstance(source, Mapping) and "revision" in source:
            if (source.get("sha256") != evidence["sha256"]
                    or not isinstance(source["revision"], str)
                    or not re.fullmatch(r"[a-f0-9]{40}", source["revision"])):
                raise ExternalSourceRecordError(f"invalid curation revision or digest: {reference}")
            allowed["curation_revision"] = source["revision"]
        if "scope" in allowed and not isinstance(allowed["scope"], str):
            raise ExternalSourceRecordError(f"invalid reviewed scope: {reference}")
        if "rows" in allowed and type(allowed["rows"]) is not int:
            raise ExternalSourceRecordError(f"invalid reviewed row count: {reference}")
        comparison = evidence.get("comparison")
        if isinstance(comparison, Mapping):
            summary: dict[str, Any] = {}
            for key in ("archive", "original", "replay", "archived_content", "rebuilt_content"):
                value = comparison.get(key)
                if isinstance(value, str) and SHA256_PATTERN.fullmatch(value):
                    summary[key] = value
            if type(comparison.get("rows")) is int:
                summary["rows"] = comparison["rows"]
            if type(comparison.get("equal")) is bool:
                summary["equal"] = comparison["equal"]
            for field, label in (
                ("original_content", "archived_content"), ("replay_content", "rebuilt_content")
            ):
                payload = comparison.get(field)
                if isinstance(payload, Mapping):
                    digest = payload.get("content_sha256")
                    if isinstance(digest, str) and SHA256_PATTERN.fullmatch(digest):
                        summary[label] = digest
            if "original" in summary:
                summary.setdefault("archive", summary["original"])
            allowed["comparison"] = summary
        if "jurisdictions" in evidence and "rows" in evidence:
            allowed["scope_kind"] = "keyed_subset"
        comparisons = evidence.get("comparisons")
        if isinstance(comparisons, Mapping) and comparisons:
            allowed["compared_outputs"] = len(comparisons)
            allowed["matching_outputs"] = sum(
                isinstance(item, Mapping) and item.get("equal") is True
                for item in comparisons.values()
            )
        reviewed[reference] = allowed
    source_links = review.get("source_links", {})
    if not isinstance(source_links, Mapping):
        raise ExternalSourceRecordError("reference review source_links must be an object")
    for reference, digest in source_links.items():
        if (not isinstance(reference, str) or reference not in by_reference
                or not isinstance(digest, str) or not SHA256_PATTERN.fullmatch(digest)):
            raise ExternalSourceRecordError(f"invalid reviewed source link: {reference}")
        reviewed.setdefault(reference, {})["reviewed_source_link_sha256"] = digest
    separate = review.get("separate_evidence", [])
    if not isinstance(separate, list) or not all(
        isinstance(reference, str) and reference in by_reference for reference in separate
    ):
        raise ExternalSourceRecordError("reference review separate_evidence has unknown inputs")
    for reference in separate:
        reviewed.setdefault(reference, {})["evidence_kind"] = "study_owned_or_derived"
    for evidence in reviewed.values():
        evidence.setdefault("evidence_kind", "reviewed_reference")
    if type(review.get("hold", False)) is not bool:
        raise ExternalSourceRecordError("reference review hold must be a boolean")
    return reviewed, {
        "sha256": hashlib.sha256(raw).hexdigest(),
        "candidate_sha256": candidate_sha256,
        "hold": review.get("hold", False),
    }


def _reference_annotation(
    source_file: ManifestSourceFile, reviewed: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    evidence = reviewed.get(source_file.reference)
    if not evidence:
        return {}
    annotation: dict[str, Any] = {"reviewed_reference_evidence": dict(evidence)}
    comparison = evidence.get("comparison")
    if isinstance(comparison, Mapping):
        annotation["input_class"] = "derived_input"
        if (
            comparison.get("equal") is True
            and comparison.get("archive") == source_file.sha256
            and comparison.get("replay")
            and comparison.get("archived_content")
            and comparison["archived_content"] == comparison.get("rebuilt_content")
        ):
            annotation["review_disposition"] = "equivalent_output"
        elif comparison:
            annotation["review_disposition"] = "comparison_limited_or_mismatch"
    if "compared_outputs" in evidence:
        annotation["input_class"] = "study_owned_or_derived"
        annotation["review_disposition"] = (
            "equivalent_outputs_only"
            if evidence["matching_outputs"] == evidence["compared_outputs"]
            else "comparison_limited_or_mismatch"
        )
    elif evidence.get("scope_kind") == "keyed_subset":
        annotation["input_class"] = "keyed_subset"
    elif "curation_revision" in evidence:
        annotation["input_class"] = "versioned_curation"
    elif evidence.get("evidence_kind") == "study_owned_or_derived":
        annotation["input_class"] = "derived_input" if comparison else "study_owned_or_derived"
    return annotation


def _download_entries(entry: SourceRegistryEntry) -> list[SourceRegistryEntry]:
    """Keep the registry's aggregate content identity separate from each state archive."""
    if entry.source_type not in {"census_tract", "census_block_geometry"}:
        return [entry]
    files = entry.metadata.get("file_acquisitions")
    if not files:
        return []
    if not isinstance(files, list):
        raise ExternalSourceRecordError("Census file_acquisitions must be a list")
    downloads = []
    for item in files:
        if not isinstance(item, dict) or not all(
            isinstance(item.get(key), str) and item[key]
            for key in ("path", "source_url", "file_sha256")
        ) or not SHA256_PATTERN.fullmatch(item["file_sha256"]):
            raise ExternalSourceRecordError("Invalid Census archive acquisition evidence")
        downloads.append(replace(
            entry, local_path=item["path"], source_url=item["source_url"],
            metadata={**entry.metadata, "file_sha256": item["file_sha256"],
                      "download_date": None, "downloaded_at": item.get("downloaded_at")},
        ))
    return downloads


def _shared_cpi_download(entries: list[SourceRegistryEntry]) -> bool:
    """Allow two product selections from one GET, retaining ambiguity checks per product."""
    from hhplab.sources.bls.cpi.acquisition import CPI_BULK_ROOT, CPI_PRODUCTS

    if any(e.source_type != "bls_cpi" or not e.source_url.startswith(CPI_BULK_ROOT)
           for e in entries):
        return False
    if {_source_id(e) for e in entries} != CPI_PRODUCTS:
        return False
    acquisitions = {
        (e.source_url, e.local_path, e.metadata.get("downloaded_at"), _release_label(e))
        for e in entries
    }
    return len(acquisitions) == 1 and len({
        _entry_evidence_signature(e) for e in entries
    }) == len(CPI_PRODUCTS)


def _matching_registry_entries(
    source_file: ManifestSourceFile,
    entries: tuple[SourceRegistryEntry, ...] | list[SourceRegistryEntry],
    manifest_path: Path,
) -> tuple[list[SourceRegistryEntry], str | None]:
    matches = [entry for entry in entries
               if _file_digest(entry) and _file_digest(entry) == source_file.sha256]
    if matches:
        return matches, "source_sha256"
    legacy_county = [entry for entry in entries
                     if entry.source_type == "census_county"
                     and not _file_digest(entry)
                     and entry.raw_sha256 == source_file.sha256]
    if legacy_county:
        return [], "missing_archive_file_sha256"
    path_matches = [
        entry
        for entry in entries
        if _file_digest(entry)
        if any(
            _registry_path_matches(source_file.local_path, candidate)
            for candidate in _curated_paths(entry.metadata)
        )
    ]
    legacy_county_path = any(
        entry.source_type == "census_county"
        and not _file_digest(entry)
        and any(_registry_path_matches(source_file.local_path, candidate)
                for candidate in _curated_paths(entry.metadata))
        for entry in entries
    )
    if legacy_county_path and not path_matches:
        return [], "missing_archive_file_sha256"
    if not path_matches and Path(source_file.local_path).suffix.lower() != ".parquet":
        return [], None
    verified = _verified_manifest_input(source_file, manifest_path)
    if verified is None:
        return [], None
    if verified.suffix.lower() == ".parquet":
        embedded = _embedded_download(verified)
        if embedded is not None:
            if embedded.get("file_acquisitions"):
                files = embedded["file_acquisitions"]
                bound = [
                    entry for entry in entries
                    if entry.metadata.get("file_acquisitions") == files
                    and entry.raw_sha256 == embedded.get("raw_sha256")
                ]
                if len(bound) != len(files) or len({_file_digest(e) for e in bound}) != len(files):
                    return [], "embedded_raw_sha256"
                return bound, "file_acquisitions"
            # Never fall back to a path when the exact upstream bytes are known.
            matches = [
                entry for entry in entries
                if entry.raw_sha256 == embedded.get("raw_sha256")
                and _file_digest(entry)
                and embedded.get("file_sha256", _file_digest(entry)) == _file_digest(entry)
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
    path_matches = [e for e in path_matches if not e.metadata.get("file_acquisitions")]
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
    """Return downloadable bytes identity, requiring a retained hash for TIGER ZIPs."""
    if entry.source_type in {"census_county", "census_tract", "census_block_geometry"}:
        digest = entry.metadata.get("file_sha256")
        return digest if isinstance(digest, str) and SHA256_PATTERN.fullmatch(digest) else ""
    if entry.source_type == "boundary" and entry.metadata.get("archive_sources"):
        return ""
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
            f"source registry entry {source_id!r} has no retained file SHA-256; "
            "content identity cannot verify downloadable bytes"
        )
    release_label = _release_label(entry)
    # A retained download can be registered days after acquisition.
    access_date = _acquisition_date(entry)
    record_id = f"{source_id}:{sha256}"
    return {
        **({"access_date_basis": "verified_redownload"}
           if metadata.get("date_basis") == "verified_redownload" and access_date else {}),
        "record_id": record_id,
        "source_id": source_id,
        "publisher": entry.source_name.strip() or "",
        "url": entry.source_url,
        "release_label": release_label if release_label != "not recorded" else "",
        "access_date": access_date,
        "sha256": sha256,
        "registry_raw_sha256": entry.raw_sha256,
        "file_name": (
            "response.ndjson" if entry.metadata.get("source") == "hud_opendata"
            else Path(entry.local_path).name if entry.local_path else "not recorded"
        ),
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
                "--output", "./sources/" + (
                    "response.ndjson" if entry.metadata.get("source") == "hud_opendata"
                    else Path(entry.local_path).name or "source-file"
                ),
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
            "receipt_sha256": entry.metadata.get("receipt_sha256"),
            "row_source_tables": entry.metadata.get("row_source_tables"),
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
