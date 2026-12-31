"""Build a site publication from the public view of one verified results bundle."""

from __future__ import annotations

import csv
import ctypes
import fcntl
import hashlib
import io
import json
import os
import stat
import tempfile
from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

from hhplab.results.bundle import RESULT_TABLE_PATHS, BundleContents, BundleError, read_bundle
from hhplab.results.verdicts import PublishedFinding, VerdictResolutionError, resolve_public_finding
from hhplab.results.verify import verify_bundle
from hhplab.schema.publication import (
    SLUG_PATTERN,
    BackingNote,
    PackagedBackingNote,
    PreliminaryInvestigation,
    PublicationFigure,
    PublicationForest,
    PublicationIndexEntry,
    PublicationPage,
    PublicationProvenance,
    PublicationRendererCues,
    PublicationSource,
    PublicVerdict,
    parse_investigation_record,
    validate_backing_notes,
)
from hhplab.schema.redistribution import ArtifactDisposition, ArtifactScope, RedistributionStatus
from hhplab.schema.results import AnalysisStatus, ExecutionStatus, FindingsPayload, canonical_bytes


class PublicationError(ValueError):
    """A publication failure with a public-safe explanation."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class PublicationBundle:
    contents: BundleContents
    findings: Mapping[str, PublishedFinding]
    declarations: Mapping[str, Mapping[str, Any]]
    references: tuple[Mapping[str, Any], ...]
    analyses: Mapping[str, Mapping[str, Any]]
    parameters: Mapping[str, Any]
    result_keys: frozenset[str]
    reproducibility: str
    reproducibility_reasons: tuple[str, ...]
    caveats: tuple[Mapping[str, str], ...]
    permission_decisions: dict[str, Any] = field(default_factory=dict)

    def permit(self, path: str, *, membership_count: bool = False) -> None:
        """Require all parents of an inventoried artifact to permit this use."""
        self.permission_decisions[path] = _permission_decision(
            self.contents, path, membership_count=membership_count
        )

    def rows(self, name: str) -> tuple[Mapping[str, Any], ...]:
        """Read only an eligible table and restrict rows to cited result keys."""
        path = RESULT_TABLE_PATHS[name]
        self.permit(path)
        return tuple(
            row
            for row in self.contents.result_tables.get(name, ())
            if _row_result_key(row) in self.result_keys
        )

    def optional_rows(self, name: str) -> tuple[Mapping[str, Any], ...]:
        """Omit optional research tables when their aggregate is unavailable."""
        try:
            return self.rows(name)
        except PublicationError as exc:
            if exc.code not in {"artifact_unavailable", "permission_denied"}:
                raise
            return ()


def _row_result_key(row: Mapping[str, Any]) -> str:
    return f"{row.get('analysis')}@{row.get('variant')}"


def _permission_decision(
    contents: BundleContents, path: str, *, membership_count: bool = False,
    allow_row_level: bool = False,
) -> dict[str, Any]:
    from hhplab.results.source_records import (
        build_public_source_credits,
        requires_explicit_zori_credit,
        requires_original_value_guard,
    )

    record = contents.permissions
    if path not in {file["path"] for file in contents.manifest.files}:
        raise PublicationError("artifact_unavailable", "A required public artifact is unavailable.")
    parents = record.parents_for_path(path) if record is not None else ()
    scopes = {ArtifactScope.AGGREGATE}
    if allow_row_level and path.startswith(("panels/", "samples/")) and path.endswith(".parquet"):
        scopes = {ArtifactScope.ROW_LEVEL}
    elif membership_count and path.startswith("samples/") and path.endswith(".parquet"):
        scopes.add(ArtifactScope.ROW_LEVEL)
    if not parents or any(
        parent.scope not in scopes or parent.strict_disposition is not ArtifactDisposition.INCLUDED
        for parent in parents
    ):
        raise PublicationError("permission_denied", "A required artifact has no strict permission.")
    lineage = {source for parent in parents for source in parent.sources}
    approved = {}
    assumed = []
    uses = []
    for source in sorted(lineage):
        terms = record.sources[source]
        requires_rows = any(
            parent.scope is ArtifactScope.ROW_LEVEL and source in parent.sources
            for parent in parents
        )
        policy_decisions = [
            (parent.strict_use_decision or parent.use_decision) for parent in parents
            if source in parent.sources
            and (parent.strict_use_decision is not None or parent.use_decision is not None)
        ]
        policy_decisions.extend(
            item for parent in parents for item in parent.strict_additional_use_decisions
            if any(finding.source_id == source for finding in item.findings)
        )
        if requires_original_value_guard(source):
            if (terms.row_level is not RedistributionStatus.RESTRICTED
                    or not policy_decisions
                    or any(item.use.value == "original_redistribution"
                           for item in policy_decisions)):
                raise PublicationError(
                    "permission_denied",
                    f"{source} requires current disclosure checks. Regenerate the bundle.",
                )
            for decision in policy_decisions:
                finding = next(item for item in decision.findings if item.source_id == source)
                if requires_explicit_zori_credit(source):
                    credit, = build_public_source_credits([source])["sources"]
                    rules = record.license_policy.rules if record.license_policy else ()
                    if (
                        terms.aggregate is not RedistributionStatus.ALLOWED
                        or finding.assumed or finding.status != "allowed"
                        or decision.use.value not in {
                            "aggregates", "model_outputs", "narrative_figures",
                        }
                        or not any(
                            rule.source_id == source and rule.rule_id in finding.rule_ids
                            and rule.attribution and all(
                                rule.attribution.get(key) == credit[key]
                                for key in ("credit_type", "credit", "placement")
                            )
                            for rule in rules
                        )
                    ):
                        raise PublicationError(
                            "permission_denied",
                            "ZORI results require reviewed attribution and independent outputs. "
                            "Regenerate the bundle.",
                        )
                uses.append({
                    "source_id": source, "use": decision.use.value,
                    "action": decision.effective_action, "assumed": finding.assumed,
                    "policy_version": decision.policy_version,
                })
        policy_allows = bool(policy_decisions) and all(
            item.effective_action == "allow" for item in policy_decisions
        )
        if policy_decisions and not policy_allows:
            raise PublicationError(
                "permission_denied",
                "A contributing source has a known unmet distribution condition.",
            )
        if not policy_decisions and (
            terms.aggregate is not RedistributionStatus.ALLOWED
            or (requires_rows and terms.row_level is not RedistributionStatus.ALLOWED)
            or not terms.evidence
        ):
            if terms.aggregate is RedistributionStatus.UNKNOWN and (
                not requires_rows or terms.row_level is RedistributionStatus.UNKNOWN
            ):
                assumed.append(source)
            else:
                raise PublicationError(
                    "permission_denied",
                    "A contributing source has a known unmet distribution condition.",
                )
        if policy_allows:
            assumed.extend(
                finding.source_id for decision in policy_decisions
                for finding in decision.findings if finding.source_id == source and finding.assumed
            )
        approved[source] = record.sources[source].to_dict()
    return {
        "path": path,
        "strict_disposition": "included",
        "parents": [parent.path for parent in parents],
        "sources": approved,
        "assumed_sources": sorted(set(assumed)),
        **({"source_uses": uses} if uses else {}),
    }


def _publication_source_credits(
    data: PublicationBundle, artifacts: list[Mapping[str, Any]],
    note_records: list[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Build the portable credit record embedded in approved provenance."""
    from hhplab.results.source_records import (
        build_public_source_credits,
    )

    source_terms: dict[str, Mapping[str, Any]] = {}
    artifacts_by_source: dict[str, list[dict[str, str]]] = {}
    attribution_by_source: dict[str, dict[str, str]] = {}
    for decision in data.permission_decisions.values():
        for source_id, terms in decision.get("sources", {}).items():
            source_terms[source_id] = terms
    permission_record = data.contents.permissions
    if permission_record is not None and permission_record.license_policy is not None:
        rules = {rule.rule_id: rule for rule in permission_record.license_policy.rules}
        for permission_artifact in permission_record.artifacts:
            if not any(
                permission_artifact.path in decision.get("parents", ())
                for decision in data.permission_decisions.values()
            ):
                continue
            use_decisions = (
                permission_artifact.strict_use_decision,
                *permission_artifact.additional_use_decisions,
            )
            for use_decision in use_decisions:
                if use_decision is None:
                    continue
                for finding in use_decision.findings:
                    for rule_id in finding.rule_ids:
                        rule = rules.get(rule_id)
                        attribution = getattr(rule, "attribution", None) if rule else None
                        if not attribution:
                            continue
                        current = attribution_by_source.setdefault(finding.source_id, {})
                        for key, value in attribution.items():
                            previous = current.get(key)
                            if previous is not None and previous != value:
                                raise PublicationError(
                                    "conflicting_source_credit",
                                    "Applicable source rules require conflicting public "
                                    "credit text.",
                                )
                            current[key] = value
    for artifact in artifacts:
        source_table = artifact.get("source_table")
        for decision in data.permission_decisions.values():
            if decision.get("path") != source_table:
                continue
            for source_id in decision.get("sources", {}):
                reference = {"id": artifact["path"], "path": artifact["path"]}
                if reference not in artifacts_by_source.setdefault(source_id, []):
                    artifacts_by_source[source_id].append(reference)
    for note in note_records:
        # Both kinds of input have already passed strict verification. A preliminary
        # record declares neither, even when another note cites the same finding.
        input_paths: set[str] = set()
        for investigation in note["investigation_records"]:
            input_paths.update(
                RESULT_TABLE_PATHS[result["table"]] for result in investigation.get("results", ())
            )
            input_paths.update(
                replay["reference"] for replay in investigation.get("replay_inputs", ())
            )
        note_sources = {
            source_id
            for path in input_paths
            for source_id in data.permission_decisions[path]["sources"]
        }
        for source_id in sorted(note_sources):
            paths = [note.get("path"), *note.get("assets", ())]
            for path in paths:
                if isinstance(path, str):
                    reference = {"id": path, "path": path}
                    if reference not in artifacts_by_source.setdefault(source_id, []):
                        artifacts_by_source[source_id].append(reference)
    for source_id in source_terms:
        page_ref = {"id": "index.md", "path": "index.md"}
        if page_ref not in artifacts_by_source.setdefault(source_id, []):
            artifacts_by_source[source_id].append(page_ref)
    if not source_terms:
        return {"schema_version": "source-credits/1", "status": "partial",
                "sources": [], "warnings": ["No contributing source terms were recorded."]}
    return build_public_source_credits(
        source_terms,
        artifacts_by_source=artifacts_by_source,
        terms_by_source=source_terms,
        attribution_by_source=attribution_by_source,
    )


def _source_credits_markdown(credits: Mapping[str, Any]) -> str:
    from hhplab.results.source_records import render_public_source_credits_markdown

    return render_public_source_credits_markdown(credits, embedded=True)


def _attach_source_credits(
    provenance: dict[str, Any], credits: Mapping[str, Any],
) -> None:
    """Keep credit data inside an existing, HF-Site-approved provenance field."""
    decisions = provenance.get("permission_decisions", [])
    if decisions:
        decisions[0]["source_credits"] = dict(credits)


def _verified_public_bundle(
    source: PublicationSource, bundle_path: Path
) -> BundleContents:
    try:
        contents = read_bundle(bundle_path)
    except BundleError as exc:
        raise PublicationError("integrity_failed", "Bundle integrity verification failed.") from exc
    pointer = source.bundle
    manifest = contents.manifest
    if pointer is None or (
        pointer.recipe_id != manifest.recipe_id
        or pointer.run_id != manifest.run_id
        or pointer.manifest_sha256 != contents.manifest_sha256
    ):
        raise PublicationError(
            "bundle_identity_mismatch",
            "The recipe, run or manifest digest does not match the publication source.",
        )
    if manifest.private:
        raise PublicationError("private_bundle", "Phase A requires a public results bundle.")
    if contents.permissions is None:
        raise PublicationError(
            "permission_record_missing",
            "Bundle predates permission records. Re-run the recipe with hhplab bundle format 1.1.",
        )
    if manifest.statuses.execution_status is ExecutionStatus.FAILED:
        raise PublicationError("run_failed", "The cited bundle records a failed run.")
    return contents


def _reproducibility(
    directory: Path, *, skip: bool, allow_failure: bool
) -> tuple[str, tuple[str, ...]]:
    if skip:
        return "not_run", ("Replay was skipped for this publication.",)
    verification = verify_bundle(directory)
    if verification.integrity != "pass":
        raise PublicationError("integrity_failed", "Bundle integrity verification failed.")
    status = verification.reproducibility
    if status == "fail" and not allow_failure:
        raise PublicationError(
            "replay_failure", "Offline verification could not reproduce the run."
        )
    messages = {
        "fail": ("Offline verification could not reproduce the run.",),
        "not_run": ("Offline verification could not replay the available run inputs.",),
        "pass": (),
    }
    if status != "partial":
        return status, messages[status]
    reasons = []
    if verification.unavailable:
        reasons.append("Some replay inputs or dependent results are unavailable in this bundle.")
    if any("environment" in reason for reason in verification.partial_reasons):
        reasons.append("The verification environment differs from the original run.")
    return status, tuple(reasons or ["Offline verification reproduced only part of the run."])


def _public_caveats(
    annotations: Mapping[str, Any], result_keys: frozenset[str]
) -> tuple[Mapping[str, str], ...]:
    """Keep approved caveat text from the bundle's public annotation projection."""
    notices = []
    if annotations.get("distribution_status") == "withheld":
        notices.append({
            "address": "annotations.json#/distribution_status",
            "text": "Source restrictions limit the available data caveat details.",
        })
        for index, note in enumerate(annotations.get("public_notes", ())):
            text = note.get("text")
            if isinstance(text, str) and note.get("id") != "withheld-caveat-details":
                notices.append({
                    "address": f"annotations.json#/public_notes/{index}/text", "text": text
                })
        return tuple(notices)

    active = annotations.get("active_per_analysis", {})
    applied = {
        (item.get("id"), item.get("revision"))
        for key in result_keys
        for item in active.get(key, ())
    }
    for index, entry in enumerate(annotations.get("records", ())):
        if (entry.get("id"), entry.get("revision")) not in applied:
            continue
        text = entry.get("public_text")
        if isinstance(text, str) and text.strip():
            notices.append({
                "address": f"annotations.json#/records/{index}/public_text",
                "text": text,
            })
        else:
            notices.append({
                "address": "annotations.json#/active_per_analysis",
                "text": "A data caveat applies to the cited analyses.",
            })
    return tuple(notices)


def _unique_records(rows, field_name: str) -> dict[str, Mapping[str, Any]]:
    records = {}
    for row in rows:
        key = row[field_name]
        if key in records:
            raise ValueError("duplicate resolved result key")
        records[key] = row
    return records


def _finding_inputs(
    contents: BundleContents, source: PublicationSource
) -> tuple[
    dict[str, PublishedFinding],
    dict[str, Mapping[str, Any]],
    dict[str, Mapping[str, Any]],
    tuple[Mapping[str, Any], ...],
    Mapping[str, Any],
]:
    try:
        recipe = contents.resolved_spec["recipe"]
        plan = contents.resolved_spec["plan"]
        if recipe["id"] != contents.manifest.recipe_id or plan[
            "component_hashes"
        ] != contents.manifest.component_hashes:
            raise ValueError("resolved recipe identity differs")
        parameters = plan["parameters"]
        declarations = _unique_records(recipe["findings"], "id")
        records = FindingsPayload.from_dict(contents.documents["findings.json"]).findings
        by_id = {record.id: record for record in records}
        if len(by_id) != len(records):
            raise ValueError("duplicate evaluated finding")
        findings = {
            key: resolve_public_finding(
                declarations[key],
                by_id[key],
                variant_descriptions=source.variant_descriptions,
                resolved_parameters=parameters,
            )
            for key in source.findings
        }
        analyses = _unique_records(plan["analyses"], "result_key")
        references = tuple(
            item for item in plan["references"]
            if item["owner_kind"] == "finding" and item["owner_id"] in findings
        )
    except VerdictResolutionError as exc:
        raise PublicationError(
            exc.code, "A cited finding or its declared comparisons cannot be published."
        ) from exc
    except (AttributeError, KeyError, TypeError, ValueError) as exc:
        raise PublicationError(
            "invalid_findings",
            "The bundle lacks unique declarations and results for cited findings.",
        ) from exc
    return findings, {key: declarations[key] for key in findings}, analyses, references, parameters


_STAT_TABLE = {
    "regression": "regression_fit",
    "descriptive": "descriptive_stats",
    "correlation": "correlations",
}


def _check_reference(bundle: PublicationBundle, reference: Mapping[str, Any]) -> None:
    key = reference["result_key"]
    status = bundle.contents.manifest.analysis_statuses.get(key)
    if status is None or status.status is not AnalysisStatus.COMPLETE:
        raise PublicationError("analysis_incomplete", "A required cited analysis is incomplete.")
    term = reference.get("term")
    stat = reference.get("stat")
    if term is not None:
        rows = [
            row for row in bundle.rows("regression_estimates")
            if _row_result_key(row) == key and row.get("term") == term
        ]
        required = ("estimate", "ci_lo", "ci_hi")
        if len(rows) == 1 and rows[0].get("inference_method") == "wild_cluster_bootstrap":
            if rows[0].get("ci_lo") is None or rows[0].get("ci_hi") is None:
                raise PublicationError(
                    "confidence_interval_unavailable",
                    "A cited wild cluster bootstrap result has no single confidence interval. "
                    f"Inspect results/regression_estimates.parquet for {key} term {term!r} "
                    "and results/bootstrap.json before publishing interval claims.",
                )
    else:
        table = _STAT_TABLE.get(bundle.analyses[key]["method"])
        if table is None:
            raise PublicationError("missing_result", "A cited statistic has no eligible result.")
        rows = [row for row in bundle.rows(table) if _row_result_key(row) == key]
        if table == "descriptive_stats":
            rows = [row for row in rows if row.get("stat") == stat]
        required = ("value",) if table == "descriptive_stats" else (stat,)
    if len(rows) != 1 or any(rows[0].get(field) is None for field in required):
        raise PublicationError("missing_result", "A required cited result is missing or ambiguous.")


def prepare_publication_bundle(
    source: PublicationSource,
    bundle_path: Path,
    *,
    skip_reproduce: bool = False,
    allow_reproducibility_failure: bool = False,
) -> PublicationBundle:
    """Verify exact inputs, strict redistribution, cited findings and public caveats."""
    contents = _verified_public_bundle(source, bundle_path)
    finding_decision = _permission_decision(contents, "findings.json")
    findings, declarations, analyses, references, parameters = _finding_inputs(contents, source)
    usable = tuple(
        reference for reference in references
        if reference["result_key"].endswith("@base") or any(
            variant.evaluation.verdict is not None
            and reference["result_key"].endswith(f"@{variant.id}")
            for variant in findings[reference["owner_id"]].variants
        )
    )
    result_keys = frozenset(ref["result_key"] for ref in usable)
    if any(
        not any(ref["owner_id"] == key and ref["result_key"].endswith("@base") for ref in usable)
        for key in findings
    ) or not result_keys <= analyses.keys():
        raise PublicationError(
            "missing_result", "A cited finding lacks resolved analysis references."
        )
    reproducibility, reasons = _reproducibility(
        bundle_path, skip=skip_reproduce, allow_failure=allow_reproducibility_failure
    )
    try:
        caveats = _public_caveats(contents.annotations, result_keys)
    except (AttributeError, TypeError, ValueError) as exc:
        raise PublicationError(
            "invalid_annotations", "The bundle has invalid publication caveat records."
        ) from exc
    bundle = PublicationBundle(
        contents=contents,
        findings=findings,
        declarations=declarations,
        references=usable,
        analyses=analyses,
        parameters=parameters,
        result_keys=result_keys,
        reproducibility=reproducibility,
        reproducibility_reasons=reasons,
        caveats=caveats,
        permission_decisions={"findings.json": finding_decision},
    )
    for ref in usable:
        _check_reference(bundle, ref)
    return bundle


def _paired_identity_matches(
    private: BundleContents, public: BundleContents
) -> bool:
    """Require the private run and public counterpart to describe identical inputs."""
    private_manifest = private.manifest
    public_manifest = public.manifest
    return (
        private_manifest.private
        and not public_manifest.private
        and bool(private_manifest.input_identities)
        and private_manifest.recipe_id == public_manifest.recipe_id
        and private_manifest.spec_hash == public_manifest.spec_hash
        and dict(private_manifest.component_hashes) == dict(public_manifest.component_hashes)
        and canonical_bytes(private.resolved_spec) == canonical_bytes(public.resolved_spec)
        and private_manifest.input_identities == public_manifest.input_identities
    )


def _paired_result_projection(
    contents: BundleContents, public_data: PublicationBundle
) -> bytes:
    """Compare complete evaluations and all cited rows, including research downloads."""
    records = _unique_records(contents.documents["findings.json"]["findings"], "id")
    findings = {key: records[key] for key in public_data.findings}
    table_projection = {}
    for table_name, rows in contents.result_tables.items():
        selected = [
            row for row in rows if _row_result_key(row) in public_data.result_keys
        ]
        if selected:
            table_projection[table_name] = sorted(selected, key=canonical_bytes)
    return canonical_bytes({"findings": findings, "tables": table_projection})


def _sample_projection(contents: BundleContents) -> dict[str, list[dict[str, Any]]]:
    """Read sample membership internally for pair verification, never publication."""
    frames = contents.load_artifact_frames("samples")
    return {
        name: sorted(frame.to_dict(orient="records"), key=canonical_bytes)
        for name, frame in frames.items()
    }


def _verify_private_pair(
    private_path: Path,
    public_data: PublicationBundle,
) -> None:
    """Require full replay and exact result, sample and public-caveat agreement."""
    try:
        private = read_bundle(private_path)
        if not _paired_identity_matches(private, public_data.contents):
            raise ValueError("identity mismatch")
        private_repro, _ = _reproducibility(
            private_path, skip=False, allow_failure=False
        )
        if private_repro != "pass" or public_data.reproducibility != "pass":
            raise ValueError("replay incomplete")
        if _paired_result_projection(private, public_data) != _paired_result_projection(
            public_data.contents, public_data
        ):
            raise ValueError("result mismatch")
        private_samples = _sample_projection(private)
        public_samples = _sample_projection(public_data.contents)
        if not private_samples or canonical_bytes(private_samples) != canonical_bytes(
            public_samples
        ):
            raise ValueError("sample mismatch")
        private_caveats = _public_caveats(private.annotations, public_data.result_keys)
        if canonical_bytes(private_caveats) != canonical_bytes(public_data.caveats):
            raise ValueError("caveat mismatch")
    except (OSError, ValueError, KeyError, TypeError, AttributeError, BundleError) as exc:
        raise PublicationError(
            "public_counterpart_mismatch",
            "The paired computation does not match a fully verified public counterpart.",
        ) from exc


_INDEX_FILE = "findings-index.json"
_PAGE_FILE = "index.md"
_RENDERER_RESERVED_PREFIX = "<!-- hhplab:renderer-"
_RENDERER_METADATA_PREFIX = "<!-- hhplab:renderer-metadata:v1 "
_RENDERER_SECTION_MARKERS = {
    "how_sure_start": "<!-- hhplab:renderer-section:v1:how_sure:start -->",
    "how_sure_end": "<!-- hhplab:renderer-section:v1:how_sure:end -->",
    "research_start": "<!-- hhplab:renderer-section:v1:research_details:start -->",
    "research_end": "<!-- hhplab:renderer-section:v1:research_details:end -->",
}
_PROVENANCE_FILE = "provenance.json"
_RENAME_NOREPLACE = 1
_RENAME_EXCHANGE = 2
_AT_FDCWD = -100


def _absolute_path(path: Path) -> Path:
    if ".." in path.parts:
        raise PublicationError("unsafe_path", "Publication paths must be contained and normalized.")
    absolute = path.absolute()
    if absolute.resolve() != absolute:
        raise PublicationError("unsafe_path", "Publication paths must not cross symbolic links.")
    return absolute


def _read_source(path: Path) -> tuple[PublicationSource, dict[str, str], str]:
    path = _absolute_path(path)
    try:
        if path.name != "publication.yaml" or not path.is_file():
            raise ValueError("expected a publication.yaml file")
        source_bytes = path.read_bytes()
        source = PublicationSource.model_validate(yaml.safe_load(source_bytes))
        if path.parent.name != source.slug:
            raise ValueError("publication source directory and slug differ")
        base = f"publications/{source.slug}"
        digests = {f"{base}/publication.yaml": hashlib.sha256(source_bytes).hexdigest()}
        if source.status == "retracted":
            return source, digests, ""
        narrative_path = _absolute_path(path.with_name("narrative.md"))
        if not narrative_path.is_file():
            raise ValueError("expected a narrative.md file")
        narrative_bytes = narrative_path.read_bytes()
        digests[f"{base}/narrative.md"] = hashlib.sha256(narrative_bytes).hexdigest()
        for figure in source.figures:
            if forest := figure.forest:
                # The exact bytes consumed by the replay must match this pin.
                digests[f"{base}/{forest.comparisons_file}"] = forest.comparisons_sha256
        return source, digests, narrative_bytes.decode("utf-8")
    except PublicationError:
        raise
    except (OSError, TypeError, ValueError, yaml.YAMLError) as exc:
        raise PublicationError(
            "invalid_source", "Check publication.yaml, its slug directory and narrative.md."
        ) from exc


def _asset_path(relative: str) -> PurePosixPath:
    path = PurePosixPath(relative)
    extensions = {"data": ".csv", "figures": ".svg"}
    if path.as_posix() != relative or "\\" in relative:
        raise ValueError("publication asset path is not normalized")
    if relative == _PAGE_FILE:
        return path
    if (len(path.parts) >= 3 and path.parts[0] == "backing-notes"
            and path.suffix.lower() in {
                ".md", ".json", ".csv", ".svg", ".png", ".jpg", ".jpeg", ".webp"
            }
            and all(part not in {"", ".", ".."} for part in path.parts)):
        return path
    if len(path.parts) != 2 or path.suffix != extensions.get(path.parts[0]):
        raise ValueError("publication asset path is outside the package layout")
    return path


_NOTE_ASSET_SUFFIXES = frozenset({".csv", ".svg", ".png", ".jpg", ".jpeg", ".webp"})


def _backing_note_body(raw: bytes, note: BackingNote | PackagedBackingNote) -> str:
    """Check authored identity and reference order on input and on package readback."""
    text = raw.decode("utf-8")
    if not text.startswith("---\n"):
        raise ValueError("missing backing note frontmatter")
    _, header, body = text.split("---\n", 2)
    metadata = yaml.safe_load(header)
    if (not isinstance(metadata, dict)
            or metadata.get("schema") != "hhp-backing-notes/v1"
            or metadata.get("finding") != note.note_id
            or type(metadata.get("revision")) is not int
            or metadata["revision"] != note.revision
            or metadata.get("investigations") != note.investigations):
        raise ValueError("backing note metadata differs from its pinned identity")
    if isinstance(note.investigation_records[0], PreliminaryInvestigation) and not body.strip():
        raise ValueError("a preliminary investigation needs an explanatory note body")
    return body


def _backing_note_assets(
    source: PublicationSource, source_path: Path,
) -> tuple[dict[str, bytes], dict[str, str], list[dict[str, Any]]]:
    """Read authored notes and explicitly permitted assets into the release inventory."""
    assets: dict[str, bytes] = {}
    source_digests: dict[str, str] = {}
    records: list[dict[str, Any]] = []
    root = source_path.parent
    for note in source.backing_notes:
        note_path = _absolute_path(root / note.path)
        if not note_path.is_file():
            raise PublicationError("invalid_backing_note", "A declared backing note is missing.")
        raw = note_path.read_bytes()
        try:
            note_body = _backing_note_body(raw, note)
        except (UnicodeError, ValueError, yaml.YAMLError) as exc:
            raise PublicationError(
                "invalid_backing_note",
                "Check the backing note frontmatter and provide a body for preliminary work.",
            ) from exc
        package_path = f"backing-notes/{note.note_id}/r{note.revision}.md"
        assets[package_path] = raw
        source_digests[f"publications/{source.slug}/{note.path}"] = hashlib.sha256(raw).hexdigest()
        attached = []
        for attachment in note.assets:
            rel = attachment.path
            source_asset = _absolute_path(root / rel)
            if not source_asset.is_file():
                raise PublicationError(
                    "invalid_backing_note", "A declared backing note asset is missing."
                )
            suffix = source_asset.suffix.lower()
            if suffix not in _NOTE_ASSET_SUFFIXES:
                raise PublicationError(
                    "invalid_backing_note", "A backing note asset type is not permitted."
                )
            target = f"backing-notes/{note.note_id}/assets/{source_asset.name}"
            if target in assets:
                raise PublicationError(
                    "invalid_backing_note", "Backing note asset paths must be unique."
                )
            contents = source_asset.read_bytes()
            if hashlib.sha256(contents).hexdigest() != attachment.sha256:
                raise PublicationError(
                    "invalid_backing_note", "A backing note asset digest does not match."
                )
            if f"](assets/{source_asset.name})" not in note_body:
                raise PublicationError(
                    "invalid_backing_note",
                    "Link the declared attachment from the note as assets/<filename>.",
                )
            assets[target] = contents
            source_digests[f"publications/{source.slug}/{rel}"] = hashlib.sha256(
                contents
            ).hexdigest()
            attached.append(target)
        declared = {asset.path: asset.sha256 for asset in note.assets}
        for investigation in note.investigation_records:
            if isinstance(investigation, PreliminaryInvestigation):
                continue
            if any(declared.get(item.path) != item.sha256 for item in investigation.evidence):
                raise PublicationError(
                    "invalid_backing_note", "Investigation evidence must match a public attachment."
                )
        records.append({
            "finding": note.finding, "note_id": note.note_id, "revision": note.revision,
            "path": package_path, "sha256": hashlib.sha256(raw).hexdigest(),
            "investigations": list(note.investigations), "assets": attached,
            "investigation_records": [item.model_dump(mode="json")
                                      for item in note.investigation_records],
        })
        assets[package_path.removesuffix(".md") + ".json"] = canonical_bytes(records[-1])
    return assets, source_digests, records


def _verify_backing_note_results(data: PublicationBundle, records: list[dict[str, Any]]) -> None:
    """Resolve every structured investigation result selector against the verified bundle."""
    manifest = data.contents.manifest
    inventory = {entry["path"]: entry["sha256"] for entry in manifest.files}
    shared_records: dict[str, bytes] = {}
    for note in records:
        for item in note["investigation_records"]:
            investigation = parse_investigation_record(item)
            pinned_bytes = canonical_bytes(item)
            previous = shared_records.setdefault(investigation.reference, pinned_bytes)
            if previous != pinned_bytes:
                raise PublicationError(
                    "invalid_backing_note",
                    "A shared investigation reference has conflicting pinned records.",
                )
            if isinstance(investigation, PreliminaryInvestigation):
                continue
            for replay in investigation.replay_inputs:
                data.permission_decisions[replay.reference] = _permission_decision(
                    data.contents, replay.reference, allow_row_level=True,
                )
                if inventory.get(replay.reference) != replay.sha256:
                    raise PublicationError(
                        "invalid_backing_note", "A replay input is missing or its digest differs."
                    )
            for reference in investigation.results:
                if (
                    reference.recipe_id != manifest.recipe_id
                    or reference.run_id != manifest.run_id
                    or reference.manifest_sha256 != data.contents.manifest_sha256
                    or reference.finding not in data.findings
                ):
                    raise PublicationError(
                        "invalid_backing_note",
                        "A backing note result reference does not match the verified bundle.",
                    )
                rows = data.contents.result_tables.get(reference.table)
                if rows is None:
                    raise PublicationError(
                        "invalid_backing_note", "A backing note names an unknown result table."
                    )
                data.permit(f"results/{reference.table}.parquet")
                finding_result_keys = {
                    item["result_key"] for item in data.references
                    if item["owner_kind"] == "finding"
                    and item["owner_id"] == reference.finding
                }
                matched = [
                    row for row in rows
                    if all(key in row and canonical_bytes(row[key]) == canonical_bytes(value)
                           for key, value in reference.row_selector.items())
                    and row.get("variant") == reference.variant
                    and _row_result_key(row) in finding_result_keys
                ]
                if (len(matched) != 1 or hashlib.sha256(canonical_bytes(matched[0])).hexdigest()
                        != reference.data_sha256):
                    raise PublicationError(
                        "invalid_backing_note",
                        "A backing note result selector is missing, ambiguous or stale.",
                    )


def _page_bytes(page: Mapping[str, Any], body: str) -> bytes:
    frontmatter = yaml.safe_dump(dict(page), sort_keys=False, allow_unicode=True)
    return f"---\n{frontmatter}---\n\n{body.rstrip()}\n".encode()


def _validate_package_documents(page: dict[str, Any], provenance: dict[str, Any]) -> None:
    PublicationPage.model_validate(page)
    PublicationProvenance.model_validate(provenance)
    history = page["history"]
    dates = [datetime.fromisoformat(entry["published_at"]) for entry in history]
    if not dates or dates != sorted(dates) or history[-1]["published_at"] != page["published_at"]:
        raise ValueError("publication history is missing or out of order")
    latest = history[-1]
    if latest["status"] != page["status"]:
        raise ValueError("publication state differs from its history")
    if page["status"] == "retracted":
        safe_history_fields = {"published_at", "status", "change_note", "disclosure_receipt"}
        if "bundle" in provenance or set(provenance["asset_sha256"]) != {_PAGE_FILE} or any(
            set(entry) - safe_history_fields for entry in history
        ):
            raise ValueError("tombstone contains result assets or withdrawn history")
    else:
        pointer = provenance["bundle"]
        if any(
            latest[field] != pointer[field]
            for field in ("run_id", "manifest_sha256", "lock_status")
        ) or latest["headline_verdict"] != page["headline_verdict"]:
            raise ValueError("publication history differs from current result identity")


def _verify_packaged_notes(
    directory: Path, page: Mapping[str, Any], provenance: Mapping[str, Any],
) -> None:
    """Bind every note to its own sidecar, attachments and cited public findings."""
    records = provenance.get("backing_notes", [])
    if not isinstance(records, list):
        raise ValueError("invalid backing note inventory")
    notes = [PackagedBackingNote.model_validate(record) for record in records]
    variants = {
        finding["id"]: {"base", *(v["id"] for v in finding.get("variants", []) if v.get("verdict"))}
        for finding in page.get("findings", [])
    }
    validate_backing_notes(notes, set(variants))
    digests = provenance["asset_sha256"]
    source_files = provenance.get("source_files", {})
    prefix = f"publications/{directory.name}/"
    source_digests = {digest for path, digest in source_files.items() if path.startswith(prefix)}
    attachments = {
        (PurePosixPath(path).name, digest)
        for path, digest in source_files.items() if path.startswith(prefix)
    }
    covered = set()
    required_inputs = set()
    for note, record in zip(notes, records, strict=True):
        base = f"backing-notes/{note.note_id}"
        if digests.get(note.path) != note.sha256 or note.sha256 not in source_digests:
            raise ValueError("backing note identity or digest differs from the inventory")
        sidecar = f"{base}/r{note.revision}.json"
        if digests.get(sidecar) != hashlib.sha256(canonical_bytes(record)).hexdigest():
            raise ValueError("backing note sidecar differs from provenance")
        body = _backing_note_body((directory / note.path).read_bytes(), note)
        covered.update((note.path, sidecar))
        for path in note.assets:
            asset = PurePosixPath(path)
            if (asset.parent.as_posix() != f"{base}/assets"
                    or asset.suffix.lower() not in _NOTE_ASSET_SUFFIXES
                    or (asset.name, digests.get(path)) not in attachments
                    or f"](assets/{asset.name})" not in body):
                raise ValueError("backing note attachment is missing, changed or misplaced")
            covered.add(path)
        for investigation in note.investigation_records:
            if isinstance(investigation, PreliminaryInvestigation):
                continue
            required_inputs.update(item.reference for item in investigation.replay_inputs)
            for result in investigation.results:
                if any(getattr(result, field) != provenance["bundle"][field]
                       for field in ("run_id", "recipe_id", "manifest_sha256")):
                    raise ValueError("backing note result refers to a different bundle")
                if (result.table not in RESULT_TABLE_PATHS
                        or result.variant not in variants[result.finding]
                        or result.row_selector.get("variant", result.variant) != result.variant):
                    raise ValueError("unknown backing note result table or variant")
                required_inputs.add(RESULT_TABLE_PATHS[result.table])
            for evidence in investigation.evidence:
                target = f"{base}/assets/{PurePosixPath(evidence.path).name}"
                if (source_files.get(prefix + evidence.path) != evidence.sha256
                        or target not in note.assets or digests[target] != evidence.sha256):
                    raise ValueError("investigation evidence is not a verified public attachment")
    for path in required_inputs:
        decisions = [
            item for item in provenance["permission_decisions"] if item.get("path") == path
        ]
        if len(decisions) != 1 or decisions[0].get("strict_disposition") != "included":
            raise ValueError("backing note input lacks a strict permission decision")
    if covered != {path for path in digests if path.startswith("backing-notes/")}:
        raise ValueError("backing note assets are orphaned or missing")


def _release_page(directory: Path) -> dict[str, Any]:
    """Validate committed package bytes before using its history or index entry."""
    try:
        directory = _absolute_path(directory)
        provenance_path = _absolute_path(directory / _PROVENANCE_FILE)
        provenance = json.loads(provenance_path.read_bytes())
        if provenance["publication_format_version"] != 1:
            raise ValueError("unsupported provenance format")
        digests = provenance["asset_sha256"]
        if not isinstance(digests, dict) or _PAGE_FILE not in digests:
            raise ValueError("missing publication inventory")
        seen = set()
        for candidate in directory.rglob("*"):
            if candidate.is_symlink():
                raise ValueError("symlink in publication package")
            if candidate.is_file():
                seen.add(candidate.relative_to(directory).as_posix())
        if seen != {*digests, _PROVENANCE_FILE}:
            raise ValueError("publication inventory mismatch")
        for relative, digest in digests.items():
            path = directory / _asset_path(relative)
            if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
                raise ValueError("publication asset hash mismatch")
        prefix, header, _body = (directory / _PAGE_FILE).read_text(
            encoding="utf-8"
        ).split("---\n", 2)
        if prefix:
            raise ValueError("publication page lacks opening frontmatter")
        page = yaml.safe_load(header)
        _verify_packaged_notes(directory, page, provenance)
        if page["slug"] != directory.name:
            raise ValueError("committed publication identity is invalid")
        _validate_package_documents(page, provenance)
        return page
    except (AttributeError, KeyError, OSError, TypeError, ValueError, yaml.YAMLError) as exc:
        raise PublicationError(
            "invalid_destination_package", "A committed publication failed validation."
        ) from exc


def _read_releases(dest: Path) -> dict[str, dict[str, Any]]:
    if not dest.exists():
        return {}
    if not dest.is_dir():
        raise PublicationError(
            "unsafe_destination", "The publication destination must be a directory."
        )
    releases = {}
    for path in sorted(dest.iterdir()):
        if not SLUG_PATTERN.fullmatch(path.name):
            continue
        if path.is_symlink():
            raise PublicationError("unsafe_destination", "A destination slug is a symbolic link.")
        if (path / _PROVENANCE_FILE).exists():
            releases[path.name] = _release_page(path)
    return releases


def _check_graph(pages: Mapping[str, Mapping[str, Any]]) -> None:
    for slug in pages:
        seen = {slug}
        target = pages[slug].get("superseded_by")
        while target is not None:
            if target in seen or target not in pages:
                raise PublicationError(
                    "invalid_supersession", "A supersession link is missing or forms a cycle."
                )
            seen.add(target)
            target = pages[target].get("superseded_by")


def _release_root(dest: Path) -> Path:
    if not dest.name:
        raise PublicationError("unsafe_destination", "Choose a named publication destination.")
    return dest.parent / f".{dest.name}.hhplab-publications"


@contextmanager
def _destination_lock(dest: Path, *, preview: bool):
    private_root = _absolute_path(_release_root(dest))
    lock = _absolute_path(private_root / "destination.lock")
    if preview and not lock.exists():
        yield private_root
        return
    if not preview:
        private_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    private_status = private_root.stat()
    if not stat.S_ISDIR(private_status.st_mode) or private_status.st_mode & 0o077:
        raise PublicationError("unsafe_staging", "Publication staging must be private.")
    flags = os.O_RDONLY if preview else os.O_RDWR | os.O_CREAT
    fd = os.open(lock, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise PublicationError("unsafe_staging", "The publication lock must be a regular file.")
        fcntl.flock(fd, fcntl.LOCK_SH if preview else fcntl.LOCK_EX)
        yield private_root
    finally:
        os.close(fd)


def _disclosure_reservation(
    private: Path,
    releases: Mapping[str, Mapping[str, Any]],
    proposed: list[dict[str, Any]],
) -> tuple[str, bytes]:
    """Check all prior partitions, including withdrawals, under the destination lock.

    Only receipts referenced by activated pages count. A failed activation
    cannot turn its unreferenced private reservation into a disclosure.
    """
    seen: dict[tuple[str, str], str] = {}

    def register(cell: dict[str, Any]) -> bool:
        signature = hashlib.sha256(canonical_bytes(cell)).hexdigest()
        duplicate = True
        for member in cell["members"]:
            key = (cell["measure"], member)
            if key not in seen:
                duplicate = False
                seen[key] = signature
            elif seen[key] != signature:
                raise PublicationError(
                    "disclosure_overlap",
                    "An aggregate overlaps another release or changes a previously released value.",
                )
        return not duplicate

    for page in releases.values():
        for entry in page["history"]:
            token = entry.get("disclosure_receipt")
            if not token:
                continue
            try:
                path = _absolute_path(private / f"disclosure-{token}.json")
                raw = path.read_bytes()
                if hashlib.sha256(raw).hexdigest() != token:
                    raise ValueError("receipt mismatch")
                for cell in json.loads(raw)["cells"]:
                    register(cell)
            except (OSError, ValueError, KeyError, TypeError) as exc:
                raise PublicationError(
                    "disclosure_history",
                    "Restore this destination's private disclosure receipts before publishing.",
                ) from exc

    cells = []
    for record in proposed:
        # Keep even the membership fingerprints outside the public package.
        members = sorted(
            hashlib.sha256(canonical_bytes(pair)).hexdigest() for pair in record["members"]
        )
        cell = {**record, "members": members}
        if register(cell):
            cells.append(cell)
    raw = canonical_bytes({"nonce": os.urandom(16).hex(), "cells": cells})
    return hashlib.sha256(raw).hexdigest(), raw


def _sync_directory(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_stage_file(path: Path, contents: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as stream:
        stream.write(contents)
        stream.flush()
        os.fsync(stream.fileno())


def _atomic_move(staged: Path, target: Path, *, replace_release: bool) -> None:
    """Use Linux renameat2 to activate an entire release in one operation."""
    library = ctypes.CDLL(None, use_errno=True)
    rename = getattr(library, "renameat2", None)
    if rename is None:
        raise PublicationError(
            "atomic_install_unsupported", "Atomic publication activation is unavailable here."
        )
    rename.argtypes = (
        ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint
    )
    rename.restype = ctypes.c_int
    flags = _RENAME_EXCHANGE if replace_release else _RENAME_NOREPLACE
    if rename(_AT_FDCWD, os.fsencode(staged), _AT_FDCWD, os.fsencode(target), flags) != 0:
        error = ctypes.get_errno()
        raise PublicationError(
            "atomic_install_failed",
            f"Could not activate the staged release ({os.strerror(error)}).",
        )


def _activate_release(
    dest: Path, slug: str, assets: Mapping[str, bytes], private_root: Path
) -> None:
    stage = Path(tempfile.mkdtemp(prefix=f"{slug}-", dir=private_root))
    # Use the slug directory in both cases so staged validation checks the
    # exact same identity and layout as a previously committed package.
    staged = stage / slug
    for name, contents in assets.items():
        relative = PurePosixPath(name) if name == _PROVENANCE_FILE else _asset_path(name)
        _write_stage_file(staged / relative, contents)
    _release_page(staged)
    for child in staged.iterdir():
        if child.is_dir():
            _sync_directory(child)
    _sync_directory(staged)
    _sync_directory(stage)
    if dest.exists():
        target = dest / slug
        _atomic_move(staged, target, replace_release=target.exists())
        _sync_directory(dest)
        _sync_directory(stage)
    else:
        stage.chmod(0o755)
        _atomic_move(stage, dest, replace_release=False)
        _sync_directory(dest.parent)
        _sync_directory(private_root)


def publish_index(dest: Path) -> dict[str, Any]:
    """Rebuild the public index from validated committed packages."""
    dest = _absolute_path(dest)
    with _destination_lock(dest, preview=False) as private:
        releases = _read_releases(dest)
        _check_graph(releases)
        entries = []
        for slug, page in sorted(releases.items()):
            target = page.get("superseded_by")
            entry = PublicationIndexEntry.model_validate({
                "slug": slug,
                "title": page["title"],
                "question": page["question"],
                "headline_verdict": page.get("headline_verdict"),
                "status": page["status"],
                "tags": page.get("tags", []),
                "published_at": page["published_at"],
                "superseded_by": target,
                "replacement_status": releases[target]["status"] if target else None,
                "supersedes": [
                    other for other, value in sorted(releases.items())
                    if value.get("superseded_by") == slug
                ],
            })
            entries.append(entry.model_dump(mode="json"))
        dest.mkdir(parents=True, exist_ok=True)
        output = _absolute_path(dest / _INDEX_FILE)
        stage = Path(tempfile.mkdtemp(prefix="index-", dir=private)) / _INDEX_FILE
        payload = {"publication_format_version": 1, "findings": entries}
        _write_stage_file(stage, canonical_bytes(payload))
        os.replace(stage, output)
        _sync_directory(dest)
    return {"status": "ok", "paths": [_INDEX_FILE], "findings": entries, "warnings": []}


def _absolute_or_none(path: Path | None) -> Path | None:
    return _absolute_path(path) if path is not None else None


def _band_parameter_names(value: Any):
    if isinstance(value, Mapping):
        if set(value) == {"param"}:
            yield value["param"]
        else:
            for item in value.values():
                yield from _band_parameter_names(item)
    elif isinstance(value, list):
        for item in value:
            yield from _band_parameter_names(item)


def _measure_unit(contents: BundleContents, panel: str, column: str) -> str | None:
    entries = contents.measures.get("panels", {}).get("measures", ())
    for entry in entries:
        if entry.get("panel") == panel and entry.get("column") == column and entry.get("unit"):
            return entry["unit"]
    return contents.measures.get("input_measures", {}).get(panel, {}).get(column, {}).get("unit")


def _field_unit(
    data: PublicationBundle, field_name: str, key: str, base_term: str | None
) -> str | None:
    if field_name in {"p", "r", "r2", "r2_within"}:
        return "proportion" if field_name != "r" else "correlation"
    analysis = data.analyses.get(key)
    if analysis is None or base_term is None:
        return None
    panel = analysis["panel_name"]
    outcome = analysis["effective_spec"].get("outcome")
    term = next(
        (actual for actual, base in analysis["base_term_by_effective_term"].items()
         if base == base_term),
        None,
    )
    outcome_unit = _measure_unit(data.contents, panel, outcome)
    term_unit = _measure_unit(data.contents, panel, term)
    if outcome_unit and term_unit:
        return f"{outcome_unit} per {term_unit}"
    return None


def _history(
    source: PublicationSource,
    existing: Mapping[str, Any] | None,
    data: PublicationBundle | None,
    published_at: str,
) -> list[dict[str, Any]]:
    previous = list(existing["history"]) if existing else []
    retracted = source.status == "retracted"
    if retracted:
        previous = [
            {name: entry[name] for name in ("published_at", "status", "disclosure_receipt")
             if name in entry}
            for entry in previous
        ]
        current = {
            "published_at": published_at, "status": "retracted", "change_note": source.change_note
        }
    else:
        primary = data.findings[source.primary_finding]
        manifest = data.contents.manifest
        current = {
            "published_at": published_at,
            "run_id": manifest.run_id,
            "manifest_sha256": data.contents.manifest_sha256,
            "headline_verdict": str(primary.headline_verdict),
            "lock_status": manifest.lock_status.to_dict(),
            "status": source.status,
            "change_note": source.change_note,
        }
    changed = bool(existing) and (
        existing["status"] != source.status
        or existing.get("headline_verdict") != current.get("headline_verdict")
        or existing.get("superseded_by") != source.superseded_by
    )
    if changed and not source.change_note:
        raise PublicationError(
            "change_note_required", "A changed verdict or lifecycle state requires a change note."
        )
    return [*previous, current]


def _validate_transition(
    source: PublicationSource, dest: Path, releases: Mapping[str, Mapping[str, Any]]
) -> Mapping[str, Any] | None:
    existing = releases.get(source.slug)
    if existing is None and (dest / source.slug).exists():
        raise PublicationError(
            "destination_conflict", "The slug is already occupied by other site content."
        )
    if existing is not None and existing["status"] == "retracted":
        raise PublicationError(
            "retraction_terminal", "This slug is retracted. Publish a correction under a new slug."
        )
    if source.status == "retracted" and existing is None:
        raise PublicationError("missing_release", "Retraction requires an existing release.")
    if source.superseded_by is not None:
        target = releases.get(source.superseded_by)
        retained_link = existing and existing.get("superseded_by") == source.superseded_by
        if target is None or (target["status"] == "retracted" and not retained_link):
            raise PublicationError(
                "invalid_supersession", "A new supersession link requires a committed replacement."
            )
    proposed = {"superseded_by": source.superseded_by}
    _check_graph({**releases, source.slug: proposed})
    return existing


def _estimates(data: PublicationBundle) -> frozenset[tuple[str, str]]:
    return frozenset(
        (ref["result_key"], ref["base_term"])
        for ref in data.references if ref.get("base_term") is not None
    )


def _finding_page_record(finding: PublishedFinding) -> dict[str, Any]:
    base = finding.base
    return {
        "id": finding.id,
        "claim": finding.claim,
        "base_verdict": str(base.verdict),
        "compatible_with": list(base.compatible_with) if base.compatible_with_text else None,
        "variants": [
            {
                "id": variant.id,
                "description": variant.description,
                "evaluation_status": variant.evaluation.evaluation_status,
                "verdict": str(variant.evaluation.verdict) if variant.evaluation.verdict else None,
                "agrees": variant.agrees,
                "unavailable_reason": (
                    str(variant.unavailable_reason) if variant.unavailable_reason else None
                ),
            }
            for variant in finding.variants
        ],
    }


def _publication_evaluations(data: PublicationBundle) -> dict[tuple[str, str], dict[str, Any]]:
    evaluations = {}
    for key, finding in data.findings.items():
        variants = {"base": finding.base}
        variants.update({variant.id: variant.evaluation for variant in finding.variants})
        for name, evaluation in variants.items():
            verdict = evaluation.verdict
            evaluations[key, name] = {
                "verdict": str(verdict) if verdict else None,
                "verdict_text": evaluation.verdict_text,
                "label": evaluation.band_label,
                "compatible_with": list(evaluation.compatible_with),
                "compatible_text": evaluation.compatible_with_text,
            }
    return evaluations


def _base_page(
    source: PublicationSource, published_at: str, history: list[dict[str, Any]]
) -> dict[str, Any]:
    return {
        "publication_format_version": 1,
        "slug": source.slug,
        "title": source.title,
        "question": source.question,
        "status": source.status,
        "published_at": published_at,
        "history": history,
    }


def _result_page(
    source: PublicationSource, data: PublicationBundle, page: dict[str, Any]
) -> dict[str, Any]:
    manifest = data.contents.manifest
    primary = data.findings[source.primary_finding]
    page.update(
        headline_verdict=str(primary.headline_verdict),
        base_verdict=str(primary.base.verdict),
        robustness_status=str(primary.robustness_status),
        headline_text=source.headline_text,
        superseded_by=source.superseded_by,
        tags=source.tags,
        geographies=source.geographies,
        lock_status=manifest.lock_status.to_dict(),
        provenance_tier="recipe_bundle",
        reproducibility=data.reproducibility,
        findings=[_finding_page_record(item) for item in data.findings.values()],
        limitations=[
            limitation for declaration in data.declarations.values()
            for limitation in declaration.get("limitations", ())
        ],
        **manifest.statuses.to_dict(),
    )
    return page


def _result_provenance(
    source: PublicationSource,
    data: PublicationBundle,
    published_at: str,
    source_digests: Mapping[str, str],
) -> dict[str, Any]:
    manifest = data.contents.manifest
    return {
        "publication_format_version": 1,
        "bundle": {
            **source.bundle.model_dump(mode="json"),
            "bundle_format_version": manifest.bundle_format_version,
            "created_at": manifest.created_at,
            "spec_hash": manifest.spec_hash,
            "component_hashes": dict(manifest.component_hashes),
            "lock_status": manifest.lock_status.to_dict(),
            **manifest.statuses.to_dict(),
        },
        "publish_tool_version": version("hhp-lab"),
        "published_at": published_at,
        "source_files": dict(source_digests),
        "permission_decisions": [
            data.permission_decisions[path] for path in sorted(data.permission_decisions)
        ],
        "reproducibility": {
            "status": data.reproducibility, "reasons": list(data.reproducibility_reasons)
        },
    }


def _finding_addresses(data: PublicationBundle) -> list[dict[str, Any]]:
    indexes = {
        row["id"]: index
        for index, row in enumerate(data.contents.documents["findings.json"]["findings"])
    }
    return [
        {
            "address": f"findings.json#/findings/{indexes[key]}/base/compatible_with",
            "raw_value": list(finding.base.compatible_with),
        }
        for key, finding in data.findings.items() if finding.base.compatible_with_text
    ]


def _renderer_cues(source: PublicationSource, data: PublicationBundle) -> PublicationRendererCues:
    cue_findings = []
    for finding_id in source.findings:
        finding = data.findings[finding_id]
        if finding.base.verdict is not PublicVerdict.INCONCLUSIVE:
            state = "not_applicable"
        elif not data.declarations[finding_id].get("reference_values", ()):
            state = "no_references_declared"
        elif not finding.base.compatible_with:
            state = "none_compatible"
        else:
            state = "some_compatible"
        cue_findings.append({"id": finding_id, "compatible_with_state": state})
    try:
        return PublicationRendererCues.model_validate(
            {"primary_finding": source.primary_finding, "findings": cue_findings}
        )
    except ValueError as exc:
        raise PublicationError(
            "renderer_cues_invalid", "Renderer cues do not match the findings."
        ) from exc


def _renderer_metadata_comment(cues: PublicationRendererCues) -> str:
    payload = cues.model_dump_json().replace("-", "\\u002d").replace("<", "\\u003c")
    return f"{_RENDERER_METADATA_PREFIX}{payload} -->"


def _reject_renderer_marker_injection(markdown: str) -> None:
    if _RENDERER_RESERVED_PREFIX.casefold() in markdown.casefold():
        raise PublicationError(
            "reserved_renderer_marker",
            "Publication text contains a reserved publisher renderer marker.",
        )


def _validate_renderer_body(body: str, metadata: str) -> None:
    markers = (metadata, *_RENDERER_SECTION_MARKERS.values())
    if any(body.count(marker) != 1 for marker in markers):
        raise PublicationError(
            "renderer_boundary_invalid", "Generated renderer markers are missing or duplicated."
        )
    positions = [body.index(marker) for marker in markers]
    if positions != sorted(positions):
        raise PublicationError(
            "renderer_boundary_invalid", "Generated renderer markers are out of order."
        )


def _figure_frame(data: PublicationBundle, path: str):
    """Authorize and consume exactly the bytes inventoried by the public run."""
    import pandas as pd

    contents = data.contents
    decision = _permission_decision(contents, path, allow_row_level=True)
    if not decision["sources"]:
        raise PublicationError("permission_denied", "Figure inputs need source evidence.")
    data.permission_decisions[path] = decision
    expected = next(item["sha256"] for item in contents.manifest.files if item["path"] == path)
    raw = _absolute_path(contents.bundle_dir / path).read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected:
        raise PublicationError("integrity_failed", "An aggregate input changed after verification.")
    return pd.read_parquet(io.BytesIO(raw))


def _forest_comparisons(root: Path, forest: PublicationForest) -> list[dict[str, str]]:
    """Select one exact WCR record per declared row without parsing away precision."""
    path = _absolute_path(root / forest.comparisons_file)
    columns = {
        "estimate": forest.estimate_column, "lower": forest.lower_column,
        "upper": forest.upper_column, "observations": forest.observations_column,
        "clusters": forest.clusters_column,
    }
    expected = {"model", "scope", "method", "source_sha256", *columns.values()}
    try:
        if not path.is_file():
            raise ValueError("missing comparison file")
        raw = path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != forest.comparisons_sha256:
            raise ValueError("comparison digest mismatch")
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8"), newline=""), strict=True)
        header = reader.fieldnames or []
        if set(header) != expected or len(header) != len(expected):
            raise ValueError("invalid comparison columns")
        records = list(reader)
        if any(None in item or None in item.values() for item in records):
            raise ValueError("ragged comparison row")
    except (OSError, ValueError, csv.Error) as exc:
        raise PublicationError(
            "invalid_comparisons", "Check the comparison CSV, column names and SHA-256."
        ) from exc
    selected = []
    for row in forest.rows:
        matches = [
            item for item in records if item["model"] == row.model
            and item["scope"] == row.scope and item["method"] == "WCR"
        ]
        if len(matches) != 1:
            raise PublicationError(
                "invalid_selector", "Each model and scope must select exactly one WCR row."
            )
        item = matches[0]
        if (item["source_sha256"] != row.source_sha256
                or item[forest.observations_column] != str(row.observations)
                or item[forest.clusters_column] != str(row.clusters)):
            raise PublicationError(
                "comparison_mismatch", "Check the comparison source digest and sample counts."
            )
        selected.append({name: item[columns[name]] for name in ("estimate", "lower", "upper")})
    return selected


def _forest_figure(data: PublicationBundle, finding: str, forest: PublicationForest, root: Path):
    from hhplab.results.figures import render_publication_forest, replay_forest_rows

    if data.reproducibility != "pass":
        raise PublicationError("replay_required", "Forest plots require full public replay.")
    comparisons = _forest_comparisons(root, forest)
    key = forest.sample_source
    contents = data.contents
    try:
        if not any(ref["owner_id"] == finding and ref["result_key"] == key
                   and ref["term"] == forest.term for ref in data.references):
            raise ValueError("uncited estimate")
        estimate, = [
            row for row in data.rows("regression_estimates")
            if _row_result_key(row) == key and row["term"] == forest.term
        ]
        plan = data.analyses[key]
        spec = plan["effective_spec"]
        panel, geo, year = plan["panel_name"], plan["geo_key"], plan["time_key"]
        panel_path = contents.execution["panels"][panel]
        sample_path = contents.execution["samples"][key]
        if (plan["method"] != "regression" or spec["estimator"] != "ols"
                or plan.get("weight_columns") or spec["predictors"] != [forest.term]
                or spec.get("fixed_effects", []) not in ([], [year])
                or spec["inference"]["method"] != "clustered"
                or spec["inference"]["cluster_by"] != geo
                or panel_path != f"panels/{panel}.parquet"
                or sample_path != f"samples/{key}.parquet"
                or contents.permissions.small_group_threshold != 10):
            raise ValueError("unsupported replay design")
        frame = _figure_frame(data, panel_path).set_index([geo, year], verify_integrity=True)
        sample = _figure_frame(data, sample_path).set_index([geo, year], verify_integrity=True)
        if sample["included"].isna().any() or sample["included"].dtype.kind != "b":
            raise ValueError("invalid membership")
        included = sample.index[sample["included"]]
        subset = frame.loc[included].sort_index().reset_index()
    except PublicationError:
        raise
    except (KeyError, ValueError, TypeError, OSError, AttributeError) as exc:
        raise PublicationError(
            "invalid_forest_input",
            "Check the cited base term, clustered OLS design and included panel sample.",
        ) from exc
    paths = {panel_path, sample_path, RESULT_TABLE_PATHS["regression_estimates"]}
    hashes = {item["path"]: item["sha256"] for item in contents.manifest.files
              if item["path"] in paths}
    hashes["manifest.json"] = contents.manifest_sha256
    evidence = {
        "id": forest.id, "finding": finding, "run_id": contents.manifest.run_id,
        "inputs_sha256": hashes, "inference": forest.method,
        "declaration": forest.model_dump(mode="json", exclude={"extra_clusters"}),
    }
    rows = replay_forest_rows(
        forest=forest, frame=subset, plan=plan, comparisons=comparisons,
        evidence=evidence, base_estimate=estimate["estimate"],
        threshold=contents.permissions.small_group_threshold,
    )
    return render_publication_forest(
        finding=finding, forest=forest, rows=rows, evidence=evidence,
    )


def _aggregate_figure(data: PublicationBundle, figure: PublicationFigure):
    """Bind a request to its finding and to the exact included base geography-years."""
    from hhplab.results.figures import render_aggregate_figure

    if data.reproducibility != "pass":
        raise PublicationError("replay_required", "Aggregate figures require full public replay.")
    try:
        ref, = [
            r for r in data.references if r["owner_id"] == figure.finding
            and r["term"] is not None and r["result_key"].endswith("@base")
        ]
        key = ref["result_key"]
        plan = data.analyses[key]
        if plan["method"] != "regression":
            raise ValueError("expected a base regression")
        estimate, = [
            row for row in data.rows("regression_estimates")
            if _row_result_key(row) == key and row["term"] == ref["term"]
        ]
        panel, geo, year = plan["panel_name"], plan["geo_key"], plan["time_key"]
        execution = data.contents.execution
        panel_path = execution["panels"][panel]
        sample_path = execution["samples"][key]
        if (panel_path != f"panels/{panel}.parquet" or sample_path != f"samples/{key}.parquet"
                or data.contents.permissions.small_group_threshold != 10):
            raise ValueError("unexpected replay input")
        columns = {"y": figure.y}
        if figure.kind == "binned_scatter":
            columns["x"] = figure.x
        else:
            columns["group"] = figure.group
        if {geo, year}.intersection(columns.values()):
            raise ValueError("unit keys are not measures")
        units = {
            column: _measure_unit(data.contents, panel, column)
            for role, column in columns.items() if role != "group"
        }
        if not all(units.values()):
            raise ValueError("missing units")
        frame = _figure_frame(data, panel_path).set_index([geo, year], verify_integrity=True)
        sample = _figure_frame(data, sample_path).set_index([geo, year], verify_integrity=True)
        if sample["included"].isna().any() or sample["included"].dtype.kind != "b":
            raise ValueError("invalid membership")
        selected = sample.index[sample["included"]]
        subset = frame.loc[selected, list(columns.values())].reset_index()
        if subset.isna().any().any() or subset[year].dtype.kind not in "iu":
            raise ValueError("missing value or invalid year")
        rows = [
            {"geo": str(row[geo]), "year": row[year],
             **{role: row[column] for role, column in columns.items()}}
            for row in subset.to_dict(orient="records")
        ]
    except (KeyError, ValueError, TypeError, OSError, AttributeError) as exc:
        raise PublicationError(
            "invalid_aggregate_input",
            "Check the finding, base sample, panel columns and measure units.",
        ) from exc
    return render_aggregate_figure(
        kind=figure.kind, finding=figure.finding, analysis=plan["analysis_id"], panel=panel,
        x=figure.x, y=figure.y, group=figure.group, rows=rows, units=units,
        ci_level=estimate["ci_level"],
    )


def _results_body(
    source: PublicationSource,
    data: PublicationBundle,
    narrative: str,
    *,
    source_root: Path,
    strict: bool,
    disclosures: list[dict[str, Any]],
) -> tuple[str, dict[str, bytes], dict[str, Any], tuple[str, ...]]:
    from hhplab.results.figures import FigureError, ResearchAssets, render_research_assets
    from hhplab.results.placeholders import (
        PlaceholderError,
        escape_markdown_text,
        render_narrative,
    )

    parameters = {
        name: data.parameters[name]
        for declaration in data.declarations.values()
        for name in _band_parameter_names(declaration["bands"])
        if name in data.parameters
    }
    _reject_renderer_marker_injection(narrative)
    for description in source.variant_descriptions.values():
        _reject_renderer_marker_injection(description)
    try:
        rendered = render_narrative(
            narrative,
            rows=data.rows,
            allowed_estimates=_estimates(data),
            allowed_result_keys=data.result_keys,
            evaluations=_publication_evaluations(data),
            parameters=parameters,
            unit_for=lambda field, key, term: _field_unit(data, field, key, term),
            strict=strict,
        )
    except PlaceholderError as exc:
        raise PublicationError("placeholder_failed", str(exc)) from exc

    figure_findings = tuple(f.finding for f in source.figures if f.kind == "estimate_plot")
    if "figures" not in source.model_fields_set:
        estimate_findings = {
            ref["owner_id"] for ref in data.references
            if ref.get("term") is not None and ref["result_key"].endswith("@base")
        }
        figure_findings = tuple(key for key in source.findings if key in estimate_findings)
    try:
        research = render_research_assets(
            figure_findings=figure_findings,
            findings={key: _finding_page_record(item) for key, item in data.findings.items()},
            declarations=_unique_records(
                data.contents.resolved_spec["recipe"]["findings"], "id"
            ),
            references=data.references,
            analyses=data.analyses,
            parameters=parameters,
            rows=data.rows,
            optional_rows=data.optional_rows,
            unit_for=lambda field, key, term: _field_unit(data, field, key, term),
            escape_text=escape_markdown_text,
        )
        for figure in source.figures:
            if figure.kind == "estimate_plot":
                continue
            if figure.forest:
                extra = _forest_figure(data, figure.finding, figure.forest, source_root)
                cells = ()
            else:
                extra, cells = _aggregate_figure(data, figure)
            if research.assets.keys() & extra.assets.keys():
                raise PublicationError("figure_collision", "Figure filenames must be distinct.")
            disclosures.extend(cells)
            research = ResearchAssets(
                assets=research.assets | extra.assets,
                figures_markdown="\n\n".join(filter(None, (
                    research.figures_markdown, extra.figures_markdown,
                ))),
                research_markdown=research.research_markdown,
                result_values=research.result_values + extra.result_values,
                artifacts=research.artifacts + extra.artifacts,
            )
    except FigureError as exc:
        raise PublicationError("figure_failed", str(exc)) from exc
    except (ArithmeticError, ImportError, ValueError) as exc:
        if isinstance(exc, PublicationError):
            raise
        raise PublicationError(
            "figure_failed", "Check figure values, labels and installed analysis dependencies."
        ) from exc
    primary = data.findings[source.primary_finding]
    for finding in data.findings.values():
        for variant in finding.variants:
            _reject_renderer_marker_injection(variant.id)
    cues = _renderer_cues(source, data)
    metadata_comment = _renderer_metadata_comment(cues)
    robustness_section = ["## How sure are we?"]
    if source.superseded_by:
        rendered_narrative = (
            f"This finding was [superseded](../{source.superseded_by}/).\n\n"
            f"{rendered.markdown}"
        )
    else:
        rendered_narrative = rendered.markdown
    robustness_section.extend(escape_markdown_text(item) for item in (
        primary.robustness_text, primary.base.compatible_with_text
    ) if item)
    if data.contents.manifest.statuses.diagnostics_status.value in {"fail", "incomplete"}:
        robustness_section.append("Some diagnostics failed or could not be completed.")
    robustness_section.extend(escape_markdown_text(note["text"]) for note in data.caveats)
    if research.figures_markdown:
        robustness_section.append(research.figures_markdown)
    research_section = ["## For researchers", research.research_markdown]
    research_section.append(
        f"[Download the verified results bundle](<{source.bundle.public_url}>) "
        f"(SHA-256 `{data.contents.manifest_sha256}`)."
    )
    supplied_markdown = "\n\n".join(
        [rendered_narrative, *robustness_section, *research_section]
    )
    _reject_renderer_marker_injection(supplied_markdown)
    body = "\n\n".join([
        metadata_comment,
        rendered_narrative,
        _RENDERER_SECTION_MARKERS["how_sure_start"],
        *robustness_section,
        _RENDERER_SECTION_MARKERS["how_sure_end"],
        _RENDERER_SECTION_MARKERS["research_start"],
        *research_section,
        _RENDERER_SECTION_MARKERS["research_end"],
    ])
    _validate_renderer_body(body, metadata_comment)
    provenance = {
        "placeholders": list(rendered.placeholders),
        "result_values": [
            *_finding_addresses(data), *research.result_values, *data.caveats
        ],
        "artifacts": list(research.artifacts),
    }
    return body, research.assets, provenance, rendered.warnings


def replay_publication_forests(
    publication: Path, bundle: Path,
) -> tuple[dict[str, bytes], dict[str, Any]]:
    """Rebuild forest assets and their expected provenance without staging a release."""
    source, digests, narrative = _read_source(publication)
    forests = [figure.forest for figure in source.figures if figure.forest]
    if not forests or source.status == "retracted":
        raise PublicationError("missing_forest", "Supply a publication with declared forest plots.")
    data = prepare_publication_bundle(source, bundle)
    _, assets, records, _ = _results_body(
        source, data, narrative, source_root=publication.parent, strict=False, disclosures=[],
    )
    # Only compare stable replay fields. Publication time and embedded credit
    # records belong to the actual export and are checked separately.
    expected = _result_provenance(source, data, "", digests)
    expected["artifacts"] = records["artifacts"]
    selected = {
        path: assets[path]
        for forest in forests
        for path in (f"data/{forest.id}.csv", f"figures/{forest.id}.svg")
    }
    return selected, expected


def publish(
    publication: Path,
    dest: Path,
    *,
    bundle: Path | None = None,
    public_bundle: Path | None = None,
    strict: bool = False,
    skip_reproduce: bool = False,
    allow_reproducibility_failure: bool = False,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Check or commit a publication using the same source and destination checks."""
    from hhplab.results.placeholders import escape_markdown_text

    source, source_digests, narrative = _read_source(publication)
    note_assets, note_source_digests, note_records = _backing_note_assets(source, publication)
    source_digests.update(note_source_digests)
    dest = _absolute_path(dest)
    data = None
    if source.status != "retracted":
        bundle_path = _absolute_or_none(bundle)
        if bundle_path is None:
            raise PublicationError("bundle_required", "Publishing a finding requires --bundle.")
        if public_bundle is not None:
            public_path = _absolute_or_none(public_bundle)
            if public_path is None:
                raise PublicationError(
                    "public_counterpart_mismatch",
                    "The paired computation does not match a fully verified public counterpart.",
                )
            try:
                data = prepare_publication_bundle(
                    source,
                    public_path,
                    skip_reproduce=False,
                    allow_reproducibility_failure=False,
                )
                _verify_private_pair(bundle_path, data)
            except PublicationError as exc:
                if exc.code == "public_counterpart_mismatch":
                    raise
                raise PublicationError(
                    "public_counterpart_mismatch",
                    "The paired computation does not match a fully verified public counterpart.",
                ) from exc
        else:
            data = prepare_publication_bundle(
                source,
                bundle_path,
                skip_reproduce=skip_reproduce,
                allow_reproducibility_failure=allow_reproducibility_failure,
            )
        _verify_backing_note_results(data, note_records)

    with _destination_lock(dest, preview=dry_run) as private:
        releases = _read_releases(dest)
        existing = _validate_transition(source, dest, releases)
        published_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        history = _history(source, existing, data, published_at)
        page = _base_page(source, published_at, history)
        if source.change_note:
            page["change_note"] = source.change_note
        disclosures = []
        if data is None:
            page["retraction_note"] = source.retraction_note
            body = escape_markdown_text(source.retraction_note)
            assets, warnings = {}, ()
            provenance = {"publication_format_version": 1}
        else:
            page = _result_page(source, data, page)
            body, assets, records, warnings = _results_body(
                source, data, narrative, source_root=publication.parent,
                strict=strict, disclosures=disclosures,
            )
            provenance = _result_provenance(source, data, published_at, source_digests) | records
            credits = _publication_source_credits(
                data, records.get("artifacts", []), note_records,
            )
            _attach_source_credits(provenance, credits)
            credit_markdown = _source_credits_markdown(credits).split("\n", 2)
            credit_body = credit_markdown[2] if len(credit_markdown) > 2 else ""
            body += "\n\n## Dataset credits\n\n" + credit_body
            warnings = tuple(warnings) + tuple(
                f"Source credit details are incomplete: {item}"
                for item in credits.get("warnings", [])
            )
        assets.update(note_assets)
        if note_records:
            provenance["backing_notes"] = note_records
        if disclosures:
            token, reservation = _disclosure_reservation(private, releases, disclosures)
            page["history"][-1]["disclosure_receipt"] = token
        assets[_PAGE_FILE] = _page_bytes(page, body)
        provenance["asset_sha256"] = {
            name: hashlib.sha256(contents).hexdigest() for name, contents in sorted(assets.items())
        }
        try:
            _validate_package_documents(page, provenance)
        except (KeyError, TypeError, ValueError) as exc:
            raise PublicationError(
                "invalid_package", "The publication did not produce a valid package."
            ) from exc
        assets[_PROVENANCE_FILE] = canonical_bytes(provenance)
        if not dry_run:
            if disclosures:
                _write_stage_file(private / f"disclosure-{token}.json", reservation)
                _sync_directory(private)
            _activate_release(dest, source.slug, assets, private)
    return {
        "status": "ok",
        "slug": source.slug,
        "dry_run": dry_run,
        "paths": [f"{source.slug}/{name}" for name in sorted(assets)],
        "findings": page.get("findings", []),
        "warnings": list(warnings),
    }
