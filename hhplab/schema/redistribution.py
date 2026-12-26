"""Typed redistribution terms and artifact-inclusion decisions.

The contracts here are independent of source providers and result packaging.
Identified sources with unknown terms record assumed permission. Missing
lineage, disclosure limits and known restrictions are separate checks.
"""

from __future__ import annotations

import ipaddress
import json
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import date
from enum import StrEnum
from pathlib import Path, PurePosixPath, PureWindowsPath
from types import MappingProxyType
from typing import Any
from urllib.parse import urlsplit

from hhplab.schema.results import (
    ResultContractError,
    _require_exact_keys,
    _require_mapping,
    _require_string,
)


class RedistributionStatus(StrEnum):
    ALLOWED = "allowed"
    RESTRICTED = "restricted"
    UNKNOWN = "unknown"


class ArtifactScope(StrEnum):
    ROW_LEVEL = "row_level"
    AGGREGATE = "aggregate"
    SAMPLE = "sample"


class ArtifactDisposition(StrEnum):
    INCLUDED = "included"
    WITHHELD = "withheld"
    INCLUDED_PRIVATE = "included_private"


SMALL_GROUP_THRESHOLD = 10


class PermissionTermsOrigin(StrEnum):
    REGISTRY = "registry"
    CATALOG = "catalog"
    DEFAULT_UNKNOWN = "default_unknown"


class UseCategory(StrEnum):
    INTERNAL_RESEARCH = "internal_research"
    ORIGINAL_REDISTRIBUTION = "original_redistribution"
    TRANSFORMED_OBSERVATIONS = "transformed_observations"
    AGGREGATES = "aggregates"
    MODEL_OUTPUTS = "model_outputs"
    SAMPLE_MEMBERSHIP = "sample_membership"
    NARRATIVE_FIGURES = "narrative_figures"


class RuleStatus(StrEnum):
    ALLOWED = "allowed"
    UNKNOWN = "unknown"
    RESTRICTED = "restricted"
    CONDITIONAL = "conditional"


@dataclass(frozen=True)
class LicenseCondition:
    condition_id: str
    description: str
    satisfied: bool | None = None
    basis: str = ""

    def __post_init__(self) -> None:
        _require_string(self.condition_id, name="license condition id")
        _require_string(self.description, name="license condition description")
        if not isinstance(self.satisfied, bool) and self.satisfied is not None:
            raise ResultContractError("license condition satisfied must be true, false, or null")
        if not isinstance(self.basis, str):
            raise ResultContractError("license condition basis must be a string")

    def to_dict(self) -> dict[str, object]:
        return {"condition_id": self.condition_id, "description": self.description,
                "satisfied": self.satisfied, "basis": self.basis}


_CREDIT_FIELDS = (
    "producer", "title", "version", "vintage", "distributor", "source_url", "doi",
    "access_date", "license_name", "license_version", "license_url", "credit",
    "credit_type", "modification_notice", "placement",
)


def validate_credit_url(url: str) -> None:
    """Allow durable public links, never credentials or signed download requests."""
    try:
        parts = urlsplit(url)
        host = (parts.hostname or "").rstrip(".").lower()
        _ = parts.port  # validate port syntax and range
    except ValueError as exc:
        raise ResultContractError("invalid credit URL") from exc
    if (parts.scheme not in {"http", "https"} or not host or parts.username is not None
            or parts.password is not None or parts.query or "\\" in url
            or any(c.isspace() or ord(c) < 32 for c in url)
            or host.endswith((".local", ".localhost", ".internal", ".ts.net"))):
        raise ResultContractError("credit URL must be a public, stable HTTP(S) link")
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        if "." not in host or all(part.isdigit() for part in host.split(".")):
            raise ResultContractError("invalid public credit hostname") from None
    else:
        if not address.is_global:
            raise ResultContractError("nonpublic credit address")


def _public_attribution(value: Mapping[str, str]) -> Mapping[str, str]:
    data = _require_mapping(value, context="public attribution")
    _require_exact_keys(data, required=(), optional=_CREDIT_FIELDS, context="public attribution")
    for key, text in data.items():
        _require_string(text, name=f"attribution {key}")
        if key in {"source_url", "license_url", "doi"}:
            validate_credit_url(text)
    if data.get("credit_type", "courtesy") not in {"required", "requested", "courtesy"}:
        raise ResultContractError("invalid credit_type")
    if data.get("credit_type") == "required" and not data.get("credit", "").strip():
        raise ResultContractError("required attribution must specify exact credit text")
    return MappingProxyType(dict(data))


@dataclass(frozen=True)
class LicenseRule:
    rule_id: str
    source_id: str
    use: UseCategory
    status: RuleStatus
    evidence: tuple[RedistributionEvidence, ...] = ()
    conditions: tuple[LicenseCondition, ...] = ()
    transformations: tuple[str, ...] = ()
    artifact_scopes: tuple[str, ...] = ()
    attribution: Mapping[str, str] | None = None
    document_sha256: str | None = None

    def __post_init__(self) -> None:
        _require_string(self.rule_id, name="license rule id")
        _require_string(self.source_id, name="license rule source id")
        try:
            object.__setattr__(self, "use", UseCategory(self.use))
            object.__setattr__(self, "status", RuleStatus(self.status))
        except (TypeError, ValueError) as exc:
            raise ResultContractError(f"invalid license rule category or status: {exc}") from exc
        evidence = tuple(self.evidence)
        if any(not isinstance(item, RedistributionEvidence) for item in evidence):
            raise ResultContractError("license rule evidence must contain evidence records")
        for item in evidence:
            _validate_permission_evidence(item)
        conditions = tuple(self.conditions)
        if any(not isinstance(item, LicenseCondition) for item in conditions):
            raise ResultContractError("license rule conditions must contain condition records")
        if self.status is RuleStatus.CONDITIONAL and not conditions:
            raise ResultContractError("conditional license rule requires at least one condition")
        if self.status is not RuleStatus.CONDITIONAL and conditions:
            raise ResultContractError("only conditional license rules may carry conditions")
        transformations = _sorted_strings(self.transformations, "transformations")
        scopes = _sorted_strings(self.artifact_scopes, "artifact scopes")
        object.__setattr__(self, "evidence", evidence)
        object.__setattr__(self, "conditions", conditions)
        object.__setattr__(self, "transformations", transformations)
        object.__setattr__(self, "artifact_scopes", scopes)
        if self.attribution is not None:
            object.__setattr__(self, "attribution", _public_attribution(self.attribution))
        if self.document_sha256 is not None:
            digest = _require_string(self.document_sha256, name="license document digest")
            if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
                raise ResultContractError("expected a lowercase SHA-256 license document digest")
            if any(e.evidence_sha256 != digest for e in evidence):
                raise ResultContractError("license evidence is for a different document")

    def to_dict(self) -> dict[str, object]:
        result: dict[str, object] = {"rule_id": self.rule_id, "source_id": self.source_id,
            "use": self.use.value, "status": self.status.value,
            "evidence": [item.to_dict() for item in self.evidence],
            "conditions": [item.to_dict() for item in self.conditions]}
        if self.attribution is not None:
            result["attribution"] = dict(self.attribution)
        if self.document_sha256 is not None:
            result["document_sha256"] = self.document_sha256
        if self.transformations or self.artifact_scopes:
            result["applies_to"] = {"transformations": list(self.transformations),
                                    "artifact_scopes": list(self.artifact_scopes)}
        return result

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> LicenseRule:
        value = _require_mapping(value, context="license rule")
        _require_exact_keys(value, required=("rule_id", "source_id", "use", "status"),
                            optional=("evidence", "conditions", "applies_to", "attribution",
                                      "document_sha256"),
                            context="license rule")
        evidence = value.get("evidence", [])
        conditions = value.get("conditions", [])
        applies = _require_mapping(
            value.get("applies_to", {}), context="license rule applicability"
        )
        _require_exact_keys(applies, required=(), optional=("transformations", "artifact_scopes"),
                            context="license rule applicability")
        if not isinstance(evidence, list) or not isinstance(conditions, list):
            raise ResultContractError("license rule evidence and conditions must be lists")
        normalized_conditions = []
        for item in conditions:
            item = _require_mapping(item, context="license condition")
            _require_exact_keys(item, required=("condition_id", "description"),
                                optional=("satisfied", "basis"), context="license condition")
            normalized_conditions.append(LicenseCondition(
                item["condition_id"], item["description"], item.get("satisfied"),
                item.get("basis", ""),
            ))
        return cls(
            value["rule_id"], value["source_id"], value["use"], value["status"],
            tuple(RedistributionEvidence.from_dict(item) for item in evidence),
            tuple(normalized_conditions),
            _sorted_strings(applies.get("transformations", []), "transformations"),
            _sorted_strings(applies.get("artifact_scopes", []), "artifact scopes"),
            value.get("attribution"),
            value.get("document_sha256"),
        )


@dataclass(frozen=True)
class LicensePolicy:
    policy_version: str
    rules: tuple[LicenseRule, ...]
    schema_version: str = "license-rules/1"

    def __post_init__(self) -> None:
        if self.schema_version != "license-rules/1":
            raise ResultContractError(f"unsupported license rules schema: {self.schema_version!r}")
        _require_string(self.policy_version, name="license policy version")
        rules = tuple(self.rules)
        if any(not isinstance(rule, LicenseRule) for rule in rules):
            raise ResultContractError("license policy rules must be LicenseRule values")
        ids = [rule.rule_id for rule in rules]
        if len(ids) != len(set(ids)):
            raise ResultContractError("license rule ids must be unique")
        object.__setattr__(self, "rules", tuple(sorted(rules, key=lambda x: x.rule_id)))

    def to_dict(self) -> dict[str, object]:
        return {"schema_version": self.schema_version, "policy_version": self.policy_version,
                "rules": [rule.to_dict() for rule in self.rules]}

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> LicensePolicy:
        value = _require_mapping(value, context="license policy")
        _require_exact_keys(value, required=("schema_version", "policy_version", "rules"),
                            context="license policy")
        if not isinstance(value["rules"], list):
            raise ResultContractError("license policy rules must be a list")
        return cls(_require_string(value["policy_version"], name="license policy version"),
                   tuple(LicenseRule.from_dict(item) for item in value["rules"]),
                   _require_string(value["schema_version"], name="license rules schema"))


@dataclass(frozen=True)
class SourceUseFinding:
    source_id: str
    rule_ids: tuple[str, ...]
    status: str
    assumed: bool
    obligations: tuple[str, ...]
    reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        return {"source_id": self.source_id, "rule_ids": list(self.rule_ids),
                "status": self.status, "assumed": self.assumed,
                "obligations": list(self.obligations), "reasons": list(self.reasons)}

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> SourceUseFinding:
        value = _require_mapping(value, context="source use finding")
        _require_exact_keys(
            value,
            required=("source_id", "rule_ids", "status", "assumed", "obligations", "reasons"),
            context="source use finding",
        )
        for key in ("rule_ids", "obligations", "reasons"):
            if not isinstance(value[key], list) or any(
                not isinstance(item, str) for item in value[key]
            ):
                raise ResultContractError(f"source use finding {key} must be a string list")
        if not isinstance(value["assumed"], bool):
            raise ResultContractError("source use finding assumed must be boolean")
        return cls(
            _require_string(value["source_id"], name="finding source id"),
            tuple(value["rule_ids"]),
            _require_string(value["status"], name="finding status"),
            value["assumed"], tuple(value["obligations"]), tuple(value["reasons"]),
        )


@dataclass(frozen=True)
class UseDecision:
    policy_version: str
    use: UseCategory
    effective_action: str
    findings: tuple[SourceUseFinding, ...]

    @property
    def assumed_sources(self) -> tuple[str, ...]:
        return tuple(item.source_id for item in self.findings if item.assumed)

    def to_dict(self) -> dict[str, object]:
        return {
            "policy_version": self.policy_version,
            "use": self.use.value,
            "effective_action": self.effective_action,
            "findings": [item.to_dict() for item in self.findings],
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> UseDecision:
        value = _require_mapping(value, context="use decision")
        _require_exact_keys(
            value,
            required=("policy_version", "use", "effective_action", "findings"),
            context="use decision",
        )
        if not isinstance(value["findings"], list):
            raise ResultContractError("use decision findings must be a list")
        action = _require_string(value["effective_action"], name="use decision action")
        if action not in {"allow", "withhold", "private_only"}:
            raise ResultContractError("invalid use decision action")
        findings = tuple(SourceUseFinding.from_dict(item) for item in value["findings"])
        source_ids = tuple(item.source_id for item in findings)
        if source_ids != tuple(sorted(set(source_ids))):
            raise ResultContractError("use decision findings must be sorted by unique source")
        return cls(
            _require_string(value["policy_version"], name="use decision policy version"),
            UseCategory(value["use"]), action, findings,
        )


def _sorted_strings(values, name: str) -> tuple[str, ...]:
    if not isinstance(values, (tuple, list)):
        raise ResultContractError(f"license {name} must be an array")
    values = tuple(values)
    for value in values:
        _require_string(value, name=f"license {name} item")
    if values != tuple(sorted(set(values))):
        raise ResultContractError(f"license {name} must be sorted and unique")
    return values


def load_license_rules(path: str | Path) -> LicensePolicy:
    """Load reviewed source rules from an explicit JSON file."""
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ResultContractError(f"cannot load license rules from {path}: {exc}") from exc
    return LicensePolicy.from_dict(document)


def evaluate_use(
    policy: LicensePolicy,
    source_ids,
    use: UseCategory | str,
    *,
    artifact_scope: ArtifactScope | str | None = None,
    transformations=(),
    private: bool = False,
) -> UseDecision:
    """Evaluate one use deterministically; unknown terms are permitted with an assumption."""
    if not isinstance(policy, LicensePolicy):
        raise ResultContractError("policy must be a LicensePolicy")
    try:
        use = UseCategory(use)
        scope = ArtifactScope(artifact_scope) if artifact_scope is not None else None
    except (TypeError, ValueError) as exc:
        raise ResultContractError(f"invalid use category or artifact scope: {exc}") from exc
    if not isinstance(private, bool):
        raise ResultContractError("private must be boolean")
    requested = tuple(source_ids)
    if not requested:
        raise ResultContractError("at least one identified source is required")
    if any(not isinstance(item, str) or not item.strip() for item in requested):
        raise ResultContractError("source ids must be non-empty strings")
    transforms = frozenset(transformations)
    if any(not isinstance(item, str) or not item for item in transforms):
        raise ResultContractError("transformations must be non-empty strings")
    findings = []
    denied = False
    for source_id in sorted(set(requested)):
        if source_id == "unknown-artifact" or source_id.startswith("unknown-"):
            findings.append(SourceUseFinding(
                source_id, (), "unknown_lineage", False, (),
                ("Source identity is missing; resolve lineage and regenerate the bundle.",),
            ))
            denied = True
            continue
        rules = [
            rule for rule in policy.rules
            if rule.source_id == source_id and rule.use is use
            and (not rule.transformations or bool(transforms & set(rule.transformations)))
            and (
                not rule.artifact_scopes
                or (scope is not None and scope.value in rule.artifact_scopes)
            )
        ]
        if not rules:
            findings.append(SourceUseFinding(source_id, (), "unknown", True, (),
                                             ("No applicable reviewed rule; permission assumed.",)))
            continue
        blocked = any(rule.status is RuleStatus.RESTRICTED for rule in rules)
        conditions = [condition for rule in rules if rule.status is RuleStatus.CONDITIONAL
                      for condition in rule.conditions]
        unmet = [condition for condition in conditions if condition.satisfied is not True]
        blocked = blocked or bool(unmet)
        allowed = any(rule.status is RuleStatus.ALLOWED for rule in rules)
        unknown = any(rule.status is RuleStatus.UNKNOWN for rule in rules)
        status = (
            "restricted" if blocked else "allowed" if allowed
            else "conditional_met" if conditions else "unknown"
        )
        obligations = tuple(sorted({condition.description for condition in conditions}))
        reasons = tuple(sorted({
            *(f"Rule {rule.rule_id} is {rule.status.value}." for rule in rules),
            *(f"Condition {condition.condition_id} is not established." for condition in unmet),
        }))
        findings.append(SourceUseFinding(source_id, tuple(rule.rule_id for rule in rules), status,
                                         unknown and not blocked, obligations, reasons))
        denied = denied or blocked
    action = "private_only" if private else "withhold" if denied else "allow"
    return UseDecision(policy.policy_version, use, action, tuple(findings))


def merge_license_policy(
    source_terms: Mapping[str, SourceRedistribution],
    reviewed: LicensePolicy | None,
    use: UseCategory | str,
    artifact_scope: ArtifactScope | str,
    *,
    source_aliases: Mapping[str, Any] | None = None,
) -> LicensePolicy:
    """Merge product declarations with exact-ID reviewed rules.

    Both declarations apply. A reviewed allowed rule does not erase an existing
    restriction; explicit narrow exceptions require a separately reviewed rule
    override contract.
    """
    try:
        use = UseCategory(use)
        scope = ArtifactScope(artifact_scope)
    except (TypeError, ValueError) as exc:
        raise ResultContractError(f"invalid use category or artifact scope: {exc}") from exc
    if reviewed is not None and not isinstance(reviewed, LicensePolicy):
        raise ResultContractError("reviewed must be a LicensePolicy or None")
    aliases = source_aliases or {}
    if not isinstance(aliases, Mapping):
        raise ResultContractError("source_aliases must be a mapping")
    rules = []
    for source_id, terms in sorted(source_terms.items()):
        _require_string(source_id, name="source id")
        if not isinstance(terms, SourceRedistribution):
            raise ResultContractError("source terms must be SourceRedistribution values")
        if scope is ArtifactScope.AGGREGATE or use in {
            UseCategory.TRANSFORMED_OBSERVATIONS,
            UseCategory.AGGREGATES,
            UseCategory.MODEL_OUTPUTS,
            UseCategory.NARRATIVE_FIGURES,
        }:
            status = terms.aggregate
        else:
            status = terms.row_level
        rules.append(LicenseRule(
            f"base:{source_id}:{use.value}", source_id, use, RuleStatus(status.value)
        ))
    if reviewed is not None:
        for source_id in sorted(source_terms):
            source_keys = {source_id, *tuple(aliases.get(source_id, ())) }
            for rule in reviewed.rules:
                if rule.source_id not in source_keys:
                    continue
                rules.append(replace(rule, rule_id=f"{rule.rule_id}@{source_id}",
                                     source_id=source_id))
    return LicensePolicy(reviewed.policy_version if reviewed else "license-policy/1", tuple(rules))


@dataclass(frozen=True)
class RedistributionEvidence:
    """Product-specific review evidence; absence never implies permission."""

    url: str
    reviewed_on: str
    scope: str
    evidence_sha256: str | None = None

    def to_dict(self) -> dict[str, str]:
        result = {"url": self.url, "reviewed_on": self.reviewed_on, "scope": self.scope}
        if self.evidence_sha256 is not None:
            result["evidence_sha256"] = self.evidence_sha256
        return result

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> RedistributionEvidence:
        value = _require_mapping(value, context="redistribution evidence")
        _require_exact_keys(
            value, required=("url", "reviewed_on", "scope"),
            optional=("evidence_sha256",), context="redistribution evidence"
        )
        return cls(
            url=_require_string(value["url"], name="redistribution evidence URL"),
            reviewed_on=_require_string(
                value["reviewed_on"], name="redistribution evidence review date"
            ),
            scope=_require_string(value["scope"], name="redistribution evidence scope"),
            evidence_sha256=value.get("evidence_sha256"),
        )


@dataclass(frozen=True)
class SourceRedistribution:
    """Source terms for row-level and aggregate use."""

    row_level: RedistributionStatus
    aggregate: RedistributionStatus

    def __post_init__(self) -> None:
        for name in ("row_level", "aggregate"):
            try:
                status = RedistributionStatus(getattr(self, name))
            except (TypeError, ValueError) as exc:
                raise ResultContractError(
                    f"invalid source redistribution {name} status: {getattr(self, name)!r}"
                ) from exc
            object.__setattr__(self, name, status)

    def to_dict(self) -> dict[str, str]:
        return {"row_level": self.row_level.value, "aggregate": self.aggregate.value}

    @classmethod
    def from_dict(cls, value: Mapping[str, str]) -> SourceRedistribution:
        value = _require_mapping(value, context="source redistribution")
        if set(value) != {"row_level", "aggregate"}:
            raise ResultContractError(
                "source redistribution requires exactly row_level and aggregate"
            )
        try:
            return cls(
                row_level=RedistributionStatus(value["row_level"]),
                aggregate=RedistributionStatus(value["aggregate"]),
            )
        except (TypeError, ValueError) as exc:
            raise ResultContractError(f"invalid source redistribution status: {exc}") from exc


UNKNOWN_TERMS = SourceRedistribution(RedistributionStatus.UNKNOWN, RedistributionStatus.UNKNOWN)
PUBLIC_DATA_TERMS = SourceRedistribution(RedistributionStatus.ALLOWED, RedistributionStatus.ALLOWED)


@dataclass(frozen=True)
class PermissionSource:
    """Frozen source terms and the evidence/origin that justified them."""

    row_level: RedistributionStatus
    aggregate: RedistributionStatus
    terms_origin: PermissionTermsOrigin
    evidence: tuple[RedistributionEvidence, ...] = ()

    def __post_init__(self) -> None:
        for name in ("row_level", "aggregate"):
            try:
                status = RedistributionStatus(getattr(self, name))
            except (TypeError, ValueError) as exc:
                raise ResultContractError(f"invalid permission source {name} status") from exc
            object.__setattr__(self, name, status)
        try:
            origin = PermissionTermsOrigin(self.terms_origin)
        except (TypeError, ValueError) as exc:
            raise ResultContractError(
                f"invalid permission terms origin: {self.terms_origin!r}"
            ) from exc
        object.__setattr__(self, "terms_origin", origin)
        evidence = tuple(self.evidence)
        if any(not isinstance(item, RedistributionEvidence) for item in evidence):
            raise ResultContractError(
                "permission source evidence must be RedistributionEvidence values"
            )
        for item in evidence:
            _validate_permission_evidence(item)
        if origin is PermissionTermsOrigin.DEFAULT_UNKNOWN and evidence:
            raise ResultContractError("default_unknown permission sources cannot carry evidence")
        object.__setattr__(self, "evidence", evidence)

    @property
    def terms(self) -> SourceRedistribution:
        return SourceRedistribution(self.row_level, self.aggregate)

    def to_dict(self) -> dict[str, object]:
        return {
            "row_level": self.row_level.value,
            "aggregate": self.aggregate.value,
            "terms_origin": self.terms_origin.value,
            "evidence": [item.to_dict() for item in self.evidence],
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> PermissionSource:
        value = _require_mapping(value, context="permission source")
        _require_exact_keys(
            value,
            required=("row_level", "aggregate", "terms_origin", "evidence"),
            context="permission source",
        )
        if not isinstance(value["evidence"], list):
            raise ResultContractError("permission source evidence must be a list")
        try:
            return cls(
                row_level=RedistributionStatus(value["row_level"]),
                aggregate=RedistributionStatus(value["aggregate"]),
                terms_origin=PermissionTermsOrigin(value["terms_origin"]),
                evidence=tuple(
                    RedistributionEvidence.from_dict(item) for item in value["evidence"]
                ),
            )
        except (TypeError, ValueError) as exc:
            raise ResultContractError(f"invalid permission source: {exc}") from exc


@dataclass(frozen=True)
class PermissionArtifact:
    """One policy artifact and the exact source/disposition decision for it."""

    path: str
    scope: ArtifactScope
    sources: tuple[str, ...]
    combined_terms: SourceRedistribution
    strict_disposition: ArtifactDisposition
    written_disposition: ArtifactDisposition
    companions: tuple[str, ...] = ()
    use_decision: UseDecision | None = None
    strict_use_decision: UseDecision | None = None
    transformations: tuple[str, ...] = ()
    additional_use_decisions: tuple[UseDecision, ...] = ()
    strict_additional_use_decisions: tuple[UseDecision, ...] = ()

    def __post_init__(self) -> None:
        _validate_permission_path(self.path)
        try:
            object.__setattr__(self, "scope", ArtifactScope(self.scope))
            object.__setattr__(
                self, "strict_disposition", ArtifactDisposition(self.strict_disposition)
            )
            object.__setattr__(
                self, "written_disposition", ArtifactDisposition(self.written_disposition)
            )
        except (TypeError, ValueError) as exc:
            raise ResultContractError(f"invalid permission artifact enum: {exc}") from exc
        if not isinstance(self.combined_terms, SourceRedistribution):
            raise ResultContractError(
                "permission artifact combined_terms must be SourceRedistribution"
            )
        sources = tuple(self.sources)
        if not sources:
            raise ResultContractError("permission artifact sources must contain at least one id")
        for source_id in sources:
            _require_string(source_id, name="permission artifact source id")
        if sources != tuple(sorted(set(sources))):
            raise ResultContractError("permission artifact sources must be sorted and unique")
        object.__setattr__(self, "sources", sources)
        companions = tuple(self.companions)
        for path in companions:
            _validate_permission_path(path)
        if companions != tuple(sorted(set(companions))) or self.path in companions:
            raise ResultContractError(
                "permission artifact companions must be sorted, unique, and distinct"
            )
        object.__setattr__(self, "companions", companions)
        if self.use_decision is not None and not isinstance(self.use_decision, UseDecision):
            raise ResultContractError("permission artifact use_decision must be a UseDecision")
        if self.strict_use_decision is not None and not isinstance(
            self.strict_use_decision, UseDecision
        ):
            raise ResultContractError(
                "permission artifact strict_use_decision must be a UseDecision"
            )
        object.__setattr__(
            self, "transformations", _sorted_strings(self.transformations, "transformations")
        )
        additional = tuple(self.additional_use_decisions)
        if any(not isinstance(item, UseDecision) for item in additional):
            raise ResultContractError("additional_use_decisions must contain UseDecision values")
        object.__setattr__(self, "additional_use_decisions", additional)
        strict_additional = tuple(self.strict_additional_use_decisions)
        if any(not isinstance(item, UseDecision) for item in strict_additional):
            raise ResultContractError(
                "strict_additional_use_decisions must contain UseDecision values"
            )
        object.__setattr__(self, "strict_additional_use_decisions", strict_additional)

    def to_dict(self) -> dict[str, object]:
        return {
            "path": self.path,
            "scope": self.scope.value,
            "sources": list(self.sources),
            "combined_terms": self.combined_terms.to_dict(),
            "strict_disposition": self.strict_disposition.value,
            "written_disposition": self.written_disposition.value,
            "companions": list(self.companions),
            "use_decision": self.use_decision.to_dict() if self.use_decision else None,
            "strict_use_decision": self.strict_use_decision.to_dict()
            if self.strict_use_decision else None,
            "transformations": list(self.transformations),
            "additional_use_decisions": [item.to_dict() for item in self.additional_use_decisions],
            "strict_additional_use_decisions": [
                item.to_dict() for item in self.strict_additional_use_decisions
            ],
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> PermissionArtifact:
        value = _require_mapping(value, context="permission artifact")
        _require_exact_keys(
            value,
            required=(
                "path", "scope", "sources", "combined_terms", "strict_disposition",
                "written_disposition", "companions",
            ),
            optional=("use_decision", "strict_use_decision", "transformations",
                      "additional_use_decisions", "strict_additional_use_decisions"),
            context="permission artifact",
        )
        if not isinstance(value["sources"], list) or not isinstance(value["companions"], list):
            raise ResultContractError("permission artifact sources and companions must be lists")
        try:
            return cls(
                path=value["path"],
                scope=ArtifactScope(value["scope"]),
                sources=tuple(value["sources"]),
                combined_terms=SourceRedistribution.from_dict(value["combined_terms"]),
                strict_disposition=ArtifactDisposition(value["strict_disposition"]),
                written_disposition=ArtifactDisposition(value["written_disposition"]),
                companions=tuple(value["companions"]),
                use_decision=(UseDecision.from_dict(value["use_decision"])
                              if value.get("use_decision") is not None else None),
                strict_use_decision=(UseDecision.from_dict(value["strict_use_decision"])
                                     if value.get("strict_use_decision") is not None else None),
                transformations=tuple(value.get("transformations", ())),
                additional_use_decisions=tuple(
                    UseDecision.from_dict(item)
                    for item in value.get("additional_use_decisions", [])
                ),
                strict_additional_use_decisions=tuple(
                    UseDecision.from_dict(item)
                    for item in value.get("strict_additional_use_decisions", [])
                ),
            )
        except (TypeError, ValueError) as exc:
            raise ResultContractError(f"invalid permission artifact: {exc}") from exc


@dataclass(frozen=True)
class PermissionRecord:
    """Portable, validated permission evidence for all bundle artifacts."""

    sources: Mapping[str, PermissionSource]
    artifacts: tuple[PermissionArtifact, ...]
    private: bool = False
    allow_unknown_aggregates: bool = False
    small_group_threshold: int = SMALL_GROUP_THRESHOLD
    schema_version: str = "permissions/1"
    license_policy: LicensePolicy | None = None

    def __post_init__(self) -> None:
        if self.schema_version != "permissions/1":
            raise ResultContractError(
                f"unsupported permission schema version: {self.schema_version!r}"
            )
        if not isinstance(self.private, bool) or not isinstance(
            self.allow_unknown_aggregates, bool
        ):
            raise ResultContractError("permission policy overrides must be boolean")
        if self.license_policy is not None and not isinstance(self.license_policy, LicensePolicy):
            raise ResultContractError("permission license_policy must be a LicensePolicy")
        if (
            isinstance(self.small_group_threshold, bool)
            or not isinstance(self.small_group_threshold, int)
            or self.small_group_threshold != SMALL_GROUP_THRESHOLD
        ):
            raise ResultContractError(
                f"small_group_threshold must equal {SMALL_GROUP_THRESHOLD}"
            )
        sources = _require_mapping(self.sources, context="permission sources")
        normalized_sources: dict[str, PermissionSource] = {}
        for source_id, permission in sources.items():
            _require_string(source_id, name="permission source id")
            if not isinstance(permission, PermissionSource):
                raise ResultContractError(
                    "permission sources must contain PermissionSource values"
                )
            if source_id == "unknown-artifact" or source_id.startswith("unknown-"):
                if (
                permission.terms != UNKNOWN_TERMS
                or permission.terms_origin is not PermissionTermsOrigin.DEFAULT_UNKNOWN
                ):
                    raise ResultContractError(
                        f"{source_id!r} cannot establish permission. Resolve its source lineage "
                        "and regenerate the bundle."
                    )
            normalized_sources[source_id] = permission
        artifacts = tuple(self.artifacts)
        if not artifacts:
            raise ResultContractError("permission record requires at least one artifact")
        if any(not isinstance(item, PermissionArtifact) for item in artifacts):
            raise ResultContractError("permission artifacts must contain PermissionArtifact values")
        paths = tuple(item.path for item in artifacts)
        if paths != tuple(sorted(paths)) or len(paths) != len(set(paths)):
            raise ResultContractError("permission artifacts must be sorted by unique primary path")
        lineage_sources = {source_id for item in artifacts for source_id in item.sources}
        if lineage_sources != set(normalized_sources):
            raise ResultContractError(
                "permission source records must exactly cover artifact lineage"
            )
        for artifact in artifacts:
            terms = combine_source_terms(
                {source_id: normalized_sources[source_id].terms for source_id in artifact.sources}
            )
            if artifact.combined_terms != terms:
                raise ResultContractError(
                    "permission artifact combined_terms do not match its sources"
                )
            if artifact.use_decision is None or artifact.strict_use_decision is None:
                strict = artifact_disposition(terms, scope=artifact.scope)
                written = artifact_disposition(
                    terms, scope=artifact.scope, private=self.private,
                    allow_unknown_aggregates=self.allow_unknown_aggregates,
                )
                if artifact.strict_disposition is not strict:
                    raise ResultContractError(
                        "permission artifact strict_disposition does not match policy"
                    )
                if artifact.written_disposition is not written:
                    raise ResultContractError(
                        "permission artifact written_disposition does not match policy"
                    )
            else:
                if self.license_policy is None:
                    raise ResultContractError(
                        "permission use decisions require their frozen license policy"
                    )
                for decision in (artifact.use_decision, artifact.strict_use_decision):
                    if tuple(item.source_id for item in decision.findings) != artifact.sources:
                        raise ResultContractError(
                            "permission use decision sources do not match lineage"
                        )
                for decision in artifact.additional_use_decisions:
                    if tuple(item.source_id for item in decision.findings) != tuple(
                        sorted(item.source_id for item in decision.findings)
                    ):
                        raise ResultContractError(
                            "additional permission decision sources are not ordered"
                        )
                    if not {item.source_id for item in decision.findings} <= set(artifact.sources):
                        raise ResultContractError(
                            "additional permission decision exceeds artifact lineage"
                        )
                for decision in artifact.strict_additional_use_decisions:
                    if tuple(item.source_id for item in decision.findings) != tuple(
                        sorted(item.source_id for item in decision.findings)
                    ):
                        raise ResultContractError(
                            "strict additional decision sources are not ordered"
                        )
                    if not {item.source_id for item in decision.findings} <= set(artifact.sources):
                        raise ResultContractError(
                            "strict additional decision exceeds artifact lineage"
                        )
                expected_strict = (
                    ArtifactDisposition.WITHHELD
                    if artifact.strict_use_decision.effective_action == "withhold"
                    or any(item.effective_action == "withhold"
                           for item in artifact.strict_additional_use_decisions)
                    else ArtifactDisposition.INCLUDED
                )
                if artifact.strict_disposition is not expected_strict:
                    raise ResultContractError(
                        "permission artifact strict_disposition does not match use decision"
                    )
                expected_written = (
                    ArtifactDisposition.WITHHELD
                    if artifact.use_decision.effective_action == "withhold"
                    or any(item.effective_action == "withhold"
                           for item in artifact.additional_use_decisions)
                    else ArtifactDisposition.INCLUDED_PRIVATE
                    if self.private else ArtifactDisposition.INCLUDED
                )
                if artifact.written_disposition is not expected_written:
                    raise ResultContractError(
                        "permission artifact written_disposition does not match use decision"
                    )
                if self.license_policy is not None:
                    recomputed_strict = evaluate_use(
                        self.license_policy, artifact.sources,
                        artifact.strict_use_decision.use, artifact_scope=artifact.scope,
                        transformations=artifact.transformations,
                    )
                    recomputed_written = evaluate_use(
                        self.license_policy, artifact.sources,
                        artifact.use_decision.use, artifact_scope=artifact.scope,
                        transformations=artifact.transformations, private=self.private,
                    )
                    recomputed_additional = tuple(
                        evaluate_use(
                            self.license_policy,
                            tuple(finding.source_id for finding in decision.findings),
                            decision.use, artifact_scope=artifact.scope,
                            private=self.private,
                        )
                        for decision in artifact.additional_use_decisions
                    )
                    recomputed_strict_additional = tuple(
                        evaluate_use(
                            self.license_policy,
                            tuple(finding.source_id for finding in decision.findings),
                            decision.use, artifact_scope=artifact.scope,
                        )
                        for decision in artifact.strict_additional_use_decisions
                    )
                    if (
                        recomputed_strict != artifact.strict_use_decision
                        or recomputed_written != artifact.use_decision
                        or recomputed_additional != artifact.additional_use_decisions
                        or recomputed_strict_additional
                        != artifact.strict_additional_use_decisions
                    ):
                        raise ResultContractError(
                            "permission use decision does not match frozen license policy"
                        )
        object.__setattr__(
            self, "sources", MappingProxyType(dict(sorted(normalized_sources.items())))
        )
        object.__setattr__(self, "artifacts", artifacts)

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "policy": {
                "small_group_threshold": self.small_group_threshold,
                "overrides": {
                    "private": self.private,
                    "allow_unknown_aggregates": self.allow_unknown_aggregates,
                },
            },
            "sources": {source_id: source.to_dict() for source_id, source in self.sources.items()},
            "artifacts": [artifact.to_dict() for artifact in self.artifacts],
            "license_policy": self.license_policy.to_dict() if self.license_policy else None,
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> PermissionRecord:
        value = _require_mapping(value, context="permission record")
        _require_exact_keys(
            value,
            required=("schema_version", "policy", "sources", "artifacts"),
            optional=("license_policy",),
            context="permission record",
        )
        policy = _require_mapping(value["policy"], context="permission policy")
        _require_exact_keys(
            policy,
            required=("small_group_threshold", "overrides"),
            context="permission policy",
        )
        overrides = _require_mapping(policy["overrides"], context="permission overrides")
        _require_exact_keys(
            overrides,
            required=("private", "allow_unknown_aggregates"),
            context="permission overrides",
        )
        sources = _require_mapping(value["sources"], context="permission sources")
        if not isinstance(value["artifacts"], list):
            raise ResultContractError("permission artifacts must be a list")
        return cls(
            schema_version=_require_string(
                value["schema_version"], name="permission schema version"
            ),
            small_group_threshold=policy["small_group_threshold"],
            private=overrides["private"],
            allow_unknown_aggregates=overrides["allow_unknown_aggregates"],
            sources={key: PermissionSource.from_dict(item) for key, item in sources.items()},
            artifacts=tuple(PermissionArtifact.from_dict(item) for item in value["artifacts"]),
            license_policy=(LicensePolicy.from_dict(value["license_policy"])
                            if value.get("license_policy") is not None else None),
        )

    def parents_for_path(self, path: str) -> tuple[PermissionArtifact, ...]:
        """Return every parent whose artifact or companion references ``path``."""
        _validate_permission_path(path)
        return tuple(
            artifact
            for artifact in self.artifacts
            if artifact.path == path or path in artifact.companions
        )


def combine_source_terms(
    sources: Mapping[str, SourceRedistribution],
) -> SourceRedistribution:
    """Combine source terms using the most restrictive status in each scope."""
    sources = _require_mapping(sources, context="source redistribution terms")
    if not sources:
        raise ResultContractError("at least one source term is required")
    for source_id, terms in sources.items():
        _require_string(source_id, name="source id")
        if not isinstance(terms, SourceRedistribution):
            raise ResultContractError("source terms must be SourceRedistribution values")
    return SourceRedistribution(
        row_level=_combine_status(term.row_level for term in sources.values()),
        aggregate=_combine_status(term.aggregate for term in sources.values()),
    )


def _combine_status(statuses) -> RedistributionStatus:
    values = tuple(statuses)
    if RedistributionStatus.RESTRICTED in values:
        return RedistributionStatus.RESTRICTED
    if RedistributionStatus.UNKNOWN in values:
        return RedistributionStatus.UNKNOWN
    return RedistributionStatus.ALLOWED


def _validate_permission_path(path: str) -> None:
    if not isinstance(path, str) or not path:
        raise ResultContractError("permission artifact path must be a non-empty relative string")
    posix_path = PurePosixPath(path)
    windows_path = PureWindowsPath(path)
    if (
        posix_path.is_absolute()
        or windows_path.is_absolute()
        or windows_path.drive
        or posix_path.as_posix() != path
        or "\\" in path
        or not posix_path.parts
        or any(part in {"", ".", ".."} for part in posix_path.parts)
    ):
        raise ResultContractError(
            f"permission artifact path must be normalized and relative: {path!r}"
        )


def _validate_permission_evidence(evidence: RedistributionEvidence) -> None:
    """Require portable web references and canonical ISO review dates."""
    date_value = _require_string(evidence.reviewed_on, name="redistribution evidence review date")
    try:
        parsed_date = date.fromisoformat(date_value)
    except ValueError as exc:
        raise ResultContractError(
            "redistribution evidence review date must be an ISO YYYY-MM-DD date"
        ) from exc
    if parsed_date.isoformat() != date_value:
        raise ResultContractError(
            "redistribution evidence review date must be an ISO YYYY-MM-DD date"
        )
    url = _require_string(evidence.url, name="redistribution evidence URL")
    if any(character.isspace() or ord(character) < 32 for character in url):
        raise ResultContractError("redistribution evidence URL must be a portable HTTP(S) URL")
    try:
        parsed_url = urlsplit(url)
        hostname = parsed_url.hostname
        _ = parsed_url.port
    except ValueError as exc:
        raise ResultContractError(
            "redistribution evidence URL must be a portable HTTP(S) URL"
        ) from exc
    if (
        parsed_url.scheme.lower() not in {"http", "https"}
        or not parsed_url.netloc
        or not hostname
        or parsed_url.username is not None
        or parsed_url.password is not None
        or "@" in parsed_url.netloc
    ):
        raise ResultContractError("redistribution evidence URL must be a portable HTTP(S) URL")
    _require_string(evidence.scope, name="redistribution evidence scope")
    if evidence.evidence_sha256 is not None and (
        not isinstance(evidence.evidence_sha256, str)
        or len(evidence.evidence_sha256) != 64
        or any(character not in "0123456789abcdef" for character in evidence.evidence_sha256)
    ):
        raise ResultContractError("redistribution evidence SHA-256 must be lowercase hex")


def artifact_disposition(
    terms: SourceRedistribution,
    *,
    scope: ArtifactScope,
    allow_unknown_aggregates: bool = False,
    private: bool = False,
) -> ArtifactDisposition:
    """Decide whether an artifact is included, withheld, or private-only."""
    if not isinstance(terms, SourceRedistribution):
        raise ResultContractError("terms must be SourceRedistribution")
    try:
        scope = ArtifactScope(scope)
    except ValueError as exc:
        raise ResultContractError(f"unknown artifact scope: {scope!r}") from exc
    if not isinstance(allow_unknown_aggregates, bool) or not isinstance(private, bool):
        raise ResultContractError("redistribution overrides must be boolean")
    if private:
        return ArtifactDisposition.INCLUDED_PRIVATE
    if scope is ArtifactScope.SAMPLE:
        return ArtifactDisposition.INCLUDED
    status = terms.row_level if scope is ArtifactScope.ROW_LEVEL else terms.aggregate
    # Unknown terms are an explicit assumption recorded in permissions.json;
    # they do not by themselves block an identified source. The legacy flag
    # remains serialized for replay compatibility but no longer changes action.
    if status in {RedistributionStatus.ALLOWED, RedistributionStatus.UNKNOWN}:
        return ArtifactDisposition.INCLUDED
    return ArtifactDisposition.WITHHELD
