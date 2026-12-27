"""Value-free source lineage and conservative artifact distribution planning.

Every renderer uses the same artifact decision, including its companion files.
Unknown columns and missing source declarations retain unknown terms.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from typing import Any

from hhplab.covariates.catalog import COVARIATE_SOURCE_SPECS
from hhplab.registry.source_registry import SourceRegistryEntry
from hhplab.schema.redistribution import (
    SMALL_GROUP_THRESHOLD,
    UNKNOWN_TERMS,
    ArtifactDisposition,
    ArtifactScope,
    LicensePolicy,
    LicenseRule,
    PermissionArtifact,
    PermissionRecord,
    PermissionSource,
    PermissionTermsOrigin,
    RedistributionEvidence,
    RedistributionStatus,
    RuleStatus,
    SourceRedistribution,
    UseCategory,
    UseDecision,
    combine_source_terms,
    evaluate_use,
)
from hhplab.schema.results import ResultContractError
from hhplab.sources.coverage import (
    CORE_SOURCE_COVERAGE_SPECS,
    RESEARCH_OUTPUT_TERMS,
    REVIEWED_RESEARCH_PRODUCTS,
    STUDY_SOURCE_COVERAGE_SPECS,
    VERA_EVIDENCE,
    ZORI_OUTPUT_TERMS,
    ZORI_SOURCE_IDS,
    canonical_source_id,
    source_credit,
    source_id_aliases,
)

# These covariates have an owner-reviewed original-value restriction.
# Keep product identity independent of geography, file name and provider prefix.
RESEARCH_PRODUCTS = {
    name: spec for name, spec in COVARIATE_SOURCE_SPECS.items()
    if name in REVIEWED_RESEARCH_PRODUCTS
}
RESEARCH_IDS = {
    alias: name for name, spec in RESEARCH_PRODUCTS.items()
    for alias in (name, f"{spec.provider}/{spec.product}")
}
RESEARCH_MEASURES = {
    measure: name for name, spec in RESEARCH_PRODUCTS.items()
    for measure in spec.measure_columns
}
RESEARCH_EVIDENCE = {
    alias: RESEARCH_PRODUCTS[name].redistribution_evidence
    for alias, name in RESEARCH_IDS.items()
}
# The raw registry predates the separate jail and prison covariate identities.
RESEARCH_EVIDENCE["vera"] = (VERA_EVIDENCE,)
RESEARCH_IDS.update(dict.fromkeys(ZORI_SOURCE_IDS, "zori"))
RESEARCH_MEASURES.update(dict.fromkeys(("zori", "zori_coc"), "zori"))
RESEARCH_EVIDENCE.update(dict.fromkeys(
    ZORI_SOURCE_IDS, CORE_SOURCE_COVERAGE_SPECS["zori"].redistribution_evidence
))


def _owner_terms(source_id: str) -> SourceRedistribution:
    return ZORI_OUTPUT_TERMS if source_id in ZORI_SOURCE_IDS else RESEARCH_OUTPUT_TERMS


def mpi_count_fields(columns: Iterable[str]) -> dict[str, str]:
    """Link diagnostics only to a corresponding MPI value in the same table."""
    names = set(columns)
    return {
        name: f"{name}_source_count" for name in names
        if RESEARCH_MEASURES.get(name) == "mpi_unauthorized_immigrants"
        and f"{name}_source_count" in names
    }

SOURCE_TERMS_WITHHELD_CODE = "source_terms_withheld"
SOURCE_TERMS_WITHHELD_MESSAGE = "Source redistribution terms do not permit this artifact."
_METADATA_ONLY_PATHS = frozenset({
    "recipe/original.yaml", "recipe/resolved.json", "recipe/execution.json",
    "recipe/lock.json", "measures.json", "annotations.json", "permissions.json",
    "manifest.json", "manifest.sha256", "withheld.json",
    "environment/summary.json",
})


def validate_row_lineage(
    permissions: PermissionRecord, resolved: Mapping[str, Any], measures: Mapping[str, Any]
) -> None:
    """Check frozen row permissions against the plan and column-level source records."""
    rows = [
        item for item in permissions.artifacts
        if item.path.startswith(("samples/", "derived/"))
    ]
    if not rows:
        return
    try:
        plan = resolved["plan"]
        columns: dict[str, dict[str, tuple[str, ...]]] = {}
        for entry in measures["panels"]["measures"]:
            panel = columns.setdefault(entry["panel"], {})
            name = entry["column"]
            sources = entry["source_lineage"]
            if name in panel or not isinstance(sources, list):
                raise ResultContractError(f"invalid or duplicate column lineage for {name!r}")
            panel[name] = tuple(sources)

        expected: dict[str, tuple[str, ...]] = {}
        expected_transformations: dict[str, tuple[str, ...]] = {}
        for analysis in plan.get("analyses", []):
            key = analysis["result_key"]
            base = analysis.get("base_membership_key")
            path = f"samples/{key}.parquet"
            if path in expected:
                raise ResultContractError(f"duplicate sample plan for {path}")
            inherited = set(expected.get(f"samples/{base}.parquet", ())) if base else set()
            for parent in analysis.get("effective_spec", {}).get("sample_from", ()):
                inherited.update(expected[f"samples/{parent}.parquet"])
            expected[path] = sample_lineage_sources(
                columns.get(analysis["panel_name"], {}),
                (*analysis["required_columns"], *analysis.get("predicate_columns", ())),
                geo_key=analysis["geo_key"],
                time_key=analysis["time_key"],
                base_membership_sources=inherited,
            )
        for binding in plan.get("panels", []):
            name = binding["name"]
            derived = [
                spec["id"] for spec in resolved.get("recipe", {}).get("derive", [])
                if not spec.get("panels") or name in spec["panels"]
            ]
            if derived:
                specs = [
                    spec for spec in resolved.get("recipe", {}).get("derive", [])
                    if spec.get("id") in derived
                ]
                panel_path = f"panels/{name}.parquet"
                panel_permissions = permissions.parents_for_path(panel_path)
                released_panel_columns = (
                    tuple(columns.get(name, {}))
                    if any(item.written_disposition is not ArtifactDisposition.WITHHELD
                           for item in panel_permissions)
                    else ()
                )
                expected_transformations[f"derived/{name}.parquet"] = derivation_disclosures(
                    specs, columns.get(name, {}),
                    released_columns=(*derived, *released_panel_columns),
                )
                # Legacy projections already undergo the original-value check.
                # Require the reconstruction tags if marked as transformed.
                if all("op" not in spec for spec in specs):
                    for parent in permissions.parents_for_path(f"derived/{name}.parquet"):
                        if (not parent.transformations and parent.strict_use_decision
                                and parent.strict_use_decision.use
                                is UseCategory.ORIGINAL_REDISTRIBUTION):
                            expected_transformations[parent.path] = ()
                expected[f"derived/{name}.parquet"] = union_lineage(
                    [binding["geo_key"], binding["time_key"], *derived], columns.get(name, {})
                )
    except (AttributeError, KeyError, TypeError) as exc:
        raise ResultContractError(
            "Missing or invalid row lineage metadata. Regenerate the bundle."
        ) from exc
    for item in rows:
        if item.sources != expected.get(item.path):
            raise ResultContractError(
                f"{item.path} sources differ from recorded measure lineage. "
                "Review input sources and regenerate the bundle."
            )
        if (item.path in expected_transformations
                and item.transformations != expected_transformations[item.path]):
            raise ResultContractError(
                f"{item.path} disclosure transformations differ from the frozen recipe. "
                "Regenerate the bundle."
            )


def declared_source_terms(
    source_ids: Iterable[str], registry_entries: Mapping[str, SourceRegistryEntry] | None = None
) -> dict[str, SourceRedistribution]:
    """Load exact product declarations; explicit ingestion terms take precedence.

    No provider prefix or URL matching broadens a declaration to other products.
    Missing registry terms do not override a reviewed product declaration.
    """
    entries = registry_entries or {}
    return {
        source_id: _resolve_source_declaration(source_id, entries)[0]
        for source_id in source_ids
    }


def _resolve_source_declaration(
    source_id: str,
    registry_entries: Mapping[str, SourceRegistryEntry],
    *,
    include_evidence: bool = False,
) -> tuple[SourceRedistribution, PermissionTermsOrigin, tuple[Any, ...]]:
    """Select the single shared registry/catalog/default declaration branch."""
    entry = registry_entries.get(source_id)
    if source_id in RESEARCH_EVIDENCE:
        terms = _owner_terms(source_id)
        evidence = RESEARCH_EVIDENCE[source_id] if include_evidence else ()
        if entry is not None and "redistribution" in entry.metadata:
            terms = combine_source_terms({"owner": terms, "registry": entry.redistribution})
            if include_evidence:
                evidence += tuple(entry.redistribution_evidence)
        return terms, PermissionTermsOrigin.CATALOG, evidence
    if entry is not None and "redistribution" in entry.metadata:
        evidence = tuple(entry.redistribution_evidence) if include_evidence else ()
        return entry.redistribution, PermissionTermsOrigin.REGISTRY, evidence

    canonical_id = canonical_source_id(source_id)
    spec = (
        CORE_SOURCE_COVERAGE_SPECS.get(canonical_id)
        or STUDY_SOURCE_COVERAGE_SPECS.get(canonical_id)
        or COVARIATE_SOURCE_SPECS.get(canonical_id)
    )
    if spec is not None:
        evidence = tuple(spec.redistribution_evidence) if include_evidence else ()
        return spec.redistribution, PermissionTermsOrigin.CATALOG, evidence

    candidates = [
        item
        for item in (
            *CORE_SOURCE_COVERAGE_SPECS.values(),
            *STUDY_SOURCE_COVERAGE_SPECS.values(),
            *COVARIATE_SOURCE_SPECS.values(),
        )
        if canonical_id == f"{item.provider}/{item.product}"
    ]
    if candidates:
        terms = combine_source_terms(
            {str(index): item.redistribution for index, item in enumerate(candidates)}
        )
        evidence = (
            tuple(
                evidence
                for item in candidates
                for evidence in item.redistribution_evidence
            )
            if include_evidence
            else ()
        )
        return terms, PermissionTermsOrigin.CATALOG, evidence
    return UNKNOWN_TERMS, PermissionTermsOrigin.DEFAULT_UNKNOWN, ()


def resolve_permission_sources(
    source_ids: Iterable[str],
    registry_entries: Mapping[str, SourceRegistryEntry] | None = None,
    direct_terms: Mapping[str, SourceRedistribution] | None = None,
) -> dict[str, PermissionSource]:
    """Resolve terms and evidence for an exact set of source identities.

    Bare direct terms retain their values for the written-disposition record,
    but have default-unknown provenance and no evidence. They therefore never
    establish publication permission by themselves.
    """
    entries = registry_entries or {}
    direct = direct_terms or {}
    resolved: dict[str, PermissionSource] = {}
    requested = tuple(source_ids)
    for source_id in requested:
        if not isinstance(source_id, str) or not source_id.strip():
            raise ResultContractError("source ids must be non-empty strings")
    for source_id in sorted(set(requested)):
        if source_id in direct:
            terms = direct[source_id]
            if not isinstance(terms, SourceRedistribution):
                raise ResultContractError("direct source terms must be SourceRedistribution values")
            if source_id in RESEARCH_EVIDENCE:
                owner, origin, evidence = _resolve_source_declaration(
                    source_id, entries, include_evidence=True
                )
                resolved[source_id] = _permission_source(
                    combine_source_terms({"owner": owner, "direct": terms}),
                    origin, tuple(dict.fromkeys(_evidence_records(evidence))),
                )
                continue
            resolved[source_id] = _permission_source(
                terms, PermissionTermsOrigin.DEFAULT_UNKNOWN, ()
            )
            continue

        terms, origin, evidence = _resolve_source_declaration(
            source_id, entries, include_evidence=True
        )
        resolved[source_id] = _permission_source(
            terms, origin, tuple(dict.fromkeys(_evidence_records(evidence)))
        )
    return resolved


def permission_record(
    artifacts: Iterable[ArtifactLineage],
    source_permissions: Mapping[str, PermissionSource],
    *,
    private: bool = False,
    allow_unknown_aggregates: bool = False,
    fallback_terms: Mapping[str, SourceRedistribution] | None = None,
    license_policy: LicensePolicy | None = None,
) -> PermissionRecord:
    """Freeze source terms, evidence and both distribution decisions."""
    source_map = dict(source_permissions)
    fallback = fallback_terms or {}
    policy_artifacts: list[PermissionArtifact] = []
    used_sources: set[str] = set()
    frozen_rules = {}
    for artifact in artifacts:
        if not isinstance(artifact, ArtifactLineage):
            raise ResultContractError("permission record artifacts must be ArtifactLineage values")
        sources = tuple(sorted(set(artifact.sources))) or (
            ("bundle-metadata",)
            if artifact.path in _METADATA_ONLY_PATHS or artifact.path == "results/results.json"
            else ("unknown-artifact",)
        )
        used_sources.update(sources)
        for source_id in sources:
            if source_id in RESEARCH_EVIDENCE:
                submitted = source_map.get(source_id)
                current = resolve_permission_sources([source_id])[source_id]
                source_map[source_id] = _permission_source(
                    combine_source_terms({
                        "owner": current.terms,
                        "submitted": submitted.terms if submitted else fallback.get(
                            source_id, current.terms
                        ),
                    }),
                    PermissionTermsOrigin.CATALOG,
                    tuple(dict.fromkeys(
                        current.evidence + (submitted.evidence if submitted else ())
                    )),
                )
            if source_id == "bundle-metadata" and source_id not in source_map:
                source_map[source_id] = PermissionSource(
                    RedistributionStatus.ALLOWED, RedistributionStatus.ALLOWED,
                    PermissionTermsOrigin.CATALOG, (),
                )
            if source_id not in source_map:
                terms = fallback.get(source_id, UNKNOWN_TERMS)
                if not isinstance(terms, SourceRedistribution):
                    raise ResultContractError(
                        "fallback source terms must be SourceRedistribution values"
                    )
                source_map[source_id] = _permission_source(
                    terms, PermissionTermsOrigin.DEFAULT_UNKNOWN, ()
                )
        combined = combine_source_terms(
            {source_id: source_map[source_id].terms for source_id in sources}
        )
        use = _artifact_use(artifact)
        policy = _merged_policy(source_map, sources, use, artifact.scope, license_policy)
        additional_uses = _artifact_additional_uses(artifact)
        if additional_uses:
            added_rules = tuple(
                rule
                for secondary_use in additional_uses
                for rule in _policy_from_sources(
                    source_map, sources, secondary_use, artifact.scope
                ).rules
            )
            policy = LicensePolicy(policy.policy_version, (*policy.rules, *added_rules))
        reconstructable = tuple(sorted({
            tag.removeprefix("reconstructable:")
            for tag in artifact.transformations
            if tag.startswith("reconstructable:")
        } & set(sources)))
        if reconstructable:
            raw_policy = _policy_from_sources(
                source_map, reconstructable, UseCategory.ORIGINAL_REDISTRIBUTION,
                ArtifactScope.ROW_LEVEL,
            )
            policy = LicensePolicy(policy.policy_version, (*policy.rules, *raw_policy.rules))
        for rule in policy.rules:
            existing = frozen_rules.get(rule.rule_id)
            if existing is not None and existing != rule:
                raise ResultContractError(f"conflicting frozen license rule id {rule.rule_id!r}")
            frozen_rules[rule.rule_id] = rule
        strict_decision = evaluate_use(
            policy, sources, use, artifact_scope=artifact.scope,
            transformations=artifact.transformations,
        )
        written_decision = evaluate_use(
            policy, sources, use, artifact_scope=artifact.scope,
            transformations=artifact.transformations, private=private,
        )
        strict_additional = tuple(
            evaluate_use(policy, sources, secondary_use, artifact_scope=artifact.scope)
            for secondary_use in additional_uses
        )
        written_additional = tuple(
            evaluate_use(policy, sources, secondary_use, artifact_scope=artifact.scope,
                         private=private)
            for secondary_use in additional_uses
        )
        if reconstructable:
            strict_additional += (evaluate_use(
                policy, reconstructable, UseCategory.ORIGINAL_REDISTRIBUTION,
                artifact_scope=ArtifactScope.ROW_LEVEL,
            ),)
            written_additional += (evaluate_use(
                policy, reconstructable, UseCategory.ORIGINAL_REDISTRIBUTION,
                artifact_scope=ArtifactScope.ROW_LEVEL, private=private,
            ),)
        policy_artifacts.append(
            PermissionArtifact(
                path=artifact.path,
                scope=artifact.scope,
                sources=sources,
                combined_terms=combined,
                strict_disposition=(ArtifactDisposition.WITHHELD
                                    if strict_decision.effective_action == "withhold"
                                    or any(
                                        item.effective_action == "withhold"
                                        for item in strict_additional
                                    )
                                    else ArtifactDisposition.INCLUDED),
                written_disposition=(ArtifactDisposition.WITHHELD
                                     if written_decision.effective_action == "withhold"
                                     or any(
                                         item.effective_action == "withhold"
                                         for item in written_additional
                                     )
                                     else ArtifactDisposition.INCLUDED_PRIVATE
                                     if private else ArtifactDisposition.INCLUDED),
                companions=tuple(sorted(set(artifact.companions))),
                use_decision=written_decision,
                strict_use_decision=strict_decision,
                transformations=tuple(sorted(set(artifact.transformations))),
                additional_use_decisions=written_additional,
                strict_additional_use_decisions=strict_additional,
            )
        )
    exact_sources = {source_id: source_map[source_id] for source_id in sorted(used_sources)}
    return PermissionRecord(
        sources=exact_sources,
        artifacts=tuple(sorted(policy_artifacts, key=lambda item: item.path)),
        private=private,
        allow_unknown_aggregates=allow_unknown_aggregates,
        license_policy=LicensePolicy(
            license_policy.policy_version if license_policy else "license-policy/1",
            tuple(frozen_rules.values()),
        ),
    )


def _artifact_use(artifact: ArtifactLineage) -> UseCategory:
    if artifact.use_category is not None:
        try:
            return UseCategory(artifact.use_category)
        except (TypeError, ValueError) as exc:
            raise ResultContractError(f"invalid artifact use category: {exc}") from exc
    if artifact.scope is ArtifactScope.SAMPLE or artifact.path.startswith("samples/"):
        return UseCategory.SAMPLE_MEMBERSHIP
    if artifact.transformations:
        return UseCategory.TRANSFORMED_OBSERVATIONS
    if artifact.path.startswith(("figures/", "report/")):
        return UseCategory.NARRATIVE_FIGURES
    if artifact.path in {"findings.json", "README.md"}:
        return UseCategory.NARRATIVE_FIGURES
    filename = artifact.path.rsplit("/", 1)[-1]
    if artifact.path == "results/results.json":
        return UseCategory.AGGREGATES
    if artifact.path.startswith("results/") and filename.startswith(
        ("regression_estimates", "regression_fit", "bootstrap", "model_", "research")
    ):
        return UseCategory.MODEL_OUTPUTS
    if artifact.path.startswith("tables/") and filename.startswith(
        ("coefficients", "fit.html", "fit.csv")
    ):
        return UseCategory.MODEL_OUTPUTS
    if artifact.scope is ArtifactScope.AGGREGATE:
        return UseCategory.AGGREGATES
    return UseCategory.ORIGINAL_REDISTRIBUTION


def _artifact_additional_uses(artifact: ArtifactLineage) -> tuple[UseCategory, ...]:
    primary = _artifact_use(artifact)
    values = [UseCategory(value) for value in artifact.additional_uses]
    # A model or report filename cannot override a row disclosure identified
    # during analysis. Freeze the additional veto for downstream verification.
    if (
        artifact.scope is ArtifactScope.ROW_LEVEL
        and primary in {UseCategory.MODEL_OUTPUTS, UseCategory.NARRATIVE_FIGURES,
                        UseCategory.AGGREGATES}
        and ZORI_SOURCE_IDS.intersection(artifact.sources)
    ):
        values.append(UseCategory.ORIGINAL_REDISTRIBUTION)
    if artifact.path.startswith(("figures/", "report/")) or artifact.path in {
        "findings.json", "README.md",
    }:
        values.append(UseCategory.MODEL_OUTPUTS)
    return tuple(sorted(set(values) - {primary}, key=lambda item: item.value))


def _policy_from_sources(
    source_map: Mapping[str, PermissionSource], sources: tuple[str, ...],
    use: UseCategory, scope: ArtifactScope,
) -> LicensePolicy:
    rules = []
    for source_id in sources:
        source = source_map[source_id]
        status = _use_status(source_id, source.terms, use)
        credit = (
            source_credit(source_id, catalog=COVARIATE_SOURCE_SPECS)
            if source_id in RESEARCH_EVIDENCE else None
        )
        rules.append(LicenseRule(
            rule_id=f"legacy:{source_id}:{use.value}", source_id=source_id,
            use=use, status=RuleStatus(status.value), evidence=source.evidence,
            attribution=credit,
        ))
    return LicensePolicy("license-policy/1", tuple(rules))


def _use_status(
    source_id: str, terms: SourceRedistribution, use: UseCategory,
) -> RedistributionStatus:
    if use is UseCategory.TRANSFORMED_OBSERVATIONS and source_id in ZORI_SOURCE_IDS:
        return terms.row_level
    if use in {
        UseCategory.TRANSFORMED_OBSERVATIONS, UseCategory.AGGREGATES,
        UseCategory.MODEL_OUTPUTS, UseCategory.NARRATIVE_FIGURES,
    }:
        return terms.aggregate
    return terms.row_level


def _policy_from_terms(
    source_terms: Mapping[str, SourceRedistribution], sources: tuple[str, ...],
    use: UseCategory, scope: ArtifactScope,
) -> LicensePolicy:
    rules = []
    for source_id in sources:
        terms = source_terms.get(source_id, UNKNOWN_TERMS)
        if source_id in RESEARCH_EVIDENCE:
            terms = combine_source_terms({"owner": _owner_terms(source_id), "submitted": terms})
        status = _use_status(source_id, terms, use)
        rules.append(LicenseRule(
            f"base:{source_id}:{use.value}", source_id, use, RuleStatus(status.value)
        ))
    return LicensePolicy("license-policy/1", tuple(rules))


def _merged_policy(
    source_map: Mapping[str, PermissionSource], sources: tuple[str, ...],
    use: UseCategory, scope: ArtifactScope, reviewed: LicensePolicy | None,
) -> LicensePolicy:
    """Keep catalog/registry restrictions when a caller supplies scoped rules."""
    base = _policy_from_sources(source_map, sources, use, scope)
    if reviewed is None:
        return base
    return LicensePolicy(
        reviewed.policy_version,
        (*base.rules, *policy_rules_for_sources(reviewed, sources)),
    )


def policy_rules_for_sources(
    reviewed: LicensePolicy, source_ids: Iterable[str]
) -> tuple[LicenseRule, ...]:
    """Apply exact canonical IDs and exact catalog provider/product aliases."""
    if not isinstance(reviewed, LicensePolicy):
        raise ResultContractError("reviewed must be a LicensePolicy")
    result = []
    for source_id in sorted(set(source_ids)):
        aliases = _source_id_aliases(source_id)
        for rule in reviewed.rules:
            if rule.source_id not in aliases:
                continue
            result.append(replace(
                rule, rule_id=f"{rule.rule_id}@{source_id}", source_id=source_id
            ))
    return tuple(result)


def _source_id_aliases(source_id: str) -> set[str]:
    canonical = canonical_source_id(source_id)
    aliases = set(source_id_aliases(source_id))
    catalogs = (*CORE_SOURCE_COVERAGE_SPECS.values(), *STUDY_SOURCE_COVERAGE_SPECS.values(),
                *COVARIATE_SOURCE_SPECS.values())
    for spec in catalogs:
        product_id = f"{spec.provider}/{spec.product}"
        if canonical == spec.source_id or canonical == product_id:
            aliases.update((spec.source_id, product_id))
    return aliases


def _permission_source(
    terms: SourceRedistribution,
    origin: PermissionTermsOrigin,
    evidence: tuple[RedistributionEvidence, ...],
) -> PermissionSource:
    if not isinstance(terms, SourceRedistribution):
        raise ResultContractError("resolved terms must be SourceRedistribution values")
    return PermissionSource(terms.row_level, terms.aggregate, origin, evidence)


def _evidence_records(values: Iterable[Any]) -> tuple[RedistributionEvidence, ...]:
    evidence: list[RedistributionEvidence] = []
    for value in values:
        if isinstance(value, RedistributionEvidence):
            evidence.append(value)
        elif isinstance(value, Mapping):
            evidence.append(RedistributionEvidence.from_dict(value))
        else:
            raise ResultContractError("source redistribution evidence has an invalid shape")
    return tuple(evidence)


def union_lineage(columns: Iterable[str], lineage: Mapping[str, Iterable[str]]) -> tuple[str, ...]:
    """Resolve an ordered column dependency set into stable source identities."""
    sources: set[str] = set()
    for column in columns:
        values = tuple(lineage.get(column, ()))
        if not values:
            values = (f"unknown-column:{column}",)
        if any(not isinstance(value, str) or not value for value in values):
            raise ResultContractError(f"invalid source lineage for {column!r}")
        sources.update(values)
    return tuple(sorted(sources))


def sample_lineage_sources(
    column_lineage: Mapping[str, Iterable[str]],
    required_columns: Iterable[str],
    *,
    geo_key: str,
    time_key: str,
    base_membership_sources: Iterable[str] = (),
) -> tuple[str, ...]:
    """Return source coverage for a persisted analysis membership sample.

    Membership depends on sample predicates and required analysis values, and
    on geography/time identities used to emit rows and drop singletons. The
    caller supplies the planner's required-column set; undeclared columns keep
    the ``unknown-column`` sentinel from :func:`union_lineage`.
    """
    if not isinstance(geo_key, str) or not geo_key:
        raise ResultContractError("sample geography key must be a non-empty string")
    if not isinstance(time_key, str) or not time_key:
        raise ResultContractError("sample time key must be a non-empty string")
    columns = tuple(dict.fromkeys((*required_columns, geo_key, time_key)))
    return tuple(sorted(set(union_lineage(columns, column_lineage)) | set(base_membership_sources)))


def derive_lineage(
    lineage: Mapping[str, Iterable[str]], definitions: Mapping[str, Iterable[str]]
) -> dict[str, tuple[str, ...]]:
    """Propagate unions through a derivation graph, rejecting cycles/collisions."""
    resolved = {name: tuple(sorted(set(sources))) for name, sources in lineage.items()}
    pending = {name: tuple(inputs) for name, inputs in definitions.items()}
    if set(resolved) & set(pending):
        raise ResultContractError("derived lineage names collide with input columns")
    while pending:
        ready = [name for name, inputs in pending.items() if not set(inputs) & pending.keys()]
        if not ready:
            raise ResultContractError("derived lineage contains a dependency cycle")
        for name in ready:
            inputs = pending.pop(name)
            resolved[name] = union_lineage(inputs, resolved) or (f"unknown-column:{name}",)
    return resolved


def descriptive_scope(statistic: str, group_rows: int) -> ArtifactScope:
    """Small-group extrema and quantiles are row-level disclosures."""
    if isinstance(group_rows, bool) or not isinstance(group_rows, int) or group_rows < 0:
        raise ResultContractError("group_rows must be a nonnegative integer")
    sensitive = statistic in {
        "min",
        "max",
        "median",
        "p10",
        "p25",
        "p75",
        "p90",
        "quantile",
        "percentile",
    }
    sensitive = sensitive or statistic.startswith(("quantile_", "percentile_"))
    return (
        ArtifactScope.ROW_LEVEL
        if sensitive and group_rows < SMALL_GROUP_THRESHOLD
        else ArtifactScope.AGGREGATE
    )


@dataclass(frozen=True)
class ArtifactLineage:
    """Metadata shared by panel, fit, table, finding and report artifacts."""

    path: str
    sources: tuple[str, ...]
    scope: ArtifactScope
    replay_dependencies: tuple[str, ...] = ()
    companions: tuple[str, ...] = ()
    transformations: tuple[str, ...] = ()
    use_category: UseCategory | None = None
    additional_uses: tuple[UseCategory, ...] = ()


def distribution_plan(
    artifacts: Iterable[ArtifactLineage],
    source_terms: Mapping[str, SourceRedistribution],
    *,
    private: bool = False,
    allow_unknown_aggregates: bool = False,
    license_policy: LicensePolicy | None = None,
) -> dict[str, object]:
    """Return only paths and metadata, never source values or rendered content.

    A companion cannot evade its parent's decision. Shared companions receive
    the most conservative decision across all their parents.
    """
    included: set[str] = set()
    withheld: dict[str, dict[str, object]] = {}
    decisions: dict[str, str] = {}
    for artifact in artifacts:
        sources = tuple(sorted(set(artifact.sources)) or (
            ("bundle-metadata",)
            if artifact.path in _METADATA_ONLY_PATHS or artifact.path == "results/results.json"
            else ("unknown-artifact",)
        ))
        if artifact.path in _METADATA_ONLY_PATHS or (
            artifact.path == "results/results.json" and not artifact.sources
        ):
            disposition = (
                ArtifactDisposition.INCLUDED_PRIVATE
                if private else ArtifactDisposition.INCLUDED
            )
        elif any(
            source == "unknown-artifact" or source.startswith("unknown-")
            for source in sources
        ):
            disposition = (
                ArtifactDisposition.INCLUDED_PRIVATE if private
                else ArtifactDisposition.WITHHELD
            )
        else:
            use = _artifact_use(artifact)
            base_policy = LicensePolicy("license-policy/1", tuple(
                rule for category in (use, *_artifact_additional_uses(artifact))
                for rule in _policy_from_terms(
                    source_terms, sources, category, artifact.scope
                ).rules
            ))
            effective_policy = LicensePolicy(
                license_policy.policy_version,
                (*base_policy.rules, *policy_rules_for_sources(license_policy, sources)),
            ) if license_policy is not None else base_policy
            decision = evaluate_use(
                effective_policy, sources, use, artifact_scope=artifact.scope,
                transformations=artifact.transformations, private=private,
            )
            if any(
                evaluate_use(
                    effective_policy, sources, secondary_use,
                    artifact_scope=artifact.scope, private=private,
                ).effective_action == "withhold"
                for secondary_use in _artifact_additional_uses(artifact)
            ):
                decision = UseDecision(
                    decision.policy_version, decision.use, "withhold", decision.findings
                )
            reconstructable = tuple(sorted({
                tag.removeprefix("reconstructable:") for tag in artifact.transformations
                if tag.startswith("reconstructable:")
            } & set(sources)))
            if reconstructable and evaluate_use(
                LicensePolicy(effective_policy.policy_version, (
                    *_policy_from_terms(
                        source_terms, reconstructable, UseCategory.ORIGINAL_REDISTRIBUTION,
                        ArtifactScope.ROW_LEVEL,
                    ).rules,
                    *(policy_rules_for_sources(license_policy, reconstructable)
                      if license_policy is not None else ()),
                )), reconstructable, UseCategory.ORIGINAL_REDISTRIBUTION,
                artifact_scope=ArtifactScope.ROW_LEVEL, private=private,
            ).effective_action == "withhold":
                decision = UseDecision(
                    decision.policy_version, decision.use, "withhold", decision.findings
                )
            disposition = (
                ArtifactDisposition.WITHHELD if decision.effective_action == "withhold"
                else ArtifactDisposition.INCLUDED_PRIVATE if private
                else ArtifactDisposition.INCLUDED
            )
        for path in (artifact.path, *artifact.companions):
            if not path or path.startswith("/") or ".." in path.split("/"):
                raise ResultContractError(f"artifact path must be relative and contained: {path!r}")
            if disposition is ArtifactDisposition.WITHHELD:
                record = withheld.setdefault(
                    path,
                    {
                        "path": path,
                        "sources": [],
                        "replay_dependencies": [],
                        "reason": SOURCE_TERMS_WITHHELD_CODE,
                        "message": SOURCE_TERMS_WITHHELD_MESSAGE,
                        "rebuild": (
                            "Restore authorized source inputs and replay the recipe locally."
                        ),
                    },
                )
                record["sources"] = sorted(set(record["sources"]) | set(sources))
                record["replay_dependencies"] = sorted(
                    set(record["replay_dependencies"]) | set(artifact.replay_dependencies)
                )
                decisions[path] = disposition.value
            elif path not in withheld:
                included.add(path)
                decisions[path] = disposition.value
    return {
        "private": private,
        "included": sorted(included - withheld.keys()),
        "withheld": [withheld[path] for path in sorted(withheld)],
        "decisions": dict(sorted(decisions.items())),
    }


def derivation_disclosures(
    specs: Iterable[Mapping[str, Any]],
    columns: Mapping[str, Iterable[str]],
    released_columns: Iterable[str],
) -> tuple[str, ...]:
    """Describe observable operations for a panel's jointly released derived columns.

    Flag potential recovery on any nondegenerate row. A ratio alone is not
    invertible, but a released denominator, even via another derived column,
    reveals the numerator. The output contains no observations. This checks
    known recipe operations, not arbitrary external auxiliary data.
    """
    operations: set[str] = set()
    visible = set(released_columns)
    equations: list[set[str]] = []
    pairs: dict[frozenset[str], set[str]] = {}
    for spec in specs:
        if "op" not in spec and "expression" in spec:
            # Pre-operation bundles used a direct projection. Keep original
            # row permissions for it. Never evaluate an expression string.
            if not isinstance(spec["expression"], str) or not spec["expression"].isidentifier():
                raise ResultContractError("unclassified expression requires a typed derivation")
            equations.append({spec["expression"]})
            continue
        if "id" in spec:
            visible.add(spec["id"])
        op = spec["op"]
        operations.add(op)
        if op in {"lag", "log"}:
            equations.append({spec["of"]})
        elif op in {"indicator", "growth", "diff"}:
            # A threshold or a time change does not alone reveal its level.
            continue
        elif op in {"sum", "product", "difference", "ratio", "share", "per_capita"}:
            if op == "ratio":
                inputs = {spec["num"], spec["den"]}
            elif op in {"share", "per_capita"}:
                inputs = {spec["of"], spec["total" if op == "share" else "pop"]}
            else:
                inputs = set(spec["of"])
            equations.append(inputs)
            if len(inputs) == 2:
                pairs.setdefault(frozenset(inputs), set()).add(op)
        else:
            raise ResultContractError(f"unclassified derivation operation: {op!r}")

    # Two independent equations can reveal both values without a separately
    # released column. Treat even a finite set of possible raw pairs as a risk.
    for inputs, kinds in pairs.items():
        families = {"ratio" if k in {"share", "per_capita"} else k for k in kinds}
        if len(families) > 1:
            visible.update(inputs)
    while True:
        before = len(visible)
        for inputs in equations:
            if len(inputs - visible) <= 1:
                visible.update(inputs)
        if len(visible) == before:
            break
    for inputs in equations:
        if inputs <= visible:
            for name in inputs:
                operations.update(f"reconstructable:{s}" for s in columns.get(name, ()))
    return tuple(sorted(operations))
