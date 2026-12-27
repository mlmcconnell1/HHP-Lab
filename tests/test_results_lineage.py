"""Redistribution truth table: restricted always withheld; unknown aggregate
requires override; unknown rows stay withheld; private includes everything.
Samples contain keys/reasons only and remain allowed.
"""

from datetime import UTC, datetime
from random import Random

import pytest

from hhplab.covariates.catalog import BLS_DATA_EVIDENCE, COVARIATE_SOURCE_SPECS
from hhplab.registry.source_registry import SourceRegistryEntry, register_source
from hhplab.results.lineage import (
    ArtifactLineage,
    declared_source_terms,
    derive_lineage,
    descriptive_scope,
    distribution_plan,
    permission_record,
    policy_rules_for_sources,
    resolve_permission_sources,
    sample_lineage_sources,
    union_lineage,
)
from hhplab.schema.redistribution import (
    PUBLIC_DATA_TERMS,
    SMALL_GROUP_THRESHOLD,
    UNKNOWN_TERMS,
    ArtifactDisposition,
    ArtifactScope,
    LicenseCondition,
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
    combine_source_terms,
    evaluate_use,
    load_license_rules,
)
from hhplab.schema.results import ResultContractError
from hhplab.sources.coverage import CORE_SOURCE_COVERAGE_SPECS, STUDY_SOURCE_COVERAGE_SPECS

RESTRICTED = SourceRedistribution("restricted", "restricted")
ZORI_TERMS = SourceRedistribution("restricted", "allowed")
PERMISSION_PROPERTY_SEEDS = range(64)


@pytest.mark.parametrize(
    "terms,scope,override,private,expected",
    [
        (PUBLIC_DATA_TERMS, "row_level", False, False, True),
        (RESTRICTED, "aggregate", True, False, False),
        (UNKNOWN_TERMS, "aggregate", False, False, True),
        (UNKNOWN_TERMS, "aggregate", True, False, True),
        (UNKNOWN_TERMS, "row_level", True, False, True),
        (RESTRICTED, "row_level", False, True, True),
        (UNKNOWN_TERMS, "sample", False, False, True),
    ],
)
def test_distribution_truth_table(terms, scope, override, private, expected):
    plan = distribution_plan(
        [
            ArtifactLineage(
                "table.csv", ("source",), ArtifactScope(scope), ("panel",), ("table.json",)
            )
        ],
        {"source": terms},
        private=private,
        allow_unknown_aggregates=override,
    )
    assert bool(plan["included"]) is expected
    assert len(plan["withheld"]) == (0 if expected else 2)
    if not expected:
        assert plan["withheld"][0]["sources"] == ["source"]
        assert plan["withheld"][0]["replay_dependencies"] == ["panel"]
        assert plan["withheld"][0]["reason"] == "source_terms_withheld"
        assert plan["withheld"][0]["message"] == (
            "Source redistribution terms do not permit this artifact."
        )


def test_derived_and_sample_requirements_propagate_restricted_source():
    lineage = derive_lineage(
        {"outcome": ("public",), "control": ("restricted",)},
        {"second": ("first", "outcome"), "first": ("control",)},
    )
    sources = union_lineage(("outcome", "second"), lineage)
    assert sources == ("public", "restricted")
    plan = distribution_plan(
        [
            ArtifactLineage(path, sources, ArtifactScope.AGGREGATE)
            for path in (
                "fit.json",
                "table.csv",
                "finding.json",
                "report.html",
            )
        ],
        {"public": PUBLIC_DATA_TERMS, "restricted": RESTRICTED},
    )
    assert plan["included"] == []
    assert len(plan["withheld"]) == 4


def test_sample_lineage_includes_required_derived_identity_and_base_sources():
    sources = sample_lineage_sources(
        {
            "geo_id": ("geography-source",),
            "year": ("year-source",),
            "derived_value": ("restricted-derived-source",),
        },
        ("derived_value",),
        geo_key="geo_id",
        time_key="year",
        base_membership_sources=("base-sample-source",),
    )
    assert sources == (
        "base-sample-source",
        "geography-source",
        "restricted-derived-source",
        "year-source",
    )


def test_shared_companion_cannot_override_withholding():
    artifacts = [
        ArtifactLineage(
            "restricted.csv", ("r",), ArtifactScope.ROW_LEVEL, companions=("report.html",)
        ),
        ArtifactLineage("public.csv", ("p",), ArtifactScope.AGGREGATE, companions=("report.html",)),
    ]
    plan = distribution_plan(artifacts, {"r": RESTRICTED, "p": PUBLIC_DATA_TERMS})
    assert plan["included"] == ["public.csv"]
    assert plan["decisions"]["report.html"] == "withheld"


@pytest.mark.parametrize(
    "statistic", ["min", "max", "median", "p10", "p25", "p75", "p90", "quantile", "percentile_90"]
)
@pytest.mark.parametrize("rows,expected", [(9, "row_level"), (10, "aggregate")])
def test_small_group_disclosures(statistic, rows, expected):
    assert descriptive_scope(statistic, rows) == expected


@pytest.mark.parametrize("definitions", [{"a": ("b",), "b": ("a",)}, {"input": ("x",)}])
def test_invalid_derivation_graph(definitions):
    with pytest.raises(ResultContractError):
        derive_lineage({"input": ("public",)}, definitions)


def test_missing_lineage_stays_unknown():
    sources = union_lineage(("undeclared",), {})
    assert distribution_plan([ArtifactLineage("fit.json", sources, ArtifactScope.AGGREGATE)], {})[
        "withheld"
    ]


def test_registry_terms_roundtrip_and_unknown_default(tmp_path):
    entry = register_source(
        "other",
        "https://www.bls.gov/data",
        "abc",
        registry_path=tmp_path / "registry.parquet",
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(BLS_DATA_EVIDENCE,),
    )
    restored = SourceRegistryEntry.from_dict(entry.to_dict())
    assert restored.redistribution == PUBLIC_DATA_TERMS
    assert restored.redistribution_evidence[0]["url"] == BLS_DATA_EVIDENCE.url
    legacy = SourceRegistryEntry("zori", "url", "hash", datetime.now(UTC))
    assert legacy.redistribution == UNKNOWN_TERMS


def test_reviewed_products_and_unknown_defaults():
    assert CORE_SOURCE_COVERAGE_SPECS["acs5"].redistribution == PUBLIC_DATA_TERMS
    assert CORE_SOURCE_COVERAGE_SPECS["zori"].redistribution == ZORI_TERMS
    assert CORE_SOURCE_COVERAGE_SPECS["pit"].redistribution == PUBLIC_DATA_TERMS
    assert COVARIATE_SOURCE_SPECS["census_bps"].redistribution == PUBLIC_DATA_TERMS
    assert CORE_SOURCE_COVERAGE_SPECS["acs5"].to_dict()["redistribution_evidence"]


def test_study_product_terms_are_scoped_and_evidenced():
    allowed_products = (
        "hud/coc_boundaries",
        "census/tiger_county",
        "census/blocks_2020",
        "census/msa_2023",
        "census/pep_subcounty",
        "usda/ers_county_laus",
        "fred/bls_laus_supplement",
        # HHP-Lab's own curation and roster: CC BY 4.0 (maintainer decision 2026-12-10).
        "hhplab/augmented_msa_count_curation",
        "hhplab/augmented_msa_roster",
    )
    for source_id in allowed_products:
        spec = STUDY_SOURCE_COVERAGE_SPECS[source_id]
        assert spec.redistribution == PUBLIC_DATA_TERMS
        assert spec.redistribution_evidence
        assert all(item.reviewed_on == "2026-12-10" for item in spec.redistribution_evidence)

    spec = STUDY_SOURCE_COVERAGE_SPECS["local/hha_pit_override"]
    assert spec.redistribution == UNKNOWN_TERMS
    assert spec.redistribution_evidence

    resolved = resolve_permission_sources(
        (*allowed_products, "fred/unrelated-series", "zillow/zori",
         "zillow", "zillow/unrelated", "local/hha_pit_override",
         "hhplab/augmented_msa_roster")
    )
    assert resolved["fred/unrelated-series"].terms == UNKNOWN_TERMS
    assert resolved["zillow/zori"].terms == ZORI_TERMS
    assert resolved["zillow/zori"].terms_origin is PermissionTermsOrigin.CATALOG
    assert resolved["zillow/zori"].evidence
    assert resolved["zillow"].terms == UNKNOWN_TERMS
    assert resolved["zillow"].terms_origin is PermissionTermsOrigin.DEFAULT_UNKNOWN
    assert resolved["zillow/unrelated"].terms == UNKNOWN_TERMS
    assert resolved["zillow/unrelated"].terms_origin is PermissionTermsOrigin.DEFAULT_UNKNOWN
    assert resolved["usda/ers_county_laus"].terms == PUBLIC_DATA_TERMS
    assert resolved["fred/bls_laus_supplement"].terms == PUBLIC_DATA_TERMS
    assert resolved["local/hha_pit_override"].terms == UNKNOWN_TERMS


@pytest.mark.parametrize("source_id", ["zori", "zillow/zori"])
@pytest.mark.parametrize("scope", [ArtifactScope.ROW_LEVEL, ArtifactScope.AGGREGATE])
def test_zillow_zori_permissions_by_scope_with_dated_evidence(source_id, scope):
    permissions = resolve_permission_sources((source_id,))
    record = permission_record(
        [ArtifactLineage("results/zori.json", (source_id,), scope)],
        permissions,
        allow_unknown_aggregates=True,
    )

    source = record.sources[source_id]
    assert source.terms == ZORI_TERMS
    assert source.terms_origin is PermissionTermsOrigin.CATALOG
    assert {item.url for item in source.evidence} == {
        "https://www.zillow.com/research/data/",
        "https://www.zillow.com/corporate/terms-of-use/",
    }
    assert {item.reviewed_on for item in source.evidence} == {"2026-12-27"}
    expected = "included" if scope is ArtifactScope.AGGREGATE else "withheld"
    assert record.artifacts[0].strict_disposition.value == expected
    assert record.artifacts[0].written_disposition.value == expected
    assert not record.artifacts[0].strict_use_decision.assumed_sources
    rule, = record.license_policy.rules
    assert rule.attribution["credit_type"] == "required"
    assert rule.attribution["credit"] == "ZORI Data Provided by Zillow Group"


@pytest.mark.parametrize("source_id", ["zori", "zillow/zori"])
@pytest.mark.parametrize("operation", ["growth", "lag", "log", "ratio", "reconstructable"])
def test_zori_observations_stay_private_even_with_permissive_override(source_id, operation):
    tag = f"reconstructable:{source_id}" if operation == "reconstructable" else operation
    artifact = ArtifactLineage(
        "derived/rents.parquet", (source_id,), ArtifactScope.ROW_LEVEL, transformations=(tag,),
    )
    permissions = resolve_permission_sources(
        (source_id,), direct_terms={source_id: PUBLIC_DATA_TERMS},
    )
    entry, = permission_record([artifact], permissions, private=True).artifacts
    assert entry.strict_disposition.value == "withheld"
    assert entry.written_disposition.value == "included_private"
    assert distribution_plan([artifact], {source_id: PUBLIC_DATA_TERMS})["included"] == []


def test_exact_product_declarations_and_explicit_ingestion_restrictions():
    restricted = SourceRegistryEntry(
        "other",
        "url",
        "hash",
        datetime.now(UTC),
        metadata={"redistribution": RESTRICTED.to_dict()},
    )
    terms = declared_source_terms(("acs5", "census_unknown", "zori"), {"acs5": restricted})
    assert terms == {"acs5": RESTRICTED, "census_unknown": UNKNOWN_TERMS, "zori": ZORI_TERMS}
    assert declared_source_terms(("census/acs5", "bls/laus", "census/unreviewed")) == {
        "census/acs5": PUBLIC_DATA_TERMS,
        "bls/laus": PUBLIC_DATA_TERMS,
        "census/unreviewed": UNKNOWN_TERMS,
    }


def test_permission_source_resolver_shares_terms_branch_selection():
    registry = SourceRegistryEntry(
        "other",
        "url",
        "hash",
        datetime.now(UTC),
        metadata={"redistribution": RESTRICTED.to_dict()},
    )
    source_ids = ("acs5", "other", "census/acs5", "census/unreviewed")

    terms = declared_source_terms(source_ids, {"other": registry})
    permissions = resolve_permission_sources(source_ids, {"other": registry})

    assert {source_id: item.terms for source_id, item in permissions.items()} == terms
    assert permissions["other"].terms_origin is PermissionTermsOrigin.REGISTRY
    assert permissions["acs5"].terms_origin is PermissionTermsOrigin.CATALOG
    assert permissions["census/unreviewed"].terms_origin is PermissionTermsOrigin.DEFAULT_UNKNOWN
    malformed_registry = SourceRegistryEntry(
        "other",
        "url",
        "hash",
        datetime.now(UTC),
        metadata={"redistribution": RESTRICTED.to_dict(), "redistribution_evidence": ["bad"]},
    )
    # The terms-only compatibility API keeps working when evidence metadata is malformed.
    assert declared_source_terms(("other",), {"other": malformed_registry}) == {
        "other": RESTRICTED
    }
    with pytest.raises(ResultContractError, match="evidence"):
        resolve_permission_sources(("other",), {"other": malformed_registry})


def test_permission_record_roundtrip_captures_sources_and_companion_parents():
    sources = resolve_permission_sources(("acs5", "hud/pit"))
    artifacts = (
        ArtifactLineage(
            "results/estimates.json",
            ("acs5",),
            ArtifactScope.AGGREGATE,
            companions=("tables/coefficients.csv",),
        ),
        ArtifactLineage(
            "tables/coefficients.csv",
            ("hud/pit",),
            ArtifactScope.AGGREGATE,
        ),
    )
    record = permission_record(artifacts, sources)

    restored = PermissionRecord.from_dict(record.to_dict())
    assert restored == record
    assert restored.sources["acs5"].terms_origin is PermissionTermsOrigin.CATALOG
    assert restored.sources["acs5"].evidence
    assert [item.path for item in restored.parents_for_path("tables/coefficients.csv")] == [
        "results/estimates.json",
        "tables/coefficients.csv",
    ]


def test_permission_source_resolution_preserves_direct_terms_without_evidence():
    direct = SourceRedistribution("allowed", "allowed")
    resolved = resolve_permission_sources(
        ("fixture-source",), direct_terms={"fixture-source": direct}
    )

    assert resolved["fixture-source"].terms == direct
    assert resolved["fixture-source"].terms_origin is PermissionTermsOrigin.DEFAULT_UNKNOWN
    assert resolved["fixture-source"].evidence == ()
    record = permission_record(
        [ArtifactLineage("results/value.json", ("fixture-source",), ArtifactScope.AGGREGATE)],
        resolved,
    )
    artifact = record.artifacts[0]
    assert artifact.strict_disposition.value == "included"
    assert record.sources["fixture-source"].evidence == ()


@pytest.mark.parametrize(
    "url,reviewed_on",
    [
        pytest.param("local/policy.pdf", "2026-11-20", id="relative-path"),
        pytest.param("file:///policy.pdf", "2026-11-20", id="file-url"),
        pytest.param("https://user:pass@example.org/policy", "2026-11-20", id="userinfo"),
        pytest.param("https:///policy", "2026-11-20", id="missing-host"),
        pytest.param("https://example.org/policy", "11/20/2026", id="non-iso-date"),
        pytest.param("https://example.org/policy", "2026-2-03", id="noncanonical-date"),
    ],
)
def test_permission_evidence_requires_portable_url_and_iso_date(url, reviewed_on):
    legacy_evidence = RedistributionEvidence(url, reviewed_on, "legacy evidence metadata")
    with pytest.raises(ResultContractError):
        PermissionSource(
            RedistributionStatus.ALLOWED,
            RedistributionStatus.ALLOWED,
            PermissionTermsOrigin.CATALOG,
            (legacy_evidence,),
        )


def test_permission_record_freezes_small_group_threshold():
    record = permission_record(
        [ArtifactLineage("results/value.json", ("hud/pit",), ArtifactScope.AGGREGATE)],
        resolve_permission_sources(("hud/pit",)),
    )
    assert record.small_group_threshold == SMALL_GROUP_THRESHOLD == 10
    with pytest.raises(ResultContractError, match="small_group_threshold"):
        PermissionRecord(
            sources=record.sources,
            artifacts=record.artifacts,
            small_group_threshold=9,
        )


def test_permission_record_fallback_preserves_written_terms_but_marks_default_origin():
    direct = SourceRedistribution("allowed", "allowed")
    artifact = ArtifactLineage("results/value.json", ("fixture-source",), ArtifactScope.AGGREGATE)
    record = permission_record(
        [artifact], {}, fallback_terms={"fixture-source": direct}, allow_unknown_aggregates=True
    )

    assert record.sources["fixture-source"].terms == direct
    assert record.sources["fixture-source"].terms_origin is PermissionTermsOrigin.DEFAULT_UNKNOWN
    assert record.sources["fixture-source"].evidence == ()
    assert record.artifacts[0].written_disposition.value == "included"


def test_permission_record_rejects_inconsistent_terms_or_dispositions():
    record = permission_record(
        [ArtifactLineage("results/value.json", ("hud/pit",), ArtifactScope.AGGREGATE)],
        resolve_permission_sources(("hud/pit",)),
    ).to_dict()
    wrong_disposition = {
        **record,
        "artifacts": [{**record["artifacts"][0], "strict_disposition": "withheld"}],
    }
    with pytest.raises(ResultContractError, match="strict_disposition"):
        PermissionRecord.from_dict(wrong_disposition)

    missing_source = {**record, "sources": {}}
    with pytest.raises(ResultContractError, match="exactly cover"):
        PermissionRecord.from_dict(missing_source)


def test_permission_record_revalidates_written_override_disposition():
    record = permission_record(
        [ArtifactLineage("results/value.json", ("unreviewed",), ArtifactScope.AGGREGATE)],
        resolve_permission_sources(("unreviewed",)),
        allow_unknown_aggregates=True,
    ).to_dict()
    artifact = record["artifacts"][0]
    assert artifact["strict_disposition"] == "included"
    assert artifact["written_disposition"] == "included"

    wrong_disposition = {
        **record,
        "artifacts": [{**artifact, "written_disposition": "withheld"}],
    }
    with pytest.raises(ResultContractError, match="written_disposition"):
        PermissionRecord.from_dict(wrong_disposition)


@pytest.mark.parametrize("seed", PERMISSION_PROPERTY_SEEDS)
def test_permission_record_dispositions_equal_the_policy_for_generated_source_terms(seed):
    generator = Random(seed)
    statuses = list(RedistributionStatus)
    terms = {
        name: SourceRedistribution(generator.choice(statuses), generator.choice(statuses))
        for name in ("source-a", "source-b")
    }
    scope = generator.choice(list(ArtifactScope))
    private = generator.choice((False, True))
    override = generator.choice((False, True))
    lineage = ArtifactLineage("results/data.json", tuple(terms), scope)

    record = permission_record(
        [lineage], {}, private=private, allow_unknown_aggregates=override, fallback_terms=terms
    )

    artifact, = PermissionRecord.from_dict(record.to_dict()).artifacts
    combined = combine_source_terms(terms)
    assert artifact.combined_terms == combined
    assert artifact.strict_disposition == (
        ArtifactDisposition.WITHHELD
        if artifact.strict_use_decision.effective_action == "withhold"
        else ArtifactDisposition.INCLUDED
    )
    assert artifact.written_disposition == (
        ArtifactDisposition.INCLUDED_PRIVATE if private
        else ArtifactDisposition.WITHHELD
        if artifact.use_decision.effective_action == "withhold"
        else ArtifactDisposition.INCLUDED
    )


@pytest.mark.parametrize(
    "status,condition,expected",
    [
        ("allowed", None, "allow"),
        ("unknown", None, "allow"),
        ("restricted", None, "withhold"),
        ("conditional", True, "allow"),
        ("conditional", False, "withhold"),
        ("conditional", None, "withhold"),
    ],
)
def test_evaluate_use_decisions(status, condition, expected):
    conditions = () if status != "conditional" else (
        LicenseCondition("consent", "Obtain written consent.", condition, "owner review"),
    )
    policy = LicensePolicy("test/1", (
        LicenseRule("rule-1", "source-a", UseCategory.AGGREGATES, RuleStatus(status),
                    conditions=conditions),
    ))
    result = evaluate_use(policy, ("source-a",), UseCategory.AGGREGATES,
                          artifact_scope=ArtifactScope.AGGREGATE)
    assert result.effective_action == expected
    assert result.findings[0].assumed is (status == "unknown")


def test_mixed_sources_restriction_wins_and_unknown_is_assumed():
    policy = LicensePolicy("test/1", (
        LicenseRule("allow", "source-a", UseCategory.AGGREGATES, RuleStatus.ALLOWED),
        LicenseRule("deny", "source-b", UseCategory.AGGREGATES, RuleStatus.RESTRICTED),
    ))
    result = evaluate_use(policy, ("source-a", "source-b", "source-c"),
                          UseCategory.AGGREGATES, artifact_scope="aggregate")
    assert result.effective_action == "withhold"
    assert result.assumed_sources == ("source-c",)


def test_policy_rules_match_exact_catalog_provider_product_aliases():
    policy = LicensePolicy("review/1", (
        LicenseRule("pit-rule", "pit", UseCategory.AGGREGATES, RuleStatus.RESTRICTED),
    ))
    matched = LicensePolicy("review/1", policy_rules_for_sources(policy, ("hud/pit",)))
    assert evaluate_use(matched, ("hud/pit",), "aggregates").effective_action == "withhold"
    unrelated = LicensePolicy(
        "review/1", policy_rules_for_sources(policy, ("local/hha_pit_override",))
    )
    assert evaluate_use(
        unrelated, ("local/hha_pit_override",), "aggregates"
    ).effective_action == "allow"


def test_license_rules_json_loads_frozen_policy(tmp_path):
    import json

    path = tmp_path / "rules.json"
    path.write_text(json.dumps({
        "schema_version": "license-rules/1",
        "policy_version": "review-2026-12",
        "rules": [{"rule_id": "r1", "source_id": "source-a", "use": "aggregates",
                   "status": "conditional",
                   "conditions": [{"condition_id": "credit", "description": "Credit source.",
                                   "satisfied": True, "basis": "report citation"}]}],
    }))
    policy = load_license_rules(path)
    assert policy.policy_version == "review-2026-12"
    assert evaluate_use(policy, ("source-a",), "aggregates").effective_action == "allow"


def test_permission_record_recomputes_frozen_policy_and_binds_evidence_hash():
    reviewed = LicensePolicy("review/1", (
        LicenseRule("reviewed-allow", "source-a", UseCategory.AGGREGATES,
                    RuleStatus.ALLOWED,
                    evidence=(RedistributionEvidence(
                        "https://example.org/terms", "2026-12-26", "exact product",
                        "a" * 64,
                    ),)),
    ))
    source = PermissionSource(
        RedistributionStatus.RESTRICTED, RedistributionStatus.RESTRICTED,
        PermissionTermsOrigin.CATALOG,
    )
    record = permission_record(
        [ArtifactLineage("results/table.json", ("source-a",), ArtifactScope.AGGREGATE)],
        {"source-a": source}, license_policy=reviewed,
    )
    assert record.artifacts[0].written_disposition.value == "withheld"
    serialized = record.to_dict()
    restored = PermissionRecord.from_dict(serialized)
    assert restored.license_policy.rules[1].evidence[0].evidence_sha256 == "a" * 64

    tampered = dict(serialized)
    tampered["license_policy"] = {
        **serialized["license_policy"],
        "rules": [serialized["license_policy"]["rules"][-1]],
    }
    with pytest.raises(ResultContractError, match="frozen license policy"):
        PermissionRecord.from_dict(tampered)

@pytest.mark.parametrize(
    "path",
    [
        "../escape.csv",
        "/absolute.csv",
        ".",
        "a//b.csv",
        "a/./b.csv",
        "a\\b.csv",
        "C:/drive.csv",
    ],
)
def test_permission_artifact_rejects_noncanonical_paths(path):
    with pytest.raises(ResultContractError, match="path"):
        PermissionArtifact(
            path=path,
            scope=ArtifactScope.AGGREGATE,
            sources=("hud/pit",),
            combined_terms=PUBLIC_DATA_TERMS,
            strict_disposition="included",
            written_disposition="included",
        )
