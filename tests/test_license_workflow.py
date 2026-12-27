"""Integration of private terms, public use decisions and repeatable study credits."""

import json
from pathlib import Path

import pytest

from hhplab.results.lineage import (
    ArtifactLineage,
    derivation_disclosures,
    distribution_plan,
    permission_record,
    resolve_permission_sources,
)
from hhplab.results.source_records import build_public_source_credits
from hhplab.schema.redistribution import (
    ArtifactScope,
    LicenseRule,
    PermissionRecord,
    SourceRedistribution,
    UseCategory,
    load_license_rules,
)
from hhplab.schema.results import ResultContractError
from hhplab.sources.license_archive import capture_terms, review_template, validate_review

RATIO = {"id": "burden", "op": "ratio", "num": "rent", "den": "income"}


@pytest.mark.parametrize("source", [
    "mpi_unauthorized_immigrants",
    "migration_policy_institute/unauthorized_immigrant_topline_estimates",
    "vera_jail_incarceration", "vera/incarceration_trends_prison", "vera",
])
def test_research_disclosure_survives_permissive_input(source):
    stale = {source: SourceRedistribution("allowed", "allowed")}
    resolved = resolve_permission_sources([source], direct_terms=stale)
    assert resolved[source].row_level == "restricted"
    raw = ArtifactLineage("panels/raw.parquet", (source,), ArtifactScope.ROW_LEVEL)
    revealed = ArtifactLineage(
        "derived/ratio.parquet", (source,), ArtifactScope.ROW_LEVEL,
        transformations=(f"reconstructable:{source}",),
        use_category=UseCategory.TRANSFORMED_OBSERVATIONS,
    )
    summary = ArtifactLineage("results/summary.csv", (source,), ArtifactScope.AGGREGATE)
    items = [raw, revealed, summary]
    record = permission_record(items, {}, fallback_terms=stale)
    assert {a.path for a in record.artifacts if a.strict_disposition == "included"} == {
        summary.path
    }
    assert distribution_plan(items, stale)["included"] == [summary.path]
    assert distribution_plan(items, stale, private=True)["included"] == sorted(
        a.path for a in items
    )


@pytest.mark.parametrize("source", [
    "mpi_unauthorized_immigrants",
    "migration_policy_institute/unauthorized_immigrant_topline_estimates",
])
def test_mpi_policy_snapshot_bound_to_topline_estimates(source):
    evidence, = resolve_permission_sources([source])[source].evidence
    assert evidence.url == "https://www.migrationpolicy.org/copyright-and-use-policy"
    assert evidence.reviewed_on == "2026-12-27"
    assert evidence.evidence_sha256 == (
        "9c17bb772cdaf6e0d7a422ad7784e39c13c125970ef1f6bc70f28d71586cbd2c"
    )


DIFFERENCE = {"id": "net", "op": "difference", "of": ["income", "rent"]}
LOG_INCOME = {"id": "log_income", "op": "log", "of": "income"}
VENDOR = "provider/rents"
INCOME = "census/acs5"
INPUTS = {"rent": (VENDOR,), "income": (INCOME,)}
REVEALED = {f"reconstructable:{name}" for name in (VENDOR, INCOME)}
TERMS = "https://provider.test/terms"
CLAUSE = "Do not distribute individual rent observations."
ATTRIBUTION = {
    "credit": "Provider. Rent observations. Modified for this study.",
    "credit_type": "required", "license_url": TERMS, "placement": "source_list",
}


@pytest.mark.parametrize("bad_link", [
    "file:///home/research/terms", "http://localhost/terms", "https://127.0.0.1/",
    "https://example.test/data?X-Amz-Signature=secret", "https://user:private@host.test/",
])
def test_private_or_temporary_credit_link_refused(bad_link):
    with pytest.raises(ResultContractError, match="credit"):
        LicenseRule("r", VENDOR, "model_outputs", "allowed", attribution={"source_url": bad_link})


@pytest.mark.parametrize(("outputs", "released", "expected"), [
    pytest.param([RATIO], [], set(), id="ratio-alone"),
    pytest.param([RATIO], ["income"], REVEALED, id="ratio-and-denominator"),
    pytest.param([DIFFERENCE], ["income"], REVEALED, id="difference-and-minuend"),
    pytest.param([RATIO, LOG_INCOME], [], REVEALED, id="inverse-chain"),
    pytest.param([DIFFERENCE, RATIO], [], REVEALED, id="two-equations"),
    pytest.param([{"op": "indicator", "of": "rent"}], [], set(), id="threshold-only"),
])
def test_joint_disclosure(outputs, released, expected):
    tags = derivation_disclosures(outputs, INPUTS, released)
    assert set(tags) == expected | {row["op"] for row in outputs}
    assert tags == derivation_disclosures(reversed(outputs), INPUTS, released)


def test_two_studies_reuse_review_and_keep_frozen_history(tmp_path: Path):
    archive = tmp_path / "archive"
    capture = capture_terms(
        archive_dir=archive, url=TERMS, provider="provider", products=["rents"],
        fetcher=lambda url: (CLAUSE.encode(), url, "text/plain"),
    )
    review = review_template(
        sha256=capture["sha256"], source_id=VENDOR, provider="provider", product="rents",
    )
    review["human_review"] = {
        "status": "approved", "reviewer": "fixture", "reviewed_at": "2026-12-26",
    }
    review["decisions"] = [{
        "rule_id": "rents-original", "use": "original_redistribution", "status": "restricted",
        "attribution": ATTRIBUTION,
        "evidence": [{"url": TERMS, "reviewed_on": "2026-12-26", "scope": "rents"}],
        "conditions": [], "citation": {"section": "Terms", "page": None, "quote": CLAUSE},
    }]
    decision = validate_review(review, archive_dir=archive)
    rules = tmp_path / "rules.json"
    rules.write_text(json.dumps(decision["policy"]))
    policy = load_license_rules(rules)
    assert policy.rules[0].attribution == ATTRIBUTION
    sources = resolve_permission_sources([VENDOR, INCOME])

    def study(name: str, released: list[str]) -> PermissionRecord:
        artifact = ArtifactLineage(
            f"derived/{name}.parquet", (VENDOR, INCOME), ArtifactScope.ROW_LEVEL,
            transformations=derivation_disclosures([RATIO], INPUTS, released),
            use_category=UseCategory.TRANSFORMED_OBSERVATIONS,
        )
        return permission_record([artifact], sources, license_policy=policy)

    ratio_only = study("first", [])
    assert ratio_only.artifacts[0].strict_disposition == "included"
    assert VENDOR in ratio_only.artifacts[0].strict_use_decision.assumed_sources
    assert study("second", ["income"]).artifacts[0].strict_disposition == "withheld"
    public = json.dumps(ratio_only.to_dict())
    assert capture["sha256"] in public and CLAUSE not in public
    updated = capture_terms(
        archive_dir=archive, url=TERMS, provider="provider", products=["rents"],
        fetcher=lambda url: (b"Revised terms.", url, "text/plain"),
    )
    assert updated["sha256"] != capture["sha256"]
    assert PermissionRecord.from_dict(json.loads(public)) == ratio_only
    credits = build_public_source_credits(sources)
    assert {s["source_id"] for s in credits["sources"]} == set(sources)
    assert str(archive) not in json.dumps(credits)
