"""Private license snapshot and structured review acceptance tests."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from hhplab.sources.license_archive import (
    LicenseArchiveError,
    capture_terms,
    diff_terms_versions,
    import_terms,
    inspect_terms,
    review_template,
    validate_review,
    verify_archive,
)


def test_identical_bytes_deduplicate_and_keep_product_bindings(tmp_path: Path) -> None:
    archive = tmp_path / "private"
    response = b"Terms version A"
    first = capture_terms(
        archive_dir=archive, url="https://provider.test/terms", provider="Provider",
        products=("product-a",), fetcher=lambda url: (response, url, "text/plain"),
    )
    second = capture_terms(
        archive_dir=archive, url="https://provider.test/terms", provider="Provider",
        products=("product-b",), fetcher=lambda url: (response, url, "text/plain"),
    )

    assert first["sha256"] == second["sha256"] == hashlib.sha256(response).hexdigest()
    assert len(list((archive / "versions").glob("*.bin"))) == 1
    assert len(inspect_terms(archive)["captures"]) == 2
    assert inspect_terms(archive, product="product-b")["captures"][0]["products"] == ["product-b"]


def test_changed_terms_at_same_url_create_immutable_versions_and_keep_redirect(
    tmp_path: Path,
) -> None:
    archive = tmp_path / "private"
    first = capture_terms(
        archive_dir=archive, url="https://provider.test/terms", provider="Provider",
        products=("product",),
        fetcher=lambda url: (b"version one", "https://cdn.test/a", "text/html"),
    )
    second = capture_terms(
        archive_dir=archive, url="https://provider.test/terms", provider="Provider",
        products=("product",),
        fetcher=lambda url: (b"version two", "https://cdn.test/b", "text/html"),
    )

    assert first["sha256"] != second["sha256"]
    assert first["final_url"] == "https://cdn.test/a"
    assert second["final_url"] == "https://cdn.test/b"
    assert len(verify_archive(archive)["checks"]) == 2
    diff = diff_terms_versions(archive, first["sha256"], second["sha256"])
    assert diff["affected_products"] == ["product"]
    assert any("version one" in line or "version two" in line for line in diff["diff"])


def test_failed_fetch_is_recorded_without_removing_existing_capture(tmp_path: Path) -> None:
    archive = tmp_path / "private"
    capture_terms(
        archive_dir=archive, url="https://provider.test/terms", provider="Provider",
        products=("product",), fetcher=lambda url: (b"existing restriction", url, "text/plain"),
    )

    def unavailable(url: str):
        raise OSError("offline fixture")

    failed = capture_terms(
        archive_dir=archive, url="https://provider.test/terms", provider="Provider",
        products=("product",), fetcher=unavailable,
    )
    assert failed["status"] == "failed"
    assert len(inspect_terms(archive)["captures"]) == 1
    assert len(inspect_terms(archive)["failures"]) == 1


def test_manual_import_and_tamper_detection(tmp_path: Path) -> None:
    local_terms = tmp_path / "permission.txt"
    local_terms.write_text("Permission granted for aggregate use.", encoding="utf-8")
    archive = tmp_path / "private"
    captured = import_terms(
        archive_dir=archive, file=local_terms, provider="Provider", products=("product",),
        acquisition_reference="written permission email dated 2026-10-02",
    )
    assert captured["method"] == "manual_import"
    assert captured["effective_from"] is None
    assert (archive.stat().st_mode & 0o777) == 0o700
    assert ((archive / "captures.jsonl").stat().st_mode & 0o777) == 0o600
    version = archive / "versions" / f"{captured['sha256']}.bin"
    version.write_bytes(b"tampered")
    assert verify_archive(archive)["status"] == "error"


def _review_for(archive: Path, quote: str, *, status: str = "restricted") -> dict[str, object]:
    captured = capture_terms(
        archive_dir=archive, url="https://provider.test/terms", provider="zillow",
        products=("zori",), fetcher=lambda url: (
            b"Terms. Derivative works may not be redistributed. Exception: aggregate tables "
            b"under 10 cells are not covered.",
            url, "text/plain",
        ),
    )
    review = review_template(
        sha256=captured["sha256"], source_id="zori", provider="zillow", product="zori",
    )
    review["human_review"] = {
        "status": "approved", "reviewer": "reviewer-a", "reviewed_at": "2026-12-26"
    }
    review["decisions"] = [{
        "rule_id": "restriction-1", "use": "original_redistribution", "status": status,
        "evidence": [{
            "url": "https://provider.test/terms", "reviewed_on": "2026-12-26", "scope": "product"
        }],
        "conditions": (
            [{"condition_id": "exception", "description": "Exception applies.", "satisfied": None}]
            if status == "conditional" else []
        ),
        "applies_to": {"transformations": [], "artifact_scopes": ["row_level"]},
        "citation": {"section": "2", "page": None, "quote": quote},
    }]
    return review


@pytest.mark.parametrize(
    "quote,status,artifact_scope",
    [
        ("Derivative works may not be redistributed.", "restricted", "row_level"),
        ("Exception: aggregate tables under 10 cells are not covered.", "conditional", "aggregate"),
        ("Terms.", "unknown", "all"),  # Silent clause is still cited and reviewable.
    ],
    ids=("explicit-derivative-restriction", "scoped-exception", "silent-clause"),
)
def test_review_acceptance_exports_cited_policy(
    tmp_path: Path, quote: str, status: str, artifact_scope: str,
) -> None:
    review = _review_for(tmp_path / "archive", quote, status=status)

    result = validate_review(review, archive_dir=tmp_path / "archive")

    assert result["status"] == "valid"
    assert result["policy"]["schema_version"] == "license-rules/1"
    assert result["policy"]["rules"][0]["status"] == status
    assert (
        result["policy"]["rules"][0]["evidence"][0]["evidence_sha256"]
        == review["evidence_sha256"]
    )
    assert result["review_record"]["citations"][0]["quote"] == quote
    policy_path = tmp_path / "accepted-policy.json"
    policy_path.write_text(json.dumps(result["policy"]), encoding="utf-8")
    from hhplab.schema.redistribution import load_license_rules

    assert load_license_rules(policy_path).rules[0].source_id == "zori"


def test_review_rejects_unsupported_ai_claim_and_preserves_corrections(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    review = _review_for(archive, "Not in the document")
    review["human_corrections"] = [{"field": "status", "from": "allowed", "to": "restricted"}]
    with pytest.raises(LicenseArchiveError, match="citation quote is not present"):
        validate_review(review, archive_dir=archive)

    review["decisions"][0]["citation"]["quote"] = "Derivative works may not be redistributed."
    accepted = validate_review(review, archive_dir=archive)
    assert accepted["review_record"]["human_corrections"] == review["human_corrections"]


def test_unapproved_ai_proposal_cannot_export_policy(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    review = _review_for(archive, "Derivative works may not be redistributed.")
    review["human_review"] = {"status": "proposed", "reviewer": None, "reviewed_at": None}

    with pytest.raises(LicenseArchiveError, match="human review approval is required"):
        validate_review(review, archive_dir=archive)


def test_written_permission_without_url_stays_private(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    letter = tmp_path / "private-grant.txt"
    clause = "Aggregate use only."
    letter.write_text(clause)
    capture = import_terms(archive_dir=archive, file=letter, provider="local", products=["study"])
    review = review_template(
        sha256=capture["sha256"], source_id="local/study", provider="local", product="study",
    )
    review["human_review"] = {
        "status": "approved", "reviewer": "fixture", "reviewed_at": "2026-12-26",
    }
    review["decisions"] = [{
        "rule_id": "written-grant", "use": "aggregates", "status": "allowed",
        "evidence": [], "conditions": [], "citation": {"section": "Letter", "quote": clause},
    }]
    result = validate_review(review, archive_dir=archive)
    assert result["policy"]["rules"][0]["document_sha256"] == capture["sha256"]
    assert clause not in json.dumps(result["policy"])
    assert str(letter) not in json.dumps(result)


def test_pdf_page_must_exist(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    review = _review_for(archive, "Terms.")
    review["decisions"][0]["citation"]["page"] = 99
    with pytest.raises(LicenseArchiveError, match="nonexistent page"):
        validate_review(review, archive_dir=archive)


def test_review_rejects_evidence_from_another_product(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    review = _review_for(archive, "Derivative works may not be redistributed.")
    review["product"] = "different-product"
    with pytest.raises(LicenseArchiveError, match="canonical source ID"):
        validate_review(review, archive_dir=archive)


def test_pdf_page_citation_checks_the_named_page(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import subprocess
    import sys

    monkeypatch.setitem(sys.modules, "pypdf", None)
    monkeypatch.setattr(
        subprocess, "run",
        lambda *args, **kwargs: SimpleNamespace(stdout=b"first page text\fsecond page clause\f"),
    )
    pdf = tmp_path / "terms.pdf"
    pdf.write_bytes(b"%PDF-1.7 fixture")
    archive = tmp_path / "archive"
    captured = import_terms(
        archive_dir=archive, file=pdf, provider="zillow", products=("zori",),
        source_url="https://provider.test/terms.pdf",
    )
    review = review_template(
        sha256=captured["sha256"], source_id="zori", provider="zillow", product="zori",
    )
    review["human_review"] = {
        "status": "approved", "reviewer": "reviewer-a", "reviewed_at": "2026-12-26"
    }
    review["decisions"] = [{
        "rule_id": "page-rule", "use": "aggregates", "status": "allowed",
        "evidence": [{
            "url": captured["original_url"], "reviewed_on": "2026-12-26", "scope": "product"
        }],
        "conditions": [], "citation": {"section": "2", "page": 1, "quote": "second page clause"},
    }]

    with pytest.raises(LicenseArchiveError, match="not present on cited page 1"):
        validate_review(review, archive_dir=archive)
    review["decisions"][0]["citation"]["page"] = 2
    assert validate_review(review, archive_dir=archive)["status"] == "valid"


def test_conflicting_documents_remain_separate_rules_with_exact_citations(tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    first = capture_terms(
        archive_dir=archive, url="https://provider.test/terms-a", provider="zillow",
        products=("zori",),
        fetcher=lambda url: (b"Aggregate use is allowed.", url, "text/plain"),
    )
    second = capture_terms(
        archive_dir=archive, url="https://provider.test/terms-b", provider="zillow",
        products=("zori",),
        fetcher=lambda url: (b"Aggregate use is prohibited.", url, "text/plain"),
    )
    review = review_template(
        sha256=first["sha256"], source_id="zori", provider="zillow", product="zori",
    )
    review["human_review"] = {
        "status": "approved", "reviewer": "reviewer-a", "reviewed_at": "2026-12-26"
    }
    common = {
        "use": "aggregates", "evidence": [], "conditions": [],
        "citation": {"section": "terms", "page": None},
    }
    review["decisions"] = [
        {**common, "rule_id": "terms-a", "status": "allowed",
         "evidence": [{
             "url": first["original_url"], "reviewed_on": "2026-12-26", "scope": "product"
         }],
         "citation": {**common["citation"], "quote": "Aggregate use is allowed.",
                      "evidence_sha256": first["sha256"]}},
        {**common, "rule_id": "terms-b", "status": "restricted",
         "evidence": [{
             "url": second["original_url"], "reviewed_on": "2026-12-26", "scope": "product"
         }],
         "citation": {**common["citation"], "quote": "Aggregate use is prohibited.",
                      "evidence_sha256": second["sha256"]}},
    ]

    result = validate_review(review, archive_dir=archive)

    assert [rule["status"] for rule in result["policy"]["rules"]] == ["allowed", "restricted"]
    assert [citation["evidence_sha256"] for citation in result["review_record"]["citations"]] == [
        first["sha256"], second["sha256"],
    ]


def test_coverage_inventory_includes_known_products_credit_and_gaps(tmp_path: Path) -> None:
    from hhplab.sources.license_archive import coverage_inventory

    inventory = coverage_inventory(tmp_path / "empty-archive")
    products = {product["source_id"]: product for product in inventory["products"]}

    assert products["zori"]["policy_basis"] == "owner_decision"
    assert products["zori"]["source_credit"]["producer"] == "Zillow"
    assert products["local/hha_pit_override"]["capture_gap"] is True
    assert products["local/hha_pit_override"]["redistribution"] == {
        "row_level": "unknown", "aggregate": "unknown",
    }
    assert products["ca_cde_homeless_enrollment"]["group"] == "external_catalog"


def test_coverage_distinguishes_evidence_links_from_verified_captures(tmp_path: Path) -> None:
    from hhplab.sources.license_archive import coverage_inventory

    archive = tmp_path / "private"
    capture_terms(
        archive_dir=archive, url="https://hud.test/terms", provider="HUD",
        products=("local/hha_pit_override",),
        fetcher=lambda url: (b"Local permission unknown.", url, "text/plain"),
    )
    inventory = coverage_inventory(archive)
    products = {product["source_id"]: product for product in inventory["products"]}

    assert products["local/hha_pit_override"]["capture_gap"] is False
    assert products["local/hha_pit_override"]["captured_versions"]
    assert products["local/hha_pit_override"]["evidence_link_gap"] is False
    assert products["pit"]["capture_gap"] is True


def test_reviewed_allowance_does_not_erase_existing_restriction(tmp_path: Path) -> None:
    from hhplab.sources.license_archive import coverage_inventory

    policy_path = tmp_path / "reviewed-rules.json"
    policy_path.write_text(json.dumps({
        "schema_version": "license-rules/1", "policy_version": "test/1",
        "rules": [{
            "rule_id": "test-zori-allow", "source_id": "zori", "use": "transformed_observations",
            "status": "allowed", "evidence": [], "conditions": [],
        }],
    }), encoding="utf-8")
    inventory = coverage_inventory(tmp_path / "empty-archive", policy_path=policy_path)
    zori = {row["source_id"]: row for row in inventory["products"]}["zori"]

    assert zori["decisions_by_use"]["transformed_observations"]["effective_action"] == "withhold"
    assert zori["decisions_by_use"]["aggregates"]["findings"][0]["status"] == "allowed"
    assert zori["source_credit"]["credit"] == "ZORI Data Provided by Zillow Group"
    assert zori["decisions_by_use"]["internal_research"]["findings"][0]["assumed"] is True


def test_capture_does_not_export_credentials_or_private_paths(tmp_path: Path) -> None:
    archive = tmp_path / "private"
    captured = capture_terms(
        archive_dir=archive,
        url="https://provider.test/terms?product=public&api_key=topsecret",
        provider="Provider", products=("product",),
        fetcher=lambda url: (
            b"terms", "https://provider.test/final?access_token=hidden", "text/plain"
        ),
    )
    serialized = json.dumps(captured)
    assert "topsecret" not in serialized
    assert "hidden" not in serialized
    assert "api_key" not in serialized
