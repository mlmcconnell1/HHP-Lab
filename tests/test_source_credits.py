"""Frozen downstream source-credit handoff contract."""

from hhplab.results import publish as publisher
from hhplab.results import source_records
from hhplab.schema.publication import PublicationProvenance

DOWNSTREAM_FIXTURE = {
    "schema_version": "source-credits/1",
    "status": "partial",
    "sources": [
        {
            "source_id": "fred/bls_laus_supplement",
            "producer": "U.S. Bureau of Labor Statistics",
            "title": "Local Area Unemployment Statistics",
            "distributor": "Federal Reserve Bank of St. Louis",
            "source_url": "https://fred.stlouisfed.org/",
            "license_name": "Terms of Use",
            "license_url": "https://fred.stlouisfed.org/docs/api/terms_of_use.html",
            "credit_type": "courtesy",
            "credit": "U.S. Bureau of Labor Statistics. Local Area Unemployment Statistics.",
            "license_status": "unknown",
            "artifacts": [{"id": "table:unemployment", "path": "tables/unemployment.csv"}],
        }
    ],
    "warnings": [],
}


def test_exported_credits_are_portable_for_downstream_clients(monkeypatch):
    metadata = {
        "bls/laus": {
            "producer": "U.S. Bureau of Labor Statistics",
            "title": "Local Area Unemployment Statistics",
            "version": "2025 annual",
            "source_url": "https://www.bls.gov/lau/",
            "credit": (
                "Data from the U.S. Bureau of Labor Statistics, Local Area "
                "Unemployment Statistics, 2025 annual."
            ),
            "credit_type": "requested",
        },
        "fred/bls_laus_supplement": {
            "producer": "U.S. Bureau of Labor Statistics",
            "title": "Local Area Unemployment Statistics",
            "distributor": "Federal Reserve Bank of St. Louis",
            "source_url": "https://fred.stlouisfed.org/",
        },
    }
    monkeypatch.setattr(
        "hhplab.sources.coverage.source_credit",
        lambda source_id, catalog=None: metadata.get(source_id),
    )
    record = source_records.build_public_source_credits(
        ["fred/bls_laus_supplement", "bls/laus", "fred/bls_laus_supplement"],
        artifacts_by_source={
            "bls/laus": [{
                "id": "table:transformed-unemployment",
                "path": "tables/unemployment.csv",
            }],
            "fred/bls_laus_supplement": ["table:transformed-unemployment"],
        },
        terms_by_source={"fred/bls_laus_supplement": {"aggregate": "unknown"}},
    )

    assert record["schema_version"] == "source-credits/1"
    assert [item["source_id"] for item in record["sources"]] == [
        "bls/laus", "fred/bls_laus_supplement"
    ]
    fred = record["sources"][1]
    assert fred["producer"] == "U.S. Bureau of Labor Statistics"
    assert fred["distributor"] == "Federal Reserve Bank of St. Louis"
    assert fred["license_status"] == "unknown"
    assert fred["artifacts"][0]["id"] == "table:transformed-unemployment"
    assert record["warnings"]
    markdown = source_records.render_public_source_credits_markdown(record)
    assert "Copyable credits" in markdown
    assert "U.S. Bureau of Labor Statistics. Local Area Unemployment Statistics." in markdown
    assert "table:transformed-unemployment" in markdown
    embedded = publisher._source_credits_markdown(DOWNSTREAM_FIXTURE)
    assert "table:transformed-unemployment" not in embedded
    assert DOWNSTREAM_FIXTURE["sources"][0]["source_url"] in embedded
    assert DOWNSTREAM_FIXTURE["sources"][0]["license_url"] in embedded
    assert DOWNSTREAM_FIXTURE["schema_version"] == record["schema_version"]


def test_publisher_embeds_machine_record_in_existing_provenance_contract():
    provenance = {
        "publication_format_version": 1,
        "bundle": {
            "recipe_id": "fixture",
            "run_id": "fixture-run",
            "manifest_sha256": "a" * 64,
            "public_url": "https://example.org/bundles/fixture",
            "doi": None,
            "bundle_format_version": "1.1",
            "created_at": "2026-12-26T00:00:00Z",
            "spec_hash": "b" * 64,
            "component_hashes": {},
            "lock_status": {"status": "unlocked"},
            "execution_status": "complete",
            "diagnostics_status": "pass",
            "findings_status": "all_evaluated",
            "distribution_status": "full",
        },
        "publish_tool_version": "fixture",
        "published_at": "2026-12-26T00:00:00Z",
        "source_files": {},
        "placeholders": [],
        "result_values": [],
        "permission_decisions": [{"path": "results/fit.parquet"}],
        "artifacts": [],
        "reproducibility": {"status": "pass", "reasons": []},
        "asset_sha256": {"index.md": "a" * 64},
    }

    publisher._attach_source_credits(provenance, DOWNSTREAM_FIXTURE)
    checked = PublicationProvenance.model_validate(provenance)

    assert checked.permission_decisions[0]["source_credits"] == DOWNSTREAM_FIXTURE
    assert set(provenance["asset_sha256"]) == {"index.md"}


def test_exact_required_wording_and_placement_are_preserved(monkeypatch):
    monkeypatch.setattr(
        "hhplab.sources.coverage.source_credit",
        lambda source_id, catalog=None: {
            "producer": "Example Agency",
            "title": "Protected Dataset",
            "credit_type": "required",
            "credit": "Copyright Example Agency. Reproduced with permission.",
            "modification_notice": "Modified for analysis.",
            "placement": "source_list",
            "license_name": "Example License",
            "license_version": "2.0",
            "license_url": "https://example.org/license/2.0",
        },
    )

    record = source_records.build_public_source_credits(["example/data"])
    rendered = source_records.render_public_source_credits_markdown(record)

    assert record["sources"][0]["credit"] == "Copyright Example Agency. Reproduced with permission."
    assert "Modified for analysis." in rendered
    assert "Placement: source_list" in rendered
    assert "Example License 2.0" in rendered


def test_frozen_rule_attribution_overrides_catalog_credit(monkeypatch):
    monkeypatch.setattr(
        "hhplab.sources.coverage.source_credit",
        lambda source_id, catalog=None: {
            "producer": "Catalog producer",
            "title": "Catalog title",
            "credit": "Catalog credit.",
            "credit_type": "courtesy",
        },
    )

    record = source_records.build_public_source_credits(
        ["example/data"],
        attribution_by_source={
            "example/data": {
                "producer": "Rule producer",
                "title": "Rule title",
                "credit": "Exact required rule wording.",
                "credit_type": "required",
                "placement": "source_list",
            }
        },
    )

    source = record["sources"][0]
    assert source["producer"] == "Rule producer"
    assert source["title"] == "Rule title"
    assert source["credit"] == "Exact required rule wording."
    assert source["credit_type"] == "required"


def test_no_public_url_and_unknown_terms_are_nonblocking_partial_credit(monkeypatch):
    monkeypatch.setattr(
        "hhplab.sources.coverage.source_credit",
        lambda source_id, catalog=None: {"producer": "Private Registry", "title": "Snapshot"},
    )

    record = source_records.build_public_source_credits(
        ["internal/snapshot"], terms_by_source={"internal/snapshot": {"aggregate": "unknown"}}
    )

    assert record["status"] == "partial"
    assert record["sources"][0]["license_status"] == "unknown"
    assert record["sources"][0]["source_id"] == "internal/snapshot"
    assert record["warnings"]


def test_unknown_status_wins_when_source_scopes_disagree(monkeypatch):
    monkeypatch.setattr(
        "hhplab.sources.coverage.source_credit",
        lambda source_id, catalog=None: {"producer": "Example", "title": "Data"},
    )

    record = source_records.build_public_source_credits(
        ["example/data"],
        terms_by_source={"example/data": {"aggregate": "allowed", "row_level": "unknown"}},
    )

    assert record["sources"][0]["license_status"] == "unknown"


def test_required_unavailable_placement_refuses_public_credit(monkeypatch):
    monkeypatch.setattr(
        "hhplab.sources.coverage.source_credit",
        lambda source_id, catalog=None: {
            "producer": "Example",
            "title": "Data",
            "credit_type": "required",
            "credit": "Exact Example attribution.",
            "placement": "all_public_outputs",
        },
    )

    try:
        source_records.build_public_source_credits(["example/data"])
    except source_records.ExternalSourceRecordError as exc:
        assert "cannot be honored" in str(exc)
    else:
        raise AssertionError("unavailable required placement was accepted")


def test_signed_or_unsafe_links_are_never_exported(monkeypatch):
    monkeypatch.setattr(
        "hhplab.sources.coverage.source_credit",
        lambda source_id, catalog=None: {
            "producer": "Example",
            "title": "Dataset",
            "source_url": "https://example.org/data?api_key=secret",
        },
    )

    try:
        source_records.build_public_source_credits(["example/dataset"])
    except source_records.ExternalSourceRecordError as exc:
        assert "unsafe public source_url" in str(exc)
    else:
        raise AssertionError("signed public source URL was exported")
