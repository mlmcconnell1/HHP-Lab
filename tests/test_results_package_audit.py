"""Tests for package-wide source-term auditing."""

from __future__ import annotations

import csv
import hashlib
import json

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from hhplab.cli.main import app as cli_app
from hhplab.cli.results import results_app
from hhplab.results.bundle import _result_table_parquet
from hhplab.results.figures import _coefficient_csv_row, _dict_csv, _fit_csv_row
from hhplab.results.lineage import ArtifactLineage, permission_record, resolve_permission_sources
from hhplab.results.package_audit import (
    _measure_mapping,
    _measure_sources,
    _research_artifact_bindings,
    audit_package,
)
from hhplab.results.report import render_tables
from hhplab.schema.redistribution import ArtifactScope, RedistributionStatus, UseCategory
from hhplab.schema.results import (
    CORRELATION_COLUMNS,
    LAGGED_ASSOCIATIONS_COLUMNS,
    RESEARCH_CSV_SCHEMAS,
)

RUNNER = CliRunner()
PRE_FIX_SIDEFILE_COLUMNS = (
    "area_id",
    "year",
    "d_unsheltered",
    "zori",
    "first_zori",
    "last_zori",
)
POST_FIX_SIDEFILE_COLUMNS = ("area_id", "year", "d_unsheltered")
PUBLISH_KEYS = ("analysis", "variant", "result_key", "row_address")
PLOT_COLUMNS = (*PUBLISH_KEYS, "term", "estimate", "units", "finding_id")
CITATION_COLUMNS = (
    "investigation", "method_reference", "method_sha256", "source_sha256",
    "row_selector", "fields", "values_sha256",
)


def _research_binding_fixture(root, *, fault=None):
    expanded = root / "expanded" / "bundle-id-not-slug"
    finding = root / "findings" / "finding"
    expanded.mkdir(parents=True)
    data = finding / "data"
    data.mkdir(parents=True)
    estimate = {
        "analysis": "fit", "variant": "base", "term": "x", "base_term": "x",
        "estimate": 1.25, "se": 0.1, "ci_level": 0.95, "ci_lo": 1.05, "ci_hi": 1.45,
    }
    fit = {
        "analysis": "fit", "variant": "base", "n": 12, "n_clusters": None,
        "r2": 0.8, "r2_within": 0.75,
    }
    estimate_path = expanded / "results" / "regression_estimates.parquet"
    fit_path = expanded / "results" / "regression_fit.parquet"
    estimate_path.parent.mkdir()
    pd.DataFrame([estimate]).to_parquet(estimate_path, index=False)
    pd.DataFrame([fit]).to_parquet(fit_path, index=False)
    estimate_csv = data / "research-coefficients.csv"
    estimate_csv.write_bytes(_dict_csv(
        [estimate], RESEARCH_CSV_SCHEMAS["data/research-coefficients.csv"],
        lambda row: _coefficient_csv_row(row, lambda *_: "units"),
    ))
    fit_csv = data / "research-fit.csv"
    fit_csv.write_bytes(_dict_csv(
        [fit], RESEARCH_CSV_SCHEMAS["data/research-fit.csv"], _fit_csv_row,
    ))
    source_paths = [estimate_path, fit_path]
    files = [{"path": path.relative_to(expanded).as_posix(),
              "sha256": hashlib.sha256(path.read_bytes()).hexdigest()} for path in source_paths]
    source_ids = ("census/acs1_acs5_sae", "hud/pit")
    permissions = resolve_permission_sources(source_ids)
    use = UseCategory.AGGREGATES if fault == "wrong-use" else UseCategory.MODEL_OUTPUTS
    permission = permission_record(
        [ArtifactLineage(item["path"], source_ids, ArtifactScope.AGGREGATE,
                         use_category=use) for item in files],
        permissions,
    )
    permissions_path = expanded / "permissions.json"
    permissions_path.write_text(json.dumps(permission.to_dict()))
    files.append({"path": "permissions.json",
                  "sha256": hashlib.sha256(permissions_path.read_bytes()).hexdigest()})
    manifest = {"files": files}
    manifest_bytes = json.dumps(manifest, separators=(",", ":")).encode()
    (expanded / "manifest.json").write_bytes(manifest_bytes)
    digest = hashlib.sha256(manifest_bytes).hexdigest()
    (expanded / "manifest.sha256").write_text(f"{digest}  manifest.json\n")
    artifacts = [
        {"path": "data/research-coefficients.csv", "source_table": files[0]["path"],
         "row_filter": {"table": "estimate", "result_keys": ["fit@base"],
                        "terms": ["x"], "base_terms": ["x"]},
         "strict_disposition": "included"},
        {"path": "data/research-fit.csv", "source_table": files[1]["path"],
         "row_filter": {"table": "fit", "result_keys": ["fit@base"]},
         "strict_disposition": "included"},
    ]
    decisions = [{
        "path": item.path, "strict_disposition": item.strict_disposition.value,
        "parents": [item.path], "assumed_sources": list(item.strict_use_decision.assumed_sources),
        "sources": {source: permission.sources[source].to_dict() for source in item.sources},
    } for item in permission.artifacts]
    if fault == "assumption":
        decisions[0]["assumed_sources"] = []
    if fault == "permissions-digest":
        permissions_path.write_bytes(permissions_path.read_bytes() + b"\n")
    if fault == "value":
        estimate_csv.write_text(estimate_csv.read_text().replace(",1.25,", ",9.25,"))
    provenance = {
        "bundle": {"manifest_sha256": digest}, "artifacts": artifacts,
        "permission_decisions": decisions,
        "asset_sha256": {"data/research-coefficients.csv": hashlib.sha256(
            estimate_csv.read_bytes()).hexdigest(), "data/research-fit.csv": hashlib.sha256(
                fit_csv.read_bytes()).hexdigest()},
    }
    (finding / "provenance.json").write_text(json.dumps(provenance))
    reports = [{"path": (finding / artifact["path"]).relative_to(root).as_posix(),
                "non_measure_columns": sorted(RESEARCH_CSV_SCHEMAS[artifact["path"]]),
                "columns_by_source": {}, "terms": None,
                "permission_assumptions": []} for artifact in artifacts]
    return reports


def _citation_package(root, *, columns=CITATION_COLUMNS, row_overrides=None, bind=True,
                      finding_slug="other-study"):
    asset_dir = (root / "findings" / finding_slug / "backing-notes"
                 / "shelter-beds-same-year" / "assets")
    asset_dir.mkdir(parents=True)
    citation = asset_dir / "shelter-after-rise.csv"
    row = {
        "investigation": "shelter-after-rise@1",
        "method_reference": "verification/shelter_backing.py",
        "method_sha256": "a" * 64,
        "source_sha256": "b" * 64,
        "row_selector": '{"window":"2022-2025"}',
        "fields": '["annual","ids"]',
        "values_sha256": "c" * 64,
    }
    row.update(row_overrides or {})
    with citation.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(columns)
        writer.writerow([row.get(name, "") for name in columns])
    digest = hashlib.sha256(citation.read_bytes()).hexdigest()
    record = {
        "note_id": "shelter-beds-same-year",
        "revision": 1,
        "path": "backing-notes/shelter-beds-same-year/r1.md",
        "assets": ["backing-notes/shelter-beds-same-year/assets/shelter-after-rise.csv"],
        "investigations": ["shelter-after-rise@1"],
        "investigation_records": [{
            "id": "shelter-after-rise",
            "revision": 1,
            "evidence": ([{"path": "source/shelter-after-rise.csv", "permission": "public",
                           "sha256": digest}] if bind else []),
        }],
    }
    (asset_dir.parent / "r1.json").write_text(json.dumps(record))
    return citation


def _reviewed_citation_package_map(root, tmp_path):
    pd.DataFrame({"area_id": ["a"], "delta_rate": [1]}).to_csv(
        root / "reviewed-support.csv", index=False,
    )
    digest = audit_package(root).audited_tables_sha256
    mapping = tmp_path / "review.json"
    mapping.write_text(json.dumps({
        "audited_tables_sha256": digest,
        "rules": [{"paths": ["reviewed-support.csv"], "columns": ["delta_rate"],
                   "inputs": ["pit_unsheltered"]}],
    }))
    return mapping


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        pytest.param("valid", "pass", id="declared-citation-index"),
        pytest.param("selector", "fail", id="malformed-selector"),
        pytest.param("digest", "fail", id="malformed-source-digest"),
        pytest.param("fields", "fail", id="unexpected-field-order"),
        pytest.param("columns", "fail", id="hidden-column"),
        pytest.param("stale", "fail", id="stale-evidence-digest"),
        pytest.param("binding", "fail", id="citation-not-bound-to-note"),
        pytest.param("lookalike", "fail", id="untrusted-lookalike-path"),
        pytest.param("unreviewed", "fail", id="self-asserted-without-review-digest"),
    ],
)
def test_backing_note_citation_index_schema_and_bindings(tmp_path, case, expected):
    root = tmp_path / "package"
    root.mkdir()
    kwargs = {}
    bind = True
    if case == "selector":
        kwargs["row_overrides"] = {"row_selector": "[]"}
    elif case == "digest":
        kwargs["row_overrides"] = {"source_sha256": "not-a-digest"}
    elif case == "fields":
        kwargs["row_overrides"] = {"fields": '["ids","annual"]'}
    elif case == "columns":
        kwargs["columns"] = (*CITATION_COLUMNS, "hidden_value")
        kwargs["row_overrides"] = {"hidden_value": "restricted"}
    elif case == "binding":
        bind = False
    citation = _citation_package(root, bind=bind, **kwargs)
    if case == "stale":
        with citation.open("a") as stream:
            csv.writer(stream).writerow([
                "shelter-after-rise@1", "verification/shelter_backing.py", "a" * 64,
                "b" * 64, '{"window":"2010-2025"}', '["annual","ids"]', "c" * 64,
            ])
    if case == "lookalike":
        citation.rename(citation.with_name("index.csv"))
    mapping = None if case == "unreviewed" else _reviewed_citation_package_map(root, tmp_path)

    report = audit_package(root, column_map=mapping)

    assert report.status == expected
    if expected == "fail":
        assert (
            report.errors
            or report.files[0]["unmapped_columns"]
            or report.files[0]["status"] == "fail"
        )


def test_embedded_credits_cover_sources_and_optional_gaps_do_not_block(tmp_path, monkeypatch):
    from hhplab.results.source_records import build_public_source_credits

    root = tmp_path / "package"
    root.mkdir()
    pd.DataFrame({"area_id": ["a"], "unsheltered": [5]}).to_csv(
        root / "result.csv", index=False,
    )
    monkeypatch.setattr(
        "hhplab.results.package_audit._measure_mapping",
        lambda column: (("test:measure",), ("unknown/source",))
        if column == "unsheltered" else None,
    )
    monkeypatch.setattr(
        "hhplab.sources.coverage.source_credit",
        lambda source_id, catalog=None: {"producer": "HUD", "title": "Point-in-Time"},
    )
    credits = build_public_source_credits(
        ["unknown/source"],
        artifacts_by_source={"unknown/source": ["result.csv"]},
        terms_by_source={"unknown/source": {"aggregate": "unknown", "row_level": "unknown"}},
    )
    (root / "provenance.json").write_text(json.dumps({
        "permission_decisions": [{"source_credits": credits}],
    }))

    report = audit_package(root)

    assert report.status == "pass"
    assert report.credit_source_count == 1
    assert report.credit_warnings
    assert report.files[0]["permission_assumptions"] == ["unknown/source"]


def test_nested_finding_cannot_reference_missing_credited_artifact(tmp_path):
    from hhplab.results.source_records import build_public_source_credits

    finding = tmp_path / "findings" / "example"
    finding.mkdir(parents=True)
    credits = build_public_source_credits(
        ["hud/pit"], artifacts_by_source={"hud/pit": ["missing.csv"]},
    )
    (finding / "provenance.json").write_text(json.dumps({
        "permission_decisions": [{"source_credits": credits, "sources": {"hud/pit": {}}}],
    }))
    report = audit_package(tmp_path)
    assert any("missing credited artifact" in error for error in report.errors)


def test_mpi_singleton_in_model_file_remains_source_data(tmp_path):
    from hhplab.results.package_audit import _audit_file

    path = tmp_path / "model.csv"
    measure = "unauthorized_immigrant_population"
    path.write_text(f"{measure},{measure}_source_count\n100,2\n50,1\n")
    report = _audit_file(tmp_path, path)
    entry, = report["columns_by_source"]["mpi_unauthorized_immigrants"]
    assert entry["single_source"] and not entry["scope_allowed"]
    assert entry["exposure"] == "source_observation"


def test_embedded_credits_must_cover_each_audited_source(tmp_path, monkeypatch):
    from hhplab.results.source_records import build_public_source_credits

    root = tmp_path / "package"
    root.mkdir()
    pd.DataFrame({"area_id": ["a"], "unsheltered": [5]}).to_csv(
        root / "result.csv", index=False,
    )
    monkeypatch.setattr(
        "hhplab.results.package_audit._measure_mapping",
        lambda column: (("test:measure",), ("hud/pit",))
        if column == "unsheltered" else None,
    )
    monkeypatch.setattr(
        "hhplab.sources.coverage.source_credit",
        lambda source_id, catalog=None: {"producer": "HUD", "title": "Point-in-Time"},
    )
    credits = build_public_source_credits(["other/source"])
    (root / "provenance.json").write_text(json.dumps({
        "permission_decisions": [{"source_credits": credits}],
    }))

    report = audit_package(root)

    assert report.status == "fail"
    assert any("omit contributing sources" in error for error in report.errors)


def test_missing_credits_for_audited_source_fail(tmp_path, monkeypatch):
    root = tmp_path / "package"
    root.mkdir()
    pd.DataFrame({"area_id": ["a"], "unsheltered": [5]}).to_csv(
        root / "result.csv", index=False,
    )
    monkeypatch.setattr(
        "hhplab.results.package_audit._measure_mapping",
        lambda column: (("test:measure",), ("hud/pit",))
        if column == "unsheltered" else None,
    )
    (root / "provenance.json").write_text(json.dumps({
        "permission_decisions": [{
            "sources": {"hud/pit": {"row_level": "allowed", "aggregate": "allowed"}}
        }],
    }))

    report = audit_package(root)

    assert report.status == "fail"
    assert any("credits are missing" in error for error in report.errors)


@pytest.mark.parametrize(
    ("credit", "credit_type", "page_mode", "expected"),
    [
        pytest.param(
            "ZORI Data Provided by Zillow Group", "required", "index", "pass",
            id="exact-required-credit-in-index",
        ),
        pytest.param(
            "ZORI Data Provided by Zillow Group", "required", "readme", "pass",
            id="exact-required-credit-in-readme",
        ),
        pytest.param(
            "ZORI Data Provided by Zillow Group", "required", "altered-index", "fail",
            id="existing-index-must-carry-credit",
        ),
        pytest.param(
            "Zillow Group", "required", "index", "fail", id="credit-wording-changed",
        ),
        pytest.param(
            "ZORI Data Provided by Zillow Group", "courtesy", "index", "fail",
            id="credit-not-required",
        ),
        pytest.param(
            "ZORI Data Provided by Zillow Group", "required", "no-credit", "fail",
            id="credit-missing-from-public-page",
        ),
    ],
)
def test_zori_credit_is_exact_required_and_present_in_package_index(
    tmp_path, monkeypatch, credit, credit_type, page_mode, expected,
):
    from hhplab.results.source_records import build_public_source_credits
    from hhplab.schema.redistribution import SourceRedistribution

    root = tmp_path / "package"
    root.mkdir()
    pd.DataFrame({"rent_estimate": [2000.0]}).to_csv(root / "fit.csv", index=False)
    monkeypatch.setattr(
        "hhplab.results.package_audit._measure_mapping",
        lambda column: (("zori:zori_coc",), ("zillow/zori",))
        if column == "rent_estimate" else None,
    )
    monkeypatch.setattr(
        "hhplab.results.package_audit.declared_source_terms",
        lambda sources: {
            source_id: SourceRedistribution("restricted", "allowed")
            for source_id in sources
        },
    )
    credits = build_public_source_credits(
        ["zillow/zori"], artifacts_by_source={"zillow/zori": ["fit.csv"]},
        terms_by_source={"zillow/zori": {"row_level": "restricted", "aggregate": "allowed"}},
    )
    credits["sources"][0]["credit"] = credit
    credits["sources"][0]["credit_type"] = credit_type
    (root / "provenance.json").write_text(json.dumps({
        "permission_decisions": [{"source_credits": credits}],
    }))
    if page_mode in {"index", "altered-index"}:
        index = "# Results\n" + (
            "\nZORI Data Provided by Zillow Group\n" if page_mode == "index" else ""
        )
        (root / "index.md").write_text(index)
    if page_mode == "readme":
        (root / "README.md").write_text("ZORI Data Provided by Zillow Group\n")

    report = audit_package(root)

    assert report.status == expected, report.errors
    if expected == "fail":
        assert any("zillow/zori" in error for error in report.errors)


@pytest.mark.parametrize("source_id", ["zori", "zillow/zori"], ids=["short-alias", "canonical-id"])
@pytest.mark.parametrize(
    ("aggregate", "use", "assumed", "assumed_sources", "expected"),
    [
        pytest.param("allowed", "model_outputs", False, [], "pass", id="allowed-model"),
        pytest.param("restricted", "model_outputs", False, [], "fail", id="restricted-aggregate"),
        pytest.param(
            "allowed", "transformed_observations", False, [], "fail",
            id="transformed-observations-disallowed",
        ),
        pytest.param("allowed", "model_outputs", True, ["zori"], "fail", id="assumed-use"),
        pytest.param("allowed", "model_outputs", False, ["zillow/zori"], "fail",
                     id="assumed-source-listed"),
    ],
)
def test_zori_public_use_decision_requires_allowed_non_assumed_aggregate_terms(
    tmp_path, monkeypatch, source_id, aggregate, use, assumed, assumed_sources, expected,
):
    from hhplab.results.source_records import build_public_source_credits
    from hhplab.schema.redistribution import SourceRedistribution

    root = tmp_path / "package"
    root.mkdir()
    pd.DataFrame({"rent_estimate": [2000.0]}).to_csv(root / "fit.csv", index=False)
    monkeypatch.setattr(
        "hhplab.results.package_audit._measure_mapping",
        lambda column: (("zori:zori_coc",), ("zillow/zori",))
        if column == "rent_estimate" else None,
    )
    monkeypatch.setattr(
        "hhplab.results.package_audit.declared_source_terms",
        lambda sources: {
            key: SourceRedistribution("restricted", "allowed") for key in sources
        },
    )
    credits = build_public_source_credits(
        ["zillow/zori"], artifacts_by_source={"zillow/zori": ["fit.csv"]},
        terms_by_source={"zillow/zori": {"row_level": "restricted", "aggregate": "allowed"}},
    )
    decision = {
        "sources": {source_id: {"row_level": "restricted", "aggregate": aggregate}},
        "strict_disposition": "included",
        "source_uses": [{
            "source_id": source_id, "action": "allow", "use": use,
            "policy_version": "license-policy/1", "assumed": assumed,
        }],
        "assumed_sources": assumed_sources,
    }
    (root / "provenance.json").write_text(json.dumps({
        "permission_decisions": [{"source_credits": credits}, decision],
    }))
    (root / "index.md").write_text("ZORI Data Provided by Zillow Group\n")

    report = audit_package(root)

    assert report.status == expected, report.errors


@pytest.mark.parametrize(
    "raw_column",
    ["zori", "first_zori", "last_zori", "first_population_zori_prior", "source_ref_zori"],
    ids=["canonical", "first-prefix", "last-prefix", "lagged-suffix", "source-reference-suffix"],
)
def test_estimate_named_package_rejects_raw_zori_column_even_with_valid_credit(
    tmp_path, monkeypatch, raw_column,
):
    from hhplab.results.package_audit import _measure_mapping
    from hhplab.results.source_records import build_public_source_credits

    root = tmp_path / "package"
    root.mkdir()
    pd.DataFrame({"estimate": [0.25], raw_column: [2000.0]}).to_csv(
        root / "fit.csv", index=False,
    )
    original_mapping = _measure_mapping
    monkeypatch.setattr(
        "hhplab.results.package_audit._measure_mapping",
        lambda column: (("zori:zori_coc",), ("zillow/zori",))
        if column == "estimate" else original_mapping(column),
    )
    credits = build_public_source_credits(
        ["zillow/zori"], artifacts_by_source={"zillow/zori": ["fit.csv"]},
        terms_by_source={"zillow/zori": {"row_level": "restricted", "aggregate": "allowed"}},
    )
    (root / "provenance.json").write_text(json.dumps({
        "permission_decisions": [{"source_credits": credits}],
    }))
    (root / "index.md").write_text("ZORI Data Provided by Zillow Group\n")

    report = audit_package(root)

    assert report.status == "fail"
    file_report = report.files[0]
    assert file_report["scope"] == "aggregate"
    zori_columns = file_report["columns_by_source"]["zillow/zori"]
    raw_entry = next(item for item in zori_columns if item["column"] == raw_column)
    assert raw_entry["scope_allowed"] is False
    assert raw_entry["exposure"] == "source_observation"


def test_mixed_source_table_reports_scope_decision_per_source(tmp_path, monkeypatch):
    from hhplab.schema.redistribution import SourceRedistribution

    root = tmp_path / "package"
    root.mkdir()
    pd.DataFrame({
        "area_id": ["a"],
        "allowed_measure": [1],
        "restricted_measure": [2],
    }).to_csv(root / "mixed.csv", index=False)
    monkeypatch.setattr(
        "hhplab.results.package_audit._measure_mapping",
        lambda column: (("test:measure",), (f"test/{column}",))
        if column in {"allowed_measure", "restricted_measure"} else None,
    )
    monkeypatch.setattr(
        "hhplab.results.package_audit.declared_source_terms",
        lambda sources: {
            source_id: SourceRedistribution(
                "allowed" if source_id.endswith("allowed_measure") else "restricted",
                "allowed" if source_id.endswith("allowed_measure") else "restricted",
            )
            for source_id in sources
        },
    )

    report = audit_package(root)
    sources = report.files[0]["columns_by_source"]

    assert report.status == "fail"
    assert sources["test/allowed_measure"][0]["scope_allowed"] is True
    assert sources["test/restricted_measure"][0]["scope_allowed"] is False


def test_backing_note_citation_accepts_an_independently_pinned_other_finding_slug(tmp_path):
    root = tmp_path / "package"
    root.mkdir()
    citation = _citation_package(root, finding_slug="a-different-study")
    mapping = _reviewed_citation_package_map(root, tmp_path)

    report = audit_package(root, column_map=mapping)

    assert report.status == "pass"
    citation_report = next(
        item for item in report.files if item["path"].endswith(citation.name)
    )
    assert citation_report["unmapped_columns"] == []
    assert citation_report["citation_index"] == {
        "references": 1,
        "binding": "reviewed_table_digest_and_note_evidence",
        "source_values_recomputed": False,
    }


@pytest.mark.parametrize("field", ["method_sha256", "source_sha256", "values_sha256"])
def test_citation_digest_substitution_invalidates_review_even_with_new_sidecar(tmp_path, field):
    root = tmp_path / "package"
    citation = _citation_package(root)
    mapping = _reviewed_citation_package_map(root, tmp_path)
    with citation.open(newline="") as stream:
        row = next(csv.DictReader(stream))
    row[field] = "f" * 64
    with citation.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=CITATION_COLUMNS)
        writer.writeheader()
        writer.writerow(row)
    sidecar = citation.parent.parent / "r1.json"
    record = json.loads(sidecar.read_bytes())
    record["investigation_records"][0]["evidence"][0]["sha256"] = hashlib.sha256(
        citation.read_bytes()
    ).hexdigest()
    sidecar.write_text(json.dumps(record))
    with pytest.raises(ValueError, match="does not match audited tables"):
        audit_package(root, column_map=mapping)


def test_ordinary_backing_note_csv_assets_keep_source_terms_checks(tmp_path):
    root = tmp_path / "package"
    root.mkdir()
    asset_dir = root / "findings" / "some-study" / "backing-notes" / "some-note" / "assets"
    asset_dir.mkdir(parents=True)
    pd.DataFrame({"area_id": ["a"], "zori": [2000]}).to_csv(asset_dir / "estimate.csv", index=False)

    report = audit_package(root)

    assert report.status == "fail"
    item = report.files[0]
    assert "zillow/zori" in item["columns_by_source"]
    assert item["columns_by_source"]["zillow/zori"][0]["scope_allowed"] is False


@pytest.mark.parametrize("fault", ["none", "changed", "override", "extra", "unknown", "restricted"])
def test_reviewed_columns_are_bound_to_package_and_never_grant_terms(tmp_path, fault):
    root = tmp_path / "review"
    root.mkdir()
    path = root / "cases.csv"
    path.write_text("area_id,delta_rate,zori\na,3,2\n" if fault == "override"
                    else "area_id,delta_rate\na,3\n")
    baseline = audit_package(root)
    assert baseline.status == "fail"
    rule = {"paths": ["cases.csv"], "columns": ["delta_rate"],
            "inputs": ["pit_unsheltered", "population"]}
    if fault == "override":
        rule["columns"].append("zori")
    if fault == "extra":
        rule["paths"].append("missing.csv")
    if fault == "unknown":
        rule["inputs"].append("unknown_factor")
    if fault == "restricted":
        rule["inputs"].append("zori")
    if fault == "changed":
        path.write_text("area_id,delta_rate\na,4\n")
    mapping = tmp_path / "review.json"
    mapping.write_text(json.dumps({"audited_tables_sha256": baseline.audited_tables_sha256,
                                   "rules": [rule]}))
    if fault in {"unknown", "changed"}:
        with pytest.raises(ValueError):
            audit_package(root, column_map=mapping)
        return
    report = audit_package(root, column_map=mapping)
    assert report.column_map_sha256
    assert report.status == ("pass" if fault == "none" else "fail")
    if fault == "none":
        assert set(report.files[0]["columns_by_source"]) == {"hud/pit", "census/pep"}


@pytest.mark.parametrize(
    ("filename", "columns", "expected"),
    [
        ("research-fit.csv", (*PUBLISH_KEYS, "n"), "pass"),
        ("research-coefficients.csv", (*PUBLISH_KEYS, "units", "estimate"), "pass"),
        ("beds-estimates.csv", PLOT_COLUMNS, "pass"),
        ("study-exclusions.csv",
         ("anchor_cbsa", "scope", "reason", "decision", "decided_on"), "pass"),
        ("other.csv", PLOT_COLUMNS, "fail"),
        ("beds-estimates.csv", ("units", "estimate"), "fail"),
        ("beds-estimates.csv", (*PLOT_COLUMNS, "zori"), "fail"),
        ("beds-estimates.csv", (*PLOT_COLUMNS, "unreviewed_value"), "fail"),
    ],
)
def test_publication_metadata_scope(tmp_path, filename, columns, expected):
    pd.DataFrame(columns=columns).to_csv(tmp_path / filename, index=False)
    assert audit_package(tmp_path).to_dict()["status"] == expected


def test_research_artifact_binding_reports_aggregate_model_outputs(tmp_path):
    reports = _research_binding_fixture(tmp_path)
    assert _research_artifact_bindings(tmp_path, reports) == []
    for report in reports:
        assert report["scope"] == "aggregate"
        assert report["columns_by_source"] == {}
        assert report["terms"] is None
        assert report["permission_assumptions"] == []
        assert report["non_measure_columns"]
        assert report["artifact_use"] == {
            "use": "model_outputs",
            "source_table": "results/regression_estimates.parquet"
            if report["path"].endswith("research-coefficients.csv")
            else "results/regression_fit.parquet",
            "sha256": hashlib.sha256(
                (tmp_path / report["path"]).read_bytes()
            ).hexdigest(),
            "assumed_sources": ["census/acs1_acs5_sae"],
        }


@pytest.mark.parametrize("fault", ["value", "wrong-use", "permissions-digest", "assumption"])
def test_research_artifact_binding_rejects_false_parent_or_permissions(tmp_path, fault):
    reports = _research_binding_fixture(tmp_path, fault=fault)
    errors = _research_artifact_bindings(tmp_path, reports)
    assert errors
    assert all("provenance.json" in error for error in errors)


@pytest.mark.parametrize(
    ("column", "expected_sources"),
    [
        pytest.param("zori", ("zillow/zori",), id="zori-value"),
        pytest.param("release_last_all_column_beds", ("hud/hic",), id="release-beds"),
        pytest.param("dec5_first_unsheltered_pit", ("hud/pit",), id="comparison-count"),
        pytest.param(
            "first_sheltered_count_adjusted_prior",
            ("hud/pit", "hhplab/augmented_msa_count_curation"),
            id="sheltered-exclusion",
        ),
        pytest.param("first_population_zori_prior", ("zillow/zori",), id="restricted-suffix"),
        pytest.param("first_zori", ("zillow/zori",), id="first-prefix"),
        pytest.param("last_zori", ("zillow/zori",), id="last-prefix"),
        pytest.param("source_ref_zori", ("zillow/zori",), id="zori-suffix-is-restricted"),
        pytest.param("zori_coverage_ratio", ("zillow/zori",), id="zori-measure"),
        pytest.param(
            "last_unemployment_rate_matched_2023_25",
            ("bls/laus", "fred/bls_laus_supplement"),
            id="biennial-matched-months",
        ),
        pytest.param(
            "first_unemployment_rate_annual_m13",
            ("bls/laus", "fred/bls_laus_supplement", "usda/ers_county_laus"),
            id="prefix-and-annual-suffix",
        ),
    ],
)
def test_measure_column_normalization(column, expected_sources):
    assert _measure_sources(column) == expected_sources


def test_measure_mapping_reports_dictionary_measure_id_and_exact_source():
    assert _measure_mapping("first_pit_unsheltered") == (
        ("pit:pit_unsheltered",),
        ("hud/pit",),
    )
    assert _measure_mapping("first_zori") == (
        ("zori:zori_coc",),
        ("zillow/zori",),
    )


def test_old_driver_package_fails_and_fixed_package_passes(tmp_path):
    old_package = tmp_path / "old-driver-package"
    new_package = tmp_path / "fixed-driver-package"
    old_package.mkdir()
    new_package.mkdir()

    pd.DataFrame(columns=PRE_FIX_SIDEFILE_COLUMNS).to_csv(
        old_package / "augmented_pairs.csv", index=False
    )
    pd.DataFrame(columns=POST_FIX_SIDEFILE_COLUMNS).to_csv(
        new_package / "augmented_pairs.csv", index=False
    )
    pd.DataFrame({"area_id": ["a"], "pit_unsheltered": [1]}).to_parquet(
        new_package / "source-panel.parquet", index=False
    )

    old_report = audit_package(old_package).to_dict()
    new_report = audit_package(new_package).to_dict()

    assert old_report["status"] == "fail"
    old_sidefile = next(
        item for item in old_report["files"] if item["path"] == "augmented_pairs.csv"
    )
    assert old_sidefile["status"] == "fail"
    assert "zillow/zori" in old_sidefile["columns_by_source"]
    assert (
        old_sidefile["columns_by_source"]["zillow/zori"][0]["terms"]["row_level"]
        == RedistributionStatus.RESTRICTED.value
    )

    assert new_report["status"] == "pass"
    assert len(new_report["audited_tables_sha256"]) == 64


def test_unmapped_columns_fail_separately_from_non_measure_columns(tmp_path):
    pd.DataFrame(
        {
            "area_id": ["augmented-10000"],
            "year": [2024],
            "mystery_measure": [123],
        }
    ).to_csv(tmp_path / "pairs.csv", index=False)

    report = audit_package(tmp_path).to_dict()
    item = report["files"][0]

    assert report["status"] == "fail"
    assert item["unmapped_columns"] == ["mystery_measure"]
    assert {"area_id", "year"} <= set(item["non_measure_columns"])


def test_forest_column_map_cannot_replace_missing_provenance(tmp_path):
    package = tmp_path / "audit"
    relative = "findings/example/data/comparison.csv"
    path = package / relative
    path.parent.mkdir(parents=True)
    columns = ["replay_sha256", "roster_sha256", "membership_sha256"]
    pd.DataFrame([["a" * 64] * len(columns)], columns=columns).to_csv(path, index=False)
    review = tmp_path / "map.json"
    review.write_text(json.dumps({
        "audited_tables_sha256": audit_package(package).audited_tables_sha256,
        "rules": [{"paths": [relative], "columns": columns, "inputs": ["pit_unsheltered"]}],
    }))
    report = audit_package(package, column_map=review)
    assert report.status == "fail"
    assert any("--forest-source" in error for error in report.errors)


def test_audit_package_cli_emits_json_and_failure_exit_code(tmp_path):
    pd.DataFrame(
        {"area_id": ["augmented-10000"], "year": [2024], "zori": [2000.0]}
    ).to_csv(tmp_path / "pairs.csv", index=False)

    result = RUNNER.invoke(results_app, ["audit-package", str(tmp_path), "--json"])

    assert result.exit_code == 1
    payload = json.loads(result.stdout)
    assert payload["status"] == "fail"
    assert payload["files"][0]["path"] == "pairs.csv"


@pytest.mark.parametrize("table_format", ["csv", "parquet"], ids=["csv", "parquet"])
@pytest.mark.parametrize(
    "location", ["bundle", "side-file"], ids=["inside-bundle", "outside-bundle"]
)
@pytest.mark.parametrize("column", ["zori", "first_zori", "last_zori"])
def test_audit_package_cli_rejects_restricted_values_in_every_package_table(
    tmp_path, table_format, location, column
):
    package = tmp_path / "public-package"
    bundle_tables = package / "results-bundle" / "tables"
    bundle_tables.mkdir(parents=True)
    side_files = package / "comparison-tables"
    side_files.mkdir()
    destination = bundle_tables if location == "bundle" else side_files
    table_path = destination / f"{column}.{table_format}"
    clean_data = pd.DataFrame(
        {"area_id": ["augmented-10000"], "year": [2024], "pit_unsheltered": [12]}
    )
    if table_format == "csv":
        clean_data.to_csv(table_path, index=False)
    else:
        clean_data.to_parquet(table_path, index=False)

    clean_result = RUNNER.invoke(
        cli_app, ["results", "audit-package", str(package), "--json"]
    )

    assert clean_result.exit_code == 0
    assert json.loads(clean_result.stdout)["status"] == "pass"

    restricted_data = clean_data.assign(**{column: [2000.0]})
    if table_format == "csv":
        restricted_data.to_csv(table_path, index=False)
    else:
        restricted_data.to_parquet(table_path, index=False)

    restricted_result = RUNNER.invoke(
        cli_app, ["results", "audit-package", str(package), "--json"]
    )

    assert restricted_result.exit_code == 1
    payload = json.loads(restricted_result.stdout)
    assert payload["status"] == "fail"
    relative_path = table_path.relative_to(package).as_posix()
    report = next(item for item in payload["files"] if item["path"] == relative_path)
    assert report["status"] == "fail"
    zori = report["columns_by_source"]["zillow/zori"]
    assert any(item["column"] == column for item in zori)
    assert all(item["scope_allowed"] is False for item in zori)
    assert all(
        item["terms"]["row_level"] == RedistributionStatus.RESTRICTED.value
        for item in zori
    )


@pytest.mark.parametrize(
    ("csv_text", "message"),
    [
        pytest.param("area_id,area_id\na,a\n", "duplicate column headers", id="duplicate-header"),
        pytest.param(",year\na,2024\n", "empty column header", id="empty-header"),
        pytest.param("area_id,year\na,2024,extra\n", "expected 2", id="extra-cell"),
    ],
)
def test_malformed_csv_schema_fails_the_audit(tmp_path, csv_text, message):
    (tmp_path / "bad.csv").write_text(csv_text)

    report = audit_package(tmp_path).to_dict()

    assert report["status"] == "fail"
    assert any(message in error for error in report["errors"])


def test_symlinked_table_is_rejected(tmp_path):
    outside_file = tmp_path / "outside.csv"
    outside_file.write_text("area_id\na\n")
    package = tmp_path / "package"
    package.mkdir()
    (package / "linked.csv").symlink_to(outside_file)

    report = audit_package(package).to_dict()

    assert report["status"] == "fail"
    assert any("linked package paths" in error for error in report["errors"])


def test_symlinked_table_directory_is_rejected(tmp_path):
    package = tmp_path / "package"
    package.mkdir()
    pd.DataFrame({"area_id": ["a"]}).to_csv(package / "clean.csv", index=False)
    outside = tmp_path / "outside"
    outside.mkdir()
    pd.DataFrame({"area_id": ["a"], "zori": [2000.0]}).to_csv(
        outside / "restricted.csv", index=False
    )
    (package / "linked-tables").symlink_to(outside, target_is_directory=True)

    result = RUNNER.invoke(results_app, ["audit-package", str(package), "--json"])

    assert result.exit_code == 1
    payload = json.loads(result.stdout)
    assert payload["status"] == "fail"
    assert any(
        "linked-tables" in error and "linked package paths" in error
        for error in payload["errors"]
    )


def test_digest_covers_tables_and_excludes_json_verification_receipt(tmp_path):
    table = tmp_path / "pairs.csv"
    table.write_text("area_id,year\na,2024\n")
    receipt = tmp_path / "verification_receipt.json"
    receipt.write_text('{"audit": "first"}')
    first_digest = audit_package(tmp_path).audited_tables_sha256
    receipt.write_text('{"audit": "second"}')
    same_table_digest = audit_package(tmp_path).audited_tables_sha256
    table.write_text("area_id,year\na,2025\n")
    changed_table_digest = audit_package(tmp_path).audited_tables_sha256

    assert first_digest == same_table_digest
    assert changed_table_digest != first_digest


@pytest.mark.parametrize(
    ("columns", "schema_name"),
    [
        pytest.param(CORRELATION_COLUMNS[:9], "historical", id="historical-9-columns"),
        pytest.param(CORRELATION_COLUMNS, "current", id="current-15-columns"),
    ],
)
@pytest.mark.parametrize("table_format", ["csv", "parquet"], ids=["csv", "parquet"])
def test_empty_correlations_export_accepts_exact_historical_and_current_schemas(
    tmp_path, columns, schema_name, table_format,
):
    path = tmp_path / f"correlations.{table_format}"
    if table_format == "parquet":
        table = pq.read_table(pa.BufferReader(_result_table_parquet("correlations", [])))
        pq.write_table(table.select(columns), path)
    elif columns == CORRELATION_COLUMNS:
        path.write_bytes(render_tables({"correlations": []})["correlations.csv"])
    else:
        # The historical nine-column form predates the current Results exporter.
        path.write_text(",".join(columns) + "\n")

    report = audit_package(tmp_path)

    assert report.status == "pass", (schema_name, report.errors)
    assert report.files[0]["unmapped_columns"] == []
    exported_columns = list(pd.read_csv(path).columns) if table_format == "csv" else list(
        pd.read_parquet(path).columns
    )
    assert exported_columns == list(columns)


@pytest.mark.parametrize("table_format", ["csv", "parquet"], ids=["csv", "parquet"])
def test_lagged_export_rejects_current_correlation_schema(tmp_path, table_format):
    path = tmp_path / f"lagged_associations.{table_format}"
    if table_format == "csv":
        path.write_bytes(render_tables({"correlations": []})["correlations.csv"])
    else:
        path.write_bytes(_result_table_parquet("correlations", []))

    report = audit_package(tmp_path)

    assert report.status == "fail"
    if table_format == "parquet":
        assert "unreviewed nested Parquet column: partial_controls" in report.errors[0]
    else:
        assert "partial_controls" in report.files[0]["unmapped_columns"]


@pytest.mark.parametrize("name", ["fit.csv", "correlations.csv", "correlations.parquet"])
def test_export_filename_alone_cannot_authorize_result_fields(tmp_path, name):
    path = tmp_path / name
    if name == "fit.csv":
        path.write_text("adjusted_r_squared_reason\nprivate\n")
    elif name == "correlations.csv":
        path.write_text("partial_controls,control_rank\n[],0\n")
    else:
        pq.write_table(pa.table({"partial_controls": [["population"]]}), path)
    assert audit_package(tmp_path).status == "fail"


@pytest.mark.parametrize("field", ["partial_controls", "control_rank"])
def test_empty_correlation_parquet_checks_physical_types(tmp_path, field):
    table = pq.read_table(pa.BufferReader(_result_table_parquet("correlations", [])))
    wrong = table.set_column(table.schema.get_field_index(field), field, pa.array([], pa.string()))
    pq.write_table(wrong, tmp_path / "correlations.parquet")
    report = audit_package(tmp_path)
    assert report.status == "fail"
    assert f"{field} has invalid type" in report.errors[0]


def _valid_correlation_row():
    return {
        "analysis": "partial", "variant": "base", "col_a": "measure_a",
        "col_b": "measure_b", "kind": "pearson", "r": 0.5, "n": 12,
        "status": "evaluated", "reason": None,
        "partial_controls": ["population", "income"], "control_rank": 2,
        "df": 8.0, "p": 0.06, "p_status": "evaluated", "p_reason": None,
    }


def _valid_fit_row():
    return {
        "analysis": "fit", "variant": "base", "sample_source": "resolved_sample",
        "n": 10, "n_clusters": None, "design_rank": 2, "k_dof": 2, "df_resid": 8,
        "r2": 0.5, "r2_status": "evaluated", "r2_reason": None,
        "r2_within": 0.4, "r2_within_status": "evaluated",
        "r2_within_reason": None, "absorbed": ["year", "geo_id"],
        "adjusted_r_squared": 0.42, "adjusted_r_squared_status": "evaluated",
        "adjusted_r_squared_reason": None,
    }


_HISTORICAL_FIT_OMITTED_COLUMNS = (
    "adjusted_r_squared", "adjusted_r_squared_status", "adjusted_r_squared_reason",
)


def _write_fit_export(
    path, table_format, *, historical=False, null_reason_label="", absorbed=None,
):
    """Write exporter-produced fit bytes, optionally in the historical schema form."""
    row = _valid_fit_row()
    if absorbed is not None:
        row["absorbed"] = absorbed
    if table_format == "parquet":
        table = pq.read_table(
            pa.BufferReader(_result_table_parquet("regression_fit", [row]))
        )
        if historical:
            table = table.drop(list(_HISTORICAL_FIT_OMITTED_COLUMNS))
        pq.write_table(table, path)
        return

    exported = render_tables({"regression_fit": [row]})["fit.csv"]
    reader = csv.DictReader(exported.decode("utf-8").splitlines())
    columns = list(reader.fieldnames or [])
    record = next(reader)
    if historical:
        columns = [
            column for column in columns if column not in _HISTORICAL_FIT_OMITTED_COLUMNS
        ]
    if null_reason_label:
        for column in ("r2_reason", "r2_within_reason"):
            if record[column] == "":
                record[column] = null_reason_label
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns, lineterminator="\n")
        writer.writeheader()
        writer.writerow({column: record[column] for column in columns})


@pytest.mark.parametrize(
    ("table_format", "historical", "null_reason_label", "absorbed"),
    [
        pytest.param("csv", True, "Not evaluated", ["year", "geo_id"],
                     id="after-rise-historical-csv"),
        pytest.param("csv", True, "", [], id="same-year-historical-csv-empty-list"),
        pytest.param("csv", False, "", ["geography"], id="current-fit-csv-geography"),
        pytest.param("csv", True, "", ["msa_id", "year"], id="historical-poverty-csv"),
        pytest.param("csv", False, "", ["region_year"], id="current-qcew-csv"),
        pytest.param("parquet", True, "", ["msa_id", "primary_state_year"],
                     id="historical-overdose-parquet"),
        pytest.param("parquet", False, "", ["primary_state_year"], id="current-qcew-parquet"),
        pytest.param("parquet", True, "", ["year", "geo_id"], id="historical-fit-parquet"),
        pytest.param("parquet", False, "", [], id="current-fit-parquet-empty-list"),
    ],
)
def test_regression_fit_absorbed_string_list_is_valid_only_in_exact_exports(
    tmp_path, table_format, historical, null_reason_label, absorbed,
):
    path = tmp_path / (
        "fit.csv" if table_format == "csv" else "regression_fit.parquet"
    )
    _write_fit_export(
        path, table_format, historical=historical, null_reason_label=null_reason_label,
        absorbed=absorbed,
    )

    report = audit_package(tmp_path)

    assert report.status == "pass", report.errors


@pytest.mark.parametrize(
    ("filename", "table_format"),
    [
        pytest.param("other.csv", "csv", id="csv-name-not-authorized"),
        pytest.param("other.parquet", "parquet", id="parquet-name-not-authorized"),
    ],
)
def test_absorbed_list_is_not_authorized_under_unrelated_filename(
    tmp_path, filename, table_format,
):
    _write_fit_export(tmp_path / filename, table_format)

    report = audit_package(tmp_path)

    assert report.status == "fail"


@pytest.mark.parametrize(
    ("table_format", "fault"),
    [
        pytest.param("csv", "arbitrary-text", id="csv-arbitrary-text"),
        pytest.param("csv", "malformed-schema", id="csv-malformed-schema"),
        pytest.param("csv", "malformed-list", id="csv-malformed-list"),
        pytest.param("csv", "nonstring-list-value", id="csv-nonstring-list-value"),
        pytest.param("parquet", "malformed-schema", id="parquet-malformed-schema"),
        pytest.param("parquet", "integer-list", id="parquet-integer-list"),
        pytest.param("parquet", "struct-list", id="parquet-struct-list"),
        pytest.param("parquet", "null-item", id="parquet-null-item"),
    ],
)
def test_regression_fit_rejects_noncanonical_absorbed_fields(tmp_path, table_format, fault):
    path = tmp_path / ("fit.csv" if table_format == "csv" else "regression_fit.parquet")
    if table_format == "csv" and fault == "arbitrary-text":
        path.write_text("absorbed\nprivate payload\n")
    elif table_format == "csv" and fault == "malformed-schema":
        _write_fit_export(path, table_format)
        with path.open(newline="") as stream:
            rows = list(csv.reader(stream))
        rows[0].append("unreviewed_field")
        rows[1].append("extra")
        with path.open("w", newline="") as stream:
            csv.writer(stream, lineterminator="\n").writerows(rows)
    elif table_format == "csv" and fault == "malformed-list":
        _write_fit_export(path, table_format)
        _mutate_result_csv(path, "absorbed", "year")
    elif table_format == "csv" and fault == "nonstring-list-value":
        _write_fit_export(path, table_format)
        _mutate_result_csv(path, "absorbed", '["year", 5]')
    elif table_format == "parquet":
        table = pq.read_table(
            pa.BufferReader(_result_table_parquet("regression_fit", [_valid_fit_row()]))
        )
        index = table.schema.get_field_index("absorbed")
        if fault == "malformed-schema":
            table = table.drop(["adjusted_r_squared_reason"])
        elif fault == "integer-list":
            table = table.set_column(index, "absorbed", pa.array([[1]], type=pa.list_(pa.int64())))
        elif fault == "struct-list":
            item_type = pa.struct([pa.field("name", pa.string())])
            table = table.set_column(
                index, "absorbed",
                pa.array([[{"name": "year"}]], type=pa.list_(item_type)),
            )
        else:
            table = table.set_column(
                index, "absorbed", pa.array([[None]], type=pa.list_(pa.string()))
            )
        pq.write_table(table, path)

    report = audit_package(tmp_path)

    assert report.status == "fail"
    assert report.errors or report.files[0]["status"] == "fail"


@pytest.mark.parametrize(
    ("table_format", "historical"),
    [
        pytest.param("csv", True, id="historical-csv"),
        pytest.param("csv", False, id="current-csv"),
        pytest.param("parquet", True, id="historical-parquet"),
        pytest.param("parquet", False, id="current-parquet"),
    ],
)
@pytest.mark.parametrize(
    "absorbed",
    [
        pytest.param(["private_payload"], id="unknown-fixed-effect"),
        pytest.param(["msa_id", "primary_state_year_extra"], id="unreviewed-state-year-suffix"),
        pytest.param(["region_year "], id="region-year-trailing-space"),
        pytest.param(["year", "year"], id="duplicate-fixed-effect"),
        pytest.param(["year", "unreviewed text"], id="mixed-fixed-effects"),
    ],
)
def test_regression_fit_rejects_invalid_absorbed_names_in_both_schemas(
    tmp_path, table_format, historical, absorbed,
):
    path = tmp_path / ("fit.csv" if table_format == "csv" else "regression_fit.parquet")
    _write_fit_export(path, table_format, historical=historical, absorbed=absorbed)

    report = audit_package(tmp_path)

    assert report.status == "fail"
    assert "absorbed" in report.errors[0]


@pytest.mark.parametrize("filename", ["regression_fit.parquet", "unrelated.parquet"])
@pytest.mark.parametrize("absorbed", [["year"], ["unreviewed text"]], ids=["key", "text"])
def test_absorbed_parquet_requires_exact_filename_and_schema(tmp_path, filename, absorbed):
    pq.write_table(
        pa.table({"absorbed": pa.array([absorbed], type=pa.list_(pa.string()))}),
        tmp_path / filename,
    )

    report = audit_package(tmp_path)

    assert report.status == "fail"
    assert report.errors


def _write_correlations_csv(path, row):
    rows = render_tables({"correlations": [row]})["correlations.csv"]
    path.write_bytes(rows)


def _mutate_result_csv(path, column, value):
    with path.open(newline="") as stream:
        reader = csv.DictReader(stream)
        columns = reader.fieldnames
        row = next(reader)
    row[column] = value
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns, lineterminator="\n")
        writer.writeheader()
        writer.writerow(row)


def test_correlation_export_accepts_partial_controls_and_control_rank(tmp_path):
    _write_correlations_csv(tmp_path / "correlations.csv", _valid_correlation_row())

    report = audit_package(tmp_path)

    assert report.status == "pass", report.errors
    assert report.files[0]["unmapped_columns"] == []
    assert {"partial_controls", "control_rank"} <= set(report.files[0]["non_measure_columns"])


def test_correlation_parquet_accepts_exporter_typed_string_list_controls(tmp_path):
    path = tmp_path / "correlations.parquet"
    path.write_bytes(_result_table_parquet("correlations", [_valid_correlation_row()]))

    report = audit_package(tmp_path)

    assert report.status == "pass", report.errors
    assert report.files[0]["unmapped_columns"] == []


@pytest.mark.parametrize(
    ("column", "replacement_type"),
    [
        pytest.param("partial_controls", "integer-list", id="nested-numeric-controls"),
        pytest.param("partial_controls", "object-list", id="nested-object-controls"),
        pytest.param("reason", "object", id="nested-reason-payload"),
        pytest.param("unreviewed_values", "string-list", id="unreviewed-list-column"),
    ],
)
def test_correlation_parquet_rejects_noncanonical_nested_schema(
    tmp_path, column, replacement_type,
):
    table = pq.read_table(
        pa.BufferReader(_result_table_parquet("correlations", [_valid_correlation_row()]))
    )
    if replacement_type == "integer-list":
        replacement = pa.array([[1, 2]], type=pa.list_(pa.int64()))
    elif replacement_type == "object-list":
        item_type = pa.struct([pa.field("name", pa.string())])
        replacement = pa.array([[{"name": "population"}]], type=pa.list_(item_type))
    elif replacement_type == "object":
        replacement = pa.array([{"payload": "restricted"}], type=pa.struct([
            pa.field("payload", pa.string()),
        ]))
    else:
        replacement = pa.array([["opaque"]], type=pa.list_(pa.string()))
    if column in CORRELATION_COLUMNS:
        table = table.set_column(table.schema.get_field_index(column), column, replacement)
    else:
        table = table.append_column(column, replacement)
    pq.write_table(table, tmp_path / "correlations.parquet")

    report = audit_package(tmp_path)

    assert report.status == "fail"
    assert any("nested Parquet column" in error for error in report.errors)


@pytest.mark.parametrize(
    ("column", "value"),
    [
        pytest.param("control_rank", "3", id="rank-exceeds-control-count"),
        pytest.param("partial_controls", "not-json", id="controls-not-json"),
        pytest.param("partial_controls", '["not a column","income"]', id="invalid-control-name"),
        pytest.param("partial_controls", '["measure_a","income"]', id="control-overlap"),
        pytest.param("partial_controls", '["population","population"]', id="duplicate-control"),
        pytest.param("status", "unknown", id="invalid-result-status"),
        pytest.param("reason", "{\"unexpected\":\"payload\"}", id="reason-payload"),
        pytest.param("kind", "spearman", id="controls-with-non-pearson-kind"),
    ],
)
def test_correlation_csv_rejects_invalid_controls_and_result_states(tmp_path, column, value):
    path = tmp_path / "correlations.csv"
    _write_correlations_csv(path, _valid_correlation_row())
    _mutate_result_csv(path, column, value)

    report = audit_package(tmp_path)

    assert report.status == "fail"
    assert report.errors


@pytest.mark.parametrize("table_format", ["csv", "parquet"], ids=["csv", "parquet"])
def test_regression_fit_exports_accept_adjusted_r_squared_contract_fields(tmp_path, table_format):
    row = _valid_fit_row()
    path = tmp_path / f"{'regression_fit' if table_format == 'parquet' else 'fit'}.{table_format}"
    if table_format == "csv":
        path.write_bytes(render_tables({"regression_fit": [row]})["fit.csv"])
    else:
        path.write_bytes(_result_table_parquet("regression_fit", [row]))

    report = audit_package(tmp_path)

    assert report.status == "pass", report.errors
    assert report.files[0]["unmapped_columns"] == []
    assert {
        "adjusted_r_squared", "adjusted_r_squared_status", "adjusted_r_squared_reason",
    } <= set(report.files[0]["non_measure_columns"])


@pytest.mark.parametrize(
    ("column", "value"),
    [
        pytest.param("adjusted_r_squared_status", "unknown", id="invalid-status"),
        pytest.param("adjusted_r_squared_reason", "unreviewed-reason", id="unknown-reason"),
        pytest.param("adjusted_r_squared", "not-a-number", id="invalid-number"),
        pytest.param("adjusted_r_squared", "1234", id="above-one"),
    ],
)
def test_regression_fit_csv_rejects_invalid_adjusted_r_squared_fields(tmp_path, column, value):
    path = tmp_path / "fit.csv"
    path.write_bytes(render_tables({"regression_fit": [_valid_fit_row()]})["fit.csv"])
    _mutate_result_csv(path, column, value)

    report = audit_package(tmp_path)

    assert report.status == "fail"
    assert report.errors


@pytest.mark.parametrize("table_format", ["csv", "parquet"], ids=["csv", "parquet"])
def test_canonical_result_schema_is_not_granted_under_another_filename(tmp_path, table_format):
    canonical = (
        render_tables({"correlations": []})["correlations.csv"]
        if table_format == "csv" else _result_table_parquet("correlations", [])
    )
    (tmp_path / f"other.{table_format}").write_bytes(canonical)

    report = audit_package(tmp_path)

    assert report.status == "fail"


@pytest.mark.parametrize("table_format", ["csv", "parquet"])
@pytest.mark.parametrize("reason", ["2sls_r_squared_not_reported", "unreviewed"])
def test_adjusted_r_squared_reason_must_come_from_estimator(tmp_path, table_format, reason):
    row = dict(_valid_fit_row(), adjusted_r_squared=None,
               adjusted_r_squared_status="not_evaluated", adjusted_r_squared_reason=reason)
    if table_format == "csv":
        (tmp_path / "fit.csv").write_bytes(render_tables({"regression_fit": [row]})["fit.csv"])
    else:
        (tmp_path / "regression_fit.parquet").write_bytes(
            _result_table_parquet("regression_fit", [row])
        )
    report = audit_package(tmp_path)
    assert report.status == ("fail" if reason == "unreviewed" else "pass")


def test_regression_fit_does_not_allow_arbitrary_nested_column(tmp_path):
    table = pq.read_table(
        pa.BufferReader(_result_table_parquet("regression_fit", [_valid_fit_row()]))
    )
    table = table.append_column("private_payload", pa.array([["unreviewed"]]))
    pq.write_table(table, tmp_path / "regression_fit.parquet")

    report = audit_package(tmp_path)

    assert report.status == "fail"
    assert any("unreviewed nested Parquet column: private_payload" in error
               for error in report.errors)


def test_row_keys_override_aggregate_filename(tmp_path):
    (tmp_path / "fit.csv").write_text("area_id,pit_sheltered\na,10\n")
    assert audit_package(tmp_path).files[0]["scope"] == "row_level"


@pytest.mark.parametrize("table_format", ["csv", "parquet"], ids=["csv", "parquet"])
def test_canonical_empty_lagged_table_passes_in_both_formats(tmp_path, table_format):
    path = tmp_path / f"lagged_associations.{table_format}"
    empty = pd.DataFrame(columns=LAGGED_ASSOCIATIONS_COLUMNS)
    if table_format == "csv":
        empty.to_csv(path, index=False)
    else:
        empty.to_parquet(path, index=False)

    report = audit_package(tmp_path)

    assert report.status == "pass"
    assert report.files[0]["unmapped_columns"] == []
    assert set(report.files[0]["non_measure_columns"]) == set(LAGGED_ASSOCIATIONS_COLUMNS)


@pytest.mark.parametrize("table_format", ["csv", "parquet"], ids=["csv", "parquet"])
def test_nonempty_lagged_table_does_not_receive_empty_table_exemption(tmp_path, table_format):
    path = tmp_path / f"lagged_associations.{table_format}"
    table = pd.DataFrame([{
        "analysis": "lag", "variant": "base", "outcome": "pit_unsheltered",
        "predictor": "zori", "lag": 1, "n": 3, "correlation": 0.5,
        "status": "evaluated", "reason": None,
    }], columns=LAGGED_ASSOCIATIONS_COLUMNS)
    if table_format == "csv":
        table.to_csv(path, index=False)
    else:
        table.to_parquet(path, index=False)

    report = audit_package(tmp_path)

    assert report.status == "fail"
    assert "outcome" in report.files[0]["unmapped_columns"]
    assert "predictor" in report.files[0]["unmapped_columns"]


@pytest.mark.parametrize("table_format", ["csv", "parquet"])
@pytest.mark.parametrize("columns", [
    pytest.param((*LAGGED_ASSOCIATIONS_COLUMNS, "unexpected"), id="extra"),
    pytest.param(LAGGED_ASSOCIATIONS_COLUMNS[::-1], id="reordered"),
])
def test_empty_lagged_table_with_noncanonical_header_fails(tmp_path, table_format, columns):
    path = tmp_path / f"lagged_associations.{table_format}"
    empty = pd.DataFrame(columns=columns)
    if table_format == "csv":
        empty.to_csv(path, index=False)
    else:
        empty.to_parquet(path, index=False)

    report = audit_package(tmp_path)

    assert report.status == "fail"
    assert {"outcome", "predictor"} <= set(report.files[0]["unmapped_columns"])


@pytest.mark.parametrize("table_format", ["csv", "parquet"], ids=["csv", "parquet"])
def test_empty_lagged_schema_under_another_filename_fails(tmp_path, table_format):
    path = tmp_path / f"other.{table_format}"
    empty = pd.DataFrame(columns=LAGGED_ASSOCIATIONS_COLUMNS)
    if table_format == "csv":
        empty.to_csv(path, index=False)
    else:
        empty.to_parquet(path, index=False)

    assert audit_package(tmp_path).status == "fail"
