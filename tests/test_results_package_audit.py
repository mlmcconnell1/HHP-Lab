"""Tests for package-wide source-term auditing."""

from __future__ import annotations

import json

import pandas as pd
import pytest
from typer.testing import CliRunner

from hhplab.cli.main import app as cli_app
from hhplab.cli.results import results_app
from hhplab.results.package_audit import _measure_mapping, _measure_sources, audit_package
from hhplab.schema.redistribution import RedistributionStatus
from hhplab.schema.results import LAGGED_ASSOCIATIONS_COLUMNS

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
    ("column", "values", "status"),
    [
        pytest.param("absorbed", [["year"]], "pass", id="regression-fixed-effects"),
        pytest.param("absorbed", [{"zori": 1234}], "fail", id="nested-source-measure"),
    ],
)
def test_nested_parquet_requires_reviewed_schema(tmp_path, column, values, status):
    pd.DataFrame({column: values}).to_parquet(tmp_path / "regression_fit.parquet")
    assert audit_package(tmp_path).status == status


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
