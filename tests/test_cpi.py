"""Tests for BLS CPI-U ingest and recipe inflation adjustment.

Truth table for adjustment factors:

| value year | CPI-U | base year | base CPI-U | factor | 1000 adjusted |
|------------|-------|-----------|------------|--------|---------------|
| 2020       | 258.8 | 2022      | 292.7      | 1.131 | 1130.99       |
| 2022       | 292.7 | 2022      | 292.7      | 1.000 | 1000.00       |
"""

from __future__ import annotations

from unittest.mock import patch

import pandas as pd
import pytest

from hhplab.artifacts.naming.naming import cpi_u_filename, cpi_u_path
from hhplab.recipe.executor.core import ExecutionContext
from hhplab.recipe.executor.panel import _apply_inflation_adjustment
from hhplab.recipe.loader import load_recipe
from hhplab.recipe.recipe_schema import InflationAdjustmentPolicy, PanelPolicy
from hhplab.results.lineage import (
    ArtifactLineage,
    distribution_plan,
    permission_record,
    policy_rules_for_sources,
    resolve_permission_sources,
)
from hhplab.results.source_records import build_public_source_credits
from hhplab.schema.redistribution import (
    ArtifactScope,
    LicensePolicy,
    LicenseRule,
    PermissionTermsOrigin,
    RuleStatus,
    SourceRedistribution,
    UseCategory,
)
from hhplab.sources.bls.cpi.ingest import (
    CPI_U_ALL_ITEMS_SERIES_ID,
    CPI_U_ALL_ITEMS_SOURCE_ID,
    CPI_U_PRODUCER,
    fetch_cpi_u_annual_index,
    ingest_cpi_u,
)
from hhplab.sources.coverage import (
    list_core_source_coverage,
    source_credit,
)

CPI_FIXTURE = pd.DataFrame(
    {
        "year": [2020, 2021, 2022],
        "cpi_u": [258.8, 271.0, 292.7],
        "source_id": [CPI_U_ALL_ITEMS_SOURCE_ID] * 3,
        "producer": [CPI_U_PRODUCER] * 3,
        "product": ["cpi_u_all_items"] * 3,
        "series_id": [CPI_U_ALL_ITEMS_SERIES_ID] * 3,
        "seasonal_adjustment": ["not_seasonally_adjusted"] * 3,
        "geography": ["U.S. city average"] * 3,
        "period": ["M13"] * 3,
        "period_name": ["Annual"] * 3,
        "data_source": ["bls_cpi_u"] * 3,
        "source_ref": ["https://www.bls.gov/cpi/"] * 3,
        "ingested_at": ["2026-01-01T00:00:00+00:00"] * 3,
    }
)


@pytest.fixture
def recipe(tmp_path):
    """Minimal validated RecipeV1 used by executor context tests."""
    return load_recipe(
        {
            "version": 1,
            "name": "cpi-test-recipe",
            "universe": {"range": "2020-2022"},
            "targets": [
                {"id": "target", "geometry": {"type": "coc", "vintage": 2025}}
            ],
            "datasets": {},
        },
        source_base_dir=tmp_path,
    )


def _mock_cpi_response():
    return {
        "status": "REQUEST_SUCCEEDED",
        "message": [],
        "Results": {
            "series": [
                {
                    "seriesID": CPI_U_ALL_ITEMS_SERIES_ID,
                    "data": [
                        {
                            "year": "2022",
                            "period": "M13",
                            "periodName": "Annual",
                            "value": "292.7",
                        },
                        {
                            "year": "2021",
                            "period": "M13",
                            "periodName": "Annual",
                            "value": "271.0",
                        },
                        {
                            "year": "2020",
                            "period": "M13",
                            "periodName": "Annual",
                            "value": "258.8",
                        },
                    ],
                }
            ]
        },
    }


def test_fetch_cpi_u_annual_index_extracts_annual_rows() -> None:
    with patch("hhplab.sources.bls.cpi.ingest.httpx.Client") as mock_client:
        mock_response = mock_client.return_value.__enter__.return_value.post.return_value
        mock_response.json.return_value = _mock_cpi_response()

        result = fetch_cpi_u_annual_index(2020, 2022)

    assert list(result["year"]) == [2020, 2021, 2022]
    assert list(result["cpi_u"]) == [258.8, 271.0, 292.7]
    assert result["source_id"].unique().tolist() == [CPI_U_ALL_ITEMS_SOURCE_ID]
    assert result["seasonal_adjustment"].unique().tolist() == ["not_seasonally_adjusted"]
    assert result["geography"].unique().tolist() == ["U.S. city average"]


@pytest.mark.parametrize(
    ("field", "replacement", "error"),
    [
        ("seriesID", "CUSR0000SA0", "Expected only"),
        ("year", "2021", "Duplicate M13"),
        ("year", "2019", "Invalid CPI-U"),
        ("year", 2022.5, "Invalid M13"),
        ("value", "NaN", "Invalid CPI-U"),
        ("period", "M12", "missing requested year"),
    ],
)
def test_national_api_rejects_inconsistent_annual_data(field, replacement, error):
    body = _mock_cpi_response()
    series = body["Results"]["series"][0]
    target = series if field == "seriesID" else series["data"][0]
    target[field] = replacement
    with patch("hhplab.sources.bls.cpi.ingest.httpx.Client") as client:
        client.return_value.__enter__.return_value.post.return_value.json.return_value = body
        with pytest.raises(ValueError, match=error):
            fetch_cpi_u_annual_index(2020, 2022)


def test_ingest_cpi_u_writes_canonical_artifact(tmp_path) -> None:
    with patch(
        "hhplab.sources.bls.cpi.ingest.fetch_cpi_u_annual_index",
        return_value=CPI_FIXTURE[[
            "year", "cpi_u", "source_id", "producer", "product", "series_id",
            "seasonal_adjustment", "geography", "period", "period_name",
        ]],
    ):
        path = ingest_cpi_u(start_year=2020, end_year=2022, project_root=tmp_path)

    assert path == cpi_u_path(base_dir=tmp_path / "data")
    assert path.name == cpi_u_filename()
    written = pd.read_parquet(path)
    assert list(written.columns) == list(CPI_FIXTURE.columns)
    assert list(written["year"]) == [2020, 2021, 2022]
    assert written["source_id"].unique().tolist() == [CPI_U_ALL_ITEMS_SOURCE_ID]


@pytest.mark.parametrize(
    ("source_id", "product", "native_geo"),
    [
        pytest.param("bls/cpi_u_all_items", "cpi_u_all_items", "national", id="all-items"),
        pytest.param("bls/cpi_u_local_rent", "cpi_u_local_rent", "cpi_area", id="local-rent"),
    ],
)
def test_cpi_products_are_discoverable_with_bls_credit_and_permissions(
    source_id, product, native_geo,
):
    discovered = {spec.source_id: spec for spec in list_core_source_coverage()}
    spec = discovered[source_id]
    assert spec.product == product
    assert spec.native_geo == native_geo
    assert spec.redistribution == SourceRedistribution("allowed", "allowed")
    evidence = spec.redistribution_evidence[0]
    assert evidence.url == "https://www.bls.gov/opub/copyright-information.htm"
    assert "rendered text, not raw HTML" in evidence.scope
    assert evidence.evidence_sha256 == (
        "78025be2ed98b5757e919a9b15976b1ece652c4d5cb90e789dfb623676668773"
    )
    assert spec.first_year == (1913 if source_id.endswith("all_items") else 1984)

    permission = resolve_permission_sources([source_id])[source_id]
    assert permission.row_level == "allowed"
    assert permission.aggregate == "allowed"
    assert permission.terms_origin is PermissionTermsOrigin.CATALOG
    assert permission.evidence == (evidence,)

    credits = build_public_source_credits(
        [source_id],
        artifacts_by_source={source_id: ["table:cpi"]},
        terms_by_source={source_id: permission.terms.to_dict()},
    )
    credit, = credits["sources"]
    assert credit["source_id"] == source_id
    assert credit["producer"] == "U.S. Bureau of Labor Statistics"
    assert credit["credit_type"] == "requested"
    assert credit["license_status"] == "allowed"
    assert "Bureau of Labor Statistics" in credit["credit"]
    assert credit["artifacts"] == [{"id": "table:cpi", "path": "table:cpi"}]


@pytest.mark.parametrize("source_id", ["bls/cpi_u", "bls_cpi_u"])
def test_national_cpi_legacy_alias_resolves_to_catalog_terms_and_credit(source_id):
    permission = resolve_permission_sources([source_id])[source_id]
    assert permission.row_level == "allowed"
    assert permission.aggregate == "allowed"
    assert source_credit(source_id)["producer"] == "U.S. Bureau of Labor Statistics"


@pytest.mark.parametrize(
    ("reviewed_source_id", "requested_source_id"),
    [
        pytest.param("bls_cpi_u", "bls/cpi_u_all_items", id="legacy-rule-to-canonical"),
        pytest.param("bls/cpi_u_all_items", "bls_cpi_u", id="canonical-rule-to-legacy"),
        pytest.param("bls/cpi_u", "bls/cpi_u_all_items", id="provider-alias-to-canonical"),
    ],
)
def test_national_cpi_reviewed_rule_aliases_are_reciprocal_and_local_scoped(
    reviewed_source_id, requested_source_id,
):
    reviewed = LicensePolicy(
        "review/1",
        (LicenseRule(
            "restricted-cpi", reviewed_source_id, UseCategory.ORIGINAL_REDISTRIBUTION,
            RuleStatus.RESTRICTED,
        ),),
    )

    matched = policy_rules_for_sources(reviewed, (requested_source_id,))
    unmatched_local = policy_rules_for_sources(reviewed, ("bls/cpi_u_local_rent",))

    assert len(matched) == 1
    assert matched[0].source_id == requested_source_id
    assert matched[0].status is RuleStatus.RESTRICTED
    assert unmatched_local == ()


@pytest.mark.parametrize(
    ("row_level", "aggregate", "expected_row", "expected_aggregate"),
    [
        pytest.param("allowed", "allowed", "included", "included", id="allowed"),
        pytest.param("unknown", "unknown", "included", "included", id="assumed-aggregate"),
        pytest.param("restricted", "restricted", "withheld", "withheld", id="restricted"),
    ],
)
def test_cpi_upstream_decisions_propagate_through_results(
    row_level, aggregate, expected_row, expected_aggregate,
):
    source_id = "bls/cpi_u_local_rent"
    source = SourceRedistribution(row_level, aggregate)
    resolved = resolve_permission_sources([source_id], direct_terms={source_id: source})
    row = ArtifactLineage("rows/cpi.parquet", (source_id,), ArtifactScope.ROW_LEVEL)
    summary = ArtifactLineage("tables/cpi.csv", (source_id,), ArtifactScope.AGGREGATE)
    record = permission_record([row, summary], resolved)
    by_path = {item.path: item for item in record.artifacts}
    assert by_path[row.path].strict_disposition == expected_row
    assert by_path[summary.path].strict_disposition == expected_aggregate
    assert (source_id in by_path[row.path].strict_use_decision.assumed_sources) is (
        row_level == "unknown"
    )
    assert distribution_plan([row, summary], {source_id: source})["included"] == [
        path for path, expected in ((row.path, expected_row), (summary.path, expected_aggregate))
        if expected == "included"
    ]


@pytest.mark.parametrize(
    ("local_terms", "expected_row", "expected_aggregate"),
    [
        pytest.param(
            SourceRedistribution("allowed", "allowed"), "included", "included", id="allowed"
        ),
        pytest.param(
            SourceRedistribution("unknown", "unknown"), "included", "included",
            id="assumed-aggregate",
        ),
        pytest.param(
            SourceRedistribution("restricted", "restricted"), "withheld", "withheld",
            id="restricted",
        ),
    ],
)
def test_mixed_cpi_products_keep_combined_results_permissions(
    local_terms, expected_row, expected_aggregate,
):
    national_id = "bls/cpi_u_all_items"
    local_id = "bls/cpi_u_local_rent"
    upstream = {
        national_id: SourceRedistribution("allowed", "allowed"),
        local_id: local_terms,
    }
    resolved = resolve_permission_sources([national_id, local_id], direct_terms=upstream)
    row = ArtifactLineage(
        "rows/rent-and-deflator.parquet", (national_id, local_id), ArtifactScope.ROW_LEVEL
    )
    summary = ArtifactLineage(
        "tables/rent-and-deflator.csv", (national_id, local_id), ArtifactScope.AGGREGATE
    )

    record = permission_record([row, summary], resolved)
    by_path = {item.path: item for item in record.artifacts}
    assert by_path[row.path].strict_disposition == expected_row
    assert by_path[summary.path].strict_disposition == expected_aggregate
    assert (local_id in by_path[row.path].strict_use_decision.assumed_sources) is (
        local_terms.row_level == "unknown"
    )

    credits = build_public_source_credits(
        [national_id, local_id],
        terms_by_source={source_id: terms.to_dict() for source_id, terms in upstream.items()},
    )
    assert {source["source_id"] for source in credits["sources"]} == {national_id, local_id}
    credit_by_id = {source["source_id"]: source for source in credits["sources"]}
    assert credit_by_id[national_id]["license_status"] == "allowed"
    assert credit_by_id[local_id]["license_status"] == (
        "allowed" if local_terms.aggregate == "allowed"
        else "restricted" if local_terms.aggregate == "restricted" else "unknown"
    )


def test_recipe_inflation_adjustment_adds_base_year_dollar_columns(tmp_path, recipe) -> None:
    cpi_path = tmp_path / "data" / "curated" / "cpi" / cpi_u_filename()
    cpi_path.parent.mkdir(parents=True)
    CPI_FIXTURE.to_parquet(cpi_path)
    panel = pd.DataFrame(
        {
            "year": [2020, 2022],
            "median_gross_rent": [1000.0, 1000.0],
            "zori": [1500.0, 1500.0],
        }
    )
    policy = PanelPolicy(
        inflation_adjustment=InflationAdjustmentPolicy(
            base_year=2022,
            columns=["median_gross_rent", "zori"],
            factor_column="cpi_u_adjustment_factor",
        )
    )
    ctx = ExecutionContext(
        project_root=tmp_path,
        recipe=recipe,
    )

    adjusted, summary = _apply_inflation_adjustment(panel, policy=policy, ctx=ctx)

    factor_2020 = 292.7 / 258.8
    assert adjusted.loc[0, "median_gross_rent_2022_dollars"] == pytest.approx(
        1000.0 * factor_2020
    )
    assert adjusted.loc[1, "median_gross_rent_2022_dollars"] == pytest.approx(1000.0)
    assert adjusted.loc[0, "zori_2022_dollars"] == pytest.approx(1500.0 * factor_2020)
    assert adjusted.loc[0, "cpi_u_adjustment_factor"] == pytest.approx(factor_2020)
    assert summary is not None
    assert summary["base_year"] == 2022
    assert summary["output_columns"] == [
        "median_gross_rent_2022_dollars",
        "zori_2022_dollars",
    ]


def test_recipe_inflation_adjustment_reports_missing_cpi_year(tmp_path, recipe) -> None:
    cpi_path = tmp_path / "data" / "curated" / "cpi" / cpi_u_filename()
    cpi_path.parent.mkdir(parents=True)
    CPI_FIXTURE[CPI_FIXTURE["year"] != 2020].to_parquet(cpi_path)
    panel = pd.DataFrame({"year": [2020], "rent": [1000.0]})
    policy = PanelPolicy(
        inflation_adjustment=InflationAdjustmentPolicy(base_year=2022, columns=["rent"])
    )
    ctx = ExecutionContext(
        project_root=tmp_path,
        recipe=recipe,
    )

    with pytest.raises(Exception, match="missing panel year"):
        _apply_inflation_adjustment(panel, policy=policy, ctx=ctx)
