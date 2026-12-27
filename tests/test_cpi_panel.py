"""Contract tests for CPI annual changes applied to panel rows."""

from __future__ import annotations

import math

import pandas as pd
import pytest

from hhplab.sources.bls.cpi.acquisition import (
    CPI_U_LOCAL_RENT_SOURCE_ID,
)
from hhplab.sources.bls.cpi.counties import CPI_COUNTIES
from hhplab.sources.bls.cpi.ingest import CPI_U_ALL_ITEMS_SERIES_ID, CPI_U_ALL_ITEMS_SOURCE_ID
from hhplab.sources.bls.cpi.panel import (
    CPI_PANEL_OUTPUT_COLUMNS,
    apply_cpi_changes,
)


def _annual(*, local_status: dict[tuple[str, int], tuple[str, str]] | None = None):
    local_status = local_status or {}
    rows = []
    national = {2017: 240.0, 2018: 250.0, 2019: 260.0, 2020: 270.0, 2021: 280.0}
    local = {2017: 100.0, 2018: 120.0, 2019: 132.0, 2020: 145.2, 2021: 159.72}
    for year, value in national.items():
        rows.append(
            {
                "series_id": CPI_U_ALL_ITEMS_SERIES_ID,
                "source_id": CPI_U_ALL_ITEMS_SOURCE_ID,
                "year": year,
                "period": "M13",
                "value": value,
                "status": "observed",
                "footnote_codes": "",
                "product": "cpi_u_all_items",
                "seasonal_adjustment": "not_seasonally_adjusted",
            }
        )
    for year, value in local.items():
        status, footnotes = local_status.get(("S49A", year), ("observed", ""))
        rows.append(
            {
                "series_id": "CUUSS49ASEHA",
                "source_id": CPI_U_LOCAL_RENT_SOURCE_ID,
                "year": year,
                "period": "S03",
                "value": value if status in {"observed", "flagged"} else None,
                "status": status,
                "footnote_codes": footnotes,
                "product": "cpi_u_local_rent",
                "seasonal_adjustment": "not_seasonally_adjusted",
            }
        )
    return pd.DataFrame(rows)


def _panel(*, year: int = 2020, anchor: str | int = 31080, counties=True):
    row = {"study_key": "sample-1", "msa_id": anchor, "year": year, "nominal": 0.10}
    if counties:
        row["county_set"] = sorted(CPI_COUNTIES["S49A"])
        row["start_county_set"] = sorted(CPI_COUNTIES["S49A"])
    return pd.DataFrame([row])


def test_historical_exact_match_computes_local_national_and_real_changes():
    panel = _panel()
    result, summary = apply_cpi_changes(
        panel,
        _annual(),
        counties_column="county_set",
        start_counties_column="start_county_set",
        nominal_column="nominal",
    )

    assert list(result.columns[-len(CPI_PANEL_OUTPUT_COLUMNS) - 1 :]) == [
        *CPI_PANEL_OUTPUT_COLUMNS,
        "cpi_real_change",
    ]
    assert result.loc[0, "cpi_start_year"] == 2018
    assert result.loc[0, "cpi_end_year"] == 2019
    assert result.loc[0, "cpi_area_code"] == "S49A"
    assert result.loc[0, "cpi_status"] == "exact"
    assert result.loc[0, "cpi_match_status"] == "observed"
    assert result.loc[0, "cpi_inflation_status"] == "observed"
    assert result.loc[0, "cpi_rent_change"] == pytest.approx(0.10)
    assert result.loc[0, "cpi_inflation"] == pytest.approx(0.04)
    assert result.loc[0, "cpi_real_rent_change"] == pytest.approx(1.10 / 1.04 - 1)
    assert result.loc[0, "cpi_real_change"] == pytest.approx(1.10 / 1.04 - 1)
    assert summary["coverage"] == {
        "cpi_rent_change": 1,
        "cpi_inflation": 1,
        "cpi_real_rent_change": 1,
        "cpi_real_change": 1,
    }


def test_historical_proxy_is_excluded_but_national_and_nominal_deflation_remain():
    result, _ = apply_cpi_changes(_panel(counties=False), _annual(), nominal_column="nominal")

    assert result.loc[0, "cpi_status"] == "proxy"
    assert result.loc[0, "cpi_match_status"] == "proxy_disallowed"
    assert pd.isna(result.loc[0, "cpi_rent_change"])
    assert pd.isna(result.loc[0, "cpi_real_rent_change"])
    assert result["cpi_rent_change"].dtype == "float64"
    assert result.loc[0, "cpi_inflation"] == pytest.approx(260.0 / 250.0 - 1)
    assert result.loc[0, "cpi_real_change"] == pytest.approx(1.10 / 1.04 - 1)


def test_legacy_mode_allows_explicit_proxy_and_year_offset_is_applied():
    panel = _panel(year=2021, counties=False)
    result, summary = apply_cpi_changes(panel, _annual(), mode="legacy_prices", year_offset=0)

    assert result.loc[0, "cpi_start_year"] == 2020
    assert result.loc[0, "cpi_end_year"] == 2021
    assert result.loc[0, "cpi_status"] == "proxy"
    assert result.loc[0, "cpi_match_status"] == "observed"
    assert result.loc[0, "cpi_rent_change"] == pytest.approx(0.10)
    assert summary["mode"] == "legacy_prices"


def test_changed_historical_transition_suppresses_local_change_only():
    panel = _panel(year=2019)
    result, _ = apply_cpi_changes(
        panel,
        _annual(),
        counties_column="county_set",
        nominal_column="nominal",
    )

    assert result.loc[0, "cpi_start_year"] == 2017
    assert result.loc[0, "cpi_end_year"] == 2018
    assert result.loc[0, "cpi_status"] == "changed_footprint"
    assert result.loc[0, "cpi_match_status"] == "changed_footprint"
    assert pd.isna(result.loc[0, "cpi_rent_change"])
    assert result.loc[0, "cpi_inflation"] == pytest.approx(250 / 240 - 1)
    assert result.loc[0, "cpi_real_change"] == pytest.approx(1.10 / (250 / 240) - 1)


def test_distinct_start_and_end_county_sets_detect_changed_footprint():
    panel = _panel()
    panel["start_counties"] = [sorted(CPI_COUNTIES["S49C"])]
    result, _ = apply_cpi_changes(
        panel,
        _annual(),
        counties_column="county_set",
        start_counties_column="start_counties",
    )

    assert result.loc[0, "cpi_status"] == "changed_footprint"
    assert result.loc[0, "cpi_match_status"] == "changed_footprint"
    assert pd.isna(result.loc[0, "cpi_rent_change"])


def test_missing_or_flagged_local_endpoint_is_not_used():
    annual = _annual(local_status={("S49A", 2019): ("flagged", "P")})
    result, summary = apply_cpi_changes(
        _panel(),
        annual,
        counties_column="county_set",
        start_counties_column="start_county_set",
    )

    assert result.loc[0, "cpi_match_status"] == "flagged"
    assert pd.isna(result.loc[0, "cpi_rent_change"])
    assert result.loc[0, "cpi_inflation_status"] == "observed"
    assert summary["exclusion_reasons"] == {"local:flagged": 1}


def test_missing_national_denominator_has_separate_status_and_preserves_local_rate():
    annual = _annual()
    annual.loc[
        (annual.series_id == CPI_U_ALL_ITEMS_SERIES_ID) & (annual.year == 2018),
        ["value", "status"],
    ] = [None, "missing_year"]
    result, _ = apply_cpi_changes(
        _panel(),
        annual,
        counties_column="county_set",
        start_counties_column="start_county_set",
        nominal_column="nominal",
    )

    assert result.loc[0, "cpi_match_status"] == "observed"
    assert result.loc[0, "cpi_rent_change"] == pytest.approx(0.10)
    assert result.loc[0, "cpi_inflation_status"] == "missing_year"
    assert pd.isna(result.loc[0, "cpi_inflation"])
    assert pd.isna(result.loc[0, "cpi_real_rent_change"])
    assert pd.isna(result.loc[0, "cpi_real_change"])


def test_augmented_geo_id_and_repeated_panel_anchors_preserve_rows_and_order():
    panel = pd.DataFrame(
        {
            "geo_id": ["augmented-31080", "augmented-31080"],
            "year": [2020, 2021],
            "county_set": [sorted(CPI_COUNTIES["S49A"])] * 2,
            "start_county_set": [sorted(CPI_COUNTIES["S49A"])] * 2,
            "row_order": [2, 1],
        },
        index=[7, 3],
    )
    result, summary = apply_cpi_changes(
        panel,
        _annual(),
        anchor_column="geo_id",
        counties_column="county_set",
        start_counties_column="start_county_set",
    )

    assert result.index.tolist() == [7, 3]
    assert result.row_order.tolist() == [2, 1]
    assert result.cpi_rent_change.notna().tolist() == [True, True]
    assert summary["panel_rows"] == 2
    assert summary["area_counts"] == {"S49A": 2}


def test_unmatched_area_keeps_national_inflation():
    result, summary = apply_cpi_changes(_panel(anchor="99999", counties=False), _annual())

    assert result.loc[0, "cpi_status"] == "unmatched"
    assert result.loc[0, "cpi_match_status"] == "unmatched"
    assert pd.isna(result.loc[0, "cpi_rent_change"])
    assert result.loc[0, "cpi_inflation"] == pytest.approx(260 / 250 - 1)
    assert summary["geography_status_counts"] == {"unmatched": 1}


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ("duplicate", "duplicate series/year keys"),
        ("product", "must use product"),
        ("source_id", "must use source_id"),
        ("period", "must use product"),
        ("flag", "no footnote code"),
        ("bad_flag", "no flags"),
        ("unknown_status", "Unsupported CPI annual status"),
    ],
)
def test_annual_snapshot_rejects_duplicate_wrong_product_period_and_flags(mutation, message):
    annual = _annual()
    if mutation == "duplicate":
        annual = pd.concat([annual, annual.iloc[[0]]], ignore_index=True)
    elif mutation == "product":
        annual.loc[0, "product"] = "wrong_product"
    elif mutation == "source_id":
        annual.loc[0, "source_id"] = CPI_U_LOCAL_RENT_SOURCE_ID
    elif mutation == "period":
        annual.loc[0, "period"] = "M12"
    elif mutation == "flag":
        annual.loc[0, "status"] = "flagged"
    elif mutation == "bad_flag":
        annual.loc[0, "footnote_codes"] = "P"
    elif mutation == "unknown_status":
        annual.loc[0, "status"] = "missing"

    with pytest.raises(ValueError, match=message):
        apply_cpi_changes(_panel(), annual, counties_column="county_set")


def test_invalid_panel_contract_and_output_collision_are_rejected():
    with pytest.raises(ValueError, match="missing required CPI column"):
        apply_cpi_changes(pd.DataFrame({"msa_id": [31080]}), _annual())
    existing = _panel().assign(cpi_inflation=0.0)
    with pytest.raises(ValueError, match="already contains CPI output"):
        apply_cpi_changes(existing, _annual(), counties_column="county_set")
    with pytest.raises(ValueError, match="mode must"):
        apply_cpi_changes(_panel(), _annual(), mode="silent")


def test_panel_without_nominal_column_does_not_emit_optional_real_change():
    result, _ = apply_cpi_changes(
        _panel().drop(columns="nominal"),
        _annual(),
        counties_column="county_set",
        start_counties_column="start_county_set",
    )
    assert "cpi_real_change" not in result.columns
    assert math.isfinite(result.loc[0, "cpi_real_rent_change"])


@pytest.mark.parametrize("invalid_level", [0, -1])
@pytest.mark.parametrize("series_id", [CPI_U_ALL_ITEMS_SERIES_ID, "CUUSS49ASEHA"])
def test_nonpositive_annual_index_levels_are_rejected(invalid_level, series_id):
    annual = _annual()
    annual.loc[annual.series_id == series_id, "value"] = invalid_level
    with pytest.raises(ValueError, match="positive value"):
        apply_cpi_changes(_panel(), annual)


def test_one_endpoint_footprint_does_not_certify_historical_local_rate():
    panel = _panel()
    panel = panel.drop(columns="start_county_set")
    result, _ = apply_cpi_changes(panel, _annual(), counties_column="county_set")

    assert result.loc[0, "cpi_status"] == "proxy"
    assert result.loc[0, "cpi_match_status"] == "proxy_disallowed"
    assert pd.isna(result.loc[0, "cpi_rent_change"])
    assert result.loc[0, "cpi_inflation"] == pytest.approx(0.04)


def test_same_column_cannot_claim_start_and_end_membership_independently():
    with pytest.raises(ValueError, match="must be different columns"):
        apply_cpi_changes(
            _panel(),
            _annual(),
            counties_column="county_set",
            start_counties_column="county_set",
        )


def test_all_null_rate_columns_still_have_numeric_dtype():
    result, _ = apply_cpi_changes(_panel(anchor="99999", counties=False), _annual())

    assert result["cpi_rent_change"].dtype == "float64"
    assert result["cpi_real_rent_change"].dtype == "float64"
    assert result["cpi_rent_change"].isna().all()
