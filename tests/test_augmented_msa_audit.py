"""Truth table for informational augmented MSA audits."""

import pandas as pd
import pytest

from hhplab.sources.augmented_msa_audit import (
    HIC_WORKBOOK,
    HIC_WORKBOOK_COLUMNS,
    OCCUPANCY_RATIO_THRESHOLD,
    build_augmented_msa_area_audit,
    build_augmented_msa_endpoint_audit,
    build_augmented_msa_pair_audit,
    load_hud_hic_supplement,
)
from hhplab.storage.config import load_config

SIMPLE_ENDPOINTS = [
    {
        "area_id": "augmented-00001", "coc_id": "AA-001", "year": 2020,
        "shelter_beds": 20, "pit_sheltered": 27, "pit_unsheltered": 4,
        "hic_source_coc_ids": "AA-001", "pit_source_coc_ids": "AA-001",
        "hic_count_operation": "single", "pit_count_operation": "single",
        "hic_sensitivity_shelter_beds": pd.NA, "sensitivity_note": "",
        "pit_status": "observed", "hic_status": "observed",
    },
    {
        "area_id": "augmented-00001", "coc_id": "AA-001", "year": 2021,
        "shelter_beds": 20, "pit_sheltered": 27, "pit_unsheltered": 4,
        "hic_source_coc_ids": "AA-001", "pit_source_coc_ids": "AA-001",
        "hic_count_operation": "single", "pit_count_operation": "single",
        "hic_sensitivity_shelter_beds": pd.NA, "sensitivity_note": "",
        "pit_status": "observed", "hic_status": "observed",
    },
    {
        "area_id": "augmented-00001", "coc_id": "AA-001", "year": 2022,
        "shelter_beds": 20, "pit_sheltered": 27, "pit_unsheltered": 4,
        "hic_source_coc_ids": "AA-001", "pit_source_coc_ids": "AA-001",
        "hic_count_operation": "single", "pit_count_operation": "single",
        "hic_sensitivity_shelter_beds": pd.NA, "sensitivity_note": "",
        "pit_status": "observed", "hic_status": "observed",
    },
    {
        "area_id": "augmented-00001", "coc_id": "AA-001", "year": 2023,
        "shelter_beds": 20, "pit_sheltered": 27, "pit_unsheltered": 4,
        "hic_source_coc_ids": "AA-001", "pit_source_coc_ids": "AA-001",
        "hic_count_operation": "single", "pit_count_operation": "single",
        "hic_sensitivity_shelter_beds": pd.NA, "sensitivity_note": "",
        "pit_status": "observed", "hic_status": "observed",
    },
]
SIMPLE_SUPPLEMENT = pd.DataFrame(
    [
        {"coc_id": "AA-001", "year": year, "seasonal_es_beds": 2, "overflow_es_beds": 3}
        for year in range(2020, 2024)
    ]
)
WORKBOOK_SHA256 = "test-sha256"


@pytest.mark.parametrize(
    ("year", "header", "coc_column", "seasonal_column", "overflow_column"),
    [
        (2010, 1, "CoC", "Total Seasonal ES Beds", "Total Overflow/Voucher ES Beds"),
        (2011, 1, "CoC", "Total Seasonal ES Beds", "Total Overflow ES Beds"),
        (2012, 1, "CoC", "Total Seasonal ES Beds", "Total Overflow ES Beds"),
        (2013, 1, "CoC Number", "Total Seasonal ES Beds", "Total Overflow ES Beds"),
        (2014, 1, "CoC Number", "Total Seasonal Beds (ES)", "Total Overflow Beds (ES)"),
        (2025, 0, "CoC Number", "Total Seasonal Beds (ES)", "Total Overflow Beds (ES)"),
    ],
    ids=["year-2010", "year-2011", "year-2012", "year-2013", "year-2014", "year-2025"],
)
def test_workbook_column_map(year, header, coc_column, seasonal_column, overflow_column):
    assert HIC_WORKBOOK_COLUMNS[year] == {
        "header": header,
        "coc_id": coc_column,
        "seasonal": seasonal_column,
        "overflow": overflow_column,
    }


@pytest.mark.parametrize("year", range(2010, 2026), ids=lambda year: f"year-{year}")
def test_workbook_column_map_covers_every_study_year(year):
    assert set(HIC_WORKBOOK_COLUMNS[year]) == {"header", "coc_id", "seasonal", "overflow"}


def test_hud_workbook_reads_each_year_and_exposes_sha256():
    workbook = load_config().asset_store_root / HIC_WORKBOOK.relative_to("data")
    if not workbook.exists():
        pytest.skip(f"External HUD workbook unavailable at {workbook}")
    supplement, sha256 = load_hud_hic_supplement(workbook)
    assert set(supplement["year"].unique()) == set(range(2010, 2026))
    assert not supplement.duplicated(["coc_id", "year"]).any()
    assert len(sha256) == 64
    mo_604 = supplement.loc[supplement["coc_id"].eq("MO-604") & supplement["year"].eq(2016)]
    assert len(mo_604) == 1
    assert mo_604.iloc[0]["seasonal_es_beds"] == 35
    assert mo_604.iloc[0]["overflow_es_beds"] == 10
    assert not mo_604.iloc[0]["_hic_workbook_value_unparseable"]
    row = dict(
        SIMPLE_ENDPOINTS[0],
        coc_id="MO-604",
        year=2016,
        shelter_beds=1823,
        hic_source_coc_ids="MO-604",
    )
    audited = build_augmented_msa_endpoint_audit(
        pd.DataFrame([row]), supplement, sha256
    )
    assert audited.loc[0, "all_columns_shelter_beds"] == 1868


@pytest.mark.parametrize(
    ("status", "beds", "expected_reason"),
    [
        ("unavailable", pd.NA, "year_round_beds_unavailable"),
        ("observed", 20, "hic_workbook_row_missing"),
    ],
    ids=["no-year-round-total", "missing-workbook-row"],
)
def test_distinct_missing_reasons(status, beds, expected_reason):
    row = dict(SIMPLE_ENDPOINTS[0], hic_status=status, shelter_beds=beds)
    audited = build_augmented_msa_endpoint_audit(
        pd.DataFrame([row]), SIMPLE_SUPPLEMENT.iloc[0:0], WORKBOOK_SHA256
    )
    assert audited.loc[0, "all_columns_missing_reason"] == expected_reason


def test_unparseable_supplement_measure_has_explicit_reason():
    row = dict(SIMPLE_ENDPOINTS[0])
    supplement = SIMPLE_SUPPLEMENT.iloc[[0]].copy()
    supplement["_hic_workbook_value_unparseable"] = True
    audited = build_augmented_msa_endpoint_audit(
        pd.DataFrame([row]), supplement, WORKBOOK_SHA256
    )
    assert audited.loc[0, "all_columns_missing_reason"] == "hic_workbook_measure_unparseable"


@pytest.mark.parametrize(
    ("pit_sheltered", "beds", "expected"),
    [(26, 20, False), (27, 20, True), (0, 0, False)],
    ids=["below-threshold", "above-1_3", "zero-beds"],
)
def test_occupancy_threshold_is_strict(pit_sheltered, beds, expected):
    row = dict(SIMPLE_ENDPOINTS[0], pit_sheltered=pit_sheltered, shelter_beds=beds)
    audited = build_augmented_msa_endpoint_audit(
        pd.DataFrame([row]), SIMPLE_SUPPLEMENT.iloc[[0]], WORKBOOK_SHA256
    )
    assert OCCUPANCY_RATIO_THRESHOLD == 1.3
    assert bool(audited.loc[0, "sheltered_pit_exceeds_year_round_beds"]) == expected


@pytest.mark.parametrize(
    ("curated_value", "note", "expected_total", "expected_source", "rejected"),
    [
        (90, "reviewed all-columns total", 90, "curated_review", pd.NA),
        (7654, "matched category only", 25, "hud_workbook", 7654),
    ],
    ids=["curated-wins", "matched-curation-rejected"],
)
def test_curated_all_columns_precedence(
    curated_value, note, expected_total, expected_source, rejected
):
    row = dict(
        SIMPLE_ENDPOINTS[0], hic_sensitivity_shelter_beds=curated_value, sensitivity_note=note
    )
    audited = build_augmented_msa_endpoint_audit(
        pd.DataFrame([row]), SIMPLE_SUPPLEMENT.iloc[[0]], WORKBOOK_SHA256
    )
    assert audited.loc[0, "all_columns_shelter_beds"] == expected_total
    assert audited.loc[0, "all_columns_source"] == expected_source
    if pd.isna(rejected):
        assert pd.isna(audited.loc[0, "all_columns_rejected_curated_value"])
    else:
        assert audited.loc[0, "all_columns_rejected_curated_value"] == rejected


def test_2021_mask_does_not_bridge_repeated_value_comparison():
    audited = build_augmented_msa_endpoint_audit(
        pd.DataFrame(SIMPLE_ENDPOINTS), SIMPLE_SUPPLEMENT, WORKBOOK_SHA256
    )
    assert audited.loc[audited["year"].eq(2021), "repeated_unsheltered_count"].item() is False
    assert audited.loc[audited["year"].eq(2022), "repeated_unsheltered_count"].item() is False
    assert audited.loc[audited["year"].eq(2023), "repeated_unsheltered_count"].item() is True
    assert audited.loc[audited["year"].eq(2023), "repeated_year_round_beds"].item() is True


def test_area_and_pair_audit_union_flags_and_source_changes():
    endpoints = pd.DataFrame(SIMPLE_ENDPOINTS)
    endpoints.loc[endpoints["year"].eq(2023), "hic_source_coc_ids"] = "AA-002"
    endpoints.loc[endpoints["year"].eq(2023), "pit_source_coc_ids"] = "AA-002"
    member = build_augmented_msa_endpoint_audit(endpoints, SIMPLE_SUPPLEMENT, WORKBOOK_SHA256)
    areas = build_augmented_msa_area_audit(member)
    pairs = pd.DataFrame(
        [
            {
                "area_id": "augmented-00001",
                "first_year": 2022,
                "last_year": 2023,
                "disposition": "accepted",
            }
        ]
    )
    audit = build_augmented_msa_pair_audit(member, pairs, areas)
    assert areas.loc[areas["year"].eq(2023), "sheltered_pit_exceeds_year_round_beds"].item()
    assert audit.loc[0, "hic_source_set_change"]
    assert audit.loc[0, "pit_source_set_change"]
    assert "repeated_unsheltered_count" in audit.loc[0, "audit_flags"]
    assert audit.loc[0, "first_all_columns_shelter_beds"] == 25

