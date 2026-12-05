"""Tests for the separate two-year augmented MSA pair ledger."""

import pandas as pd
import pytest

from hhplab.sources.augmented_msa_biennial import (
    BIENNIAL_GAPS_PATH,
    BIENNIAL_PAIR_COLUMNS,
    build_augmented_msa_biennial_pair_ledger,
    normalize_count_pattern,
)

AREA_ID = "augmented-31080"
ANCHOR = "31080"
MEMBERS = tuple(
    pd.read_csv(BIENNIAL_GAPS_PATH, dtype=str)
    .loc[lambda frame: frame["area_id"].eq(AREA_ID), "coc_id"]
    .unique()
)
ANNUAL_PAIR_COLUMNS = (
    "area_id", "anchor_cbsa", "first_year", "last_year", "roster_version",
    "disposition", "pit_disposition", "reason", "evidence", "flags",
    "pit_complete", "hic_complete", "archive_review_threshold_met",
    "evidence_based_pair_resolution", "first_year_pit_sheltered_exclusion",
    "first_year_shelter_beds_exclusion",
)


def _frames(*, pit_missing_years=(), middle_scope_change=False):
    endpoints = []
    audit = []
    for year in range(2010, 2026):
        endpoints.append(
            {
                "area_id": AREA_ID,
                "anchor_cbsa": ANCHOR,
                "year": year,
                "pit_status": "unavailable" if year in pit_missing_years else "observed",
                "hic_status": "observed",
                "scope_reviewed": True,
                "scope_signature": "|".join(f"{member}:same" for member in MEMBERS)
                if not (middle_scope_change and year == 2012)
                else "|".join(
                    f"{member}:{'changed' if member == MEMBERS[0] else 'same'}"
                    for member in MEMBERS
                ),
                "pit_scope_usable": True,
                "hic_scope_usable": True,
                "flags": "",
                "scope_evidence": f"scope-{year}",
            }
        )
        for coc_id in MEMBERS:
            audit.append(
                {
                    "area_id": AREA_ID,
                    "coc_id": coc_id,
                    "year": year,
                    "pit_boundary_vintage": "B2020",
                    "hic_boundary_vintage": "B2020",
                }
            )
    return pd.DataFrame(endpoints), pd.DataFrame(audit)


@pytest.mark.parametrize(
    ("label", "normalized"),
    [
        ("odd-years-only", "odd_years"),
        ("even-years-only", "even_years"),
        ("alternating / biennial", "alternating"),
        ("irregular-or-sparse-missing-years", "irregular"),
    ],
    ids=["odd", "even", "alternating", "irregular"],
)
def test_pattern_labels_normalize(label, normalized):
    assert normalize_count_pattern(label) == normalized


def test_2021_cannot_be_bridged():
    endpoints, audit = _frames()
    ledger = build_augmented_msa_biennial_pair_ledger(endpoints, audit)
    masked = ledger.loc[
        ledger["area_id"].eq(AREA_ID)
        & ledger["first_year"].isin([2019, 2020, 2021])
    ]
    assert set(zip(masked["first_year"], masked["last_year"], strict=True)) == {
        (2019, 2021), (2020, 2022), (2021, 2023)
    }
    assert masked["disposition"].eq("unavailable").all()
    assert masked["flags"].eq("masked_2021").all()
    assert not ((ledger["first_year"] == 2019) & (ledger["last_year"] == 2023)).any()


def test_both_endpoints_must_be_observed():
    endpoints, audit = _frames(pit_missing_years=(2015,))
    ledger = build_augmented_msa_biennial_pair_ledger(endpoints, audit)
    pair = ledger.loc[
        ledger["area_id"].eq(AREA_ID)
        & ledger["first_year"].eq(2013)
        & ledger["last_year"].eq(2015)
    ].iloc[0]
    assert not bool(pair["pit_complete"])
    assert pair["pit_disposition"] == "unavailable"
    assert pair["disposition"] == "unavailable"


def test_middle_year_scope_change_is_held():
    endpoints, audit = _frames(middle_scope_change=True)
    ledger = build_augmented_msa_biennial_pair_ledger(endpoints, audit)
    pair = ledger.loc[
        ledger["area_id"].eq(AREA_ID)
        & ledger["first_year"].eq(2011)
        & ledger["last_year"].eq(2013)
    ].iloc[0]
    assert pair["disposition"] == "held"
    assert "middle_year_scope_change" in pair["flags"]


def test_curated_decision_overrides_scope_screen():
    endpoints, audit = _frames(middle_scope_change=True)
    curation = pd.DataFrame(
        [
            {
                "area_id": AREA_ID,
                "first_year": 2011,
                "last_year": 2013,
                "disposition": "accepted",
                "pit_disposition": "accepted",
                "reason": "Reviewed two-year evidence supports stable reporting geography.",
                "evidence": "dated-report.pdf",
                "flags": "boundary_residual_negligible",
            }
        ]
    )
    ledger = build_augmented_msa_biennial_pair_ledger(endpoints, audit, curation)
    pair = ledger.loc[
        ledger["area_id"].eq(AREA_ID)
        & ledger["first_year"].eq(2011)
        & ledger["last_year"].eq(2013)
    ].iloc[0]
    assert pair["disposition"] == "accepted"
    assert pair["evidence_based_pair_resolution"]
    assert pair["flags"] == "boundary_residual_negligible"


def test_biennial_columns_extend_annual_schema_by_middle_year():
    assert BIENNIAL_PAIR_COLUMNS == (*ANNUAL_PAIR_COLUMNS, "middle_year")
    endpoints, audit = _frames()
    ledger = build_augmented_msa_biennial_pair_ledger(endpoints, audit)
    assert tuple(ledger.columns) == BIENNIAL_PAIR_COLUMNS
    assert (ledger["last_year"] == ledger["first_year"] + 2).all()
