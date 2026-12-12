"""Tests for the separate two-year augmented MSA pair ledger."""

import pandas as pd
import pytest

from hhplab.sources.augmented_msa_biennial import (
    BIENNIAL_GAPS_PATH,
    BIENNIAL_PAIR_COLUMNS,
    build_augmented_msa_biennial_pair_ledger,
    normalize_count_pattern,
)

AREA_ID = "augmented-16980"
ANCHOR = "16980"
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


def _frames(
    *, pit_missing_years=(2012,), middle_scope_change=False,
    middle_hic_change=False, endpoint_pit_change=False, middle_hic_unusable=False,
    missing_coc=None,
):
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
                "scope_reviewed": False,
                "scope_signature": "|".join(f"{member}:same" for member in MEMBERS)
                if not (middle_scope_change and year == 2012)
                else "|".join(
                    f"{member}:{'changed' if member == MEMBERS[0] else 'same'}"
                    for member in MEMBERS
                ),
                "pit_scope_usable": True,
                "hic_scope_usable": not (middle_hic_unusable and year == 2012),
                "flags": "",
                "scope_evidence": f"scope-{year}",
            }
        )
        for coc_id in MEMBERS:
            pit_missing = year in pit_missing_years and (
                missing_coc is None or coc_id == missing_coc
            )
            audit.append(
                {
                    "area_id": AREA_ID,
                    "coc_id": coc_id,
                    "year": year,
                    "pit_unsheltered": pd.NA if pit_missing else 1,
                    "pit_status": "unavailable" if pit_missing else "observed",
                    "pit_source_coc_ids": coc_id,
                    "pit_count_operation": (
                        "changed" if middle_scope_change and year == 2012 else "single"
                    ) if not (endpoint_pit_change and year == 2011) else "sum",
                    "hic_source_coc_ids": (
                        "changed" if middle_hic_change and year == 2012 else coc_id
                    ),
                    "hic_count_operation": "single",
                    "pit_boundary_vintage": "B2020",
                    "hic_boundary_vintage": "B2020",
                }
            )
    return pd.DataFrame(endpoints), pd.DataFrame(audit)


def _archive_comparisons(*, flagged_step=None, missing_step=None):
    rows = []
    for coc_id in MEMBERS:
        for old_year in range(2010, 2025):
            new_year = old_year + 1
            if (coc_id, old_year, new_year) == missing_step:
                continue
            rows.append(
                {
                    "coc_id": coc_id,
                    "old_year": old_year,
                    "new_year": new_year,
                    "symmetric_difference_union_fraction": 1e-8,
                    "review_ge_1pct_and_1km2": (
                        (coc_id, old_year, new_year) == flagged_step
                    ),
                }
            )
    return pd.DataFrame(rows)


@pytest.fixture(autouse=True)
def _use_fixture_archive(monkeypatch):
    monkeypatch.setattr(
        "hhplab.sources.augmented_msa_biennial._read_archive_comparisons",
        _archive_comparisons,
    )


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
    endpoints, audit = _frames(pit_missing_years=(2020, 2021, 2022))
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
    endpoints, audit = _frames(pit_missing_years=(2014, 2015))
    ledger = build_augmented_msa_biennial_pair_ledger(endpoints, audit)
    pair = ledger.loc[
        ledger["area_id"].eq(AREA_ID)
        & ledger["first_year"].eq(2013)
        & ledger["last_year"].eq(2015)
    ].iloc[0]
    assert not bool(pair["pit_complete"])
    assert pair["pit_disposition"] == "unavailable"
    assert pair["disposition"] == "unavailable"


def test_missing_middle_pit_signature_artifact_is_ignored():
    endpoints, audit = _frames(middle_scope_change=True)
    ledger = build_augmented_msa_biennial_pair_ledger(endpoints, audit)
    pair = ledger.loc[
        ledger["area_id"].eq(AREA_ID)
        & ledger["first_year"].eq(2011)
        & ledger["last_year"].eq(2013)
    ].iloc[0]
    assert pair["disposition"] == "held"
    assert pair["flags"] == "local_method_evidence_pending"
    assert pair["reason"] == "screens pass; awaiting local count-method review"


def test_middle_year_hic_source_change_remains_held():
    endpoints, audit = _frames(middle_hic_change=True)
    ledger = build_augmented_msa_biennial_pair_ledger(endpoints, audit)
    pair = ledger.loc[
        ledger["area_id"].eq(AREA_ID)
        & ledger["first_year"].eq(2011)
        & ledger["last_year"].eq(2013)
    ].iloc[0]
    assert pair["disposition"] == "held"
    assert "middle_year_scope_change" in pair["flags"]


def test_middle_year_hic_scope_must_be_usable():
    endpoints, audit = _frames(middle_hic_unusable=True)
    ledger = build_augmented_msa_biennial_pair_ledger(endpoints, audit)
    pair = ledger.loc[
        ledger["area_id"].eq(AREA_ID)
        & ledger["first_year"].eq(2011)
        & ledger["last_year"].eq(2013)
    ].iloc[0]
    assert pair["disposition"] == "held"
    assert "unresolved_source_scope" in pair["flags"]


def test_endpoint_pit_operation_change_remains_held():
    endpoints, audit = _frames(endpoint_pit_change=True)
    ledger = build_augmented_msa_biennial_pair_ledger(endpoints, audit)
    pair = ledger.loc[
        ledger["area_id"].eq(AREA_ID)
        & ledger["first_year"].eq(2011)
        & ledger["last_year"].eq(2013)
    ].iloc[0]
    assert pair["disposition"] == "held"
    assert "middle_year_scope_change" in pair["flags"]


@pytest.mark.parametrize(
    ("archive_kwargs", "expected_flag"),
    [
        ({}, "local_method_evidence_pending"),
        (
            {"flagged_step": (MEMBERS[0], 2012, 2013)},
            "middle_year_boundary_review_required",
        ),
        (
            {"missing_step": (MEMBERS[0], 2012, 2013)},
            "middle_year_boundary_review_required",
        ),
    ],
    ids=["tiny-difference-passes", "material-step-holds", "missing-archive-holds"],
)
def test_boundary_screen_uses_both_annual_archive_steps(archive_kwargs, expected_flag):
    endpoints, audit = _frames()
    ledger = build_augmented_msa_biennial_pair_ledger(
        endpoints,
        audit,
        archive_comparisons=_archive_comparisons(**archive_kwargs),
    )
    pair = ledger.loc[
        ledger["area_id"].eq(AREA_ID)
        & ledger["first_year"].eq(2011)
        & ledger["last_year"].eq(2013)
    ].iloc[0]
    assert expected_flag in pair["flags"].split("|")


def test_explicit_reviewed_archive_does_not_load_default_archive(monkeypatch):
    endpoints, audit = _frames()
    reviewed_archive = _archive_comparisons(
        flagged_step=(MEMBERS[0], 2012, 2013)
    )
    monkeypatch.setattr(
        "hhplab.sources.augmented_msa_biennial._read_archive_comparisons",
        lambda: pytest.fail("explicit archive should bypass the default archive loader"),
    )

    ledger = build_augmented_msa_biennial_pair_ledger(
        endpoints, audit, archive_comparisons=reviewed_archive
    )
    pair = ledger.loc[
        ledger["area_id"].eq(AREA_ID)
        & ledger["first_year"].eq(2011)
        & ledger["last_year"].eq(2013)
    ].iloc[0]

    assert "middle_year_boundary_review_required" in pair["flags"].split("|")


@pytest.mark.parametrize(
    ("missing_years", "missing_coc", "emitted"),
    [((2012,), None, True), ((2012,), MEMBERS[0], True), ((), None, False)],
    ids=["all-members-missing", "one-member-missing", "all-members-observed"],
)
def test_only_spans_with_missing_middle_member_count_are_emitted(
    missing_years, missing_coc, emitted
):
    endpoints, audit = _frames(
        pit_missing_years=missing_years, missing_coc=missing_coc
    )
    ledger = build_augmented_msa_biennial_pair_ledger(endpoints, audit)
    pair_exists = (
        ledger["area_id"].eq(AREA_ID)
        & ledger["first_year"].eq(2011)
        & ledger["last_year"].eq(2013)
    ).any()
    assert bool(pair_exists) is emitted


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
