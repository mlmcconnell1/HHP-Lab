"""Named fixture rows exercise endpoint lineage and adjacent-pair dispositions."""

from __future__ import annotations

import pandas as pd
import pytest

from hhplab.sources import augmented_msa_counts as augmented_counts
from hhplab.sources.augmented_msa_counts import (
    UNSHELTERED_ONLY_HOLD_FLAGS,
    _sheltered_screen,
    build_augmented_msa_endpoints,
    build_augmented_msa_pair_ledger,
    inherit_matching_legacy_endpoint_overrides,
)

PIT_ROWS = pd.DataFrame(
    {
        "pit_year": [2024, 2025, 2024, 2025],
        "coc_id": ["CO-503", "CO-503", "NY-508", "NY-508"],
        "pit_total": [100, 120, 50, 55],
        "pit_sheltered": [60, 70, 30, 35],
        "pit_unsheltered": [40, 50, 20, 20],
        "count_types": ["Sheltered and Unsheltered Count"] * 4,
        "unsheltered_count_observed": [True, True, True, True],
        "unsheltered_count_carried_forward": [False, False, False, False],
        "unsheltered_count_partial": [False, False, False, False],
        "source_ref": ["pit-24", "pit-25", "pit-24", "pit-25"],
    }
)
HIC_ROWS = pd.DataFrame(
    {
        "hic_year": [2024, 2025, 2024, 2025],
        "coc_id": ["CO-503", "CO-503", "NY-508", "NY-508"],
        "hic_shelter_year_round_beds": [80, 90, 40, 45],
        "hic_th_year_round_beds": [10, 10, 5, 5],
        "hic_sh_year_round_beds": [2, 2, 1, 1],
        "source_ref": ["hic-24", "hic-25", "hic-24", "hic-25"],
    }
)
ROSTER = pd.DataFrame(
    {
        "area_id": ["augmented-19740", "augmented-15380"],
        "anchor_cbsa": ["19740", "15380"],
    }
)
MEMBERSHIPS = pd.DataFrame(
    {
        "area_id": ["augmented-19740", "augmented-15380"],
        "anchor_cbsa": ["19740", "15380"],
        "coc_id": ["CO-503", "NY-508"],
    }
)
COMPLETE_PAIR_STATUS_ROWS = pd.DataFrame(
    [
        {
            "area_id": row.area_id,
            "anchor_cbsa": row.anchor_cbsa,
            "year": year,
            "pit_status": "observed",
            "hic_status": "observed",
        }
        for row in MEMBERSHIPS.itertuples(index=False)
        for year in range(2010, 2026)
    ]
)
HASH_WITNESS_EVIDENCE_REF = (
    "recipes/site-inputs/augmented-msa/geometry-hash-equivalence-2024-2025.csv"
)
B2024_2025_HASH_WITNESS_ARCHIVE_ROWS = pd.DataFrame(
    {
        "coc_id": ["CO-503", "NY-508"],
        "old_year": [2024, 2024],
        "new_year": [2025, 2025],
        "review_ge_1pct_and_1km2": [False, False],
        "geometry_evidence_kind": ["feature_hash_equivalence"] * 2,
        "evidence_ref": [HASH_WITNESS_EVIDENCE_REF] * 2,
    }
)


@pytest.fixture
def endpoints_and_detail() -> tuple[pd.DataFrame, pd.DataFrame]:
    return build_augmented_msa_endpoints(ROSTER, MEMBERSHIPS, PIT_ROWS, HIC_ROWS)


def test_endpoint_uses_whole_coc_counts_and_combined_hic_beds(endpoints_and_detail):
    endpoints, detail = endpoints_and_detail
    denver_2025 = endpoints.loc[
        endpoints["area_id"].eq("augmented-19740") & endpoints["year"].eq(2025)
    ].iloc[0]

    assert denver_2025["pit_total"] == 120
    assert denver_2025["pit_sheltered"] == 70
    assert denver_2025["pit_unsheltered"] == 50
    assert denver_2025["shelter_beds"] == 90
    assert denver_2025["roster_version"] == "augmented_msa_v1"
    assert denver_2025["flags"] == ""
    assert detail.loc[detail["year"].eq(2025), "pit_source_coc_ids"].tolist() == [
        "CO-503",
        "NY-508",
    ]


MERGER_PREDECESSOR_FIXTURE = pd.DataFrame(
    {
        "predecessor_coc_id": ["CO-502"],
        "successor_coc_id": ["CO-503"],
        "final_successor_coc_id": ["CO-503"],
        "merger_year": [2025],
    }
)
MERGER_HIC_ROW = pd.DataFrame(
    {
        "hic_year": [2024],
        "coc_id": ["CO-502"],
        "hic_shelter_year_round_beds": [5],
    }
)


def test_hic_merger_predecessor_is_automatically_summed_and_flagged():
    endpoints, detail = build_augmented_msa_endpoints(
        ROSTER, MEMBERSHIPS, PIT_ROWS, pd.concat([HIC_ROWS, MERGER_HIC_ROW]),
        merger_predecessors=MERGER_PREDECESSOR_FIXTURE,
    )

    denver = endpoints.query("area_id == 'augmented-19740' and year == 2024").iloc[0]
    detail_row = detail.query("coc_id == 'CO-503' and year == 2024").iloc[0]
    assert denver["shelter_beds"] == 85
    assert detail_row["hic_source_coc_ids"] == "CO-503|CO-502"
    assert "hic_predecessor_auto_sum" in denver["flags"].split("|")


def test_explicit_hic_predecessor_scope_matches_automatic_sum():
    hic = pd.concat([HIC_ROWS, MERGER_HIC_ROW])
    auto, _ = build_augmented_msa_endpoints(
        ROSTER, MEMBERSHIPS, PIT_ROWS, hic,
        merger_predecessors=MERGER_PREDECESSOR_FIXTURE,
    )
    scopes = pd.DataFrame(
        {
            "coc_id": ["CO-503"], "year": [2024],
            "hic_source_coc_ids": ["CO-503|CO-502"], "hic_count_operation": ["sum"],
        }
    )
    explicit, detail = build_augmented_msa_endpoints(
        ROSTER, MEMBERSHIPS, PIT_ROWS, hic, scopes,
        merger_predecessors=MERGER_PREDECESSOR_FIXTURE,
    )
    explicit_value = explicit.query(
        "area_id == 'augmented-19740' and year == 2024"
    ).iloc[0]["shelter_beds"]
    automatic_value = auto.query(
        "area_id == 'augmented-19740' and year == 2024"
    ).iloc[0]["shelter_beds"]
    assert explicit_value == automatic_value
    explicit_detail = detail.query("coc_id == 'CO-503' and year == 2024").iloc[0]
    assert not explicit_detail["hic_predecessor_auto_sum"]


def test_predecessor_validation_requires_explicit_reasoned_allowlist(monkeypatch):
    predecessor_pit = pd.DataFrame(
        {
            "pit_year": [2024], "coc_id": ["CO-502"], "pit_total": [1],
            "pit_sheltered": [1], "pit_unsheltered": [0],
            "unsheltered_count_observed": [True],
        }
    )
    with pytest.raises(ValueError, match="omits merger predecessor CO-502"):
        build_augmented_msa_endpoints(
            ROSTER, MEMBERSHIPS, pd.concat([PIT_ROWS, predecessor_pit]), HIC_ROWS,
            merger_predecessors=MERGER_PREDECESSOR_FIXTURE,
        )

    monkeypatch.setitem(
        augmented_counts.HIC_PREDECESSOR_OMISSION_ALLOWLIST,
        ("CO-503", 2024, "CO-502"),
        "PIT source is included under the successor; no separate HIC row exists.",
    )
    _, detail = build_augmented_msa_endpoints(
        ROSTER, MEMBERSHIPS, pd.concat([PIT_ROWS, predecessor_pit]), HIC_ROWS,
        merger_predecessors=MERGER_PREDECESSOR_FIXTURE,
    )
    allowed_detail = detail.query("coc_id == 'CO-503' and year == 2024").iloc[0]
    assert not allowed_detail["hic_predecessor_auto_sum"]


def test_blank_endpoint_annotations_and_pair_sensitivity_are_normalized():
    curation = pd.DataFrame(
        {
            "coc_id": ["CO-503", "CO-503"], "year": [2024, 2025],
            "flag": [float("nan"), "reviewed"],
            "evidence": [float("nan"), "source-ref"],
            "sensitivity_note": [float("nan"), "endpoint note"],
        }
    )
    endpoints, _ = build_augmented_msa_endpoints(
        ROSTER, MEMBERSHIPS, PIT_ROWS, HIC_ROWS, endpoint_curation=curation
    )
    denver = endpoints.query("area_id == 'augmented-19740' and year == 2024").iloc[0]
    assert "nan" not in denver["flags"].lower()
    assert "nan" not in denver["endpoint_evidence"].lower()
    assert "nan" not in denver["sensitivity_note"].lower()

    decisions = pd.DataFrame(
        {
            "area_id": ["augmented-19740"], "first_year": [2024], "last_year": [2025],
            "sensitivity_first_shelter_beds": [75], "sensitivity_last_shelter_beds": [81],
            "sensitivity_note": ["matched category totals"],
        }
    )
    pair = build_augmented_msa_pair_ledger(
        endpoints, MEMBERSHIPS.query("area_id == 'augmented-19740'"), pair_curation=decisions
    ).query("first_year == 2024").iloc[0]
    assert pair["sensitivity_first_shelter_beds"] == 75
    assert pair["sensitivity_last_shelter_beds"] == 81
    assert pair["pair_sensitivity_note"] == "matched category totals"


def test_pair_ledger_masks_2021_and_holds_material_archive_change(endpoints_and_detail):
    complete = COMPLETE_PAIR_STATUS_ROWS.copy()
    archive = pd.DataFrame(
        {
            "coc_id": ["NY-508"],
            "old_year": [2012],
            "new_year": [2013],
            "review_ge_1pct_and_1km2": [True],
        }
    )
    pairs = build_augmented_msa_pair_ledger(complete, MEMBERSHIPS, archive_comparisons=archive)

    masked = pairs.loc[pairs["first_year"].eq(2020)]
    assert masked["disposition"].eq("unavailable").all()
    assert masked["flags"].eq("masked_2021").all()
    held = pairs.loc[
        pairs["area_id"].eq("augmented-15380")
        & pairs["first_year"].eq(2012)
        & pairs["last_year"].eq(2013)
    ].iloc[0]
    assert held["disposition"] == "held"
    assert held["archive_review_threshold_met"]


def test_hash_witness_clears_geometry_only_and_keeps_scope_hold(endpoints_and_detail):
    pairs = build_augmented_msa_pair_ledger(
        COMPLETE_PAIR_STATUS_ROWS,
        MEMBERSHIPS,
        archive_comparisons=B2024_2025_HASH_WITNESS_ARCHIVE_ROWS,
    )

    pair = pairs.query("area_id == 'augmented-19740' and first_year == 2024").iloc[0]

    assert pair["disposition"] == "held"
    assert pair["reason"] == (
        "Annual boundary geometry is available, but dated PIT and HIC "
        "reporting-scope evidence does not verify the endpoints as a "
        "stable matched source scope."
    )
    assert pair["flags"] == "missing_reporting_scope_evidence"
    assert pair["evidence"] == HASH_WITNESS_EVIDENCE_REF
    assert not pair["archive_review_threshold_met"]


@pytest.mark.parametrize(
    ("first_year", "last_year"),
    [(2010, 2011), (2019, 2020), (2023, 2024)],
    ids=["early-transition", "pre-mask-transition", "latest-archived-transition"],
)
def test_hash_witness_does_not_change_other_transition_reason_codes(
    first_year, last_year
):
    pairs = build_augmented_msa_pair_ledger(
        COMPLETE_PAIR_STATUS_ROWS,
        MEMBERSHIPS,
        archive_comparisons=B2024_2025_HASH_WITNESS_ARCHIVE_ROWS,
    )

    pair = pairs.query(
        "area_id == 'augmented-19740' and first_year == @first_year and last_year == @last_year"
    ).iloc[0]

    assert pair["disposition"] == "held"
    assert pair["flags"] == "missing_annual_scope_evidence"
    assert pair["evidence"] == ""


def test_accepted_scope_review_does_not_override_missing_hic(endpoints_and_detail):
    endpoints, _ = endpoints_and_detail
    complete = endpoints.loc[endpoints["year"].isin([2024, 2025])].copy()
    missing_hic = complete["year"].eq(2025) & complete["area_id"].eq("augmented-19740")
    complete.loc[missing_hic, "hic_status"] = "unavailable"
    curation = pd.DataFrame(
        {
            "area_id": ["augmented-19740"],
            "first_year": [2024],
            "last_year": [2025],
            "disposition": ["accepted"],
            "pit_disposition": ["accepted"],
            "reason": ["Scope reviewed."],
            "evidence": ["https://example.org/source"],
        }
    )

    pair = (
        build_augmented_msa_pair_ledger(complete, MEMBERSHIPS, pair_curation=curation)
        .query("area_id == 'augmented-19740' and first_year == 2024")
        .iloc[0]
    )

    assert pair["disposition"] == "unavailable"
    assert pair["pit_disposition"] == "accepted"


def test_pair_count_exclusions_are_sourced_and_pair_specific(endpoints_and_detail):
    endpoints, _ = endpoints_and_detail
    denver = endpoints.query("area_id == 'augmented-19740' and year >= 2024")
    baseline = denver.query("year == 2024")
    panel = pd.concat(
        [baseline.assign(year=2022), baseline.assign(year=2023), denver], ignore_index=True
    ).assign(
        population=1_000,
        unemployment_rate_annual_m13=4.0,
        unemployment_rate_matched_2024_25=4.0,
    )
    decisions = pd.DataFrame(
        {
            "area_id": "augmented-19740",
            "first_year": [2022, 2023, 2024],
            "last_year": [2023, 2024, 2025],
            "disposition": "accepted",
            "evidence": "https://example.org/source",
        }
    )
    sheltered_exclusion = 4
    bed_exclusion = 5
    decisions.loc[1, "first_year_pit_sheltered_exclusion"] = sheltered_exclusion
    decisions.loc[1, "first_year_shelter_beds_exclusion"] = bed_exclusion
    decisions.loc[1, "flags"] = "va_domiciliary_scope_harmonized"
    membership = MEMBERSHIPS.query("area_id == 'augmented-19740'")
    ledger = build_augmented_msa_pair_ledger(panel, membership, pair_curation=decisions)
    adjacent = ledger.set_index("last_year")
    corrected = adjacent.loc[2024]

    for year in (2023, 2025):
        assert "va_domiciliary_scope_harmonized" not in adjacent.loc[year, "flags"].split("|")
        assert pd.isna(adjacent.loc[year, "first_year_pit_sheltered_exclusion"])
        assert pd.isna(adjacent.loc[year, "first_year_shelter_beds_exclusion"])
    assert corrected["first_year_pit_sheltered_exclusion"] == sheltered_exclusion
    assert corrected["first_year_shelter_beds_exclusion"] == bed_exclusion
    assert corrected["evidence"] == "https://example.org/source"
    assert "va_domiciliary_scope_harmonized" in corrected["flags"].split("|")
    # The annual source rows remain untouched; downstream consumers apply the
    # pair-specific count definition to the first endpoint only.
    source_2023 = panel.query("area_id == 'augmented-19740' and year == 2023").iloc[0]
    source_2024 = panel.query("area_id == 'augmented-19740' and year == 2024").iloc[0]
    for source in (source_2023, source_2024):
        assert source["pit_sheltered"] == PIT_ROWS.iloc[0]["pit_sheltered"]
        assert source["shelter_beds"] == HIC_ROWS.iloc[0]["hic_shelter_year_round_beds"]

    decisions.loc[1, "evidence"] = ""
    with pytest.raises(ValueError, match="Provide a source and an integer exclusion"):
        build_augmented_msa_pair_ledger(panel, membership, pair_curation=decisions)


@pytest.mark.parametrize(
    ("reviewed_members", "expected"),
    [("CO-503", "accepted"), ("CO-503 | CO-500", "held")],
)
def test_legacy_review_resolves_geometry_warning_for_exact_membership(
    endpoints_and_detail, reviewed_members, expected
):
    endpoints, _ = endpoints_and_detail
    archive = pd.DataFrame(
        {
            "coc_id": ["CO-503"],
            "old_year": [2024],
            "new_year": [2025],
            "review_ge_1pct_and_1km2": [True],
        }
    )
    legacy = pd.DataFrame(
        {
            "msa_id": ["19740"],
            "first_year": [2024],
            "last_year": [2025],
            "working_scope_status": ["accepted_with_map_uncertainty"],
            "frozen_coc_ids": [reviewed_members],
            "count_method_change": ["Volunteers canvassed a greater share of the service area."],
        }
    )

    row = build_augmented_msa_pair_ledger(
        endpoints, MEMBERSHIPS, archive_comparisons=archive, legacy_pair_decisions=legacy
    ).query("area_id == 'augmented-19740' and first_year == 2024").iloc[0]

    assert row["disposition"] == expected
    assert row["archive_review_threshold_met"]
    if expected == "accepted":
        assert set(row["flags"].split("|")) == {
            "count_method_change", "reviewed_material_geometry_change"
        }


def test_material_transition_holds_pre_change_pair_and_missing_archive_pair():
    endpoints = pd.DataFrame(
        [
            {
                "area_id": row.area_id,
                "anchor_cbsa": row.anchor_cbsa,
                "year": year,
                "pit_status": "observed",
                "hic_status": "observed",
            }
            for row in MEMBERSHIPS.itertuples(index=False)
            for year in range(2010, 2026)
        ]
    )
    archive = pd.DataFrame(
        {
            "coc_id": ["NY-508"],
            "old_year": [2012],
            "new_year": [2013],
            "review_ge_1pct_and_1km2": [True],
        }
    )

    pairs = build_augmented_msa_pair_ledger(endpoints, MEMBERSHIPS, archive_comparisons=archive)

    pre_change = pairs.query("area_id == 'augmented-15380' and first_year == 2010").iloc[0]
    no_archive = pairs.query("area_id == 'augmented-19740' and first_year == 2010").iloc[0]
    assert pre_change["disposition"] == "held"
    assert pre_change["flags"] == "pre_current_boundary_regime"
    assert no_archive["disposition"] == "held"
    assert no_archive["flags"] == "missing_annual_scope_evidence"


def test_invalid_pit_identity_or_partial_count_is_unavailable():
    pit_rows = PIT_ROWS.copy()
    pit_rows.loc[0, "pit_total"] = 99
    pit_rows.loc[1, "unsheltered_count_partial"] = True

    endpoints, _ = build_augmented_msa_endpoints(ROSTER, MEMBERSHIPS, pit_rows, HIC_ROWS)

    historic = endpoints.query("anchor_cbsa == '19740' and year == 2024").iloc[0]
    recent = endpoints.query("anchor_cbsa == '19740' and year == 2025").iloc[0]
    assert historic["pit_status"] == "unavailable"
    assert recent["pit_status"] == "unavailable"


def test_source_coc_cannot_be_counted_for_two_members_of_same_area():
    roster = pd.DataFrame({"area_id": ["augmented-19740"], "anchor_cbsa": ["19740"]})
    memberships = pd.DataFrame(
        {
            "area_id": ["augmented-19740", "augmented-19740"],
            "anchor_cbsa": ["19740", "19740"],
            "coc_id": ["CO-503", "CO-504"],
        }
    )
    scopes = pd.DataFrame(
        {
            "coc_id": ["CO-503", "CO-504"],
            "year": [2024, 2024],
            "pit_source_coc_ids": ["CO-503", "CO-503"],
        }
    )

    with pytest.raises(ValueError, match="counted more than once"):
        build_augmented_msa_endpoints(roster, memberships, PIT_ROWS, HIC_ROWS, scopes)


def test_legacy_endpoint_overrides_require_exact_membership():
    roster = pd.DataFrame({"area_id": ["augmented-18880"], "anchor_cbsa": ["18880"]})
    exact_membership = pd.DataFrame(
        {
            "area_id": ["augmented-18880"],
            "anchor_cbsa": ["18880"],
            "coc_id": ["FL-505"],
        }
    )
    reviews = [
        {
            "msa_id": "18880",
            "members": {"FL-505": {}},
            "pit_count_override": {
                "coc_id": "FL-505",
                "year": 2025,
                "pit_total": 402,
                "pit_unsheltered": 251,
                "hud_pit_total": 384,
                "hud_pit_unsheltered": 241,
                "source_ref": "local-pit-report",
            },
        }
    ]

    inherited = inherit_matching_legacy_endpoint_overrides(roster, exact_membership, reviews)
    mismatched = inherit_matching_legacy_endpoint_overrides(
        roster,
        exact_membership.assign(coc_id="FL-503"),
        reviews,
    )

    assert inherited.iloc[0]["pit_sheltered"] == 151
    assert inherited.iloc[0]["pit_sensitivity_total"] == 384
    assert mismatched.empty


# Sheltered-count path. Truth table for one member CoC-year:
#   count type             unsheltered state   pit_status   sheltered_status
#   full count             observed            observed     observed
#   sheltered-only count   carried forward     unavailable  observed
#   "No 2025 PIT count"    carried forward     unavailable  unavailable
SHELTERED_ENDPOINT_CASES = [
    ("Sheltered and Unsheltered Count", False, "observed", "observed"),
    ("Sheltered-Only Count", True, "unavailable", "observed"),
    ("No 2025 PIT count", True, "unavailable", "unavailable"),
]


@pytest.mark.parametrize(
    ("count_type", "carried_forward", "pit_status", "sheltered_status"),
    SHELTERED_ENDPOINT_CASES,
    ids=["full-count", "sheltered-only", "no-count"],
)
def test_sheltered_count_survives_missing_unsheltered_component(
    count_type, carried_forward, pit_status, sheltered_status
):
    pit_rows = PIT_ROWS.copy()
    denver_2025 = pit_rows["coc_id"].eq("CO-503") & pit_rows["pit_year"].eq(2025)
    pit_rows.loc[denver_2025, "count_types"] = count_type
    pit_rows.loc[denver_2025, "unsheltered_count_carried_forward"] = carried_forward

    endpoints, _ = build_augmented_msa_endpoints(ROSTER, MEMBERSHIPS, pit_rows, HIC_ROWS)

    row = endpoints.query("anchor_cbsa == '19740' and year == 2025").iloc[0]
    expected_sheltered = int(pit_rows.loc[denver_2025, "pit_sheltered"].iloc[0])
    assert row["pit_status"] == pit_status
    assert row["sheltered_status"] == sheltered_status
    if sheltered_status == "observed":
        assert row["sheltered_count"] == expected_sheltered
    else:
        assert pd.isna(row["sheltered_count"])


SHELTERED_PAIR_AREA = "augmented-19740"
SHELTERED_PAIR_COC = "CO-503"
SHELTERED_PAIR_YEARS = (2013, 2014)


def _sheltered_pair(curation_flags: str, *, material: bool) -> pd.Series:
    """Build one curated pair whose PIT endpoints are incomplete but sheltered counts exist."""
    status = pd.DataFrame(
        {
            "area_id": [SHELTERED_PAIR_AREA] * 2,
            "anchor_cbsa": ["19740"] * 2,
            "year": list(SHELTERED_PAIR_YEARS),
            "pit_status": ["unavailable", "observed"],
            "sheltered_status": ["observed", "observed"],
            "hic_status": ["observed", "observed"],
        }
    )
    archive = pd.DataFrame(
        {
            "coc_id": [SHELTERED_PAIR_COC],
            "old_year": [SHELTERED_PAIR_YEARS[0]],
            "new_year": [SHELTERED_PAIR_YEARS[1]],
            "review_ge_1pct_and_1km2": [material],
        }
    )
    curation = pd.DataFrame(
        {
            "area_id": [SHELTERED_PAIR_AREA],
            "first_year": [SHELTERED_PAIR_YEARS[0]],
            "last_year": [SHELTERED_PAIR_YEARS[1]],
            "disposition": ["held"],
            "reason": ["Curated hold."],
            "evidence": ["https://example.org/source"],
            "flags": [curation_flags],
        }
    )
    pairs = build_augmented_msa_pair_ledger(
        status,
        MEMBERSHIPS.loc[MEMBERSHIPS["area_id"].eq(SHELTERED_PAIR_AREA)],
        pair_curation=curation,
        archive_comparisons=archive,
    )
    return pairs.query("first_year == @SHELTERED_PAIR_YEARS[0]").iloc[0]


@pytest.mark.parametrize(
    ("curation_flags", "material", "sheltered_disposition", "sheltered_flags"),
    [
        ("unsheltered_count_carried_forward:CO-503:2013", False, "accepted", ""),
        (
            "unsheltered_count_carried_forward",
            True,
            "held",
            "material_geometry_change",
        ),
        (
            "unsheltered_count_carried_forward|hic_column_move_over_threshold",
            False,
            "held",
            "hic_column_move_over_threshold",
        ),
    ],
    ids=["unsheltered-only-hold", "material-boundary", "other-hold-reason"],
)
def test_sheltered_disposition_reopens_only_unsheltered_holds(
    curation_flags, material, sheltered_disposition, sheltered_flags
):
    pair = _sheltered_pair(curation_flags, material=material)

    assert pair["disposition"] == "held"
    assert pair["sheltered_complete"]
    assert pair["sheltered_disposition"] == sheltered_disposition
    assert pair["sheltered_flags"] == sheltered_flags


SCREEN_PASS = {
    "legacy_excluded": False,
    "material_geometry_review": False,
    "pre_current_regime": False,
    "archive_complete": True,
    "scope_usable": True,
    "source_scope_reviewed": False,
    "inherited_review": False,
    "counts_complete": True,
}


@pytest.mark.parametrize(
    ("overrides", "disposition", "flag"),
    [
        ({}, "accepted", ""),
        ({"legacy_excluded": True}, "held", "legacy_study_exclusion"),
        ({"material_geometry_review": True}, "held", "material_geometry_change"),
        (
            {"material_geometry_review": True, "inherited_review": True},
            "accepted",
            "",
        ),
        ({"pre_current_regime": True}, "held", "pre_current_boundary_regime"),
        ({"archive_complete": False}, "held", "missing_annual_scope_evidence"),
        ({"archive_complete": False, "source_scope_reviewed": True}, "accepted", ""),
        ({"scope_usable": False}, "held", "unresolved_source_scope"),
        ({"counts_complete": False}, "unavailable", ""),
    ],
    ids=[
        "all-screens-pass",
        "legacy-exclusion",
        "material-geometry",
        "material-geometry-inherited",
        "pre-current-regime",
        "missing-archive",
        "missing-archive-scope-reviewed",
        "unusable-scope",
        "incomplete-counts",
    ],
)
def test_sheltered_screen_truth_table(overrides, disposition, flag):
    result = _sheltered_screen(**{**SCREEN_PASS, **overrides})

    assert result[0] == disposition
    assert result[2] == flag


def test_unsheltered_only_flags_exclude_bed_and_boundary_reasons():
    assert not {
        "hic_column_move_over_threshold",
        "material_geometry_change",
        "boundary_residual_material",
        "new_arrival_shelter_coverage",
    } & UNSHELTERED_ONLY_HOLD_FLAGS
