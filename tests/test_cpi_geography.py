"""Truth table for dated CPI geography matches and endpoint comparability."""

import pytest

from hhplab.sources.bls.cpi.counties import CPI_COUNTIES
from hhplab.sources.bls.cpi.geography import (
    RETIRED_AREA_CODES,
    area_candidates,
    area_versions,
    compare_endpoints,
    legacy_prices_mapping,
    match_cbsa,
)


@pytest.mark.parametrize(
    ("cbsa", "year", "area", "status", "available"),
    [
        ("31080", 2017, "A421", "changed_footprint", True),
        ("31080", 2018, "S49A", "proxy", True),
        ("40140", 2017, "A421", "changed_footprint", True),
        ("40140", 2018, "S49C", "proxy", True),
        ("47900", 2017, "A311", "changed_footprint", True),
        ("47900", 2018, "S35A", "proxy", True),
        ("12580", 2017, "A311", "changed_footprint", True),
        ("12580", 2018, "S35E", "proxy", True),
        ("38300", 2017, "A104", "proxy", True),
        ("38300", 2018, "A104", "retired", False),
        ("88888", 2020, None, "unmatched", False),
    ],
    ids=[
        "la-old-combined",
        "la-new",
        "riverside-old-combined",
        "riverside-new",
        "dc-old-combined",
        "dc-new",
        "baltimore-old-combined",
        "baltimore-new",
        "retired-pittsburgh",
        "pittsburgh-retired",
        "unmatched",
    ],
)
def test_dated_cbsa_matches(cbsa, year, area, status, available):
    result = match_cbsa(cbsa, year)
    assert result.area_code == area
    assert result.status == status
    assert result.series_available is available
    if area is not None:
        assert result.series_id == f"CUUS{area}SEHA"


def test_legacy_prices_mapping_is_explicitly_separate_and_complete():
    mapping = legacy_prices_mapping()
    assert len(mapping) == 21
    assert mapping["40140"] == "S49C"
    pre_start = match_cbsa("40140", 2017, mode="legacy_prices")
    assert pre_start.mode == "legacy_prices"
    assert pre_start.status == "proxy"
    assert pre_start.area_code == "S49C"
    assert pre_start.series_available is False


def test_dated_versions_expose_predecessor_names_and_geography_vintage():
    records = area_versions("31080")
    assert {
        (row.area_code, row.geography_start_year, row.geography_end_year) for row in records
    } == {
        ("A421", None, 2017),
        ("S49A", 2018, None),
    }
    current = next(row for row in records if row.area_code == "S49A")
    assert current.predecessor_name == "Los Angeles-Riverside-Orange County, CA"
    assert current.series_start_year == 1984
    assert current.series_end_year == 2025
    assert current.series_id == "CUUSS49ASEHA"


@pytest.mark.parametrize(
    ("cbsa", "predecessor_area", "backcast_area", "backcast_available"),
    [
        ("31080", "A421", "S49A", True),
        ("40140", "A421", "S49C", False),
        ("47900", "A311", "S35A", True),
        ("12580", "A311", "S35E", True),
    ],
    ids=["la", "riverside-gap", "washington", "baltimore"],
)
def test_2015_to_2017_backcast_alternatives_are_exposed(
    cbsa, predecessor_area, backcast_area, backcast_available
):
    candidates = area_candidates(cbsa, 2017)
    assert predecessor_area in {row.area_code for row in candidates}
    alternative = next(row for row in candidates if row.area_code == backcast_area)
    assert alternative.series_available is backcast_available
    if backcast_available:
        assert alternative.status == "proxy"
    else:
        assert alternative.status == "gap"


def test_all_eight_2018_retired_area_codes_are_recorded():
    assert RETIRED_AREA_CODES == {"A104", "A210", "A212", "A213", "A214", "A311", "A421", "A425"}


@pytest.mark.parametrize(
    ("cbsa", "area", "new_area"),
    [
        ("38300", "A104", None),
        ("17460", "A210", None),
        ("33340", "A212", None),
        ("17140", "A213", None),
        ("28140", "A214", None),
        ("47900", "A311", "S35A"),
        ("31080", "A421", "S49A"),
        ("38900", "A425", None),
    ],
    ids=[
        "pittsburgh",
        "cleveland",
        "milwaukee",
        "cincinnati",
        "kansas-city",
        "washington-baltimore",
        "los-angeles-riverside",
        "portland-salem",
    ],
)
def test_retired_endpoints_and_unavailable_replacements(cbsa, area, new_area):
    predecessor = match_cbsa(cbsa, 2017)
    replacement = match_cbsa(cbsa, 2018)
    assert predecessor.area_code == area
    assert predecessor.series_available
    if new_area is None:
        assert replacement.status == "retired"
        assert not replacement.series_available
    else:
        assert replacement.area_code == new_area
        assert replacement.status == "proxy"


def test_changed_and_stable_endpoint_transitions():
    split = compare_endpoints("31080", 2017, 2018)
    assert not split.comparable
    assert split.status == "changed_footprint"

    same = compare_endpoints(
        "31080",
        2018,
        2023,
        counties_start=CPI_COUNTIES["S49A"],
        counties_end=CPI_COUNTIES["S49A"],
    )
    assert same.comparable
    assert same.status == "exact"
    assert same.footprint_status == "verified_equal"


def test_caller_footprint_mismatch_and_overlapping_areas_are_diagnostic():
    mismatch = compare_endpoints(
        "31080",
        2018,
        2023,
        counties_start=CPI_COUNTIES["S49A"],
        counties_end=CPI_COUNTIES["S49C"],
    )
    assert not mismatch.comparable
    assert mismatch.status == "changed_footprint"

    overlap = compare_endpoints(
        "31080",
        2018,
        2018,
        end_cbsa="40140",
        counties_start=CPI_COUNTIES["S49A"],
        counties_end=CPI_COUNTIES["S49C"],
    )
    assert not overlap.comparable
    assert overlap.start.area_code == "S49A"
    assert overlap.end.area_code == "S49C"


def test_series_gap_and_unverified_endpoint_are_not_silently_accepted():
    gap = compare_endpoints("40140", 2017, 2018, mode="legacy_prices")
    assert not gap.comparable
    assert gap.status == "gap"

    unverified = compare_endpoints("31080", 2018, 2023)
    assert not unverified.comparable
    assert unverified.status == "proxy"

    beyond_pinned_data = match_cbsa("31080", 2026)
    assert beyond_pinned_data.series_available is False
    assert not compare_endpoints("31080", 2025, 2026).comparable


@pytest.mark.parametrize("mode", ["other", "current", "legacy"])
def test_unknown_modes_are_rejected(mode):
    with pytest.raises(ValueError, match="Unsupported CPI geography mode"):
        match_cbsa("31080", 2020, mode=mode)
    with pytest.raises(ValueError, match="Unsupported CPI geography mode"):
        compare_endpoints("31080", 2020, 2023, mode=mode)


@pytest.mark.parametrize(("anchor", "start", "end", "status"), [
    ("38300", 2017, 2018, "retired"),
    ("88888", 2017, 2018, "unmatched"),
    ("14460", 1996, 1997, "gap"),
])
def test_transition_explains_unavailable_endpoint(anchor, start, end, status):
    pair = compare_endpoints(anchor, start, end)
    assert not pair.comparable
    assert pair.status == status


@pytest.mark.parametrize("anchor", sorted(legacy_prices_mapping()))
def test_exact_match_requires_each_independent_county_set(anchor):
    area = legacy_prices_mapping()[anchor]
    counties = CPI_COUNTIES[area]
    assert match_cbsa(anchor, 2022).status == "proxy"
    assert match_cbsa(anchor, 2022, counties=counties).status == "exact"
    wrong = counties | {"99999"}
    assert not compare_endpoints(
        anchor, 2021, 2022, counties_start=wrong, counties_end=wrong,
    ).comparable
    assert not compare_endpoints(
        anchor, 2017, 2018, counties_start=counties, counties_end=counties,
    ).comparable
