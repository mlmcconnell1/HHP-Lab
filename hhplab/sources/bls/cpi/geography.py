"""Dated BLS CPI local-area identities and CBSA matching diagnostics.

BLS series availability is not the same thing as geographic applicability.  The
2018 redesign backcast some indexes and explicitly calls Riverside a new index;
callers should use ``series_start_year`` for data diagnostics and
``geography_start_year`` for geographic matching.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from hhplab.sources.bls.cpi.counties import CPI_COUNTIES

Status = Literal["exact", "proxy", "changed_footprint", "retired", "unmatched", "gap"]


@dataclass(frozen=True)
class AreaVersion:
    cbsa: str
    area_code: str
    name: str
    predecessor_name: str | None
    series_start_year: int
    series_end_year: int | None
    geography_start_year: int | None
    geography_end_year: int | None
    county_fips: frozenset[str] | None
    source: str
    note: str = ""

    @property
    def series_id(self) -> str:
        return f"CUUS{self.area_code}SEHA"


@dataclass(frozen=True)
class GeographyMatch:
    cbsa: str
    year: int
    status: Status
    area_code: str | None = None
    series_id: str | None = None
    area_name: str | None = None
    reason: str = ""
    series_available: bool = False
    footprint_verified: bool = False
    mode: str = "historical"


@dataclass(frozen=True)
class PairCheck:
    cbsa: str
    start_year: int
    end_year: int
    comparable: bool
    status: Status
    start: GeographyMatch
    end: GeographyMatch
    reason: str
    footprint_status: str = "unverified"


# Authoritative 2018 BLS geography, selected by CBSA and county FIPS.  County
# membership is published in the BLS CPI Geographic Sample appendix.  IDs are
# BLS PSU IDs, not CBSA codes.
_CURRENT: dict[str, tuple[str, str, frozenset[str] | None]] = {
    "14460": ("S11A", "Boston-Cambridge-Newton, MA-NH", None),
    "35620": ("S12A", "New York-Newark-Jersey City, NY-NJ-PA", None),
    "37980": ("S12B", "Philadelphia-Camden-Wilmington, PA-NJ-DE-MD", None),
    "16980": ("S23A", "Chicago-Naperville-Elgin, IL-IN-WI", None),
    "19820": ("S23B", "Detroit-Warren-Dearborn, MI", None),
    "33460": ("S24A", "Minneapolis-St. Paul-Bloomington, MN-WI", None),
    "41180": ("S24B", "St. Louis, MO-IL", None),
    "47900": ("S35A", "Washington-Arlington-Alexandria, DC-VA-MD-WV", None),
    "33100": ("S35B", "Miami-Fort Lauderdale-West Palm Beach, FL", None),
    "12060": ("S35C", "Atlanta-Sandy Springs-Roswell, GA", None),
    "45300": ("S35D", "Tampa-St. Petersburg-Clearwater, FL", None),
    "12580": ("S35E", "Baltimore-Columbia-Towson, MD", None),
    "19100": ("S37A", "Dallas-Fort Worth-Arlington, TX", None),
    "26420": ("S37B", "Houston-The Woodlands-Sugar Land, TX", None),
    "38060": ("S48A", "Phoenix-Mesa-Scottsdale, AZ", None),
    "19740": ("S48B", "Denver-Aurora-Lakewood, CO", None),
    "31080": ("S49A", "Los Angeles-Long Beach-Anaheim, CA", None),
    "41860": ("S49B", "San Francisco-Oakland-Hayward, CA", None),
    "40140": ("S49C", "Riverside-San Bernardino-Ontario, CA", None),
    "42660": ("S49D", "Seattle-Tacoma-Bellevue, WA", None),
    "41740": ("S49E", "San Diego-Carlsbad, CA", None),
}

# BLS's January 2018 redesign endpoints with known ended-data boundary. These
# are predecessor CPI PSUs and should not be read as exact matches to a modern
# CBSA whose name happens to resemble them.
_RETIRED: dict[str, tuple[str, str, int]] = {
    "38300": ("A104", "Pittsburgh, PA", 1984),
    "17460": ("A210", "Cleveland-Akron, OH", 1984),
    "33340": ("A212", "Milwaukee-Racine, WI", 1984),
    "17140": ("A213", "Cincinnati-Hamilton, OH-KY-IN", 1984),
    "28140": ("A214", "Kansas City, MO-KS", 1984),
    "47900": ("A311", "Washington-Baltimore, DC-MD-VA-WV", 1997),
    "12580": ("A311", "Washington-Baltimore, DC-MD-VA-WV", 1997),
    "31080": ("A421", "Los Angeles-Riverside-Orange County, CA", 1984),
    "40140": ("A421", "Los Angeles-Riverside-Orange County, CA", 1984),
    "38900": ("A425", "Portland-Salem, OR-WA", 1984),
}

RETIRED_AREA_CODES = frozenset({"A104", "A210", "A212", "A213", "A214", "A311", "A421", "A425"})

# Snapshot of the mapping in HF-Analysis/studies/rent/prices.py. This is a
# deliberate legacy proxy recipe, not a historical concordance.
LEGACY_PRICES_AREAS: dict[str, str] = {
    "14460": "S11A",
    "35620": "S12A",
    "37980": "S12B",
    "16980": "S23A",
    "19820": "S23B",
    "33460": "S24A",
    "41180": "S24B",
    "47900": "S35A",
    "33100": "S35B",
    "12060": "S35C",
    "45300": "S35D",
    "12580": "S35E",
    "19100": "S37A",
    "26420": "S37B",
    "38060": "S48A",
    "19740": "S48B",
    "31080": "S49A",
    "41860": "S49B",
    "40140": "S49C",
    "42660": "S49D",
    "41740": "S49E",
}

# The series-file observations reviewed for this catalog show these exceptions
# to a blanket 2018+ assumption. They matter when determining data availability.
_SERIES_START = {
    "S11A": 1984,
    "S12A": 1984,
    "S12B": 1984,
    "S23A": 1984,
    "S23B": 1984,
    "S24A": 1984,
    "S24B": 1984,
    "S35A": 2015,
    "S35B": 1984,
    "S35C": 1984,
    "S35D": 1987,
    "S35E": 2015,
    "S37A": 1984,
    "S37B": 1984,
    "S48A": 2002,
    "S48B": 1984,
    "S49A": 1984,
    "S49B": 1984,
    "S49C": 2018,
    "S49D": 1984,
    "S49E": 1984,
}

_PREDECESSOR_NAMES = {
    "S11A": "Boston-Brockton-Nashua, MA-NH-ME-CT",
    "S12A": "New York-Northern New Jersey-Long Island, NY-NJ-CT-PA",
    "S12B": "Philadelphia-Wilmington-Atlantic City, PA-NJ-DE-MD",
    "S23A": "Chicago-Gary-Kenosha, IL-IN-WI",
    "S23B": "Detroit-Ann Arbor-Flint, MI",
    "S24A": "Minneapolis-St. Paul, MN-WI",
    "S24B": "St. Louis, MO-IL",
    "S35A": "Washington-Baltimore, DC-MD-VA-WV",
    "S35B": "Miami-Fort Lauderdale, FL",
    "S35C": "Atlanta, GA",
    "S35D": "Tampa-St. Petersburg-Clearwater, FL",
    "S35E": "Washington-Baltimore, DC-MD-VA-WV",
    "S37A": "Dallas-Fort Worth, TX",
    "S37B": "Houston-Galveston-Brazoria, TX",
    "S48A": "Phoenix-Mesa, AZ",
    "S48B": "Denver-Boulder-Greeley, CO",
    "S49A": "Los Angeles-Riverside-Orange County, CA",
    "S49B": "San Francisco-Oakland-San Jose, CA",
    "S49C": "Los Angeles-Riverside-Orange County, CA",
    "S49D": "Seattle-Tacoma-Bremerton, WA",
    "S49E": "San Diego, CA",
}

_MIN_OBSERVED_S03_YEAR = 1997
_MAX_OBSERVED_S03_YEAR = 2025
_BLS_GEOGRAPHY_SOURCE = "https://www.bls.gov/cpi/additional-resources/geographic-revision-2018.htm"


def _yearly_version(cbsa: str, year: int) -> tuple[str, str, int] | None:
    if year < 2018 and cbsa in _RETIRED:
        return _RETIRED[cbsa]
    row = _CURRENT.get(cbsa)
    if row is None:
        return None
    area, name, _ = row
    return area, name if year >= 2018 else _PREDECESSOR_NAMES[area], _SERIES_START[area]


def _has_annual_average(area: str, start: int, year: int) -> bool:
    end = 2017 if area in RETIRED_AREA_CODES else _MAX_OBSERVED_S03_YEAR
    return max(start, _MIN_OBSERVED_S03_YEAR) <= year <= end


def match_cbsa(
    cbsa: str | int,
    year: int,
    *,
    mode: Literal["historical", "legacy_prices"] = "historical",
    counties: set[str] | frozenset[str] | None = None,
) -> GeographyMatch:
    """Resolve a CBSA to a CPI rent series and report its geographic status.

    ``legacy_prices`` reproduces the separate prices.py mapping for comparison.
    ``historical`` only marks verified county-set equality as exact; unknown old
    boundaries and modern CBSA boundary equivalence remain proxies/unverified.
    """
    if mode not in {"historical", "legacy_prices"}:
        raise ValueError(
            f"Unsupported CPI geography mode {mode!r}; use 'historical' or 'legacy_prices'."
        )
    code = str(cbsa).zfill(5)
    if mode == "legacy_prices":
        area = LEGACY_PRICES_AREAS.get(code)
        if area is None:
            return GeographyMatch(
                code,
                year,
                "unmatched",
                reason="CBSA is absent from the legacy prices.py mapping.",
                mode=mode,
            )
        name = _CURRENT.get(code, (area, "", None))[1]
        return GeographyMatch(
            code,
            year,
            "proxy",
            area,
            f"CUUS{area}SEHA",
            name,
            "Legacy prices.py maps a CBSA to this CPI PSU without a year-specific footprint check.",
            _has_annual_average(area, _SERIES_START[area], year),
            False,
            mode,
        )

    found = _yearly_version(code, year)
    if found is None:
        retired = _RETIRED.get(code)
        if retired is not None:
            area, name, series_start = retired
            return GeographyMatch(
                code,
                year,
                "retired",
                area,
                f"CUUS{area}SEHA",
                name,
                "This BLS local CPI area was discontinued after 2017 without a local replacement.",
                False,
                False,
            )
        return GeographyMatch(
            code, year, "unmatched", reason="No curated BLS CPI metro-area mapping for this CBSA."
        )
    area, name, series_start = found
    series_id = f"CUUS{area}SEHA"
    available = _has_annual_average(area, series_start, year)
    if year < 2018 and area == "A421":
        status: Status = "changed_footprint"
        reason = (
            "BLS's 2018 concordance split the former Los Angeles-Riverside-Orange County MSA; "
            "this predecessor is not the modern Los Angeles CBSA footprint."
        )
    elif year < 2018 and area == "A311":
        status = "changed_footprint"
        reason = (
            "BLS's 2018 redesign discontinued the combined Washington-Baltimore index; "
            "this predecessor is not either modern CBSA alone."
        )
    elif year < 2018:
        status = "proxy"
        reason = (
            "The modern CBSA anchor and pre-2018 BLS MSA are not verified to have "
            "identical county footprints."
        )
    elif counties is not None and counties == CPI_COUNTIES.get(area):
        status = "exact"
        reason = (
            "Caller-provided endpoint county set exactly matches the BLS-published PSU county set."
        )
    elif counties is not None:
        status = "changed_footprint"
        reason = (
            "Caller-provided endpoint county set differs from the BLS-published PSU county set."
        )
    else:
        status = "proxy"
        reason = (
            "BLS 2018 area identity is known, but this catalog has no checked "
            "county-set equality for the CBSA anchor."
        )
    return GeographyMatch(
        code,
        year,
        status,
        area,
        series_id,
        name,
        reason,
        available,
        status == "exact",
        "historical",
    )


def area_versions(cbsa: str | int | None = None) -> tuple[AreaVersion, ...]:
    """Return dated current and predecessor area records.

    Series years describe the pinned semiannual rent-series observations.
    Geography dates describe the BLS sample design; a backcast series start is
    not a claim that the current footprint applied in that year.
    """
    selected = None if cbsa is None else str(cbsa).zfill(5)
    rows: list[AreaVersion] = []
    for anchor, (area, name, _) in _CURRENT.items():
        if selected is not None and selected != anchor:
            continue
        rows.append(
            AreaVersion(
                cbsa=anchor,
                area_code=area,
                name=name,
                predecessor_name=_PREDECESSOR_NAMES[area],
                series_start_year=_SERIES_START[area],
                series_end_year=_MAX_OBSERVED_S03_YEAR,
                geography_start_year=2018,
                geography_end_year=None,
                county_fips=CPI_COUNTIES[area],
                source=_BLS_GEOGRAPHY_SOURCE,
                note=(
                    "Pre-2018 observations, where present, are backcasts and do not "
                    "establish this footprint."
                ),
            )
        )
    for anchor, (area, name, start) in _RETIRED.items():
        if selected is not None and selected != anchor:
            continue
        rows.append(
            AreaVersion(
                cbsa=anchor,
                area_code=area,
                name=name,
                predecessor_name=None,
                series_start_year=start,
                series_end_year=2017,
                geography_start_year=None,
                geography_end_year=2017,
                county_fips=None,
                source=_BLS_GEOGRAPHY_SOURCE,
                note=(
                    "Predecessor series; exact applicability start and county "
                    "footprint are not established in this crosswalk."
                ),
            )
        )
    return tuple(
        sorted(rows, key=lambda row: (row.cbsa, row.geography_start_year or 0, row.area_code))
    )


def area_candidates(cbsa: str | int, year: int) -> tuple[GeographyMatch, ...]:
    """Return overlapping predecessor and backcast series candidates.

    For the 2015–2017 redesign overlap, this exposes both combined predecessor
    and independently backcast Washington/Baltimore or Los Angeles series.
    Candidates retain proxy or changed-footprint status.
    """
    code = str(cbsa).zfill(5)
    primary = match_cbsa(code, year)
    candidates = [primary]
    if year < 2018 and code in {"12580", "47900", "31080", "40140"}:
        area, name, _ = _CURRENT[code]
        available = _has_annual_average(area, _SERIES_START[area], year)
        candidates.append(
            GeographyMatch(
                code,
                year,
                "proxy" if available else "gap",
                area,
                f"CUUS{area}SEHA",
                name,
                (
                    "Post-2018 BLS series has pre-2018 observations; this alternative "
                    "is not a verified historical footprint."
                    if available
                    else "The post-2018 BLS series has no observation for this endpoint."
                ),
                available,
                False,
            )
        )
    return tuple(
        {(candidate.series_id, candidate.status): candidate for candidate in candidates}.values()
    )


def compare_endpoints(
    cbsa: str | int,
    start_year: int,
    end_year: int,
    *,
    end_cbsa: str | int | None = None,
    mode: Literal["historical", "legacy_prices"] = "historical",
    counties_start: set[str] | frozenset[str] | None = None,
    counties_end: set[str] | frozenset[str] | None = None,
) -> PairCheck:
    """Check whether two annual endpoints support a geographically comparable pair.

    Caller-supplied endpoint county sets can establish exactness when they are
    both known and identical. A changed series identity, unavailable endpoint,
    gap, or changed county set prevents silent stitching.
    """
    if mode not in {"historical", "legacy_prices"}:
        raise ValueError(
            f"Unsupported CPI geography mode {mode!r}; use 'historical' or 'legacy_prices'."
        )
    start = match_cbsa(cbsa, start_year, mode=mode, counties=counties_start)
    end = match_cbsa(
        cbsa if end_cbsa is None else end_cbsa, end_year, mode=mode, counties=counties_end
    )
    if end_year < start_year:
        return PairCheck(
            start.cbsa,
            start_year,
            end_year,
            False,
            "gap",
            start,
            end,
            "End year precedes start year.",
        )
    for endpoint in (start, end):
        if endpoint.status in {"unmatched", "retired"}:
            return PairCheck(
                start.cbsa, start_year, end_year, False, endpoint.status, start, end,
                endpoint.reason,
            )
    if not start.series_available or not end.series_available:
        return PairCheck(
            start.cbsa,
            start_year,
            end_year,
            False,
            "gap",
            start,
            end,
            "At least one endpoint is outside the observed CPI series coverage.",
        )
    if counties_start is not None and counties_end is not None:
        a, b = frozenset(counties_start), frozenset(counties_end)
        if a != b:
            return PairCheck(
                start.cbsa,
                start_year,
                end_year,
                False,
                "changed_footprint",
                start,
                end,
                "Caller-provided endpoint county sets differ.",
                "changed",
            )
        if start.area_code == end.area_code and start.status == end.status == "exact":
            return PairCheck(
                start.cbsa,
                start_year,
                end_year,
                True,
                "exact",
                start,
                end,
                "Series identity is stable and endpoint county sets are identical.",
                "verified_equal",
            )
        # Equality of endpoint county sets is strong evidence only when the BLS
        # series identities also match; the same counties with different samples
        # can still have different CPI index definitions.
        if start.area_code != end.area_code:
            return PairCheck(
                start.cbsa,
                start_year,
                end_year,
                False,
                "changed_footprint",
                start,
                end,
                "County sets match, but the BLS CPI series identity changed across endpoints.",
                "verified_equal",
            )
    if start.area_code != end.area_code:
        return PairCheck(
            start.cbsa,
            start_year,
            end_year,
            False,
            "changed_footprint",
            start,
            end,
            "BLS CPI area identity changed across endpoints; do not stitch indexes silently.",
        )
    if start.status != "exact" or end.status != "exact":
        return PairCheck(
            start.cbsa,
            start_year,
            end_year,
            False,
            "proxy",
            start,
            end,
            "At least one endpoint is a proxy or has an unverified footprint.",
        )
    return PairCheck(
        start.cbsa,
        start_year,
        end_year,
        True,
        "exact",
        start,
        end,
        "Same exact BLS CPI PSU identity applies at both endpoints.",
        "catalog_exact",
    )


def legacy_prices_mapping() -> dict[str, str]:
    """Return a copy of the frozen HF-Analysis legacy proxy map."""
    return dict(LEGACY_PRICES_AREAS)
