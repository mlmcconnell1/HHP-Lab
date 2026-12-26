"""County-native controls for the versioned augmented-MSA footprint.

The roster crosswalk's ``resident_population_fraction`` allocates county totals
to an area's resident footprint. It is a spatial approximation for split
counties, not a direct measure of every county characteristic inside the area.
Population counts and LAUS numerator/denominator are allocated before sums or
rates are calculated. ZORI is an index and is averaged using the same allocated
resident-population mass, with a fixed county composition over requested years.

The module accepts the roster crosswalk as a DataFrame so the geographic
definition and this measure layer can be versioned independently. BLS raw API
responses are cached outside the repository and retained with their SHA-256
digest for reproducibility.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pandas as pd

from hhplab.sources.bls.urls import BLS_API_V2, BLS_LAUS_SOURCE_REF

logger = logging.getLogger(__name__)

AREA_ID = "area_id"
COUNTY_FIPS = "county_fips"
POPULATION_FRACTION = "resident_population_fraction"
PEP_TARGET_LAG_MONTHS = 6  # January alignment between July 1 estimates.
ERS_LAUS_SOURCE_REF = (
    "https://ers.usda.gov/media/5497/"
    "unemployment-and-median-household-income-for-the-united-states-states-and-counties-2000-23.csv?v=99485"
)
CENSUS_INTERCENSAL_2009_SOURCE_REF = (
    "https://www2.census.gov/programs-surveys/popest/datasets/2000-2010/"
    "intercensal/county/co-est00int-tot.csv"
)
DEFAULT_LAUS_CACHE = Path.home() / "HHP-Output" / "augmented_msa_controls" / "bls_laus_cache"
LAUS_MEASURES = {"unemployed": "04", "labor_force": "06"}
LAUS_API_MAX_SERIES = 25
LAUS_MATCHED_MONTHS = tuple(f"M{month:02d}" for month in (*range(1, 10), 11, 12))
LAUS_MATCHED_YEAR_PAIRS = {
    "matched_2023_25": (2023, 2025),
    "matched_2024_25": (2024, 2025),
}
DOCUMENTED_FOOTPRINT_COLUMNS = (
    "area_id", "coc_id", "municipality_geoid", "municipality_name",
    "laus_area_code", "evidence", "decided_on",
)
DOCUMENTED_AREA_ID = "augmented-31700"
DOCUMENTED_MUNICIPALITY_SCOPE = {
    "3301101300": ("Amherst town", "NH-502", "CS3301300000000"),
    "3301108100": ("Brookline town", "NH-502", "CS3308100000000"),
    "3301137140": ("Hollis town", "NH-502", "CS3337140000000"),
    "3301137940": ("Hudson town", "NH-502", "CS3337940000000"),
    "3301142260": ("Litchfield town", "NH-502", "CS3342260000000"),
    "3301146260": ("Mason town", "NH-502", "CS3346260000000"),
    "3301147540": ("Merrimack town", "NH-502", "CS3347540000000"),
    "3301148020": ("Milford town", "NH-502", "CS3348020000000"),
    "3301149140": ("Mont Vernon town", "NH-502", "CS3349140000000"),
    "3301150260": ("Nashua city", "NH-502", "CT3350260000000"),
    "3301145140": ("Manchester city", "NH-501", "CT3345140000000"),
}


def load_documented_reporting_footprints(path: Path | str) -> pd.DataFrame:
    """Load and validate the documented municipality-to-CoC reporting roster."""
    path = Path(path)
    if not path.is_file():
        raise ValueError(
            f"Documented reporting footprint file not found: {path}; "
            "provide --documented-footprints with the curated CSV."
        )
    frame = pd.read_csv(path, dtype="string", keep_default_na=False)
    missing = sorted(set(DOCUMENTED_FOOTPRINT_COLUMNS) - set(frame.columns))
    if missing:
        raise ValueError(
            f"Documented reporting footprint {path} missing columns {missing}; "
            f"required columns are {list(DOCUMENTED_FOOTPRINT_COLUMNS)}."
        )
    frame = frame.loc[:, DOCUMENTED_FOOTPRINT_COLUMNS].copy()
    if frame.empty or frame[list(DOCUMENTED_FOOTPRINT_COLUMNS)].eq("").any().any():
        raise ValueError(
            f"Documented reporting footprint {path} has no rows or blank required values."
        )
    if frame.duplicated(["area_id", "coc_id", "municipality_geoid"], keep=False).any():
        raise ValueError(
            "Documented reporting footprints must have unique area/CoC/municipality rows."
        )
    if frame["municipality_geoid"].str.fullmatch(r"\d{10}").eq(False).any():
        raise ValueError("municipality_geoid must be a 10-digit Census county-subdivision GEOID.")
    if frame["decided_on"].ne("2026-12-10").any():
        raise ValueError("Documented footprint decided_on must be 2026-12-10 for this release.")
    area_ids = set(frame["area_id"])
    if area_ids != {DOCUMENTED_AREA_ID} or len(frame) != 11:
        raise ValueError(
            "This release expects exactly 11 municipality rows for augmented-31700; "
            "review the curated reporting-footprints CSV before building."
        )
    expected_cocs = {"NH-501", "NH-502"}
    if set(frame["coc_id"]) != expected_cocs or frame.groupby("coc_id").size().to_dict() != {
        "NH-501": 1, "NH-502": 10
    }:
        raise ValueError(
            "The documented footprint must map Manchester to NH-501 and 10 towns to NH-502."
        )
    expected = pd.DataFrame.from_dict(
        DOCUMENTED_MUNICIPALITY_SCOPE, orient="index",
        columns=["municipality_name", "coc_id", "laus_area_code"],
    ).rename_axis("municipality_geoid").reset_index()
    expected = expected.astype("string")
    actual = frame[["municipality_geoid", "municipality_name", "coc_id", "laus_area_code"]]
    if not actual.sort_values("municipality_geoid").reset_index(drop=True).equals(
        expected.sort_values("municipality_geoid").reset_index(drop=True)
    ):
        raise ValueError(
            "Documented footprint municipalities, CoC assignments, or LAUS codes do not match "
            "the reviewed Manchester–Nashua 11-unit roster."
        )
    return frame


def load_census_subcounty_population(
    pep_2010_alt: Path | str,
    pep_2020: Path | str,
    pep_2025: Path | str,
    footprints: pd.DataFrame,
) -> pd.DataFrame:
    """Read annual Jan-1 aligned estimates for documented county subdivisions."""
    footprint = footprints.copy()
    geoid_to_name = footprint.set_index("municipality_geoid")["municipality_name"].to_dict()
    inputs = (
        (Path(pep_2010_alt), "POPESTIMATE072009", 2010, "SUB-EST2010-ALT", "2009-07-01"),
        *(
            (Path(pep_2020), f"POPESTIMATE{estimate_year}", estimate_year + 1,
             "SUB-EST2020", f"{estimate_year}-07-01")
            for estimate_year in range(2010, 2020)
        ),
        *(
            (Path(pep_2025), f"POPESTIMATE{estimate_year}", estimate_year + 1,
             "SUB-EST2025", f"{estimate_year}-07-01")
            for estimate_year in range(2020, 2025)
        ),
    )
    outputs: list[dict[str, object]] = []
    for path, value_column, target_year, vintage, reference_date in inputs:
        if not path.is_file():
            raise ValueError(f"Census county-subdivision input not found: {path}.")
        raw = pd.read_csv(
            path,
            dtype="string",
            usecols=lambda col, estimate_column=value_column: col in {
                "SUMLEV", "STATE", "COUNTY", "COUSUB", estimate_column,
            },
            encoding="cp1252",
        )
        needed = {"STATE", "COUNTY", "COUSUB", value_column}
        if needed - set(raw.columns):
            missing_columns = sorted(needed - set(raw.columns))
            raise ValueError(f"Census input {path} missing columns {missing_columns}.")
        if "SUMLEV" in raw and raw["SUMLEV"].notna().any():
            raw = raw.loc[raw["SUMLEV"].eq("061")]
        raw["municipality_geoid"] = (
            raw["STATE"].str.zfill(2) + raw["COUNTY"].str.zfill(3) + raw["COUSUB"].str.zfill(5)
        )
        selected = raw.loc[raw["municipality_geoid"].isin(geoid_to_name)].copy()
        selected["population"] = pd.to_numeric(selected[value_column], errors="coerce")
        selected_geoids = set(selected["municipality_geoid"])
        if (
            selected["municipality_geoid"].duplicated().any()
            or selected_geoids != set(geoid_to_name)
        ):
            raise ValueError(
                f"Census input {path} does not contain each of the 11 documented "
                "county subdivisions once."
            )
        outputs.extend(
            {
                "area_id": DOCUMENTED_AREA_ID,
                "year": target_year,
                "municipality_geoid": row.municipality_geoid,
                "municipality_name": geoid_to_name[row.municipality_geoid],
                "population": row.population,
                "source_vintage": vintage,
                "reference_date": pd.Timestamp(reference_date),
                "data_source": "census_pep_subcounty",
            }
            for row in selected.itertuples(index=False)
        )
    result = pd.DataFrame(outputs)
    return result.sort_values(["area_id", "year", "municipality_geoid"]).reset_index(drop=True)


def aggregate_documented_population(population: pd.DataFrame) -> pd.DataFrame:
    """Sum documented town estimates; the Jan-1 target uses prior July 1."""
    result = population.groupby(["area_id", "year"], as_index=False).agg(
        population=("population", "sum"),
        source_vintage=("source_vintage", "first"),
        reference_date=("reference_date", "first"),
        municipality_count=("municipality_geoid", "nunique"),
        data_source=("data_source", "first"),
    )
    if result["municipality_count"].ne(11).any():
        raise ValueError(
            "Documented population needs all 11 municipality estimates for every year."
        )
    result["alignment"] = "january_from_preceding_july_1_estimate"
    result["coverage_ratio"] = 1.0
    result["definition_version"] = "augmented_msa_v1"
    result["control_support_basis"] = "documented_municipal_footprint"
    result["allocation_method"] = "direct_sum_of_documented_county_subdivisions"
    result["allocation_status"] = "documented_municipal_footprint"
    result["allocation_is_estimate"] = False
    return result.sort_values(["area_id", "year"]).reset_index(drop=True)


def load_bls_laus_municipal_counts(
    state_file: Path | str,
    series_file: Path | str,
    footprints: pd.DataFrame,
) -> pd.DataFrame:
    """Extract annual and matched-month LAUS counts for footprint municipalities."""
    series_path = Path(series_file)
    state_path = Path(state_file)
    if not series_path.is_file() or not state_path.is_file():
        raise ValueError(
            "BLS LAUS state/series input missing; provide the saved LAUS files via CLI flags."
        )
    series = pd.read_csv(series_path, sep="\t", dtype="string")
    series.columns = series.columns.str.strip()
    required_series = {"series_id", "area_code", "measure_code"}
    missing = sorted(required_series - set(series.columns))
    if missing:
        raise ValueError(f"BLS LAUS series dictionary missing columns {missing}.")
    series["area_code"] = series["area_code"].str.strip()
    series["series_id"] = series["series_id"].str.strip()
    series["measure_code"] = series["measure_code"].str.strip()
    area_codes = set(footprints["laus_area_code"])
    selected_series = series.loc[
        series["area_code"].isin(area_codes) & series["measure_code"].isin(["04", "06"]),
        ["series_id", "area_code", "measure_code"],
    ]
    if (
        selected_series.duplicated(["area_code", "measure_code"]).any()
        or len(selected_series) != 22
    ):
        raise ValueError(
            "LAUS dictionary must provide unemployment and labor-force series for all 11 units."
        )
    for row in footprints.itertuples(index=False):
        expected_title = f"Unemployment: {row.municipality_name}, NH (U)"
        unemployment_series = series.loc[
            series["area_code"].eq(row.laus_area_code)
            & series["measure_code"].eq("04"),
            "series_title",
        ].iloc[0]
        if unemployment_series.strip() != expected_title:
            raise ValueError(
                f"LAUS area code {row.laus_area_code} does not identify {row.municipality_name}; "
                "review the series dictionary and footprint CSV."
            )
    raw = pd.read_csv(state_path, sep="\t", dtype="string")
    raw.columns = raw.columns.str.strip()
    required_state = {"series_id", "year", "period", "value"}
    if required_state - set(raw.columns):
        missing_columns = sorted(required_state - set(raw.columns))
        raise ValueError(f"BLS LAUS state input missing columns {missing_columns}.")
    raw["series_id"] = raw["series_id"].str.strip()
    raw["year"] = pd.to_numeric(raw["year"], errors="coerce")
    raw["value"] = pd.to_numeric(raw["value"], errors="coerce")
    raw = raw.merge(selected_series, on="series_id", validate="many_to_one")
    pivot = raw.pivot(index=["area_code", "year", "period"], columns="measure_code", values="value")
    pivot = pivot.rename(columns={"04": "unemployed", "06": "labor_force"}).reset_index()
    pivot = pivot.merge(footprints[["laus_area_code", "municipality_geoid", "municipality_name"]],
                        left_on="area_code", right_on="laus_area_code", validate="many_to_one")
    outputs: list[dict[str, object]] = []
    annual = pivot.loc[pivot["period"].eq("M13") & pivot["year"].between(2010, 2024)]
    for row in annual.itertuples(index=False):
        outputs.append({"area_id": DOCUMENTED_AREA_ID, "year": int(row.year),
                        "municipality_geoid": row.municipality_geoid,
                        "municipality_name": row.municipality_name,
                        "unemployed": row.unemployed, "labor_force": row.labor_force,
                        "period_treatment": "published_annual_average", "month_count": pd.NA})
    required_months = set(LAUS_MATCHED_MONTHS)
    matched = pivot.loc[pivot["year"].isin([2024, 2025]) & pivot["period"].isin(required_months)]
    for year in (2024, 2025):
        year_rows = matched.loc[matched["year"].eq(year)]
        counts = year_rows.groupby("municipality_geoid")["period"].nunique()
        if (
            set(counts.index) != set(footprints["municipality_geoid"])
            or counts.ne(11).any()
        ):
            raise ValueError(
                f"LAUS {year} matched-month input must contain all 11 required months "
                "for every unit."
            )
        if year_rows[["unemployed", "labor_force"]].isna().any().any():
            raise ValueError(
                f"LAUS {year} matched-month input has missing unemployed/labor-force values."
            )
        for geoid, group in year_rows.groupby("municipality_geoid"):
            first = group.iloc[0]
            outputs.append({"area_id": DOCUMENTED_AREA_ID, "year": year,
                            "municipality_geoid": geoid,
                            "municipality_name": first["municipality_name"],
                            "unemployed": group["unemployed"].mean(),
                            "labor_force": group["labor_force"].mean(),
                            "period_treatment": (
                                "matched_months_january_september_november_december"
                            ),
                            "month_count": 11})
    result = pd.DataFrame(outputs)
    expected_rows = 11 * 17
    if len(result) != expected_rows or result.duplicated(
        ["municipality_geoid", "year", "period_treatment"]
    ).any():
        raise ValueError(
            "LAUS support is incomplete; expected 11 municipalities for each year 2010–2025."
        )
    return result


def aggregate_documented_laus(counts: pd.DataFrame) -> pd.DataFrame:
    """Sum LAUS numerator/denominator across municipalities, then calculate rate."""
    result = counts.groupby(["area_id", "year", "period_treatment"], as_index=False).agg(
        unemployed=("unemployed", "sum"), labor_force=("labor_force", "sum"),
        month_count=("month_count", "max"),
        municipality_count=("municipality_geoid", "nunique"),
    )
    if result["municipality_count"].ne(11).any():
        raise ValueError("Documented LAUS requires all 11 municipality series for every year.")
    result["period"] = result["period_treatment"].map({
        "published_annual_average": "annual_M13",
        "matched_months_january_september_november_december": "matched_2024_25",
    })
    result["unemployment_rate"] = 100 * result["unemployed"] / result["labor_force"]
    result["county_count"] = 0
    result["counties_with_data"] = 0
    result["missing_counties"] = ""
    result["coverage_ratio"] = 1.0
    result["source_vintage"] = "BLS LAUS New Hampshire state extract"
    result["source_ref"] = "https://download.bls.gov/pub/time.series/la/la.data.36.NewHampshire"
    result["source_digests"] = ""
    result["allocation_method"] = "direct_sum_of_documented_municipal_laus_counts"
    result["allocation_status"] = "documented_municipal_footprint"
    result["allocation_is_estimate"] = False
    result["data_source"] = "bls_laus_municipal"
    result["definition_version"] = "augmented_msa_v1"
    result["control_support_basis"] = "documented_municipal_footprint"
    return result.sort_values(["area_id", "year"]).reset_index(drop=True)


def merge_laus_supplements(
    recent: pd.DataFrame,
    supplements: Path | str | Iterable[Path | str] | None,
) -> pd.DataFrame:
    """Append one or more LAUS supplements after rejecting duplicate periods."""
    if supplements is None:
        return recent.copy()
    if isinstance(supplements, (str, Path)):
        paths = [Path(supplements)]
    else:
        paths = [Path(path) for path in supplements]
    merged = recent.copy()
    keys = [COUNTY_FIPS, "year", "period"]
    for path in paths:
        extra = pd.read_parquet(path)
        missing = sorted(set(keys) - set(extra.columns))
        if missing:
            raise ValueError(f"LAUS supplement {path} missing key columns: {missing}")
        overlap = extra.merge(merged[keys], on=keys, how="inner")
        if not overlap.empty:
            raise ValueError(
                "The LAUS supplement must supply county periods absent from the API capture "
                "and other supplements."
            )
        merged = pd.concat([merged, extra], ignore_index=True)
    return merged


def _normalize_crosswalk(crosswalk: pd.DataFrame) -> pd.DataFrame:
    required = {AREA_ID, COUNTY_FIPS, POPULATION_FRACTION}
    missing = sorted(required - set(crosswalk.columns))
    if missing:
        raise ValueError(f"Area-county crosswalk missing required columns: {missing}")
    xwalk = crosswalk.copy()
    xwalk[AREA_ID] = xwalk[AREA_ID].astype("string")
    xwalk[COUNTY_FIPS] = xwalk[COUNTY_FIPS].astype("string").str.zfill(5)
    xwalk[POPULATION_FRACTION] = pd.to_numeric(
        xwalk[POPULATION_FRACTION], errors="coerce"
    )
    if xwalk[[AREA_ID, COUNTY_FIPS, POPULATION_FRACTION]].isna().any().any():
        raise ValueError("Area-county crosswalk contains missing IDs or population fractions.")
    if not xwalk[POPULATION_FRACTION].between(0, 1, inclusive="both").all():
        raise ValueError("resident_population_fraction values must be between 0 and 1.")
    duplicates = xwalk.duplicated([AREA_ID, COUNTY_FIPS], keep=False)
    if duplicates.any():
        raise ValueError("Area-county crosswalk must have one row per area_id/county_fips.")
    if (xwalk.groupby(COUNTY_FIPS)[POPULATION_FRACTION].sum() > 1.000001).any():
        raise ValueError("County allocation fractions across areas cannot sum above 1.")
    return xwalk


def _metadata_for_area(xwalk: pd.DataFrame, area_id: str) -> dict[str, object]:
    row: dict[str, object] = {"area_id": area_id}
    metadata_columns = (
        "definition_version", "boundary_vintage", "county_vintage", "population_vintage"
    )
    for column in metadata_columns:
        if column in xwalk.columns:
            values = xwalk.loc[xwalk[AREA_ID] == area_id, column].dropna().astype(str).unique()
            if len(values) == 1:
                row[column] = values[0]
    return row


def _allocation_metadata(area_xwalk: pd.DataFrame) -> dict[str, object]:
    """Preserve roster allocation evidence and label split-county estimates."""
    row: dict[str, object] = {}
    if "allocation_method" in area_xwalk:
        methods = sorted(area_xwalk["allocation_method"].dropna().astype(str).unique())
        if methods:
            row["allocation_method"] = ",".join(methods)
    row.setdefault("allocation_method", "resident_population_fraction")
    if "allocation_status" in area_xwalk:
        statuses = sorted(area_xwalk["allocation_status"].dropna().astype(str).unique())
        if statuses:
            row["allocation_status"] = ",".join(statuses)
    if "allocation_is_estimate" in area_xwalk:
        row["allocation_is_estimate"] = bool(
            area_xwalk["allocation_is_estimate"].fillna(False).astype(bool).any()
        )
    else:
        row["allocation_is_estimate"] = bool(
            (area_xwalk[POPULATION_FRACTION] < 0.999999).any()
        )
    return row


def load_ers_laus_annual_counts(path: Path | str) -> pd.DataFrame:
    """Read official USDA ERS republication of BLS county LAUS, 2000–2023."""
    path = Path(path)
    raw = pd.read_csv(path, dtype={"FIPS_Code": "string"})
    required = {"FIPS_Code", "Attribute", "Value"}
    if required - set(raw.columns):
        raise ValueError(f"ERS LAUS input missing columns: {sorted(required - set(raw.columns))}")
    raw["FIPS_Code"] = raw["FIPS_Code"].astype("string").str.strip()
    # The ERS file also includes national and state summary rows; county FIPS
    # values are four or five digits before zero padding.
    raw = raw.loc[raw["FIPS_Code"].str.fullmatch(r"\d{4,5}", na=False)].copy()
    raw[COUNTY_FIPS] = raw["FIPS_Code"].str.zfill(5)
    raw[["measure", "year"]] = raw["Attribute"].str.extract(
        r"^(Civilian_labor_force|Unemployed)_(\d{4})$"
    )
    raw = raw.loc[raw["measure"].notna()].copy()
    raw["year"] = raw["year"].astype(int)
    raw["measure"] = raw["measure"].map(
        {"Civilian_labor_force": "labor_force", "Unemployed": "unemployed"}
    )
    raw["value"] = pd.to_numeric(raw["Value"], errors="coerce")
    wide = raw.pivot_table(
        index=[COUNTY_FIPS, "year"], columns="measure", values="value", aggfunc="first"
    ).reset_index()
    if not set(LAUS_MEASURES).issubset(wide.columns):
        raise ValueError("ERS LAUS source does not contain both required county count measures.")
    wide["period"] = "M13"
    wide["source_ref"] = ERS_LAUS_SOURCE_REF
    wide["source_vintage"] = "USDA ERS republication of BLS LAUS 2000-2023"
    wide["raw_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    wide["data_source"] = "bls_laus_via_usda_ers"
    return wide


def load_census_intercensal_2009_population(path: Path | str) -> pd.DataFrame:
    """Read Census July 1, 2009 county intercensal resident population."""
    path = Path(path)
    # The 2000–2010 Census intercensal CSV contains county names encoded in
    # Windows-1252 (for example, accented names); geography/count fields remain ASCII.
    raw = pd.read_csv(path, dtype={"STATE": "string", "COUNTY": "string"}, encoding="cp1252")
    required = {"STATE", "COUNTY", "POPESTIMATE2009"}
    if required - set(raw.columns):
        raise ValueError(
            "Census intercensal input missing columns: "
            f"{sorted(required - set(raw.columns))}"
        )
    county_rows = raw.loc[
        raw["STATE"].str.fullmatch(r"\d{1,2}", na=False)
        & raw["COUNTY"].str.fullmatch(r"\d{1,3}", na=False)
        & raw["COUNTY"].str.zfill(3).ne("000")
    ].copy()
    county_rows[COUNTY_FIPS] = (
        county_rows["STATE"].str.zfill(2) + county_rows["COUNTY"].str.zfill(3)
    )
    county_rows["population"] = pd.to_numeric(county_rows["POPESTIMATE2009"], errors="coerce")
    county_rows = county_rows.loc[county_rows["population"].notna(), [COUNTY_FIPS, "population"]]
    county_rows["year"] = 2009
    county_rows["reference_date"] = pd.Timestamp("2009-07-01")
    county_rows["vintage"] = "census_2000_2010_intercensal"
    county_rows["source_ref"] = CENSUS_INTERCENSAL_2009_SOURCE_REF
    county_rows["raw_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    county_rows["data_source"] = "census_pep_intercensal"
    return county_rows.reset_index(drop=True)


def aggregate_pep_population(
    pep_county: pd.DataFrame,
    crosswalk: pd.DataFrame,
    *,
    target_years: Iterable[int] | None = None,
    lag_months: int = PEP_TARGET_LAG_MONTHS,
    vintage_by_estimate_year: Mapping[int, str] | None = None,
) -> pd.DataFrame:
    """Allocate PEP county resident counts and align July estimates to January.

    Uses the existing HHP-Lab month-lag interpolation: target year Y is the
    weighted value between July Y-1 and July Y. With six months, January is
    the midpoint. Missing either required county estimate remains missing.
    """
    from hhplab.sources.census.pep.pep_aggregate import build_lagged_pep_series

    if lag_months < 0 or lag_months > 12:
        raise ValueError("lag_months must be between 0 and 12.")
    required = {COUNTY_FIPS, "year", "population"}
    missing = sorted(required - set(pep_county.columns))
    if missing:
        raise ValueError(f"PEP county input missing required columns: {missing}")
    xwalk = _normalize_crosswalk(crosswalk)
    pep = pep_county.copy()
    pep[COUNTY_FIPS] = pep[COUNTY_FIPS].astype("string").str.zfill(5)
    pep["year"] = pd.to_numeric(pep["year"], errors="coerce")
    pep["population"] = pd.to_numeric(pep["population"], errors="coerce")
    pep["year"] = pep["year"].astype("Int64")
    if target_years is None:
        target_years = sorted(set(pep["year"].dropna().astype(int)) - {int(pep["year"].min())})
    target_years = sorted(set(int(year) for year in target_years))
    outputs: list[dict[str, object]] = []
    for target_year in target_years:
        estimate_years = [target_year - 1, target_year] if lag_months else [target_year]
        aligned_input = pep
        if vintage_by_estimate_year is not None:
            if "vintage" not in pep.columns:
                raise ValueError(
                    "PEP vintage selection was requested but county input has no `vintage` column."
                )
            missing_vintage_rules = [
                year for year in estimate_years if year not in vintage_by_estimate_year
            ]
            if missing_vintage_rules:
                raise ValueError(
                    "Provide explicit PEP vintage selection for estimate years "
                    f"{missing_vintage_rules} used by January target {target_year}."
                )
            aligned_input = pep.loc[
                (pep["vintage"].astype(str)
                 == pep["year"].map(vintage_by_estimate_year).astype(str))
                & pep["year"].isin(estimate_years)
            ].copy()
        try:
            aligned = build_lagged_pep_series(aligned_input, target_year, lag_months)
        except FileNotFoundError:
            aligned = pd.DataFrame(columns=[COUNTY_FIPS, "year", "population"])
        joined = xwalk.merge(aligned[[COUNTY_FIPS, "population"]], on=COUNTY_FIPS, how="left")
        joined["allocated_population"] = joined["population"] * joined[POPULATION_FRACTION]
        joined["coverage_population"] = (
            pd.to_numeric(joined["population_2020"], errors="coerce")
            * joined[POPULATION_FRACTION]
            if "population_2020" in joined.columns
            else joined[POPULATION_FRACTION]
        )
        for area_id, group in joined.groupby(AREA_ID, sort=True):
            expected = float(group["coverage_population"].sum())
            present = group["population"].notna()
            allocated = group["allocated_population"].sum(min_count=1) if present.all() else pd.NA
            row = _metadata_for_area(xwalk, str(area_id))
            row.update(
                year=target_year,
                reference_date=(
                    pd.Timestamp(target_year - 1, 7, 1)
                    + pd.DateOffset(months=12 - lag_months)
                ),
                population=allocated,
                county_count=int(group[COUNTY_FIPS].nunique()),
                counties_with_data=int(group.loc[present, COUNTY_FIPS].nunique()),
                missing_counties=",".join(sorted(group.loc[~present, COUNTY_FIPS].astype(str))),
                coverage_ratio=(
                    float(group.loc[present, "coverage_population"].sum() / expected)
                    if expected > 0 else pd.NA
                ),
                source_vintage=(
                    ",".join(sorted(aligned_input.loc[
                        aligned_input[COUNTY_FIPS].isin(group[COUNTY_FIPS])
                        & aligned_input["year"].isin(estimate_years), "vintage"
                    ].dropna().astype(str).unique()))
                    if "vintage" in aligned_input.columns else pd.NA
                ),
                alignment=f"january_{lag_months}_month_lag_from_july_pep",
                **_allocation_metadata(group),
                data_source="census_pep",
            )
            outputs.append(row)
    return pd.DataFrame(outputs).sort_values([AREA_ID, "year"]).reset_index(drop=True)


def _join_distinct(values: pd.Series) -> str:
    """Retain all monthly source identifiers contributing to the county rate."""
    return ",".join(sorted(set(values.dropna().astype(str))))


def aggregate_laus_county(
    laus_county: pd.DataFrame,
    crosswalk: pd.DataFrame,
    *,
    min_coverage: float = 1.0,
) -> pd.DataFrame:
    """Aggregate annual LAUS and independent 2023–25 and 2024–25 pairs.

    Annual output uses the published M13 rows through 2024. Matched-month rows
    use only Jan–Sep and Nov–Dec, and only counties with numeric unemployed
    and labor-force counts for all eleven periods in both years contribute to
    either endpoint. Other monthly and short 2025 annual rows are excluded.
    """
    required = {COUNTY_FIPS, "year", "period", "unemployed", "labor_force"}
    missing = sorted(required - set(laus_county.columns))
    if missing:
        raise ValueError(f"LAUS county input missing required columns: {missing}")
    if not 0 <= min_coverage <= 1:
        raise ValueError("min_coverage must be between 0 and 1.")
    xwalk = _normalize_crosswalk(crosswalk)
    laus = laus_county.copy()
    laus[COUNTY_FIPS] = laus[COUNTY_FIPS].astype("string").str.zfill(5)
    laus["year"] = pd.to_numeric(laus["year"], errors="coerce").astype("Int64")
    laus["unemployed"] = pd.to_numeric(laus["unemployed"], errors="coerce")
    laus["labor_force"] = pd.to_numeric(laus["labor_force"], errors="coerce")
    valid_counts = (
        laus["labor_force"].gt(0)
        & laus["labor_force"].lt(float("inf"))
        & laus["unemployed"].ge(0)
        & laus["unemployed"].le(laus["labor_force"])
    )
    laus.loc[~valid_counts.fillna(False), ["unemployed", "labor_force"]] = pd.NA
    laus["period"] = laus["period"].astype(str).str.upper()
    if "source_ref" not in laus.columns:
        laus["source_ref"] = BLS_LAUS_SOURCE_REF
    if "source_vintage" not in laus.columns:
        laus["source_vintage"] = pd.NA
    laus["source_vintage"] = laus["source_vintage"].fillna("BLS LAUS county API")
    if "raw_sha256" not in laus.columns:
        laus["raw_sha256"] = pd.NA
    if "data_source" not in laus.columns:
        laus["data_source"] = pd.NA
    laus["data_source"] = laus["data_source"].fillna("bls_laus")
    duplicate_keys = laus.duplicated([COUNTY_FIPS, "year", "period"], keep=False)
    if duplicate_keys.any():
        duplicate_examples = laus.loc[
            duplicate_keys, [COUNTY_FIPS, "year", "period"]
        ].drop_duplicates()
        raise ValueError(
            "LAUS county input has duplicate county/year/period rows: "
            f"{duplicate_examples.head(5).to_dict(orient='records')}"
        )
    annual = laus.loc[(laus["period"] == "M13") & (laus["year"] <= 2024)].copy()
    annual["rollup_period"] = "annual_M13"
    annual["month_count"] = pd.NA

    required_months = set(LAUS_MATCHED_MONTHS)
    matched_summaries = []
    support_counties = set(xwalk[COUNTY_FIPS].astype(str))
    for rollup_period, (first_year, second_year) in LAUS_MATCHED_YEAR_PAIRS.items():
        monthly = laus.loc[
            laus["year"].isin([first_year, second_year])
            & laus["period"].isin(required_months)
            & laus[COUNTY_FIPS].isin(support_counties)
        ].copy()
        county_month_counts = (
            monthly.loc[monthly["unemployed"].notna() & monthly["labor_force"].notna()]
            .groupby([COUNTY_FIPS, "year"])["period"].nunique()
        )
        complete_by_county_year = {
            (str(county), int(year))
            for (county, year), count in county_month_counts.items()
            if int(count) == len(required_months)
        }
        paired_counties = {
            county for county in support_counties
            if (county, first_year) in complete_by_county_year
            and (county, second_year) in complete_by_county_year
        }
        monthly = monthly.loc[monthly[COUNTY_FIPS].isin(paired_counties)].copy()
        matched_summary = (
            monthly.groupby([COUNTY_FIPS, "year"], as_index=False)
            .agg(unemployed=("unemployed", "mean"), labor_force=("labor_force", "mean"),
                 month_count=("period", "nunique"),
                 source_ref=("source_ref", _join_distinct),
                 source_vintage=("source_vintage", _join_distinct),
                 raw_sha256=("raw_sha256", _join_distinct),
                 data_source=("data_source", _join_distinct))
        )
        matched_summary["rollup_period"] = rollup_period
        matched_summaries.append(matched_summary)
    matched_summary = pd.concat(matched_summaries, ignore_index=True)
    if "data_source" not in annual:
        annual["data_source"] = "bls_laus"
    measure_columns = [
        COUNTY_FIPS, "year", "unemployed", "labor_force", "rollup_period", "month_count",
        "source_ref", "source_vintage", "raw_sha256", "data_source",
    ]
    measures = pd.concat(
        [annual[measure_columns], matched_summary[measure_columns]], ignore_index=True
    )
    outputs: list[dict[str, object]] = []
    for (year, rollup_period), slice_df in measures.groupby(["year", "rollup_period"], sort=True):
        joined = xwalk.merge(slice_df, on=COUNTY_FIPS, how="left", suffixes=("_crosswalk", ""))
        joined["coverage_population"] = joined[POPULATION_FRACTION]
        if "population_2020" in joined:
            joined["coverage_population"] *= pd.to_numeric(
                joined["population_2020"], errors="coerce"
            )
        joined["allocated_unemployed"] = joined["unemployed"] * joined[POPULATION_FRACTION]
        joined["allocated_labor_force"] = joined["labor_force"] * joined[POPULATION_FRACTION]
        for area_id, group in joined.groupby(AREA_ID, sort=True):
            valid = group["unemployed"].notna() & group["labor_force"].notna()
            expected_mass = float(group["coverage_population"].sum())
            covered_mass = float(group.loc[valid, "coverage_population"].sum())
            coverage = covered_mass / expected_mass if expected_mass > 0 else pd.NA
            unemployed = group.loc[valid, "allocated_unemployed"].sum(min_count=1)
            labor_force = group.loc[valid, "allocated_labor_force"].sum(min_count=1)
            require_all = min_coverage == 1 or rollup_period == "matched_2023_25"
            if (require_all and not valid.all()) or (
                pd.notna(coverage) and coverage < min_coverage
            ):
                unemployed = labor_force = pd.NA
            rate = (
                100.0 * unemployed / labor_force
                if pd.notna(labor_force) and labor_force > 0 else pd.NA
            )
            row = _metadata_for_area(xwalk, str(area_id))
            row.update(
                year=int(year), period=rollup_period,
                unemployed=unemployed, labor_force=labor_force,
                unemployment_rate=rate,
                county_count=int(group[COUNTY_FIPS].nunique()),
                counties_with_data=int(group.loc[valid, COUNTY_FIPS].nunique()),
                missing_counties=",".join(sorted(group.loc[~valid, COUNTY_FIPS].astype(str))),
                coverage_ratio=coverage,
                source_vintage=",".join(sorted(
                    group.loc[valid, "source_vintage"].dropna().astype(str).unique()
                )),
                source_ref=",".join(sorted(
                    group.loc[valid, "source_ref"].dropna().astype(str).unique()
                )),
                source_digests=",".join(sorted({
                    digest
                    for values in group.loc[valid, "raw_sha256"].dropna().astype(str)
                    for digest in values.split(",") if digest
                })),
                **_allocation_metadata(group),
                period_treatment=(
                    "matched_months_january_september_november_december"
                    if rollup_period in LAUS_MATCHED_YEAR_PAIRS else "published_annual_average"
                ),
                matched_month_count=(
                    int(group["month_count"].dropna().max())
                    if pd.notna(rate) and group["month_count"].notna().any()
                    else pd.NA
                ),
                data_source=",".join(sorted(
                    group.loc[valid, "data_source"].dropna().astype(str).unique()
                )),
            )
            outputs.append(row)
    return pd.DataFrame(outputs).sort_values([AREA_ID, "year", "period"]).reset_index(drop=True)


def aggregate_zori_to_area(
    zori_county: pd.DataFrame,
    population_county: pd.DataFrame,
    crosswalk: pd.DataFrame,
    *,
    years: Iterable[int],
    min_coverage: float = 0.90,
) -> pd.DataFrame:
    """Roll monthly ZORI to complete calendar years and PIT year ``Y + 1``.

    Uses fixed 2020 county population weights allocated by resident share.
    Support is the fixed set of counties with at least one complete 12-month
    calendar year in the requested window. A year is usable only when every
    support county has 12 distinct monthly values and their allocated mass
    reaches ``min_coverage`` of the area's known 2020 resident population.
    """
    if not 0 <= min_coverage <= 1:
        raise ValueError("min_coverage must be between 0 and 1.")
    xwalk = _normalize_crosswalk(crosswalk)
    years = sorted(set(int(year) for year in years))
    if not years:
        raise ValueError("At least one ZORI year is required.")
    calendar_years = sorted(set(int(year) for year in years))
    zori = zori_county.copy()
    if "zori" not in zori.columns and "zori_coc" in zori.columns:
        zori = zori.rename(columns={"zori_coc": "zori"})
    if COUNTY_FIPS not in zori.columns and "geo_id" in zori.columns:
        zori = zori.rename(columns={"geo_id": COUNTY_FIPS})
    required_zori = {COUNTY_FIPS, "date", "zori"}
    if required_zori - set(zori.columns):
        raise ValueError(
            "Monthly ZORI input missing columns: "
            f"{sorted(required_zori - set(zori.columns))}"
        )
    zori[COUNTY_FIPS] = zori[COUNTY_FIPS].astype("string").str.zfill(5)
    zori["date"] = pd.to_datetime(zori["date"], errors="coerce")
    zori["zori"] = pd.to_numeric(zori["zori"], errors="coerce")
    zori["calendar_year"] = zori["date"].dt.year
    zori["month"] = zori["date"].dt.month
    zori = zori[zori["calendar_year"].isin(calendar_years)].copy()
    monthly_key = [COUNTY_FIPS, "calendar_year", "month"]
    if zori.duplicated(monthly_key, keep=False).any():
        raise ValueError("Monthly ZORI input contains duplicate county/calendar-year/month rows.")
    zori = zori[zori["zori"].gt(0) & zori["zori"].lt(float("inf"))]
    complete_years = (
        zori.groupby([COUNTY_FIPS, "calendar_year"])["month"].nunique()
        .loc[lambda counts: counts == 12].index
    )
    complete_keys = set((str(county), int(year)) for county, year in complete_years)
    complete_key_frame = pd.DataFrame(
        sorted(complete_keys), columns=[COUNTY_FIPS, "calendar_year"]
    )
    complete_months = zori.merge(
        complete_key_frame, on=[COUNTY_FIPS, "calendar_year"], how="inner"
    ).sort_values(monthly_key, kind="mergesort")
    complete_annual_mean = (
        complete_months.groupby([COUNTY_FIPS, "calendar_year"], as_index=False)["zori"]
        .mean()
        .rename(columns={"zori": "zori_calendar_mean"})
    )
    population = population_county.copy()
    if COUNTY_FIPS not in population.columns or "population" not in population.columns:
        raise ValueError("Fixed 2020 county population needs county_fips and population columns.")
    population[COUNTY_FIPS] = population[COUNTY_FIPS].astype("string").str.zfill(5)
    population["population"] = pd.to_numeric(population["population"], errors="coerce")
    population["population"] = population["population"].where(
        population["population"].gt(0) & population["population"].lt(float("inf"))
    )
    if "year" in population.columns:
        population = population.loc[population["year"].astype(int) == 2020].copy()
    population_source_vintage = (
        ",".join(sorted(population["vintage"].dropna().astype(str).unique()))
        if "vintage" in population.columns else "fixed 2020 county population"
    )
    if population.duplicated(COUNTY_FIPS, keep=False).any():
        raise ValueError("Fixed population input must have one 2020 resident count per county.")
    population = xwalk.merge(
        population[[COUNTY_FIPS, "population"]], on=COUNTY_FIPS, how="left"
    ).sort_values([AREA_ID, COUNTY_FIPS], kind="mergesort")
    population["allocated_population"] = population["population"] * population[POPULATION_FRACTION]
    rows: list[dict[str, object]] = []
    for area_id, area_xwalk in xwalk.groupby(AREA_ID, sort=True):
        area_pop = population.loc[population[AREA_ID] == area_id].copy()
        total_pop = area_pop["allocated_population"].sum(min_count=1)
        missing_population = set(
            area_pop.loc[area_pop["population"].isna(), COUNTY_FIPS].astype(str)
        )
        county_ids = set(area_xwalk[COUNTY_FIPS].astype(str))
        support = {
            county for county in county_ids
            if any((county, calendar_year) in complete_keys for calendar_year in calendar_years)
        }
        support_weights = area_pop.loc[
            area_pop[COUNTY_FIPS].isin(support)
        ].set_index(COUNTY_FIPS)["allocated_population"]
        for calendar_year in calendar_years:
            present = {
                county for county in support
                if (county, calendar_year) in complete_keys
                and county in support_weights.index
                and pd.notna(support_weights.loc[county])
            }
            missing = support - present
            covered_pop = (
                float(support_weights.loc[sorted(present)].sum()) if present else 0.0
            )
            coverage = (
                covered_pop / float(total_pop)
                if pd.notna(total_pop) and total_pop > 0 else pd.NA
            )
            usable = (
                not missing and not missing_population and pd.notna(coverage)
                and coverage >= min_coverage
            )
            area_means = complete_annual_mean.loc[
                complete_annual_mean[COUNTY_FIPS].isin(present)
                & (complete_annual_mean["calendar_year"] == calendar_year)
            ]
            weights = area_means[COUNTY_FIPS].map(support_weights)
            zori_value = (
                float((area_means["zori_calendar_mean"] * weights).sum() / weights.sum())
                if usable and not area_means.empty and weights.sum() > 0 else pd.NA
            )
            row = _metadata_for_area(xwalk, str(area_id))
            row.update(
                calendar_year=calendar_year, year=calendar_year + 1,
                zori=zori_value, zori_coverage_ratio=coverage,
                coverage_ratio=coverage, covered_population=covered_pop,
                total_population=total_pop,
                support_county_count=len(support), complete_county_count=len(present),
                missing_counties=",".join(sorted(missing | missing_population)),
                missing_population_counties=",".join(sorted(missing_population)),
                complete_month_count=12 if usable else pd.NA,
                rent_alignment="calendar_mean_prior_year_to_pit_january",
                weighting_method="fixed_2020_population_times_resident_population_fraction",
                support_method="any_complete_year_in_requested_calendar_window",
                **_allocation_metadata(area_xwalk),
                source_vintage=population_source_vintage,
                data_source="zillow_zori",
            )
            rows.append(row)
    return pd.DataFrame(rows).sort_values([AREA_ID, "calendar_year"]).reset_index(drop=True)


def build_county_laus_series_id(county_fips: str, measure: str) -> str:
    """Build an official LAUS county series ID for unemployed or labor force."""
    county_fips = str(county_fips).zfill(5)
    if len(county_fips) != 5 or not county_fips.isdigit():
        raise ValueError(f"Invalid 5-digit county FIPS: {county_fips!r}")
    if measure not in LAUS_MEASURES:
        raise ValueError(f"measure must be one of {sorted(LAUS_MEASURES)}")
    # County area segment uses eight padding zeros before the two-digit measure.
    return f"LAUCN{county_fips}00000000{LAUS_MEASURES[measure]}"


def fetch_laus_county(
    county_fips: Iterable[str],
    start_year: int,
    end_year: int,
    *,
    cache_dir: Path | str = DEFAULT_LAUS_CACHE,
    api_key: str | None = None,
) -> pd.DataFrame:
    """Fetch monthly/annual-average county LAUS observations with retained cache.

    Raw JSON is stored in deterministic request files outside the repository.
    Each parsed observation carries that response's SHA-256, request timestamp,
    source URL, and series ID. Cache files are reused on subsequent runs.
    """
    if start_year > end_year:
        raise ValueError("start_year must be <= end_year.")
    counties = sorted(set(str(county).zfill(5) for county in county_fips))
    if not counties:
        raise ValueError("At least one county FIPS is required.")
    key = api_key or os.environ.get("BLS_API_KEY")
    series_ids = [
        build_county_laus_series_id(county, measure)
        for county in counties for measure in LAUS_MEASURES
    ]
    cache_path = Path(cache_dir)
    cache_path.mkdir(parents=True, exist_ok=True)
    rows: list[dict[str, object]] = []
    year_spans = [
        (span_start, min(span_start + 9, end_year))
        for span_start in range(start_year, end_year + 1, 10)
    ]
    with httpx.Client(timeout=90.0) as client:
        for span_start, span_end in year_spans:
            for offset in range(0, len(series_ids), LAUS_API_MAX_SERIES):
                batch = series_ids[offset:offset + LAUS_API_MAX_SERIES]
                request_body = {
                    "seriesid": batch, "startyear": str(span_start),
                    "endyear": str(span_end), "annualaverage": True,
                }
                if key:
                    request_body["registrationkey"] = key
                stable_request = dict(request_body)
                stable_request.pop("registrationkey", None)
                body_digest = hashlib.sha256(
                    json.dumps(stable_request, sort_keys=True).encode()
                ).hexdigest()[:16]
                raw_path = cache_path / f"laus_county__{span_start}-{span_end}__{body_digest}.json"
                meta_path = raw_path.with_suffix(".meta.json")
                if raw_path.exists():
                    raw_bytes = raw_path.read_bytes()
                    cache_meta = json.loads(meta_path.read_text()) if meta_path.exists() else {}
                else:
                    response = client.post(
                        BLS_API_V2, json=request_body,
                        headers={"Content-Type": "application/json"},
                    )
                    response.raise_for_status()
                    raw_bytes = response.content
                    response_data = json.loads(raw_bytes)
                    if response_data.get("status") != "REQUEST_SUCCEEDED":
                        raise ValueError(
                            f"BLS LAUS request failed: {response_data.get('message', [])}"
                        )
                    received_series = {
                        item.get("seriesID")
                        for item in response_data.get("Results", {}).get("series", [])
                    }
                    if received_series - set(batch):
                        raise ValueError(
                            "BLS LAUS returned series outside the requested county batch."
                        )
                    digest = hashlib.sha256(raw_bytes).hexdigest()
                    cache_meta = {
                        "source_ref": BLS_LAUS_SOURCE_REF,
                        "endpoint": BLS_API_V2,
                        "request": stable_request,
                        "raw_sha256": digest,
                        "retrieved_at": datetime.now(UTC).isoformat(),
                        "response_status": response_data["status"],
                    }
                    raw_path.write_bytes(raw_bytes)
                    meta_path.write_text(json.dumps(cache_meta, indent=2, sort_keys=True) + "\n")
                response_data = json.loads(raw_bytes)
                if response_data.get("status") != "REQUEST_SUCCEEDED":
                    raise ValueError(
                        "Cached BLS LAUS response is not successful: "
                        f"{response_data.get('message', [])}"
                    )
                digest = hashlib.sha256(raw_bytes).hexdigest()
                if cache_meta.get("raw_sha256") not in (None, digest):
                    raise ValueError(f"BLS LAUS cache digest mismatch: {raw_path}")
                fetched_at = cache_meta.get("retrieved_at")
                if fetched_at is not None:
                    try:
                        retrieved_at = datetime.fromisoformat(
                            str(fetched_at).replace("Z", "+00:00")
                        )
                    except ValueError:
                        fetched_at = None
                    else:
                        if (
                            retrieved_at.tzinfo is None
                            or retrieved_at.utcoffset() is None
                            or retrieved_at.utcoffset().total_seconds() != 0
                        ):
                            fetched_at = None
                for series in response_data.get("Results", {}).get("series", []):
                    series_id = series["seriesID"]
                    county = series_id[5:10]
                    measure_code = series_id[-2:]
                    measure = next(
                        name for name, code in LAUS_MEASURES.items()
                        if code == measure_code
                    )
                    for observation in series.get("data", []):
                        raw_value = observation.get("value")
                        if raw_value in (None, "-"):
                            continue
                        try:
                            value = float(raw_value)
                        except (TypeError, ValueError):
                            continue
                        rows.append({
                            COUNTY_FIPS: county, "year": int(observation["year"]),
                            "period": observation.get("period", ""),
                            "measure": measure, "value": value,
                            "series_id": series_id, "source_ref": BLS_LAUS_SOURCE_REF,
                            "raw_sha256": digest, "cache_path": str(raw_path),
                            "fetched_at": fetched_at,
                        })
    if not rows:
        return pd.DataFrame(columns=[COUNTY_FIPS, "year", "period", *LAUS_MEASURES, "raw_sha256"])
    long = pd.DataFrame(rows)
    value_columns = long.pivot_table(
        index=[COUNTY_FIPS, "year", "period"], columns="measure", values="value", aggfunc="first"
    ).reset_index()
    metadata = (
        long.groupby([COUNTY_FIPS, "year", "period"], as_index=False)
        .agg(
            source_ref=("source_ref", "first"),
            raw_sha256=("raw_sha256", lambda values: ",".join(sorted(set(values)))),
            cache_path=("cache_path", lambda values: ",".join(sorted(set(values)))),
            fetched_at=("fetched_at", "max"),
        )
    )
    return metadata.merge(value_columns, on=[COUNTY_FIPS, "year", "period"], how="left")
