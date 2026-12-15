"""Versioned whole-CoC augmented MSA rosters and county crosswalks.

The builders in this module are deliberately pure: callers provide the frozen
source tables and geometries, and receive deterministic DataFrames suitable
for review or persistence. No study-area boundary is implied by an official
MSA; augmented footprints are unions of the assigned FY2024 CoC polygons.
"""

from __future__ import annotations

import hashlib
import json
import shlex
from collections.abc import Mapping
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd

from hhplab.geographies.xwalks.county import ALBERS_EQUAL_AREA_CRS, build_county_crosswalk

AUGMENTED_ROSTER_VERSION = "augmented_msa_v1"
MSA_DEFINITION_VERSION = "census_msa_2023"
COC_BOUNDARY_VINTAGE = "2024"
COUNTY_VINTAGE = "2020"
POPULATION_VINTAGE = "2020"
ANCHOR_DEFINITION_VERSION = MSA_DEFINITION_VERSION

LOCAL_COC_CONTAINMENT_THRESHOLD = 0.80
REGIONAL_COC_CONTAINMENT_THRESHOLD = 0.99
MINIMUM_ANCHOR_POPULATION = 1_000_000
# A square metre separates overlay arithmetic noise from actual shared area.
MEMBER_OVERLAP_ROUNDING_M2 = 1.0
ADMIN_OVERRIDE_SLIVER_FRACTION = 0.001
ELIGIBLE_REGIONAL_COC_TYPES = frozenset({"statewide", "balance_of_state", "commonwealth"})

# Published administrative footprints used to correct reviewed county-scope gaps
# and immaterial HUD polygon slivers in the current study areas. These sets are
# versioned with the input geography and retain their source and rationale.
FLORIDA_COUNTY_SCOPE_SOURCE = (
    "https://files.hudexchange.info/resources/documents/"
    "CoC-Con-Plan-Jurisdiction-and-ESG-HOME-Recipient-Crosswalk.pdf; "
    "https://development.myflfamilies.com/external/documents/64946.pdf#page=26"
)
ADMINISTRATIVE_COUNTY_OVERRIDES = {
    "augmented-19740": {
        "coc_id": "CO-503",
        "county_fips": ("08001", "08005", "08013", "08014", "08031", "08035", "08059"),
        "area_name": "Denver",
        "source_ref": "https://www.mdhi.org/s/MDHI-State-of-Homelessness-Report-2023.pdf#page=8",
        "review_note": (
            "Published Metro Denver service area includes these seven counties, including "
            "Boulder; use whole-county support despite immaterial HUD polygon slivers."
        ),
    },
    "augmented-15380": {
        "coc_id": "NY-508",
        "county_fips": ("36029", "36037", "36063", "36073", "36121"),
        "area_name": "Buffalo",
        "source_ref": "https://wnyhomeless.org/continuum-of-care/",
        "review_note": (
            "Published Western New York CoC footprint is the five-county administrative area."
        ),
    },
    "augmented-26420": {
        "coc_id": "TX-700",
        "county_fips": ("48157", "48201", "48339"),
        "area_name": "Houston",
        "source_ref": "https://www.homelesshouston.org/homeless-count",
        "review_note": (
            "2024 HUD CoC scope names Harris, Fort Bend and Montgomery counties; "
            "use whole-county support."
        ),
    },
    "augmented-46060": {
        "coc_id": "AZ-501",
        "county_fips": ("04019",),
        "area_name": "Tucson",
        "source_ref": (
            "https://files.hudexchange.info/resources/documents/"
            "CoC-Con-Plan-Jurisdiction-and-ESG-HOME-Recipient-Crosswalk.pdf; "
            "https://tpch.net/point-in-time-count/; "
            "https://files.hudexchange.info/reports/published/"
            "CoC_Perf_CoC_AZ-501-2023_AZ_2023.pdf"
        ),
        "review_note": (
            "HUD's 2024 jurisdiction crosswalk assigns all of Pima County to AZ-501, "
            "and TPCH describes its PIT as countywide. The 2023-2025 AZ-501 boundary "
            "archive omits 314.537 km2 containing 51,417 2020 residents; use whole-county "
            "support to correct this confirmed archive defect (reviewed 2026-12-05)."
        ),
    },
    "augmented-34940": {
        "coc_id": "FL-606",
        "county_fips": ("12021",),
        "area_name": "Naples",
        "source_ref": FLORIDA_COUNTY_SCOPE_SOURCE,
        "review_note": (
            "HUD's jurisdiction crosswalk assigns Collier County to FL-606, and the "
            "Florida Council on Homelessness 2025 report identifies the same county "
            "catchment. Use whole-county support as an administrative control."
        ),
    },
    "augmented-35840": {
        "coc_id": "FL-500",
        "county_fips": ("12081", "12115"),
        "area_name": "North Port",
        "source_ref": FLORIDA_COUNTY_SCOPE_SOURCE,
        "review_note": (
            "HUD's jurisdiction crosswalk assigns Manatee and Sarasota counties to FL-500, "
            "and the Florida Council on Homelessness 2025 report identifies the same "
            "county catchment. Use whole-county support as an administrative control."
        ),
    },
}

AREA_COLUMNS = (
    "area_id",
    "anchor_cbsa",
    "area_name",
    "area_type",
    "anchor_population_2020",
    "anchor_population_source",
    "definition_version",
    "anchor_definition_version",
    "boundary_vintage",
    "county_vintage",
    "population_vintage",
    "roster_version",
)
MEMBERSHIP_COLUMNS = (
    "area_id",
    "anchor_cbsa",
    "coc_id",
    "coc_type",
    "containment_threshold",
    "membership_method",
    "containment_share",
    "intersection_population",
    "coc_population_denominator",
    "partial_coc_population_coverage",
    "missing_population_block_count",
    "candidate_status",
    "candidate_reason",
    "definition_version",
    "anchor_definition_version",
    "boundary_vintage",
    "county_vintage",
    "population_vintage",
    "roster_version",
)
COUNTY_CROSSWALK_COLUMNS = (
    "area_id",
    "county_fips",
    "resident_population_fraction",
    "population_2020",
    "resident_population_in_area",
    "pre_override_resident_population_fraction",
    "pre_override_resident_population_in_area",
    "geography_role",
    "review_note",
    "source_ref",
    "intersection_area",
    "county_area",
    "area_area",
    "allocation_method",
    "allocation_status",
    "definition_version",
    "anchor_definition_version",
    "boundary_vintage",
    "county_vintage",
    "population_vintage",
    "roster_version",
)


def _require_columns(frame: pd.DataFrame, columns: set[str], label: str) -> None:
    missing = sorted(columns - set(frame.columns))
    if missing:
        raise ValueError(f"{label} is missing required columns: {missing}.")


def _normalize_coc_type(value: object) -> str:
    if pd.isna(value):
        return ""
    return str(value).strip().lower().replace(" ", "_").replace("-", "_")


def build_augmented_msa_candidates(
    coc_msa_crosswalk: pd.DataFrame,
    coc_types: Mapping[str, str] | pd.DataFrame,
    *,
    local_threshold: float = LOCAL_COC_CONTAINMENT_THRESHOLD,
    regional_threshold: float = REGIONAL_COC_CONTAINMENT_THRESHOLD,
) -> pd.DataFrame:
    """Audit candidate CoC↔anchor links and select unique qualifying anchors.

    ``coc_population_containment_share`` measures the fraction of each CoC's
    2020 block-population denominator inside an official anchor MSA. Local
    and regional CoCs use separate thresholds. If a CoC qualifies for several
    anchors, it is held as ambiguous even when one containment share is higher.

    ``coc_types`` may be a mapping keyed by CoC ID or a table with ``coc_id``
    and ``coc_type``. Values are ``local``, ``regional`` or one of
    ``statewide``, ``balance_of_state`` and ``commonwealth``.
    """
    _require_columns(
        coc_msa_crosswalk,
        {"coc_id", "cbsa_code", "coc_population_containment_share"},
        "coc_msa_crosswalk",
    )
    if not 0 <= local_threshold <= 1 or not 0 <= regional_threshold <= 1:
        raise ValueError("Containment thresholds must be between zero and one.")

    if isinstance(coc_types, pd.DataFrame):
        _require_columns(coc_types, {"coc_id", "coc_type"}, "coc_types")
        type_map = dict(zip(coc_types["coc_id"].astype(str), coc_types["coc_type"], strict=True))
    else:
        type_map = {str(key): value for key, value in coc_types.items()}

    candidates = coc_msa_crosswalk[
        [
            column
            for column in (
                "coc_id",
                "msa_id",
                "cbsa_code",
                "coc_population_containment_share",
                "intersection_population",
                "coc_population_denominator",
                "msa_population_denominator",
                "partial_coc_population_coverage",
                "missing_population_block_count",
                "allocation_method",
                "boundary_vintage",
                "county_vintage",
                "definition_version",
                "decennial_vintage",
            )
            if column in coc_msa_crosswalk.columns
        ]
    ].copy()
    candidates["coc_id"] = candidates["coc_id"].astype(str)
    candidates["cbsa_code"] = candidates["cbsa_code"].astype(str).str.zfill(5)
    candidates["containment_share"] = pd.to_numeric(
        candidates["coc_population_containment_share"], errors="coerce"
    )
    candidates["coc_type"] = candidates["coc_id"].map(type_map).map(_normalize_coc_type)
    candidates["threshold"] = np.where(
        candidates["coc_type"].isin(ELIGIBLE_REGIONAL_COC_TYPES),
        regional_threshold,
        local_threshold,
    )
    candidates["candidate_status"] = "below_threshold"
    candidates["candidate_reason"] = "containment below type-specific threshold"
    candidates.loc[candidates["coc_type"].eq(""), "candidate_status"] = "review_required"
    candidates.loc[candidates["coc_type"].eq(""), "candidate_reason"] = (
        "CoC type missing; provide source-backed local or regional classification"
    )
    threshold_met = candidates["containment_share"].ge(candidates["threshold"])
    missing_block_count = pd.to_numeric(
        candidates.get("missing_population_block_count", pd.Series(0, index=candidates.index)),
        errors="coerce",
    ).fillna(0)
    missing_population = missing_block_count.gt(0)
    candidates.loc[
        candidates["coc_type"].ne("") & threshold_met & missing_population,
        ["candidate_status", "candidate_reason"],
    ] = [
        "missing_population_review",
        "threshold met but source crosswalk reports missing population blocks",
    ]
    qualifies = candidates["coc_type"].ne("") & threshold_met & ~missing_population
    candidates.loc[qualifies, "candidate_status"] = "qualifying_candidate"
    candidates.loc[qualifies, "candidate_reason"] = "meets type-specific containment threshold"

    qualifying = candidates.loc[qualifies]
    if not qualifying.empty:
        qualification_counts = qualifying.groupby("coc_id")["cbsa_code"].transform("nunique")
        ambiguous_ids = set(qualifying.loc[qualification_counts > 1, "coc_id"])
        assigned_ids = set(qualifying.loc[qualification_counts == 1, "coc_id"])
        candidates.loc[
            candidates["coc_id"].isin(ambiguous_ids)
            & candidates["candidate_status"].eq("qualifying_candidate"),
            ["candidate_status", "candidate_reason"],
        ] = ["ambiguous_anchor", "multiple qualifying anchors; review required"]
        selected_pairs = set(
            zip(
                qualifying.loc[qualification_counts == 1, "coc_id"],
                qualifying.loc[qualification_counts == 1, "cbsa_code"],
                strict=True,
            )
        )
        selected_mask = pd.Series(
            [
                (coc, cbsa) in selected_pairs
                for coc, cbsa in zip(candidates["coc_id"], candidates["cbsa_code"], strict=True)
            ],
            index=candidates.index,
        )
        candidates.loc[selected_mask, ["candidate_status", "candidate_reason"]] = [
            "selected",
            "only qualifying anchor for this CoC",
        ]
        candidates.loc[
            candidates["coc_id"].isin(assigned_ids)
            & candidates["candidate_status"].eq("qualifying_candidate"),
            ["candidate_status", "candidate_reason"],
        ] = ["not_selected", "another qualifying anchor has higher containment"]

    candidates["membership_method"] = np.where(
        candidates["coc_type"].isin(ELIGIBLE_REGIONAL_COC_TYPES),
        "whole_coc_statewide_bos_population_containment",
        "whole_coc_local_or_regional_population_containment",
    )
    candidates["containment_threshold"] = candidates["threshold"]
    candidates["area_id"] = "augmented-" + candidates["cbsa_code"]
    candidates["roster_version"] = AUGMENTED_ROSTER_VERSION
    candidates["population_vintage"] = candidates.get("decennial_vintage", POPULATION_VINTAGE)
    candidates["boundary_vintage"] = candidates.get("boundary_vintage", COC_BOUNDARY_VINTAGE)
    candidates["county_vintage"] = candidates.get("county_vintage", COUNTY_VINTAGE)
    candidates["anchor_definition_version"] = candidates.get(
        "definition_version", MSA_DEFINITION_VERSION
    )
    candidates["definition_version"] = AUGMENTED_ROSTER_VERSION
    return candidates.sort_values(["coc_id", "cbsa_code"], kind="stable").reset_index(drop=True)


def annotate_augmented_candidate_roster(
    candidates: pd.DataFrame,
    roster: pd.DataFrame,
) -> pd.DataFrame:
    """Mark qualifying candidates whose anchors are outside the frozen roster."""
    _require_columns(candidates, {"candidate_status", "cbsa_code"}, "candidates")
    _require_columns(roster, {"anchor_cbsa"}, "roster")
    result = candidates.copy()
    roster_codes = set(roster["anchor_cbsa"].astype(str).str.zfill(5))
    missing_anchor = (
        result["cbsa_code"].astype(str).str.zfill(5).map(lambda code: code not in roster_codes)
    )
    excluded = result["candidate_status"].eq("selected") & missing_anchor
    result.loc[excluded, "candidate_status"] = "anchor_not_in_roster"
    result.loc[excluded, "candidate_reason"] = (
        "unique qualifying anchor excluded by the 1M/99-percent roster rule"
    )
    return result


def build_augmented_msa_roster(
    msa_definitions: pd.DataFrame,
    anchor_population: pd.DataFrame,
    candidates: pd.DataFrame,
    *,
    benchmark_99_cbsa_codes: set[str] | None = None,
    minimum_anchor_population: int = MINIMUM_ANCHOR_POPULATION,
) -> pd.DataFrame:
    """Build stable area IDs for eligible 2023 Census MSA anchors.

    Anchors enter if their 2020 population meets the 1M floor or they appear in
    the supplied existing 99% benchmark cohort. No minimum MSA population
    coverage is imposed on the augmented CoC footprint.
    """
    if "cbsa_title" not in msa_definitions and "msa_name" in msa_definitions:
        msa_definitions = msa_definitions.rename(columns={"msa_name": "cbsa_title"})
    _require_columns(msa_definitions, {"cbsa_code", "cbsa_title"}, "msa_definitions")
    _require_columns(anchor_population, {"cbsa_code", "population_2020"}, "anchor_population")
    _require_columns(candidates, {"area_id", "cbsa_code", "candidate_status"}, "candidates")
    definitions = msa_definitions.copy()
    definitions["cbsa_code"] = definitions["cbsa_code"].astype(str).str.zfill(5)
    if "area_type" in definitions:
        definitions = definitions.loc[
            definitions["area_type"].astype(str).str.contains("Metropolitan", case=False)
        ]
    population_columns = ["cbsa_code", "population_2020"]
    if "population_source" in anchor_population:
        population_columns.append("population_source")
    population = anchor_population[population_columns].copy()
    population["cbsa_code"] = population["cbsa_code"].astype(str).str.zfill(5)
    population["population_2020"] = pd.to_numeric(population["population_2020"], errors="coerce")
    definitions = definitions.merge(population, on="cbsa_code", how="left", validate="one_to_one")
    benchmark = {str(code).zfill(5) for code in (benchmark_99_cbsa_codes or set())}
    definitions["in_99_percent_benchmark"] = definitions["cbsa_code"].isin(benchmark)
    eligible = (
        definitions["population_2020"].ge(minimum_anchor_population)
        | definitions["in_99_percent_benchmark"]
    )
    roster = definitions.loc[eligible].copy()
    roster = roster.rename(
        columns={
            "cbsa_code": "anchor_cbsa",
            "cbsa_title": "area_name",
            "population_2020": "anchor_population_2020",
        }
    )
    roster["area_id"] = "augmented-" + roster["anchor_cbsa"]
    roster["area_type"] = "augmented_msa"
    if "population_source" in roster:
        roster["anchor_population_source"] = roster["population_source"]
    else:
        roster["anchor_population_source"] = "2020_population_source_unspecified"
    roster["definition_version"] = AUGMENTED_ROSTER_VERSION
    roster["anchor_definition_version"] = ANCHOR_DEFINITION_VERSION
    roster["boundary_vintage"] = COC_BOUNDARY_VINTAGE
    roster["county_vintage"] = COUNTY_VINTAGE
    roster["population_vintage"] = POPULATION_VINTAGE
    roster["roster_version"] = AUGMENTED_ROSTER_VERSION
    return roster[list(AREA_COLUMNS)].sort_values("anchor_cbsa").reset_index(drop=True)


def build_augmented_msa_memberships(candidates: pd.DataFrame, roster: pd.DataFrame) -> pd.DataFrame:
    """Return selected whole-CoC memberships for roster anchors."""
    _require_columns(
        candidates,
        (
            set(MEMBERSHIP_COLUMNS)
            - {
                "anchor_cbsa",
                "area_id",
                "roster_version",
                "intersection_population",
                "coc_population_denominator",
                "partial_coc_population_coverage",
                "missing_population_block_count",
            }
        )
        | {"cbsa_code"},
        "candidates",
    )
    _require_columns(roster, {"area_id", "anchor_cbsa"}, "roster")
    selected = candidates.loc[candidates["candidate_status"].eq("selected")].copy()
    selected = selected.merge(
        roster[["area_id", "anchor_cbsa"]],
        left_on="cbsa_code",
        right_on="anchor_cbsa",
        how="inner",
        suffixes=("", "_roster"),
        validate="many_to_one",
    )
    selected["roster_version"] = AUGMENTED_ROSTER_VERSION
    for column in ("intersection_population", "coc_population_denominator"):
        if column not in selected:
            selected[column] = pd.NA
    if "partial_coc_population_coverage" not in selected:
        selected["partial_coc_population_coverage"] = False
    if "missing_population_block_count" not in selected:
        selected["missing_population_block_count"] = 0
    for column, default in (
        ("definition_version", AUGMENTED_ROSTER_VERSION),
        ("anchor_definition_version", ANCHOR_DEFINITION_VERSION),
        ("boundary_vintage", COC_BOUNDARY_VINTAGE),
        ("county_vintage", COUNTY_VINTAGE),
        ("population_vintage", POPULATION_VINTAGE),
    ):
        if column not in selected:
            selected[column] = default
    return (
        selected[list(MEMBERSHIP_COLUMNS)].sort_values(["area_id", "coc_id"]).reset_index(drop=True)
    )


def build_augmented_area_geometries(
    coc_geometries: gpd.GeoDataFrame,
    memberships: pd.DataFrame,
) -> gpd.GeoDataFrame:
    """Dissolve each area's assigned whole-CoC polygons into its footprint."""
    _require_columns(coc_geometries, {"coc_id", "geometry"}, "coc_geometries")
    _require_columns(memberships, {"area_id", "coc_id"}, "memberships")
    coc = coc_geometries[["coc_id", "geometry"]].copy()
    coc["coc_id"] = coc["coc_id"].astype(str)
    joined = (
        memberships[["area_id", "coc_id"]]
        .drop_duplicates()
        .merge(coc, on="coc_id", how="left", validate="many_to_one")
    )
    missing = sorted(joined.loc[joined.geometry.isna(), "coc_id"].unique())
    if missing:
        raise ValueError(f"CoC geometry is missing for selected memberships: {missing}.")
    return gpd.GeoDataFrame(joined, geometry="geometry", crs=coc_geometries.crs).dissolve(
        by="area_id", as_index=False
    )[["area_id", "geometry"]]


def _apply_administrative_county_overrides(
    county_xwalk: pd.DataFrame,
    county_geometries: gpd.GeoDataFrame,
    county_population: pd.DataFrame,
    memberships: pd.DataFrame,
) -> pd.DataFrame:
    """Apply documented county-scope decisions for reviewed augmented areas."""
    county_areas = county_geometries[["GEOID", "geometry"]].copy()
    county_areas["county_fips"] = county_areas["GEOID"].astype(str).str.zfill(5)
    county_areas = county_areas.to_crs(ALBERS_EQUAL_AREA_CRS)
    county_areas["county_area"] = county_areas.geometry.area
    county_areas = county_areas.drop(columns=["GEOID", "geometry"])
    population = county_population[["county_fips", "population_2020"]].copy()
    population["county_fips"] = population["county_fips"].astype(str).str.zfill(5)
    population = population.drop_duplicates("county_fips")
    result = county_xwalk.copy()

    for area_id, override in ADMINISTRATIVE_COUNTY_OVERRIDES.items():
        area_memberships = memberships.loc[memberships["area_id"].eq(area_id), "coc_id"]
        if override["coc_id"] not in set(area_memberships.astype(str)):
            continue
        if set(area_memberships.astype(str)) == {override["coc_id"]}:
            excluded_scope = result["area_id"].eq(area_id) & ~result["county_fips"].isin(
                override["county_fips"]
            )
            result.loc[excluded_scope, "resident_population_fraction"] = 0.0
            result.loc[excluded_scope, "resident_population_in_area"] = 0.0
            result.loc[excluded_scope, "allocation_method"] = "administrative_whole_county_override"
            result.loc[excluded_scope, "allocation_status"] = "excluded_admin_county_scope"
            result.loc[excluded_scope, "geography_role"] = "outside_published_admin_footprint"
            result.loc[excluded_scope, "review_note"] = override["review_note"]
            result.loc[excluded_scope, "source_ref"] = override["source_ref"]
        rows = pd.DataFrame({"area_id": area_id, "county_fips": override["county_fips"]})
        prior = result.loc[
            result["area_id"].eq(area_id) & result["county_fips"].isin(override["county_fips"]),
            [
                "county_fips",
                "resident_population_fraction",
                "resident_population_in_area",
            ],
        ].drop_duplicates("county_fips")
        rows = rows.merge(county_areas, on="county_fips", how="left", validate="many_to_one")
        rows = rows.merge(population, on="county_fips", how="left", validate="many_to_one")
        rows = rows.merge(prior, on="county_fips", how="left", validate="one_to_one")
        rows["pre_override_resident_population_fraction"] = rows["resident_population_fraction"]
        rows["pre_override_resident_population_in_area"] = rows["resident_population_in_area"]
        existing_area = result.loc[result["area_id"].eq(area_id), "area_area"]
        rows["area_area"] = float(existing_area.max()) if not existing_area.empty else pd.NA
        rows["intersection_area"] = rows["county_area"]
        rows["resident_population_fraction"] = np.where(rows["population_2020"].gt(0), 1.0, np.nan)
        rows["resident_population_in_area"] = rows["population_2020"]
        rows["allocation_method"] = "administrative_whole_county_override"
        rows["allocation_status"] = "confirmed_administrative_geography"
        role_name = override["area_name"].lower().replace(" ", "_")
        rows["geography_role"] = f"{role_name}_administrative_footprint"
        rows["review_note"] = override["review_note"]
        rows["source_ref"] = override["source_ref"]
        result = result.loc[
            ~(result["area_id"].eq(area_id) & result["county_fips"].isin(override["county_fips"]))
        ]
        result = pd.concat([result, rows], ignore_index=True)

        rounding_sliver = (
            result["area_id"].ne(area_id)
            & result["county_fips"].isin(override["county_fips"])
            & result["resident_population_fraction"].gt(0)
            & result["resident_population_fraction"].lt(ADMIN_OVERRIDE_SLIVER_FRACTION)
        )
        result.loc[rounding_sliver, "resident_population_fraction"] = 0.0
        result.loc[rounding_sliver, "resident_population_in_area"] = 0.0
        result.loc[rounding_sliver, "allocation_status"] = "excluded_admin_overlap_rounding_sliver"
        result.loc[rounding_sliver, "geography_role"] = "excluded_overlap_rounding_sliver"
        result.loc[rounding_sliver, "review_note"] = override["review_note"]
        result.loc[rounding_sliver, "source_ref"] = override["source_ref"]

    return result


def validate_coc_geometry_hash_equivalence(
    boundaries_2024: gpd.GeoDataFrame,
    boundaries_2025: gpd.GeoDataFrame,
    coc_ids: set[str],
) -> pd.DataFrame:
    """Require exact stored geometry-hash matches before transferring weights."""
    for label, frame in (("B2024", boundaries_2024), ("B2025", boundaries_2025)):
        _require_columns(frame, {"coc_id", "geom_hash"}, f"{label} boundaries")
    left = boundaries_2024[["coc_id", "geom_hash"]].rename(columns={"geom_hash": "geom_hash_b2024"})
    right = boundaries_2025[["coc_id", "geom_hash"]].rename(
        columns={"geom_hash": "geom_hash_b2025"}
    )
    hashes = left.merge(right, on="coc_id", how="outer", validate="one_to_one")
    hashes = hashes.loc[hashes["coc_id"].astype(str).isin({str(value) for value in coc_ids})].copy()
    hashes["geometry_hash_match"] = hashes["geom_hash_b2024"].eq(hashes["geom_hash_b2025"])
    missing = sorted(hashes.loc[~hashes["geometry_hash_match"], "coc_id"].astype(str))
    expected = {str(value) for value in coc_ids}
    observed = set(hashes["coc_id"].astype(str))
    missing.extend(sorted(expected - observed))
    if missing:
        raise ValueError(
            "Cannot use B2025 tract-mediated population support because B2024/B2025 "
            f"CoC geometry hashes do not match for selected CoCs: {sorted(set(missing))}."
        )
    hashes["boundary_vintage_b2024"] = COC_BOUNDARY_VINTAGE
    hashes["boundary_vintage_b2025"] = "2025"
    return hashes.sort_values("coc_id").reset_index(drop=True)


def build_augmented_area_county_crosswalk(
    area_geometries: gpd.GeoDataFrame,
    county_geometries: gpd.GeoDataFrame,
    county_population: pd.DataFrame,
    *,
    block_derived_area_county_population: pd.DataFrame | None = None,
    coc_county_population_support: pd.DataFrame | None = None,
    memberships: pd.DataFrame | None = None,
    geometry_hash_equivalence: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Build county resident-population weights for augmented areas.

    Prefer ``coc_county_population_support`` when available. It must be the
    tract-mediated decennial 2020 CoC↔county support table, whose B2025 CoC
    geometry hashes have been verified against the frozen B2024 boundaries.
    The CoC rows are summed by assigned area and county. Alternatively,
    ``block_derived_area_county_population`` supplies exact 2020 block counts.
    If neither source is supplied, county land-area overlap is applied to
    county 2020 population and explicitly marked approximate.
    """
    _require_columns(area_geometries, {"area_id", "geometry"}, "area_geometries")
    _require_columns(county_geometries, {"GEOID", "geometry"}, "county_geometries")
    _require_columns(county_population, {"county_fips", "population_2020"}, "county_population")
    county_population = county_population[["county_fips", "population_2020"]].copy()
    county_population["county_fips"] = county_population["county_fips"].astype(str).str.zfill(5)
    county_population["population_2020"] = pd.to_numeric(
        county_population["population_2020"], errors="coerce"
    )
    county_gdf = county_geometries.copy()
    county_gdf["GEOID"] = county_gdf["GEOID"].astype(str).str.zfill(5)
    county_xwalk = build_county_crosswalk(
        area_geometries,
        county_gdf,
        COC_BOUNDARY_VINTAGE,
        geo_id_col="area_id",
    ).rename(columns={"geo_area": "area_area"})
    county_xwalk["county_fips"] = county_xwalk["county_fips"].astype(str).str.zfill(5)
    county_xwalk = county_xwalk.merge(
        county_population,
        on="county_fips",
        how="left",
        validate="many_to_one",
    )

    if coc_county_population_support is not None:
        if memberships is None:
            raise ValueError(
                "memberships are required with coc_county_population_support; "
                "pass selected area_id/coc_id rows."
            )
        _require_columns(memberships, {"area_id", "coc_id"}, "memberships")
        support = coc_county_population_support.copy()
        _require_columns(
            support,
            {"coc_id", "county_fips", "population_denominator", "county_population_total"},
            "coc_county_population_support",
        )
        support["coc_id"] = support["coc_id"].astype(str)
        support["county_fips"] = support["county_fips"].astype(str).str.zfill(5)
        if (
            "boundary_vintage" not in support
            or not support["boundary_vintage"].astype(str).eq("2025").all()
        ):
            raise ValueError(
                "Tract-mediated CoC population support must use boundary_vintage 2025."
            )
        if geometry_hash_equivalence is None:
            raise ValueError(
                "geometry_hash_equivalence is required before B2025 population support can "
                "stand in for frozen B2024 CoC boundaries."
            )
        _require_columns(
            geometry_hash_equivalence,
            {"coc_id", "geometry_hash_match"},
            "geometry_hash_equivalence",
        )
        selected_ids = set(memberships["coc_id"].astype(str))
        hash_matches = geometry_hash_equivalence.set_index("coc_id")["geometry_hash_match"]
        mismatches = sorted(
            coc_id
            for coc_id in selected_ids
            if coc_id not in hash_matches.index or not bool(hash_matches.loc[coc_id])
        )
        if mismatches:
            raise ValueError(f"B2024/B2025 geometry hash mismatch for selected CoCs: {mismatches}.")
        support = (
            memberships[["area_id", "coc_id"]]
            .drop_duplicates()
            .merge(
                support,
                on="coc_id",
                how="inner",
                validate="many_to_many",
            )
        )
        summed = support.groupby(["area_id", "county_fips"], as_index=False).agg(
            population_in_area=("population_denominator", "sum"),
            population_2020=("county_population_total", "first"),
            source_coc_count=("coc_id", "nunique"),
        )
        county_xwalk = county_xwalk.merge(
            summed,
            on=["area_id", "county_fips"],
            how="left",
            validate="one_to_one",
            suffixes=("", "_support"),
        )
        county_xwalk["population_2020"] = county_xwalk["population_2020_support"]
        county_xwalk["resident_population_in_area"] = county_xwalk["population_in_area"]
        county_xwalk["resident_population_fraction"] = (
            county_xwalk["population_in_area"] / county_xwalk["population_2020_support"]
        )
        # Support denominators include whole-county PL counts; preserve them
        # separately for a transparent overlap check before replacing output.
        county_total = county_xwalk["population_2020_support"]
        county_xwalk["resident_population_fraction"] = (
            county_xwalk["population_in_area"] / county_total
        )
        county_xwalk["allocation_method"] = "tract_mediated_2020_decennial_population"
        county_xwalk["allocation_status"] = np.where(
            county_xwalk["population_in_area"].notna(), "tract_mediated", "unavailable"
        )
        over_counted = county_xwalk["population_in_area"].gt(county_total + 1e-6)
        county_xwalk.loc[over_counted, "allocation_status"] = (
            "overlapping_coc_population_review_required"
        )
    elif block_derived_area_county_population is not None:
        block = block_derived_area_county_population.copy()
        _require_columns(
            block,
            {"area_id", "county_fips", "population_in_area"},
            "block_derived_area_county_population",
        )
        block["county_fips"] = block["county_fips"].astype(str).str.zfill(5)
        county_xwalk = county_xwalk.merge(
            block[["area_id", "county_fips", "population_in_area"]],
            on=["area_id", "county_fips"],
            how="left",
            validate="one_to_one",
        )
        county_xwalk["resident_population_fraction"] = (
            county_xwalk["population_in_area"] / county_xwalk["population_2020"]
        )
        county_xwalk["allocation_method"] = "2020_decennial_block_population"
        county_xwalk["allocation_status"] = np.where(
            county_xwalk["population_in_area"].notna(), "block_population", "unavailable"
        )
        county_xwalk["resident_population_in_area"] = county_xwalk["population_in_area"]
    else:
        county_xwalk["resident_population_fraction"] = county_xwalk["area_share"].clip(0, 1)
        county_xwalk["resident_population_in_area"] = (
            county_xwalk["resident_population_fraction"] * county_xwalk["population_2020"]
        )
        county_xwalk["allocation_method"] = "county_land_area_share_times_2020_population"
        county_xwalk["allocation_status"] = "approximate_land_area_proxy"

    county_xwalk["geography_role"] = "coc_union_overlap"
    county_xwalk["review_note"] = pd.NA
    county_xwalk["source_ref"] = pd.NA
    county_xwalk["pre_override_resident_population_fraction"] = county_xwalk[
        "resident_population_fraction"
    ]
    county_xwalk["pre_override_resident_population_in_area"] = county_xwalk[
        "resident_population_in_area"
    ]
    if memberships is not None:
        county_xwalk = _apply_administrative_county_overrides(
            county_xwalk,
            county_gdf,
            county_population,
            memberships,
        )

    across_area_shares = county_xwalk.groupby("county_fips")[
        "resident_population_fraction"
    ].transform("sum")
    overlap_mask = across_area_shares.gt(1.0 + 1e-8)
    county_xwalk.loc[overlap_mask, "allocation_status"] = "overlapping_area_review_required"

    county_xwalk["definition_version"] = AUGMENTED_ROSTER_VERSION
    county_xwalk["anchor_definition_version"] = ANCHOR_DEFINITION_VERSION
    county_xwalk["boundary_vintage"] = COC_BOUNDARY_VINTAGE
    county_xwalk["county_vintage"] = COUNTY_VINTAGE
    county_xwalk["population_vintage"] = POPULATION_VINTAGE
    county_xwalk["roster_version"] = AUGMENTED_ROSTER_VERSION
    result = county_xwalk.rename(columns={"county_area": "county_area"})
    return (
        result[list(COUNTY_CROSSWALK_COLUMNS)]
        .sort_values(["area_id", "county_fips"])
        .reset_index(drop=True)
    )


def summarize_augmented_msa_coverage(
    roster: pd.DataFrame,
    memberships: pd.DataFrame,
    candidates: pd.DataFrame,
    documented_reporting_population: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Summarize included anchor residents and candidate/ambiguity counts."""
    _require_columns(roster, {"area_id", "anchor_cbsa", "anchor_population_2020"}, "roster")
    _require_columns(memberships, {"area_id", "coc_id", "containment_share"}, "memberships")
    selected = memberships.groupby("area_id", as_index=False).agg(
        assigned_coc_count=("coc_id", "nunique"),
        included_anchor_population=("intersection_population", "sum"),
        included_study_population=("coc_population_denominator", "sum"),
        included_population_inside_anchor=("intersection_population", "sum"),
    )
    review = candidates.loc[
        candidates["candidate_status"].isin(
            ["ambiguous_anchor", "review_required", "missing_population_review"]
        )
    ]
    review_counts = (
        review.groupby("area_id", as_index=False).agg(candidate_review_count=("coc_id", "nunique"))
        if not review.empty
        else pd.DataFrame(columns=["area_id", "candidate_review_count"])
    )
    result = roster.merge(selected, on="area_id", how="left").merge(
        review_counts, on="area_id", how="left"
    )
    result["assigned_coc_count"] = result["assigned_coc_count"].fillna(0).astype(int)
    result["candidate_review_count"] = pd.to_numeric(
        result["candidate_review_count"], errors="coerce"
    ).fillna(0).astype(int)
    for column in (
        "included_anchor_population",
        "included_study_population",
        "included_population_inside_anchor",
    ):
        result[column] = result[column].fillna(0.0)
    result["included_anchor_resident_share"] = (
        result["included_population_inside_anchor"] / result["anchor_population_2020"]
    ).clip(upper=1.0)
    result["mapped_anchor_population"] = result["included_population_inside_anchor"]
    result["mapped_anchor_population_share"] = result["included_anchor_resident_share"]
    result["documented_reporting_population"] = np.nan
    result["documented_reporting_population_share"] = np.nan
    result["reporting_scope_basis"] = "mapped_geometry"
    if documented_reporting_population is not None:
        required = {"area_id", "documented_reporting_population"}
        _require_columns(
            documented_reporting_population, required, "documented reporting population"
        )
        if documented_reporting_population["area_id"].duplicated().any():
            raise ValueError("Documented reporting population must have one row per area_id.")
        result = result.merge(documented_reporting_population, on="area_id", how="left",
                              suffixes=("", "_input"), validate="one_to_one")
        input_population = result.pop("documented_reporting_population_input")
        has_documented = input_population.notna()
        result.loc[has_documented, "documented_reporting_population"] = (
            input_population.loc[has_documented]
        )
        result.loc[has_documented, "documented_reporting_population_share"] = (
            input_population.loc[has_documented]
            / result.loc[has_documented, "anchor_population_2020"]
        ).clip(upper=1.0)
        result.loc[has_documented, "reporting_scope_basis"] = "documented_municipal_footprint"
    result["outside_anchor_resident_share"] = 1 - result["included_anchor_resident_share"]
    result["outside_study_area_share"] = np.where(
        result["included_study_population"].gt(0),
        1 - result["included_population_inside_anchor"] / result["included_study_population"],
        np.nan,
    )
    return result


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _augmented_msa_reproduction_command(
    output_path: Path,
    data_root: Path,
    *,
    documented_footprints_path: Path | None = None,
    documented_pep_path: Path | None = None,
) -> str:
    """Build a replay command that retains every optional source input."""
    arguments = [
        json.dumps(str(output_path) + "-replay"),
        f"data_dir={json.dumps(str(data_root))}",
    ]
    if documented_footprints_path is not None and documented_pep_path is not None:
        arguments.extend(
            (
                f"documented_footprints_path={json.dumps(str(documented_footprints_path))}",
                f"documented_pep_path={json.dumps(str(documented_pep_path))}",
            )
        )
    script = (
        "from hhplab.geographies.msa.augmented import materialize_augmented_msa_artifacts; "
        f"materialize_augmented_msa_artifacts({', '.join(arguments)})"
    )
    return shlex.join(["uv", "run", "python", "-c", script])


def materialize_augmented_msa_artifacts(
    output_dir: Path | str,
    *,
    data_dir: Path | str = "data",
    documented_footprints_path: Path | str | None = None,
    documented_pep_path: Path | str | None = None,
) -> dict[str, object]:
    """Materialize the pinned 80% roster, county crosswalk and audit outputs.

    Also writes candidate comparisons at 80% and 90% local/regional containment
    (with the pinned 99% regional threshold). The output directory must be new;
    callers should choose a unique versioned path under ``~/HHP-Output``.
    """
    from hhplab.geographies.coc.coc_io import read_geoparquet
    from hhplab.sources.augmented_msa_controls import load_documented_reporting_footprints
    from hhplab.storage.provenance import ProvenanceBlock, write_parquet_with_provenance

    data_root = Path(data_dir)
    output_path = Path(output_dir).expanduser()
    output_path.mkdir(parents=True, exist_ok=False)
    source_paths = {
        "coc_boundaries_b2024": data_root / "curated/coc_boundaries/coc__B2024.parquet",
        "coc_boundaries_b2025": data_root / "curated/coc_boundaries/coc__B2025.parquet",
        "county_geometries_c2020": data_root / "curated/tiger/counties__C2020.parquet",
        "block_population_n2020_k2020": data_root / "curated/census/pl_blocks__N2020xK2020.parquet",
        "msa_definitions_2023": data_root / "curated/msa/msa_definitions__census_msa_2023.parquet",
        "msa_universe_2023": data_root / "curated/metro/metro_universe__census_msa_2023.parquet",
        "msa_county_membership_2023": data_root
        / "curated/msa/msa_county_membership__census_msa_2023.parquet",
        "coc_msa_block_population_b2024": data_root
        / (
            "curated/xwalks/msa_coc_xwalk__N2020@B2024xMcensus_msa_2023xC2023xK2020"
            "__basis-block_population.parquet"
        ),
        "coc_county_population_tract_2020": data_root
        / "curated/xwalks/xwalk_tract_mediated_county__N2020@B2025xC2020xT2020.parquet",
    }
    if (documented_footprints_path is None) != (documented_pep_path is None):
        raise ValueError(
            "Documented coverage requires both documented_footprints_path and documented_pep_path."
        )
    documented_population = None
    if documented_footprints_path is not None and documented_pep_path is not None:
        source_paths["documented_reporting_footprints"] = Path(documented_footprints_path)
        source_paths["documented_pep_sub_est2025"] = Path(documented_pep_path)
        footprints = load_documented_reporting_footprints(
            source_paths["documented_reporting_footprints"]
        )
        pep = pd.read_csv(source_paths["documented_pep_sub_est2025"], dtype="string")
        required_pep_columns = {"SUMLEV", "STATE", "COUNTY", "COUSUB", "ESTIMATESBASE2020"}
        missing_pep_columns = sorted(required_pep_columns - set(pep.columns))
        if missing_pep_columns:
            raise ValueError(f"Documented Census PEP input missing columns {missing_pep_columns}.")
        pep = pep.loc[
            pep["SUMLEV"].eq("061") & pep["STATE"].eq("33") & pep["COUNTY"].eq("011")
        ].copy()
        pep["municipality_geoid"] = pep["STATE"] + pep["COUNTY"] + pep["COUSUB"].str.zfill(5)
        pep = pep.loc[pep["municipality_geoid"].isin(footprints["municipality_geoid"])].copy()
        pep["population"] = pd.to_numeric(pep["ESTIMATESBASE2020"], errors="coerce")
        if pep["municipality_geoid"].duplicated().any() or len(pep) != len(footprints):
            raise ValueError(
                "Documented coverage PEP input must contain exactly one 2020 estimates-base "
                "county-subdivision row for every footprint municipality."
            )
        documented_population = pd.DataFrame({
            "area_id": [str(footprints["area_id"].iloc[0])],
            "documented_reporting_population": [float(pep["population"].sum())],
        })
    missing_paths = [str(path) for path in source_paths.values() if not path.is_file()]
    if missing_paths:
        raise FileNotFoundError(
            f"Required curated augmented-MSA inputs are missing: {missing_paths}"
        )
    source_hashes = {name: _sha256_file(path) for name, path in source_paths.items()}

    coc_2024 = read_geoparquet(source_paths["coc_boundaries_b2024"])
    coc_2025 = read_geoparquet(source_paths["coc_boundaries_b2025"])
    county_geometries = read_geoparquet(source_paths["county_geometries_c2020"])
    county_geometries = county_geometries.rename(columns={"geoid": "GEOID"})
    county_geometries["GEOID"] = county_geometries["GEOID"].astype(str).str.zfill(5)
    population_rows = pd.read_parquet(
        source_paths["block_population_n2020_k2020"], columns=["county_fips", "total_population"]
    )
    population_rows["county_fips"] = population_rows["county_fips"].astype(str).str.zfill(5)
    county_population = population_rows.groupby("county_fips", as_index=False).agg(
        population_2020=("total_population", "sum")
    )
    del population_rows

    msa_definitions = pd.read_parquet(source_paths["msa_definitions_2023"])
    msa_county_membership = pd.read_parquet(source_paths["msa_county_membership_2023"])
    msa_county_membership = msa_county_membership.loc[
        msa_county_membership["cbsa_code"]
        .astype(str)
        .isin(
            set(
                msa_definitions.loc[
                    msa_definitions["area_type"].eq("Metropolitan Statistical Area"), "cbsa_code"
                ].astype(str)
            )
        )
    ]
    anchor_population = (
        msa_county_membership.merge(
            county_population, on="county_fips", how="left", validate="many_to_one"
        )
        .groupby("cbsa_code", as_index=False)
        .agg(population_2020=("population_2020", "sum"))
    )
    coc_msa_crosswalk = pd.read_parquet(source_paths["coc_msa_block_population_b2024"])
    block_anchor_population = coc_msa_crosswalk.groupby("cbsa_code", as_index=False).agg(
        population_2020=("msa_population_denominator", "first")
    )
    anchor_population = anchor_population.rename(
        columns={"population_2020": "county_derived_population_2020"}
    ).merge(block_anchor_population, on="cbsa_code", how="outer", validate="one_to_one")
    anchor_population["population_source"] = np.where(
        anchor_population["population_2020"].notna(),
        "2020_block_population_msa_crosswalk",
        "2020_county_population_fallback",
    )
    anchor_population["population_2020"] = anchor_population["population_2020"].fillna(
        anchor_population["county_derived_population_2020"]
    )
    from hhplab.geographies.msa.coverage import build_msa_coc_sites

    metro_universe = pd.read_parquet(source_paths["msa_universe_2023"])
    anchor_coverage, benchmark_memberships, _benchmark_summary = build_msa_coc_sites(
        coc_msa_crosswalk,
        metro_universe,
        coc_2024[["coc_id", "coc_name"]],
        thresholds=[0.99],
        expected_metadata={
            "boundary_vintage": COC_BOUNDARY_VINTAGE,
            "county_vintage": "2023",
            "block_vintage": "2020",
            "decennial_vintage": POPULATION_VINTAGE,
            "definition_version": ANCHOR_DEFINITION_VERSION,
            "allocation_method": "block_population",
        },
    )
    benchmark_99 = set(anchor_coverage.loc[anchor_coverage["eligible"], "msa_id"].astype(str))

    coc_name_map = coc_2024.set_index("coc_id")["coc_name"].fillna("").astype(str).to_dict()
    coc_type_map = {
        coc_id: (
            "balance_of_state"
            if "balance of" in name.lower() or "bos coc" in name.lower()
            else "commonwealth"
            if "commonwealth" in name.lower()
            else "statewide"
            if "statewide" in name.lower()
            else "local"
        )
        for coc_id, name in coc_name_map.items()
    }

    candidate_comparisons: list[pd.DataFrame] = []
    threshold_coverage_tables: list[pd.DataFrame] = []
    candidates_by_threshold: dict[float, pd.DataFrame] = {}
    for local_threshold in (0.80, 0.90):
        threshold_candidates = build_augmented_msa_candidates(
            coc_msa_crosswalk,
            coc_type_map,
            local_threshold=local_threshold,
            regional_threshold=REGIONAL_COC_CONTAINMENT_THRESHOLD,
        )
        threshold_roster = build_augmented_msa_roster(
            msa_definitions,
            anchor_population,
            threshold_candidates,
            benchmark_99_cbsa_codes=benchmark_99,
        )
        threshold_candidates = annotate_augmented_candidate_roster(
            threshold_candidates, threshold_roster
        )
        threshold_candidates["local_regional_threshold_scenario"] = local_threshold
        candidates_by_threshold[local_threshold] = threshold_candidates
        status_counts = (
            threshold_candidates.groupby(["local_regional_threshold_scenario", "candidate_status"])
            .agg(candidate_rows=("coc_id", "size"), distinct_cocs=("coc_id", "nunique"))
            .reset_index()
        )
        status_counts["eligible_anchor_count"] = len(threshold_roster)
        status_counts["selected_membership_count"] = int(
            threshold_candidates["candidate_status"].eq("selected").sum()
        )
        candidate_comparisons.append(status_counts)
        selected_candidates = threshold_candidates.loc[
            threshold_candidates["candidate_status"].eq("selected")
        ]
        threshold_coverage = selected_candidates.groupby("cbsa_code", as_index=False).agg(
            included_anchor_population=("intersection_population", "sum"),
            included_study_population=("coc_population_denominator", "sum"),
            msa_population_denominator=("msa_population_denominator", "first"),
            assigned_coc_count=("coc_id", "nunique"),
        )
        threshold_coverage["local_regional_threshold_scenario"] = local_threshold
        threshold_coverage["area_id"] = "augmented-" + threshold_coverage["cbsa_code"]
        threshold_coverage["included_anchor_resident_share"] = (
            threshold_coverage["included_anchor_population"]
            / threshold_coverage["msa_population_denominator"]
        ).clip(upper=1.0)
        threshold_coverage["outside_study_area_share"] = np.where(
            threshold_coverage["included_study_population"].gt(0),
            1
            - threshold_coverage["included_anchor_population"]
            / threshold_coverage["included_study_population"],
            np.nan,
        )
        threshold_coverage_tables.append(threshold_coverage)

    candidates = candidates_by_threshold[0.80].drop(columns="local_regional_threshold_scenario")
    roster = build_augmented_msa_roster(
        msa_definitions,
        anchor_population,
        candidates,
        benchmark_99_cbsa_codes=benchmark_99,
    )
    memberships = build_augmented_msa_memberships(candidates, roster)
    selected_coc_ids = set(memberships["coc_id"].astype(str))
    geometry_hashes = validate_coc_geometry_hash_equivalence(
        coc_2024,
        coc_2025,
        selected_coc_ids,
    )
    area_geometries = build_augmented_area_geometries(coc_2024, memberships)
    area_geometries = area_geometries.merge(
        roster[["area_id", "anchor_cbsa", "area_name"]],
        on="area_id",
        how="left",
        validate="one_to_one",
    )
    members = coc_2024[["coc_id", "geometry"]].to_crs(ALBERS_EQUAL_AREA_CRS)
    member_areas = members[["coc_id"]].assign(member_area_m2=members.geometry.area)
    member_area_totals = (
        memberships.merge(member_areas, on="coc_id", validate="many_to_one")
        .groupby("area_id")["member_area_m2"]
        .sum()
    )
    projected = area_geometries.to_crs(ALBERS_EQUAL_AREA_CRS)
    geometry_audit = area_geometries[["area_id", "anchor_cbsa"]].assign(
        union_area_m2=projected.geometry.area,
        component_count=projected.geometry.count_geometries(),
        sum_member_area_m2=area_geometries["area_id"].map(member_area_totals),
    )
    geometry_audit["overlap_area_m2"] = (
        geometry_audit["sum_member_area_m2"] - geometry_audit["union_area_m2"]
    ).clip(lower=0)
    overlap = geometry_audit["overlap_area_m2"].gt(MEMBER_OVERLAP_ROUNDING_M2)
    if overlap.any():
        affected = ", ".join(geometry_audit.loc[overlap, "area_id"])
        raise ValueError(
            f"Selected CoCs overlap in {affected}. Reconcile those polygons with the "
            "population crosswalk before compiling augmented area totals."
        )
    coc_county_population_support = pd.read_parquet(
        source_paths["coc_county_population_tract_2020"]
    )
    county_crosswalk = build_augmented_area_county_crosswalk(
        area_geometries,
        county_geometries,
        county_population,
        coc_county_population_support=coc_county_population_support,
        memberships=memberships,
        geometry_hash_equivalence=geometry_hashes,
    )
    coverage = summarize_augmented_msa_coverage(
        roster, memberships, candidates, documented_population
    )
    control_readiness = county_crosswalk.groupby("area_id", as_index=False).agg(
        county_row_count=("county_fips", "nunique"),
        resident_population_in_area=("resident_population_in_area", "sum"),
        unavailable_county_count=(
            "allocation_status",
            lambda values: int(values.eq("unavailable").sum()),
        ),
        overlapping_county_count=(
            "allocation_status",
            lambda values: int(
                (values.str.contains("overlap") & ~values.str.startswith("excluded_")).sum()
            ),
        ),
        approximate_county_count=(
            "allocation_status",
            lambda values: int(values.str.contains("approximate").sum()),
        ),
        administrative_override_count=(
            "allocation_status",
            lambda values: int(values.eq("confirmed_administrative_geography").sum()),
        ),
    )
    comparison = pd.concat(candidate_comparisons, ignore_index=True)
    threshold_coverage = pd.concat(threshold_coverage_tables, ignore_index=True)
    anchor_coverage["definition_version"] = AUGMENTED_ROSTER_VERSION
    anchor_coverage["anchor_definition_version"] = ANCHOR_DEFINITION_VERSION

    provenance = ProvenanceBlock(
        boundary_vintage=COC_BOUNDARY_VINTAGE,
        county_vintage=COUNTY_VINTAGE,
        tract_vintage="2020",
        weighting="tract_mediated_2020_decennial_population",
        geo_type="augmented_msa",
        definition_version=AUGMENTED_ROSTER_VERSION,
        extra={
            "anchor_definition_version": ANCHOR_DEFINITION_VERSION,
            "roster_version": AUGMENTED_ROSTER_VERSION,
            "source_sha256": source_hashes,
            "local_regional_containment_threshold": LOCAL_COC_CONTAINMENT_THRESHOLD,
            "statewide_bos_commonwealth_containment_threshold": REGIONAL_COC_CONTAINMENT_THRESHOLD,
            "minimum_anchor_population": MINIMUM_ANCHOR_POPULATION,
            "benchmark_99_cbsa_count": len(benchmark_99),
            "population_2020_semantics": "full county decennial population denominator",
            "resident_population_in_area_semantics": (
                "2020 tract-mediated CoC population mass assigned to each area and county"
            ),
        },
    )
    artifacts: dict[str, pd.DataFrame] = {
        "augmented_msa_roster_v1.parquet": roster,
        "augmented_msa_memberships_v1.parquet": memberships,
        "augmented_msa_candidate_audit_v1.parquet": candidates,
        "augmented_msa_county_crosswalk_v1.parquet": county_crosswalk,
        "augmented_msa_coverage_v1.parquet": coverage,
        "augmented_msa_candidate_comparison_v1.parquet": comparison,
        "augmented_msa_threshold_coverage_v1.parquet": threshold_coverage,
        "augmented_msa_control_readiness_v1.parquet": control_readiness,
        "augmented_msa_anchor_coverage_99_audit_v1.parquet": anchor_coverage,
        "augmented_msa_benchmark_99_memberships_v1.parquet": benchmark_memberships,
        "augmented_msa_geometry_hash_equivalence_v1.parquet": geometry_hashes,
        "augmented_msa_geometry_audit_v1.parquet": geometry_audit,
    }
    for name, frame in artifacts.items():
        write_parquet_with_provenance(frame, output_path / name, provenance)
    from hhplab.geographies.coc.coc_io import write_geoparquet

    write_geoparquet(
        area_geometries,
        output_path / "augmented_msa_area_geometries_v1.parquet",
        provenance=provenance,
    )
    source_manifest = {
        "definition_version": AUGMENTED_ROSTER_VERSION,
        "anchor_definition_version": ANCHOR_DEFINITION_VERSION,
        "source_files": {
            name: {"path": str(path), "sha256": source_hashes[name]}
            for name, path in source_paths.items()
        },
        "artifacts": {name: len(frame) for name, frame in artifacts.items()},
        "area_geometry_rows": len(area_geometries),
        "reproduction": _augmented_msa_reproduction_command(
            output_path,
            data_root,
            documented_footprints_path=(
                Path(documented_footprints_path) if documented_footprints_path is not None else None
            ),
            documented_pep_path=(
                Path(documented_pep_path) if documented_pep_path is not None else None
            ),
        ),
    }
    (output_path / "source_manifest.json").write_text(json.dumps(source_manifest, indent=2) + "\n")
    return source_manifest
