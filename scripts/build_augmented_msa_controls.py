"""Build county-based controls from the frozen augmented MSA crosswalk.

Source snapshots are local inputs. See docs/augmented-msa-methods.md for
their dates, acquisition instructions, and the interpretation of scope holds.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import pandas as pd

from hhplab.geographies.msa.augmented import AUGMENTED_ROSTER_VERSION
from hhplab.sources.augmented_msa_controls import (
    aggregate_laus_county,
    aggregate_pep_population,
    aggregate_zori_to_area,
    load_census_intercensal_2009_population,
    load_ers_laus_annual_counts,
)
from hhplab.storage.provenance import (
    ProvenanceBlock,
    read_provenance,
    write_parquet_with_provenance,
)

YEARS = tuple(range(2010, 2026))
RENT_CALENDAR_YEARS = tuple(range(2015, 2024))
CENSUS_INTERCENSAL = "census_county_intercensal_2000_2010.csv"
ERS_LAUS = "ers_county_bls_laus_2000_2023.csv"
RECENT_LAUS = "laus_county__2023-2025_api_snapshot.parquet"
RESIDENT_ROUNDING_LIMIT = 0.5


def _sha256(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def select_county_control_support(
    crosswalk: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Audit coverage and omit subresident slivers with a bounded area total."""
    x = crosswalk.copy()
    mass = x["resident_population_in_area"]
    fraction = x["resident_population_fraction"]
    # The omitted population in an area stays below half a rounded resident.
    # Record its mass and leave the source crosswalk intact.
    tiny = mass.ge(0) & mass.lt(RESIDENT_ROUNDING_LIMIT)
    tiny_total = mass.where(tiny, 0).groupby(x["area_id"]).transform("sum")
    tiny &= tiny_total.lt(RESIDENT_ROUNDING_LIMIT)
    problem = (
        fraction.isna()
        | fraction.lt(0)
        | fraction.gt(1 + 1e-8)
        | x["allocation_status"].str.contains("review_required|approximate", na=True)
    ) & ~tiny
    x["control_support_status"] = "included"
    x.loc[tiny, "control_support_status"] = "subresident_sliver"
    x.loc[problem, "control_support_status"] = "unresolved_allocation"
    blocked = x.loc[problem, "area_id"].unique()
    x.loc[
        x["area_id"].isin(blocked) & x["control_support_status"].eq("included"),
        "control_support_status",
    ] = "area_held_for_allocation"
    support = x.loc[x["control_support_status"].eq("included")].copy()
    support["resident_population_fraction"] = support["resident_population_fraction"].clip(upper=1)
    return support, x


def build_controls(
    roster_dir: Path,
    source_cache: Path,
    output_dir: Path,
    data_dir: Path,
    laus_supplement: Path | None = None,
) -> dict[str, int]:
    """Materialize the controls and retain the full county support audit."""
    paths = {
        "county_crosswalk": roster_dir / "augmented_msa_county_crosswalk_v1.parquet",
        "census_2009": source_cache / CENSUS_INTERCENSAL,
        "pep_2020": data_dir / "curated/pep/pep_county__v2020.parquet",
        "pep_2025": data_dir / "curated/pep/pep_county__v2025__y2020-2025.parquet",
        "laus_ers": source_cache / ERS_LAUS,
        "laus_api": source_cache / RECENT_LAUS,
        "zori": data_dir / "curated/zori/zori__county__Z2026.parquet",
    }
    if laus_supplement is not None:
        paths["laus_supplement"] = laus_supplement
    hashes = {key: _sha256(path) for key, path in paths.items()}
    geography = read_provenance(paths["county_crosswalk"])
    if geography is None or geography.definition_version != AUGMENTED_ROSTER_VERSION:
        raise ValueError("Use the county crosswalk built with the frozen augmented MSA v1 roster.")
    county_crosswalk = pd.read_parquet(paths["county_crosswalk"])
    support, audit = select_county_control_support(county_crosswalk)
    if support.empty:
        raise ValueError("County crosswalk has no areas with usable controls support.")

    intercensal = load_census_intercensal_2009_population(paths["census_2009"])
    pep_2020 = pd.read_parquet(paths["pep_2020"])
    pep = pd.concat([intercensal, pep_2020, pd.read_parquet(paths["pep_2025"])], ignore_index=True)
    vintage = {
        2009: "census_2000_2010_intercensal",
        **dict.fromkeys(range(2010, 2020), "2020"),
        **dict.fromkeys(range(2020, 2026), "2025"),
    }
    population = aggregate_pep_population(
        pep, support, target_years=YEARS, vintage_by_estimate_year=vintage
    )
    historical = load_ers_laus_annual_counts(paths["laus_ers"])
    recent = pd.read_parquet(paths["laus_api"])
    if laus_supplement is not None:
        extra = pd.read_parquet(laus_supplement)
        keys = ["county_fips", "year", "period"]
        overlap = extra.merge(recent[keys], on=keys, how="inner")
        if not overlap.empty:
            raise ValueError(
                "The LAUS supplement must supply county periods absent from the API capture."
            )
        recent = pd.concat([recent, extra], ignore_index=True)
    # Use one recent BLS release for both endpoints in the 2023–24 pair.
    # Where a 2023 API county is missing, its published ERS count remains
    # discoverable and source_vintage records any mix of releases.
    api_2023 = recent.loc[
        recent["year"].eq(2023)
        & recent["period"].eq("M13")
        & recent["unemployed"].notna()
        & recent["labor_force"].notna()
    ]
    use_ers = ~(
        historical["year"].eq(2023) & historical["county_fips"].isin(api_2023["county_fips"])
    )
    unemployment = aggregate_laus_county(
        pd.concat([historical.loc[use_ers], api_2023, recent.loc[recent["year"].ge(2024)]],
                  ignore_index=True),
        support,
    )
    fixed_population = pep_2020.loc[pep_2020["year"].eq(2020)]
    rent = aggregate_zori_to_area(
        pd.read_parquet(paths["zori"]),
        fixed_population,
        support,
        years=RENT_CALENDAR_YEARS,
    )
    outputs = {
        "augmented_msa_population_v1.parquet": population,
        "augmented_msa_unemployment_v1.parquet": unemployment,
        "augmented_msa_zori_v1.parquet": rent,
        "augmented_msa_control_support_v1.parquet": audit,
    }
    output_dir.mkdir(parents=True, exist_ok=False)
    provenance = ProvenanceBlock(
        geo_type="augmented_msa",
        definition_version=AUGMENTED_ROSTER_VERSION,
        boundary_vintage=geography.boundary_vintage,
        county_vintage=geography.county_vintage,
        extra={
            "input_sha256": hashes,
            "july_pep_vintage_by_year": vintage,
            "rent_calendar_years": RENT_CALENDAR_YEARS,
            "max_omitted_resident_mass_per_area": RESIDENT_ROUNDING_LIMIT,
        },
    )
    for name, frame in outputs.items():
        write_parquet_with_provenance(frame, output_dir / name, provenance)
    held_areas = audit.loc[audit["control_support_status"].eq("unresolved_allocation"), "area_id"]
    receipt = {
        "inputs": {key: {"path": str(path), "sha256": hashes[key]} for key, path in paths.items()},
        "artifacts": {name: {"rows": len(frame), "sha256": _sha256(output_dir / name)}
                      for name, frame in outputs.items()},
        "years": YEARS,
        "held_areas": sorted(held_areas.unique()),
    }
    (output_dir / "source_manifest.json").write_text(json.dumps(receipt, indent=2) + "\n")
    return {name: len(frame) for name, frame in outputs.items()}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--roster-dir", type=Path, required=True)
    parser.add_argument("--source-cache", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--laus-supplement", type=Path)
    args = parser.parse_args()
    result = build_controls(
        args.roster_dir, args.source_cache, args.output_dir, args.data_dir, args.laus_supplement
    )
    print(json.dumps(result))


if __name__ == "__main__":
    main()
