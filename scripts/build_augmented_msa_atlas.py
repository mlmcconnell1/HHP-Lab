"""Build the same-year study's static geography atlas from a verified release."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import geopandas as gpd
import pandas as pd
import shapely

from hhplab.viz import augmented_atlas
from scripts.build_augmented_msa_controls import select_county_control_support

# SHA-256 of sorted, newline-separated area IDs from the accepted same-year panel.
STUDY_IDS_SHA256 = "266c634b70e1f9eab98de3b93261fb5ed893e0ffae1223c7ba4ec70901213bcd"
ROSTER_TABLES = ("area_geometries", "memberships", "county_crosswalk", "coverage")
RELEASE_TABLES = ("panel", "pair_ledger")
SOURCE_KEYS = ("county_geometries_c2020", "coc_boundaries_b2024", "msa_county_membership_2023")
HONOLULU = "augmented-46520"
BRIDGEPORT = "augmented-14860"
CT_PLANNING_REGIONS = {"09120", "09190"}


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def study_ids(panel: Path) -> list[str]:
    ids = pd.read_parquet(panel, columns=["area_id"])["area_id"]
    if ids.isna().any():
        raise ValueError("Missing area ID. Supply the accepted same-year study panel.")
    result = sorted(ids.unique())
    if hashlib.sha256("\n".join(result).encode()).hexdigest() != STUDY_IDS_SHA256:
        raise ValueError("Expected exactly the 98 study areas. Check the same-year panel.")
    return result


def checked_sources(release: Path, roster: Path, root: Path) -> dict[str, Path]:
    inputs = json.loads(release.read_text())["inputs"]
    paths = {}
    for key in (*ROSTER_TABLES, *RELEASE_TABLES):
        folder = roster if key in ROSTER_TABLES else release.parent / "recipe-inputs"
        path = folder / f"augmented_msa_{key}_v1.parquet"
        matches = [
            v["sha256"] for k, v in inputs["files_sha256"].items() if Path(k).name == path.name
        ]
        if matches != [digest(path)]:
            raise ValueError(f"Release hash mismatch for {path.name}. Check the roster.")
        paths[key] = path
    for key in SOURCE_KEYS:
        source = inputs["source_manifests"]["roster"]["source_files"][key]
        path = root / source["path"]
        if digest(path) != source["sha256"]:
            raise ValueError(f"Release hash mismatch for {key}. Restore the matching input.")
        paths[key] = path
    return paths


def count_metadata(status: pd.Series, in_sample: bool) -> dict:
    """Report observed area totals, independently of pair-level acceptance."""
    years = [int(year) for year in status.index]
    observed = [year for year in years if status.at[year] == "observed"]
    biennial = observed in (years[::2], years[1::2])
    period = f"{years[0]}–{years[-1]}"
    notes = []
    if biennial:
        notes.append(
            f"Biennial coverage in {period}. Complete unsheltered point-in-time counts "
            f"were available only in {observed[0]} and {observed[1]} across all member CoCs."
        )
    if not in_sample:
        if status.name == BRIDGEPORT:
            notes.append(
                "Bridgeport’s reporting boundary changed from Fairfield County towns to a "
                "planning region. Counts cannot be reassigned consistently across years."
            )
        else:
            if not biennial and len(observed) == 1:
                notes.append(
                    f"Only {observed[0]} had a complete unsheltered count in {period}."
                )
            notes.append(
                "No samples met some studies' requirements for complete, comparable "
                "consecutive year unsheltered counts."
            )
    return {
        "in_annual_sample": in_sample,
        "observed_unsheltered_years": observed,
        "biennial_coverage": biennial,
        "footnote": " ".join(notes),
    }


def map_metadata(paths: dict[str, Path], sample: set[str]) -> tuple[dict, list[int]]:
    ids = pd.read_parquet(paths["area_geometries"], columns=["area_id"]).area_id
    panel = pd.read_parquet(paths["panel"], columns=["area_id", "year", "pit_status"])
    pairs = pd.read_parquet(paths["pair_ledger"], columns=["area_id", "disposition"])
    accepted = set(pairs.loc[pairs.disposition.eq("accepted"), "area_id"])
    mapped = set(panel.loc[panel.pit_status.ne("no_selected_memberships"), "area_id"])
    if not ids.is_unique or set(ids) != mapped or accepted != sample or not sample <= mapped:
        raise ValueError("The roster, release and annual sample disagree on area membership.")
    last = int(panel.year.max())
    years = list(range(last - 3, last + 1))
    window = panel.pivot(index="area_id", columns="year", values="pit_status").loc[ids, years]
    if not window.isin(["observed", "unavailable"]).all().all():
        raise ValueError("Incomplete or unknown count status in the latest four release years.")
    return {key: count_metadata(row, key in sample) for key, row in window.iterrows()}, years


def notes_for(row, crosswalk: pd.DataFrame) -> list[str]:
    notes = [
        f"The mapped CoCs cover {row.mapped_anchor_population_share:.1%} of the "
        "2020 population of the Census MSA. Boundaries are simplified for display."
    ]
    if row.reporting_scope_basis == "documented_municipal_footprint":
        notes.append(
            "The study uses the documented 11-municipality reporting footprint "
            f"({row.documented_reporting_population_share:.1%} of MSA population). "
            "The map shows the broader HUD geography."
        )
    if row.area_id == HONOLULU:
        notes.append("The initial view centers on Oʻahu. Outlying islands extend beyond it.")
    if row.area_id == BRIDGEPORT:
        notes.append(
            "The dashed MSA outline follows the Greater Bridgeport and Western Connecticut "
            "planning regions in 2023. The county layer shows historical 2020 boundaries, "
            "which do not correspond to those regions."
        )
    for note in crosswalk.review_note.dropna().unique():
        notes.append(note)
    return notes


def project(geometries: list, honolulu: bool):
    """Local equal-area coordinates with north up at the map center."""
    focus = max(shapely.get_parts(geometries[0]), key=lambda part: part.area)
    center = focus.centroid
    crs = f"+proj=laea +lat_0={center.y} +lon_0={center.x} +datum=WGS84 +units=m"
    projected = gpd.GeoSeries(geometries, crs=4326).to_crs(crs)
    bounds = None
    if honolulu:
        # Include the offshore Census boundary around Oʻahu alongside the HUD coast.
        main_islands = [
            max(shapely.get_parts(shape), key=lambda part: part.area)
            for shape in projected.iloc[:2]
        ]
        bounds = tuple(shapely.total_bounds(main_islands))
    left, bottom, right, top = bounds or projected.iloc[:2].total_bounds
    tolerance = max(right - left, top - bottom) / 3000
    shapes = projected.simplify(tolerance)
    if shapes.is_empty.any() or shapes.isna().any() or not shapes.is_valid.all():
        raise ValueError("Invalid display geometry. Check the selected boundary files.")
    return list(shapes), bounds


def load_areas(paths: dict[str, Path], ids: list[str]):
    def geometry(key, column):
        return gpd.read_parquet(paths[key]).to_crs(4326).set_index(column, verify_integrity=True)

    areas = geometry("area_geometries", "area_id")
    cocs = geometry("coc_boundaries_b2024", "coc_id")
    counties = geometry("county_geometries_c2020", "geoid")
    bridgeport = geometry("msa_boundaries_2023", "cbsa_code").loc["14860"]
    if str(bridgeport.geometry_vintage) != "2023":
        raise ValueError("Bridgeport requires the 2023 Census planning region geometry.")
    names = gpd.read_file(
        paths["county_names"], ignore_geometry=True, columns=["GEOID", "NAMELSAD"]
    ).set_index("GEOID", verify_integrity=True)["NAMELSAD"]
    anchors = pd.read_parquet(paths["msa_county_membership_2023"]).groupby("cbsa_code")
    members = pd.read_parquet(paths["memberships"]).groupby("area_id")
    _, audited = select_county_control_support(pd.read_parquet(paths["county_crosswalk"]))
    crosswalk = audited.groupby("area_id")
    coverage = pd.read_parquet(paths["coverage"]).set_index(
        "area_id", drop=False, verify_integrity=True
    )
    for area_id in ids:
        row = coverage.loc[area_id]
        if area_id != f"augmented-{row.anchor_cbsa}" or (
            areas.at[area_id, "anchor_cbsa"] != row.anchor_cbsa
        ):
            raise ValueError(f"Inconsistent Census anchor for {area_id}.")
        anchor = set(anchors.get_group(row.anchor_cbsa).county_fips)
        assigned = members.get_group(area_id).sort_values("coc_id")
        support = crosswalk.get_group(area_id).set_index("county_fips", verify_integrity=True)
        if len(assigned) != row.assigned_coc_count or not assigned.coc_id.is_unique:
            raise ValueError(f"Check the membership and coverage tables for {area_id}.")
        # Omit unpopulated border slivers outside the anchor, retain reviewed exceptions.
        included = (
            support.control_support_status.ne("subresident_sliver") | support.review_note.notna()
        )
        if area_id == BRIDGEPORT:
            if anchor != CT_PLANNING_REGIONS:
                raise ValueError("Check Bridgeport's 2023 planning region membership.")
            outline = bridgeport.geometry
            fips = sorted(support.index[included])
        else:
            outline = counties.loc[sorted(anchor)].geometry.union_all()
            fips = sorted(anchor | set(support.index[included]))
        raw = [
            areas.at[area_id, "geometry"],
            outline,
            *cocs.loc[assigned.coc_id].geometry,
            *counties.loc[fips].geometry,
        ]
        shapes, bounds = project(raw, area_id == HONOLULU)
        county_rows = []
        for code, polygon in zip(fips, shapes[2 + len(assigned) :], strict=True):
            record = support.loc[code] if code in support.index else None
            share = record.resident_population_fraction if record is not None else None
            role = record.geography_role if record is not None else "anchor_only"
            county_rows.append(
                {
                    "county_fips": code,
                    "name": names.at[code],
                    "geometry": polygon,
                    "resident_population_fraction": None if pd.isna(share) else float(share),
                    "geography_role": role,
                    "in_anchor": None if area_id == BRIDGEPORT else code in anchor,
                }
            )
        yield {
            "area_id": area_id,
            "area_name": row.area_name,
            "anchor_cbsa": row.anchor_cbsa,
            "augmented": shapes[0],
            "anchor": shapes[1],
            "bounds": bounds,
            "notes": notes_for(row, support),
            "cocs": [
                {
                    "coc_id": member.coc_id,
                    "name": cocs.at[member.coc_id, "coc_name"],
                    "geometry": shapes[i + 2],
                    "containment_share": float(member.containment_share),
                }
                for i, member in enumerate(assigned.itertuples())
            ],
            "counties": county_rows,
        }


def build(panel: Path, release: Path, roster: Path, root: Path, output: Path) -> dict:
    sample = set(study_ids(panel))
    paths = checked_sources(release, roster, root)
    metadata, years = map_metadata(paths, sample)
    paths["county_names"] = root / "data/raw/tiger/2020/counties/tl_2020_us_county.zip"
    paths["msa_boundaries_2023"] = root / "data/curated/msa/msa_boundaries__census_msa_2023.parquet"
    hashes = {key: digest(path) for key, path in paths.items()}
    output.mkdir(parents=True, exist_ok=False)

    def write(filename: str, content: str) -> str:
        path = output / filename
        with path.open("x", encoding="utf-8") as stream:
            stream.write(content)
        return digest(path)

    entries = []
    for area in load_areas(paths, sorted(metadata)):
        area.update(metadata[area["area_id"]])
        entry = {key: area[key] for key in ("area_id", "area_name", "anchor_cbsa")}
        entry.update(metadata[area["area_id"]])
        entry["sha256"] = write(f"{area['area_id']}.html", augmented_atlas.render_area(area))
        entries.append(entry)
    entries.sort(key=lambda item: item["area_name"])
    manifest = {
        "schema_version": 2,
        "area_count": len(entries),
        "annual_sample_count": len(sample),
        "count_window_years": years,
        "areas": entries,
        "index_sha256": write("index.html", augmented_atlas.render_index(entries)),
        "assets": {
            "atlas.js": write("atlas.js", augmented_atlas.ATLAS_JS),
            "atlas.css": write("atlas.css", augmented_atlas.ATLAS_CSS),
        },
        "inputs_sha256": {**hashes, "study_panel": digest(panel), "release": digest(release)},
    }
    write("manifest.json", json.dumps(manifest, indent=2, ensure_ascii=False) + "\n")
    return {"area_count": len(entries), "index": str(output / "index.html")}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--panel", type=Path, required=True)
    parser.add_argument("--release", type=Path, required=True, help="Release manifest JSON")
    parser.add_argument("--roster", type=Path, required=True, help="Roster artifact directory")
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="HHP-Lab repository root")
    parser.add_argument("--output", type=Path, required=True, help="New atlas directory")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    try:
        result = build(args.panel, args.release, args.roster, args.root, args.output)
    except (OSError, ValueError, KeyError) as exc:
        message = f"{exc} Check the release inputs and choose a new output directory."
        if args.json:
            print(json.dumps({"error": message}))
            raise SystemExit(1) from exc
        parser.error(message)
    print(json.dumps(result) if args.json else result["index"])


if __name__ == "__main__":
    main()
