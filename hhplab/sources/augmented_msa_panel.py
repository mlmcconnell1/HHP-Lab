"""Materialize the pinned augmented MSA recipe input and pair ledgers."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd

from hhplab.geographies.msa.augmented import AUGMENTED_ROSTER_VERSION
from hhplab.sources.augmented_msa_audit import (
    HIC_WORKBOOK,
    build_augmented_msa_area_audit,
    build_augmented_msa_endpoint_audit,
    build_augmented_msa_pair_audit,
    load_hud_hic_supplement,
)
from hhplab.sources.augmented_msa_biennial import (
    BIENNIAL_GAPS_PATH,
    BIENNIAL_GAPS_RELATIVE_PATH,
    BIENNIAL_PAIR_LEDGER_FILENAME,
    build_augmented_msa_biennial_pair_ledger,
    read_augmented_msa_biennial_curation,
)
from hhplab.sources.augmented_msa_counts import (
    COUNT_YEARS,
    DEFAULT_ARCHIVE_COMPARISONS,
    HIC_SOURCE_PATTERN,
    MERGER_PREDECESSORS_SOURCE,
    PIT_2024_SOURCE,
    PIT_2025_SOURCE,
    build_augmented_msa_endpoints,
    build_augmented_msa_pair_ledger,
    inherit_matching_legacy_endpoint_overrides,
    load_augmented_msa_count_sources,
    load_augmented_msa_merger_predecessors,
)
from hhplab.sources.augmented_msa_flags import max_flag_level
from hhplab.sources.augmented_msa_sheltered import (
    SHELTERED_CURATION_PATH,
    apply_sheltered_screen,
    read_sheltered_curation,
)
from hhplab.storage.provenance import (
    ProvenanceBlock,
    read_provenance,
    write_parquet_with_provenance,
)

PANEL_FILENAME = "augmented_msa_panel_v1.parquet"
PAIR_LEDGER_FILENAME = "augmented_msa_pair_ledger_v1.parquet"
PIT_PAIR_LEDGER_FILENAME = "augmented_msa_pit_pair_ledger_v1.parquet"
ENDPOINT_AUDIT_FILENAME = "augmented_msa_endpoint_audit_v1.parquet"
BIENNIAL_CURATION_PATH = "recipes/site-inputs/augmented-msa/biennial-count-curation.json"
ROSTER_FILES = {
    "roster": "augmented_msa_roster_v1.parquet",
    "coverage": "augmented_msa_coverage_v1.parquet",
    "memberships": "augmented_msa_memberships_v1.parquet",
}
CONTROL_FILES = {
    "population": "augmented_msa_population_v1.parquet",
    "unemployment": "augmented_msa_unemployment_v1.parquet",
    "zori": "augmented_msa_zori_v1.parquet",
    "control_support": "augmented_msa_control_support_v1.parquet",
}
PANEL_UNEMPLOYMENT_PERIODS = ("annual_M13", "matched_2023_25", "matched_2024_25")
GEOMETRY_HASH_EQUIVALENCE_FILENAME = "augmented_msa_geometry_hash_equivalence_v1.parquet"
HASH_WITNESS_EVIDENCE_PATH = (
    "recipes/site-inputs/augmented-msa/geometry-hash-equivalence-2024-2025.csv"
)
STUDY_INPUT_PATHS = {
    "annual_count_curation": "recipes/site-inputs/augmented-msa/count-curation.json",
    "biennial_count_curation": BIENNIAL_CURATION_PATH,
    "sheltered_count_curation": SHELTERED_CURATION_PATH,
    "biennial_count_gaps": BIENNIAL_GAPS_RELATIVE_PATH,
    "study_exclusions": "recipes/site-inputs/augmented-msa/study-exclusions.csv",
    "documented_reporting_footprints": (
        "recipes/site-inputs/augmented-msa/documented-reporting-footprints.csv"
    ),
    "coc_merger_predecessors": MERGER_PREDECESSORS_SOURCE,
    "geometry_hash_equivalence_witness": HASH_WITNESS_EVIDENCE_PATH,
    "coc_year_scopes": "recipes/site-inputs/shelter-capacity-curation/coc-year-scopes.csv",
    "legacy_pair_decisions": "recipes/site-inputs/shelter-capacity-curation/pair-decisions.csv",
    "targeted_reviews": "recipes/site-inputs/shelter-capacity-curation/targeted-reviews.json",
}


def augmented_msa_study_input_paths(study_root: Path | str) -> dict[str, Path]:
    """Resolve the public augmented-MSA study input paths under a shared input root."""
    root = Path(study_root)
    return {name: root / relative for name, relative in STUDY_INPUT_PATHS.items()}


def load_augmented_msa_study_exclusions(study_root: Path | str) -> pd.DataFrame:
    """Load study-level exclusions from an HHP-Lab or HF-Analysis shared input tree."""
    path = augmented_msa_study_input_paths(study_root)["study_exclusions"]
    if not path.is_file():
        raise FileNotFoundError(f"Missing augmented MSA study exclusions {path}.")
    required = {"area_id", "anchor_cbsa", "decision", "reason", "scope"}
    frame = pd.read_csv(path, dtype={"area_id": "string", "anchor_cbsa": "string"})
    absent = required - set(frame.columns)
    if absent:
        raise ValueError(f"{path} is missing required columns: {sorted(absent)}.")
    return frame


def _read_parquet_inputs(directory: Path, filenames: dict[str, str]) -> dict[str, pd.DataFrame]:
    frames: dict[str, pd.DataFrame] = {}
    for key, filename in filenames.items():
        path = directory / filename
        if not path.is_file():
            raise FileNotFoundError(f"Missing pinned augmented MSA input {path}.")
        frames[key] = pd.read_parquet(path)
    return frames


def _assert_roster_version(frame: pd.DataFrame, label: str) -> None:
    if "roster_version" not in frame:
        raise ValueError(
            f"{label} has no roster_version column; rebuild it from the pinned roster."
        )
    if frame["roster_version"].isna().any():
        raise ValueError(
            f"{label} has null roster_version rows; rebuild it from one pinned roster."
        )
    versions = set(frame["roster_version"].astype(str))
    if versions != {AUGMENTED_ROSTER_VERSION}:
        raise ValueError(
            f"{label} roster_version mismatch: expected {AUGMENTED_ROSTER_VERSION!r}, "
            f"found {sorted(versions)}. Rebuild all inputs from one dated roster directory."
        )


def merge_2024_2025_hash_witness(
    archive_comparisons: pd.DataFrame,
    hash_witness: pd.DataFrame,
    geometry_hash_equivalence: pd.DataFrame,
    memberships: pd.DataFrame,
) -> pd.DataFrame:
    """Add geometry-only B2024/B2025 hash evidence for missing annual rows."""
    required_witness = {
        "coc_id",
        "first_year",
        "last_year",
        "boundary_vintage_b2024",
        "boundary_vintage_b2025",
        "geom_hash_b2024",
        "geom_hash_b2025",
        "geometry_hash_match",
        "evidence_kind",
        "evidence_ref",
        "roster_version",
    }
    absent = required_witness - set(hash_witness.columns)
    if absent:
        raise ValueError(f"2024–25 geometry hash witness is missing columns: {sorted(absent)}.")
    required_hashes = {
        "coc_id",
        "geom_hash_b2024",
        "geom_hash_b2025",
        "geometry_hash_match",
        "boundary_vintage_b2024",
        "boundary_vintage_b2025",
    }
    absent = required_hashes - set(geometry_hash_equivalence.columns)
    if absent:
        raise ValueError(f"Roster geometry hash input is missing columns: {sorted(absent)}.")
    selected_ids = set(memberships["coc_id"].astype(str))
    witness = hash_witness.loc[
        hash_witness["coc_id"].astype("string").isin(selected_ids)
    ].copy()
    witness["coc_id"] = witness["coc_id"].astype(str)
    # The checked-in witness can cover the canonical roster while a caller
    # builds a deliberate subset. Only selected memberships are relevant to
    # this build; each selected member must still have one exact witness row.
    witness = witness.loc[witness["coc_id"].isin(selected_ids)].copy()
    if witness["coc_id"].duplicated().any():
        raise ValueError("2024–25 geometry hash witness must have unique CoC IDs.")
    witness_ids = set(witness["coc_id"])
    if not selected_ids.issubset(witness_ids):
        raise ValueError(
            "2024–25 geometry hash witness is missing frozen membership CoC IDs; "
            f"missing={sorted(selected_ids - witness_ids)}."
        )

    witness["first_year"] = pd.to_numeric(witness["first_year"], errors="coerce")
    witness["last_year"] = pd.to_numeric(witness["last_year"], errors="coerce")
    if witness[["first_year", "last_year"]].isna().any().any():
        raise ValueError("2024–25 geometry hash witness contains an invalid year.")
    if witness["geometry_hash_match"].isna().any():
        raise ValueError("2024–25 geometry hash witness has a missing feature hash match value.")
    witness["geometry_hash_match"] = witness["geometry_hash_match"].map(
        lambda value: str(value).strip().lower() in {"true", "1", "yes"}
        if isinstance(value, str)
        else bool(value)
    )
    if not witness["first_year"].eq(2024).all() or not witness["last_year"].eq(2025).all():
        raise ValueError("2024–25 geometry hash witness must cover only 2024→2025.")
    if not witness["boundary_vintage_b2024"].astype(str).eq("2024").all() or not witness[
        "boundary_vintage_b2025"
    ].astype(str).eq("2025").all():
        raise ValueError("2024–25 geometry hash witness has mismatched boundary vintages.")
    if not witness["geometry_hash_match"].all():
        raise ValueError("2024–25 geometry hash witness contains a nonmatching feature hash.")
    if not witness["evidence_kind"].astype(str).eq("feature_hash_equivalence").all():
        raise ValueError("2024–25 geometry hash witness has an unsupported evidence kind.")
    if not witness["evidence_ref"].astype(str).eq(HASH_WITNESS_EVIDENCE_PATH).all():
        raise ValueError("2024–25 geometry hash witness has an unsupported evidence reference.")
    if not witness["roster_version"].astype(str).eq(AUGMENTED_ROSTER_VERSION).all():
        raise ValueError("2024–25 geometry hash witness has a mismatched roster version.")
    if witness[["geom_hash_b2024", "geom_hash_b2025"]].isna().any().any():
        raise ValueError("2024–25 geometry hash witness contains a missing feature hash.")

    expected = geometry_hash_equivalence[
        [
            "coc_id",
            "geom_hash_b2024",
            "geom_hash_b2025",
            "geometry_hash_match",
            "boundary_vintage_b2024",
            "boundary_vintage_b2025",
        ]
    ].copy()
    expected["coc_id"] = expected["coc_id"].astype(str)
    actual_columns = [
        "coc_id",
        "geom_hash_b2024",
        "geom_hash_b2025",
        "geometry_hash_match",
        "boundary_vintage_b2024",
        "boundary_vintage_b2025",
    ]
    actual = witness[actual_columns].copy()
    expected = expected.loc[expected["coc_id"].isin(selected_ids)]
    if len(expected) != len(selected_ids) or expected["coc_id"].duplicated().any():
        raise ValueError("Roster geometry hash input is incomplete or duplicated for membership.")
    for column in actual_columns[1:]:
        actual[column] = actual[column].astype(str)
        expected[column] = expected[column].astype(str)
    actual = actual.sort_values("coc_id").reset_index(drop=True)
    expected = expected.sort_values("coc_id").reset_index(drop=True)
    if not actual.equals(expected):
        raise ValueError(
            "2024–25 geometry hash witness does not match the frozen roster hash artifact."
        )

    archive = archive_comparisons.copy()
    already_compared = set(
        archive.loc[
            pd.to_numeric(archive["old_year"], errors="coerce").eq(2024)
            & pd.to_numeric(archive["new_year"], errors="coerce").eq(2025),
            "coc_id",
        ].astype(str)
    )
    additions = witness.loc[~witness["coc_id"].isin(already_compared)].copy()
    additions = additions.rename(columns={"first_year": "old_year", "last_year": "new_year"})
    additions["review_ge_1pct_and_1km2"] = False
    additions["geometry_evidence_kind"] = "feature_hash_equivalence"
    return pd.concat([archive, additions], ignore_index=True, sort=False)


def _assert_unique(frame: pd.DataFrame, keys: list[str], label: str) -> None:
    missing = set(keys) - set(frame.columns)
    if missing:
        raise ValueError(f"{label} is missing key columns {sorted(missing)}.")
    if frame.duplicated(keys).any():
        raise ValueError(f"{label} must contain one row per {', '.join(keys)}.")


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _normalize_parquet_objects(frame: pd.DataFrame) -> pd.DataFrame:
    """Give mixed text/numeric audit columns a stable nullable string dtype."""
    result = frame.copy()
    for column in result.select_dtypes(include="object").columns:
        kinds = {type(value) for value in result[column].dropna()}
        if str in kinds and len(kinds) > 1:
            result[column] = result[column].astype("string")
    return result


def _append_flag(value: object, flag: str) -> str:
    current = "" if value is None or pd.isna(value) else str(value)
    return "|".join(sorted(set(filter(None, current.split("|"))) | {flag}))


def validate_augmented_msa_panel_frame(
    frame: pd.DataFrame,
    *,
    roster_version: str = AUGMENTED_ROSTER_VERSION,
    area_ids: list[str] | None = None,
    required_measures: list[str] | None = None,
    years: list[int] | None = None,
    label: str = "augmented MSA panel",
) -> None:
    """Check row identity and optional strict measure completeness.

    The audit recipe omits ``required_measures`` so sparse rent and missing
    count periods remain visible. Analytical recipes may select explicit area
    IDs and fail if any selected area/year has null or nonfinite required data.
    """
    keys = {"area_id", "anchor_cbsa", "year", "roster_version"}
    missing = keys - set(frame.columns)
    if missing:
        raise ValueError(f"{label} is missing required identity columns {sorted(missing)}.")
    if frame[list(keys)].isna().any().any():
        raise ValueError(f"{label} contains null area, anchor, year, or roster-version keys.")
    numeric_years = pd.to_numeric(frame["year"], errors="coerce")
    year_values = numeric_years.to_numpy(dtype=float, na_value=float("nan"))
    if not np.isfinite(year_values).all() or not np.equal(year_values, np.floor(year_values)).all():
        raise ValueError(f"{label} contains a noninteger or nonnumeric year key.")
    _assert_roster_version(frame, label)
    if set(frame["roster_version"].astype(str)) != {roster_version}:
        raise ValueError(
            f"{label} row roster_version does not match recipe version {roster_version!r}."
        )
    area_ids_as_text = frame["area_id"].astype(str)
    anchors = frame["anchor_cbsa"].astype(str).str.zfill(5)
    if not area_ids_as_text.str.fullmatch(r"augmented-[0-9]{5}").all():
        raise ValueError(f"{label} area_id values must use 'augmented-<CBSA>'.")
    embedded_anchors = area_ids_as_text.str.removeprefix("augmented-")
    if not embedded_anchors.equals(anchors):
        raise ValueError(f"{label} area_id and anchor_cbsa values disagree.")
    if pd.DataFrame({"area_id": area_ids_as_text, "year": numeric_years}).duplicated().any():
        raise ValueError(f"{label} must contain one row per area_id/year.")
    selected = frame
    if area_ids is not None:
        absent = sorted(set(area_ids) - set(area_ids_as_text))
        if absent:
            raise ValueError(f"{label} is missing selected area_ids {absent}.")
        selected = selected.loc[area_ids_as_text.isin(area_ids)]
    if years is not None:
        selected = selected.loc[pd.to_numeric(selected["year"], errors="coerce").isin(years)]
    if area_ids is not None and years is not None:
        expected = {(area_id, year) for area_id in area_ids for year in years}
        observed = set(
            zip(selected["area_id"].astype(str), selected["year"].astype(int), strict=True)
        )
        absent_keys = sorted(expected - observed)
        if absent_keys:
            raise ValueError(f"{label} is missing selected area/year rows {absent_keys}.")
    required = required_measures or []
    missing_measures = sorted(set(required) - set(selected.columns))
    if missing_measures:
        raise ValueError(f"{label} is missing required measure columns {missing_measures}.")
    for measure in required:
        values = pd.to_numeric(selected[measure], errors="coerce")
        invalid = ~np.isfinite(values.to_numpy(dtype=float, na_value=float("nan")))
        if invalid.any():
            examples = selected.loc[invalid, ["area_id", "year"]].head(5).to_dict(orient="records")
            raise ValueError(
                f"{label} required measure {measure!r} has null, nonnumeric, or nonfinite "
                f"values for selected rows {examples}."
            )


def validate_consumed_input_hashes(provenance: ProvenanceBlock, *, label: str) -> None:
    """Verify that every pinned source path still matches its recorded digest."""
    entries = provenance.extra.get("consumed_inputs")
    if not isinstance(entries, list):
        raise ValueError(f"{label} provenance has no consumed_inputs hash ledger.")
    for entry in entries:
        if not isinstance(entry, dict) or not entry.get("path") or not entry.get("sha256"):
            raise ValueError(f"{label} provenance contains an incomplete consumed-input record.")
        path = Path(str(entry["path"]))
        if not path.is_file():
            raise ValueError(f"{label} pinned source file is missing: {path}.")
        actual = _sha256(path)
        if actual != str(entry["sha256"]):
            raise ValueError(
                f"{label} pinned source digest mismatch for {path}: expected "
                f"{entry['sha256']}, found {actual}. Rebuild from the original inputs."
            )


def build_augmented_msa_recipe_inputs(
    *,
    project_root: Path | str,
    roster_dir: Path | str,
    controls_dir: Path | str,
    output_dir: Path | str,
    archive_comparisons: Path | str = DEFAULT_ARCHIVE_COMPARISONS,
    study_root: Path | str | None = None,
) -> dict[str, Path]:
    """Build the area/year panel and shelter/PIT pair ledgers from pinned inputs.

    ``roster_dir`` and ``controls_dir`` must point to dated, immutable producer
    outputs. All emitted parquet files carry provenance and the roster version.
    Missing control values remain null; incomplete PIT/HIC observations are
    preserved as status and coverage fields instead of being converted to 0.

    ``project_root`` locates the curated PIT/HIC/workbook data. ``study_root``
    locates the study's ``recipes/site-inputs`` directory. When omitted, those
    inputs use ``project_root`` except the historically package-local merger
    registry and biennial gap list.
    """
    root = Path(project_root)
    study_input_root = Path(study_root) if study_root is not None else root
    study_inputs = augmented_msa_study_input_paths(study_input_root)
    merger_input_root = (
        study_input_root
        if study_root is not None
        else Path(__file__).resolve().parents[2]
    )
    merger_registry_path = merger_input_root / MERGER_PREDECESSORS_SOURCE
    biennial_gaps_path = (
        study_inputs["biennial_count_gaps"]
        if study_root is not None
        else BIENNIAL_GAPS_PATH
    )
    roster_path = Path(roster_dir)
    controls_path = Path(controls_dir)
    destination = Path(output_dir)
    if destination.exists():
        raise FileExistsError(
            f"Augmented MSA output directory already exists: {destination}. "
            "Choose a new versioned destination to avoid overwriting pinned outputs."
        )
    roster = _read_parquet_inputs(roster_path, {"roster": ROSTER_FILES["roster"]})["roster"]
    roster_bundle = _read_parquet_inputs(roster_path, ROSTER_FILES)
    controls = _read_parquet_inputs(controls_path, CONTROL_FILES)
    roster_crosswalk_path = roster_path / "augmented_msa_county_crosswalk_v1.parquet"
    if not roster_crosswalk_path.is_file():
        raise FileNotFoundError(
            f"The dated roster directory is missing {roster_crosswalk_path}; "
            "controls cannot be tied to their exact county allocation input."
        )
    roster_crosswalk_sha256 = _sha256(roster_crosswalk_path)
    for name, frame in roster_bundle.items():
        _assert_roster_version(frame, f"roster {name}")
        path = roster_path / ROSTER_FILES[name]
        source_provenance = read_provenance(path)
        if (
            source_provenance is None
            or source_provenance.geo_type != "augmented_msa"
            or source_provenance.definition_version != AUGMENTED_ROSTER_VERSION
            or source_provenance.extra.get("roster_version") != AUGMENTED_ROSTER_VERSION
        ):
            raise ValueError(
                f"Roster input {path} has mismatched geography/version provenance; "
                "use the three files from one dated roster output directory."
            )
    _assert_roster_version(roster, "roster")

    area_keys = roster[["area_id", "anchor_cbsa"]].astype(str)
    if area_keys["area_id"].duplicated().any():
        raise ValueError("Frozen augmented roster must have one row per area_id.")
    if not area_keys["area_id"].str.startswith("augmented-").all():
        raise ValueError("Frozen augmented area IDs must use the 'augmented-<CBSA>' format.")

    count_curation_path = study_inputs["annual_count_curation"]
    scope_path = study_inputs["coc_year_scopes"]
    legacy_path = study_inputs["legacy_pair_decisions"]
    targeted_reviews_path = study_inputs["targeted_reviews"]
    for path in (count_curation_path, scope_path, legacy_path, targeted_reviews_path):
        if not path.is_file():
            raise FileNotFoundError(
                f"Missing source-controlled augmented MSA curation input {path}."
            )
    count_curation = json.loads(count_curation_path.read_text())
    curation = pd.DataFrame(count_curation.get("pairs", []))
    endpoint_curation = pd.DataFrame(count_curation.get("endpoints", []))
    targeted_reviews = json.loads(targeted_reviews_path.read_text())
    inherited_endpoints = inherit_matching_legacy_endpoint_overrides(
        roster,
        roster_bundle["memberships"],
        targeted_reviews,
    )
    if not inherited_endpoints.empty:
        endpoint_curation = pd.concat(
            [endpoint_curation, inherited_endpoints], ignore_index=True, sort=False
        )
    coc_year_scopes = pd.read_csv(scope_path, dtype={"coc_id": "string"})
    legacy_pair_decisions = pd.read_csv(
        legacy_path, dtype={"msa_id": "string", "frozen_coc_ids": "string"}
    )
    archive_path = Path(archive_comparisons)
    if not archive_path.is_file():
        raise FileNotFoundError(
            f"Missing corrected annual CoC boundary comparisons {archive_path}; "
            "provide the pinned corrected archive path to keep boundary review auditable."
        )
    archive = pd.read_csv(archive_path)
    geometry_hash_path = roster_path / GEOMETRY_HASH_EQUIVALENCE_FILENAME
    if not geometry_hash_path.is_file():
        raise FileNotFoundError(
            f"Missing pinned B2024/B2025 geometry hash artifact {geometry_hash_path}. "
            "Rebuild the roster bundle before screening 2024–25 pairs."
        )
    hash_witness_path = study_inputs["geometry_hash_equivalence_witness"]
    if not hash_witness_path.is_file():
        raise FileNotFoundError(
            f"Missing source-controlled 2024–25 geometry hash witness {hash_witness_path}."
        )
    archive = merge_2024_2025_hash_witness(
        archive,
        pd.read_csv(hash_witness_path),
        pd.read_parquet(geometry_hash_path),
        roster_bundle["memberships"],
    )
    pit, hic = load_augmented_msa_count_sources(root)
    endpoints, endpoint_audit = build_augmented_msa_endpoints(
        roster,
        roster_bundle["memberships"],
        pit,
        hic,
        coc_year_scopes=coc_year_scopes,
        endpoint_curation=endpoint_curation,
        merger_predecessors=load_augmented_msa_merger_predecessors(merger_input_root),
    )
    pair_ledger = build_augmented_msa_pair_ledger(
        endpoints,
        roster_bundle["memberships"],
        pair_curation=curation,
        archive_comparisons=archive,
        legacy_pair_decisions=legacy_pair_decisions,
    )
    paired_areas = set(pair_ledger["area_id"].astype(str))
    memberless_areas = area_keys.loc[~area_keys["area_id"].isin(paired_areas)]
    if not memberless_areas.empty:
        memberless_pairs = pd.DataFrame(
            [
                {
                    "area_id": row.area_id,
                    "anchor_cbsa": row.anchor_cbsa,
                    "first_year": year,
                    "last_year": year + 1,
                    "roster_version": AUGMENTED_ROSTER_VERSION,
                    "disposition": "unavailable",
                    "pit_disposition": "unavailable",
                    "sheltered_disposition": "unavailable",
                    "reason": "The frozen roster anchor has no selected CoC memberships.",
                    "sheltered_reason": (
                        "The frozen roster anchor has no selected CoC memberships."
                    ),
                    "evidence": "",
                    "flags": "no_selected_memberships",
                    "sheltered_flags": "no_selected_memberships",
                    "pit_complete": False,
                    "sheltered_complete": False,
                    "hic_complete": False,
                    "archive_review_threshold_met": False,
                    "evidence_based_pair_resolution": False,
                }
                for row in memberless_areas.itertuples(index=False)
                for year in range(2010, 2025)
            ]
        )
        pair_ledger = pd.concat([pair_ledger, memberless_pairs], ignore_index=True, sort=False)

    hic_supplement, hic_workbook_sha256 = load_hud_hic_supplement(root / HIC_WORKBOOK)
    endpoint_audit = build_augmented_msa_endpoint_audit(
        endpoint_audit, hic_supplement, hic_workbook_sha256
    )
    biennial_curation_path = study_inputs["biennial_count_curation"]
    biennial_curation = read_augmented_msa_biennial_curation(biennial_curation_path)
    biennial_pair_ledger = build_augmented_msa_biennial_pair_ledger(
        endpoints,
        endpoint_audit,
        biennial_curation,
        archive_comparisons=archive,
        gaps_path=biennial_gaps_path,
    )
    biennial_pair_ledger["max_flag_level"] = biennial_pair_ledger["flags"].map(max_flag_level)
    area_audit = build_augmented_msa_area_audit(endpoint_audit)
    pair_audit = build_augmented_msa_pair_audit(endpoint_audit, pair_ledger, area_audit)
    pair_ledger = pair_ledger.merge(
        pair_audit,
        on=["area_id", "first_year", "last_year"],
        how="left",
        validate="one_to_one",
    )

    pandemic_pairs = pair_ledger["first_year"].eq(2022) | pair_ledger["last_year"].eq(2022)
    pair_ledger.loc[pandemic_pairs, "flags"] = pair_ledger.loc[
        pandemic_pairs, "flags"
    ].map(lambda value: _append_flag(value, "pandemic_2022_endpoint"))
    pair_ledger.loc[pandemic_pairs, "sheltered_flags"] = pair_ledger.loc[
        pandemic_pairs, "sheltered_flags"
    ].map(lambda value: _append_flag(value, "pandemic_2022_endpoint"))
    sheltered_curation_path = study_inputs["sheltered_count_curation"]
    pair_ledger = apply_sheltered_screen(
        pair_ledger, endpoints, read_sheltered_curation(sheltered_curation_path)
    )
    pair_ledger["max_flag_level"] = pair_ledger["flags"].map(max_flag_level)
    pair_ledger["sheltered_max_flag_level"] = pair_ledger["sheltered_flags"].map(
        max_flag_level
    )

    for name, frame in controls.items():
        source_path = controls_path / CONTROL_FILES[name]
        input_provenance = read_provenance(source_path)
        if (
            input_provenance is None
            or input_provenance.geo_type != "augmented_msa"
            or input_provenance.definition_version != AUGMENTED_ROSTER_VERSION
        ):
            raise ValueError(
                f"Control {name} provenance does not identify augmented_msa / "
                f"{AUGMENTED_ROSTER_VERSION}; rebuild it from the pinned roster."
            )
        if name in {"population", "unemployment", "zori"}:
            declared_crosswalk_hash = input_provenance.extra.get("input_sha256", {}).get(
                "county_crosswalk"
            )
            if declared_crosswalk_hash != roster_crosswalk_sha256:
                raise ValueError(
                    f"Control {name} was built from a different county crosswalk than "
                    f"{roster_crosswalk_path}; rebuild controls from this dated roster."
                )
        if "roster_version" not in frame:
            frame["roster_version"] = input_provenance.definition_version
        _assert_roster_version(frame, f"control {name}")
    support = controls["control_support"].copy()
    if "roster_version" not in support:
        support["roster_version"] = AUGMENTED_ROSTER_VERSION
    population = controls["population"]
    unemployment = controls["unemployment"]
    zori = controls["zori"]
    _assert_unique(population, ["area_id", "year"], "population controls")
    _assert_unique(unemployment, ["area_id", "year", "period"], "unemployment controls")
    _assert_unique(zori, ["area_id", "year"], "ZORI controls")
    expected_areas = set(area_keys["area_id"])
    for name, frame in controls.items():
        unexpected = set(frame["area_id"].astype(str)) - expected_areas
        if unexpected:
            raise ValueError(
                f"Control {name} has area IDs outside the pinned roster: {sorted(unexpected)}."
            )

    year_grid = pd.DataFrame({"year": COUNT_YEARS, "_grid_key": 1})
    panel = roster.assign(_grid_key=1).merge(year_grid, on="_grid_key").drop(columns="_grid_key")
    panel = panel.merge(
        endpoints,
        on=["area_id", "anchor_cbsa", "roster_version", "year"],
        how="left",
        validate="one_to_one",
    )
    panel = panel.merge(
        area_audit,
        on=["area_id", "year"],
        how="left",
        validate="one_to_one",
    )
    panel = panel.merge(
        roster_bundle["coverage"],
        on=["area_id", "anchor_cbsa", "roster_version"],
        how="left",
        suffixes=("", "_coverage"),
        validate="many_to_one",
    )
    panel = panel.merge(
        population,
        on=["area_id", "year", "roster_version"],
        how="left",
        suffixes=("", "_population"),
        validate="one_to_one",
    )
    # Each matched period has its own county support, including at the shared 2025 endpoint.
    control_keys = ["area_id", "year", "roster_version"]
    for period in PANEL_UNEMPLOYMENT_PERIODS:
        period_rows = unemployment.loc[unemployment["period"].eq(period)]
        period_rows = period_rows.rename(
            columns={
                column: f"{column}_{period.lower()}"
                for column in period_rows.columns
                if column not in control_keys
            }
        )
        panel = panel.merge(period_rows, on=control_keys, how="left", validate="one_to_one")
    panel = panel.merge(
        zori,
        on=["area_id", "year", "roster_version"],
        how="left",
        suffixes=("", "_zori"),
        validate="one_to_one",
    )
    support_records = []
    for area_id, group in support.groupby("area_id", sort=True):
        record: dict[str, object] = {
            "area_id": str(area_id),
            "roster_version": AUGMENTED_ROSTER_VERSION,
            "control_support_county_count": int(group["county_fips"].nunique())
            if "county_fips" in group
            else len(group),
        }
        for column in ("control_support_status", "allocation_status", "allocation_method"):
            if column in group:
                values = sorted(group[column].dropna().astype(str).unique())
                record[column] = "|".join(values) if values else pd.NA
        if "allocation_is_estimate" in group:
            record["allocation_is_estimate"] = bool(
                group["allocation_is_estimate"].fillna(False).astype(bool).any()
            )
        for column in (
            "county_count",
            "supported_county_count",
            "missing_county_count",
            "resident_population_in_area",
        ):
            if column in group and pd.api.types.is_numeric_dtype(group[column]):
                record[f"control_{column}"] = group[column].sum(min_count=1)
        support_records.append(record)
    support_summary = pd.DataFrame(support_records)
    _assert_unique(support_summary, ["area_id", "roster_version"], "control support summary")
    panel = panel.merge(
        support_summary,
        on=["area_id", "roster_version"],
        how="left",
        suffixes=("", "_control_support"),
        validate="many_to_one",
    )
    member_areas = set(roster_bundle["memberships"]["area_id"].astype(str))
    no_member_rows = panel["area_id"].astype(str).isin(expected_areas - member_areas)
    panel.loc[no_member_rows, "pit_status"] = "no_selected_memberships"
    panel.loc[no_member_rows, "hic_status"] = "no_selected_memberships"
    panel.loc[no_member_rows, "pit_scope_usable"] = False
    panel.loc[no_member_rows, "hic_scope_usable"] = False
    panel.loc[no_member_rows, "flags"] = "no_selected_memberships"
    panel.loc[panel["control_support_county_count"].isna(), "control_support_status"] = (
        "no_control_support"
    )
    if "area_name" not in panel:
        panel["area_name"] = panel.get("name", pd.NA)
    panel["geo_id"] = panel["area_id"].astype(str)
    panel["geo_type"] = "augmented_msa"
    panel["definition_version_used"] = AUGMENTED_ROSTER_VERSION
    _assert_unique(panel, ["area_id", "year"], "augmented MSA panel")
    validate_augmented_msa_panel_frame(
        panel,
        area_ids=sorted(expected_areas),
        years=list(COUNT_YEARS),
        label="built augmented MSA panel",
    )

    pit_pairs = pair_ledger.copy()
    pit_pairs["disposition"] = pit_pairs["pit_disposition"]
    input_paths = [
        *(roster_path / filename for filename in ROSTER_FILES.values()),
        roster_crosswalk_path,
        *(controls_path / filename for filename in CONTROL_FILES.values()),
        root / PIT_2024_SOURCE,
        root / PIT_2025_SOURCE,
        root / HIC_WORKBOOK,
        *(root / HIC_SOURCE_PATTERN.format(year=year) for year in COUNT_YEARS),
        count_curation_path,
        biennial_curation_path,
        sheltered_curation_path,
        biennial_gaps_path,
        scope_path,
        legacy_path,
        targeted_reviews_path,
        merger_registry_path,
        archive_path,
        geometry_hash_path,
        hash_witness_path,
    ]
    provenance = ProvenanceBlock(
        geo_type="augmented_msa",
        definition_version=AUGMENTED_ROSTER_VERSION,
        extra={
            "roster_version": AUGMENTED_ROSTER_VERSION,
            "source": "augmented_msa_v1",
            "consumed_inputs": [
                {"path": str(path), "sha256": _sha256(path)}
                for path in sorted(input_paths)
                if path.is_file()
            ],
        },
    )
    destination.mkdir(parents=True, exist_ok=False)
    outputs = {
        "panel": destination / PANEL_FILENAME,
        "pair_ledger": destination / PAIR_LEDGER_FILENAME,
        "pit_pair_ledger": destination / PIT_PAIR_LEDGER_FILENAME,
        "endpoint_audit": destination / ENDPOINT_AUDIT_FILENAME,
        "biennial_pair_ledger": destination / BIENNIAL_PAIR_LEDGER_FILENAME,
    }
    for key, frame in (
        ("panel", panel),
        ("pair_ledger", pair_ledger),
        ("pit_pair_ledger", pit_pairs),
        ("endpoint_audit", endpoint_audit),
        ("biennial_pair_ledger", biennial_pair_ledger),
    ):
        artifact_provenance = ProvenanceBlock(
            geo_type=provenance.geo_type,
            definition_version=provenance.definition_version,
            extra={**provenance.extra, "artifact": key},
        )
        write_parquet_with_provenance(
            _normalize_parquet_objects(frame), outputs[key], artifact_provenance
        )
    return outputs
