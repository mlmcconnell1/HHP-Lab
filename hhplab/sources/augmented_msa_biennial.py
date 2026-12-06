"""Two-year PIT/HIC pair ledger for areas with biennial unsheltered counts.

This ledger is deliberately separate from the annual pair ledger. It compares
two observed endpoints two years apart and screens the intervening scope year.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from hhplab.geographies.msa.augmented import AUGMENTED_ROSTER_VERSION
from hhplab.sources.augmented_msa_counts import MASKED_YEARS, _text

BIENNIAL_PAIR_LEDGER_FILENAME = "augmented_msa_biennial_pair_ledger_v1.parquet"
BIENNIAL_GAPS_PATH = (
    Path(__file__).resolve().parents[2]
    / "recipes/site-inputs/augmented-msa/unsheltered-count-gaps.csv"
)
BIENNIAL_PAIR_COLUMNS = (
    "area_id", "anchor_cbsa", "first_year", "last_year", "roster_version",
    "disposition", "pit_disposition", "reason", "evidence", "flags",
    "pit_complete", "hic_complete", "archive_review_threshold_met",
    "evidence_based_pair_resolution", "first_year_pit_sheltered_exclusion",
    "first_year_shelter_beds_exclusion", "middle_year",
)
PATTERN_VOCABULARY = {
    "odd-years-only": "odd_years",
    "even-years-only": "even_years",
    (
        "even-years-missing / mostly odd-year observed; 2025 no observed unsheltered count"
    ): "odd_years",
    "even-years-missing / mostly odd-year observed": "odd_years",
    "alternating / biennial": "alternating",
    "irregular": "irregular",
    "irregular-or-sparse-missing-years": "irregular",
    "isolated_recent_gap": "irregular",
}
MASK_REASON = "2021 is masked; a biennial comparison cannot bridge the masked year."
LOCAL_METHOD_PENDING_FLAG = "local_method_evidence_pending"
LOCAL_METHOD_PENDING_REASON = "screens pass; awaiting local count-method review"


def normalize_count_pattern(value: object) -> str:
    """Normalize the source's inconsistent pattern labels to a small vocabulary."""
    label = "" if value is None or pd.isna(value) else " ".join(str(value).split())
    for source, normalized in PATTERN_VOCABULARY.items():
        if label == source:
            return normalized
    if "odd-year" in label or "odd-years" in label:
        return "odd_years"
    if "even-year" in label or "even-years" in label:
        return "even_years"
    if "biennial" in label or "alternating" in label:
        return "alternating"
    return "irregular"


def _read_gap_list() -> pd.DataFrame:
    gaps = pd.read_csv(BIENNIAL_GAPS_PATH, dtype={"area_id": str, "coc_id": str})
    required = {"area_id", "coc_id", "pattern"}
    absent = required - set(gaps.columns)
    if absent:
        raise ValueError(f"Biennial gap list is missing columns: {sorted(absent)}.")
    gaps["normalized_pattern"] = gaps["pattern"].map(normalize_count_pattern)
    return gaps


def _usable(row: pd.Series | None, key: str) -> bool:
    return row is not None and bool(row.get(key, True))


def _read_archive_comparisons() -> pd.DataFrame:
    """Read the same corrected annual archive used by the annual ledger build."""
    # The panel build already reads this file for the annual ledger. A shared
    # loader is not currently exposed, so import its configured path lazily.
    from hhplab.sources.augmented_msa_panel import DEFAULT_ARCHIVE_COMPARISONS

    archive_path = Path(DEFAULT_ARCHIVE_COMPARISONS)
    if not archive_path.is_file():
        raise FileNotFoundError(
            f"Missing corrected annual CoC boundary comparisons {archive_path}; "
            "provide the pinned corrected archive path to screen biennial spans."
        )
    return pd.read_csv(archive_path)


def _boundary_archive_stable(
    archive: pd.DataFrame,
    coc_ids: list[str],
    steps: tuple[tuple[int, int], tuple[int, int]],
) -> bool:
    """Pass when archive rows exist and no member step meets the review threshold."""
    required = {"coc_id", "old_year", "new_year", "review_ge_1pct_and_1km2"}
    if not required.issubset(archive.columns):
        return False
    for coc_id in coc_ids:
        for old_year, new_year in steps:
            step_rows = archive.loc[
                archive["coc_id"].astype(str).eq(coc_id)
                & archive["old_year"].eq(old_year)
                & archive["new_year"].eq(new_year)
            ]
            if step_rows.empty:
                return False
            reviews = step_rows["review_ge_1pct_and_1km2"]
            flagged = reviews.map(
                lambda value: (
                    value is True
                    or str(value).strip().lower() in {"true", "1", "yes"}
                )
                if not pd.isna(value)
                else False
            )
            if flagged.any():
                return False
    return True


def _middle_missing_members(
    endpoint_audit: pd.DataFrame, area_id: str, members: list[str], year: int
) -> set[str]:
    """Return members without an observed unsheltered count in the middle year."""
    if not {"area_id", "coc_id", "year", "pit_unsheltered"}.issubset(
        endpoint_audit.columns
    ):
        return set()
    rows = endpoint_audit.loc[
        endpoint_audit["area_id"].astype(str).eq(area_id)
        & endpoint_audit["coc_id"].astype(str).isin(members)
        & endpoint_audit["year"].eq(year)
    ]
    observed = {
        str(row.coc_id)
        for row in rows.itertuples(index=False)
        if pd.notna(row.pit_unsheltered)
        and getattr(row, "pit_status", "observed") == "observed"
    }
    return set(members) - observed


def _scope_stable_with_missing_middle_pit(
    endpoint_audit: pd.DataFrame,
    area_id: str,
    members: list[str],
    years: tuple[int, int, int],
) -> bool:
    """Compare HIC scope throughout and PIT scope where PIT is observed.

    A missing middle-year PIT value can alter that year's PIT source signature.
    In that case only the middle PIT source set and operation are excluded;
    endpoint PIT scope and all three HIC scopes must still match.
    """
    required = {
        "area_id", "coc_id", "year", "pit_unsheltered", "pit_source_coc_ids",
        "pit_count_operation", "hic_source_coc_ids", "hic_count_operation",
    }
    if not required.issubset(endpoint_audit.columns):
        return False
    selected = endpoint_audit.loc[
        endpoint_audit["area_id"].astype(str).eq(area_id)
        & endpoint_audit["coc_id"].astype(str).isin(members)
        & endpoint_audit["year"].isin(years)
    ]
    for coc_id in members:
        coc_rows = selected.loc[selected["coc_id"].astype(str).eq(coc_id)]
        by_year = {int(row.year): row for row in coc_rows.itertuples(index=False)}
        if set(by_year) != set(years):
            return False
        hic_signatures = {
            (str(by_year[year].hic_source_coc_ids), str(by_year[year].hic_count_operation))
            for year in years
        }
        if len(hic_signatures) != 1:
            return False
        pit_years = (years[0], years[2])
        middle = by_year[years[1]]
        if pd.notna(middle.pit_unsheltered) and getattr(
            middle, "pit_status", "observed"
        ) == "observed":
            pit_years = years
        pit_signatures = {
            (str(by_year[year].pit_source_coc_ids), str(by_year[year].pit_count_operation))
            for year in pit_years
        }
        if len(pit_signatures) != 1:
            return False
    return True


def build_augmented_msa_biennial_pair_ledger(
    endpoints: pd.DataFrame,
    endpoint_audit: pd.DataFrame,
    curation: pd.DataFrame | None = None,
    *,
    archive_comparisons: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Build a separate biennial ledger with the annual ledger's decision fields.

    The gap list determines eligible areas, while member audit observations
    restrict spans to those with at least one missing middle-year PIT count.
    A missing middle PIT may explain a middle-year PIT signature artifact, but
    endpoint PIT scope, all HIC scope, and both annual boundary steps remain
    screened against corrected annual archive comparisons.
    Uncurated spans passing the mechanical screens remain held for local review.
    """
    required = {"area_id", "anchor_cbsa", "year", "pit_status", "hic_status"}
    absent = required - set(endpoints.columns)
    if absent:
        raise ValueError(f"endpoints is missing required columns: {sorted(absent)}.")
    if endpoints.duplicated(["area_id", "year"]).any():
        raise ValueError("endpoints must contain one row per area_id and year.")
    gaps = _read_gap_list()
    archive = (
        archive_comparisons.copy()
        if archive_comparisons is not None
        else _read_archive_comparisons()
    )
    areas = sorted(gaps["area_id"].astype(str).unique())
    curated = curation.copy() if curation is not None else pd.DataFrame()
    lookup = {}
    if not curated.empty:
        needed = {"area_id", "first_year", "last_year", "disposition", "reason", "evidence"}
        if not needed.issubset(curated.columns):
            raise ValueError(f"curation requires columns: {sorted(needed)}.")
        lookup = {
            (str(row.area_id), int(row.first_year), int(row.last_year)): row._asdict()
            for row in curated.itertuples(index=False)
        }
    endpoint_lookup = endpoints.copy()
    endpoint_lookup["area_id"] = endpoint_lookup["area_id"].astype(str)
    endpoint_lookup = endpoint_lookup.set_index(["area_id", "year"], drop=False)
    rows: list[dict] = []
    for area_id in areas:
        has_area = area_id in endpoint_lookup.index.get_level_values(0)
        area_endpoints = endpoint_lookup.loc[area_id] if has_area else pd.DataFrame()
        if area_endpoints.empty:
            continue
        anchor = str(area_endpoints["anchor_cbsa"].iloc[0])
        if {"area_id", "coc_id"}.issubset(endpoint_audit.columns):
            members = sorted(
                endpoint_audit.loc[
                    endpoint_audit["area_id"].astype(str).eq(area_id), "coc_id"
                ].astype(str).unique()
            )
        else:
            members = sorted(
                gaps.loc[gaps["area_id"].astype(str).eq(area_id), "coc_id"]
                .astype(str)
                .unique()
            )
        available_years = sorted(
            set(int(year) for year in area_endpoints.index.get_level_values("year"))
        )
        for first_year in range(2010, 2024):
            last_year = first_year + 2
            middle_year = first_year + 1
            if first_year not in available_years or last_year not in available_years:
                continue
            # Emit only supported parity patterns or observed endpoint pairs.
            first = endpoint_lookup.loc[(area_id, first_year)]
            has_middle = (area_id, middle_year) in endpoint_lookup.index
            middle = endpoint_lookup.loc[(area_id, middle_year)] if has_middle else None
            last = endpoint_lookup.loc[(area_id, last_year)]
            missing_middle_members = _middle_missing_members(
                endpoint_audit, area_id, members, middle_year
            )
            if not missing_middle_members:
                continue
            masked_span = any(
                year in MASKED_YEARS for year in (first_year, middle_year, last_year)
            )
            if masked_span:
                row = {"area_id": area_id, "anchor_cbsa": anchor, "first_year": first_year,
                       "last_year": last_year, "roster_version": AUGMENTED_ROSTER_VERSION,
                       "disposition": "unavailable", "pit_disposition": "unavailable",
                       "reason": MASK_REASON, "evidence": "", "flags": "masked_2021",
                       "pit_complete": False, "hic_complete": False,
                       "archive_review_threshold_met": False,
                       "evidence_based_pair_resolution": False,
                       "first_year_pit_sheltered_exclusion": pd.NA,
                       "first_year_shelter_beds_exclusion": pd.NA, "middle_year": middle_year}
                rows.append(row)
                continue
            pit_complete = first["pit_status"] == "observed" and last["pit_status"] == "observed"
            hic_complete = first["hic_status"] == "observed" and last["hic_status"] == "observed"
            custom = lookup.get((area_id, first_year, last_year), {})
            scope_rows = [first, middle, last]
            # Compare the recorded source sets and operations directly. The
            # general scope_reviewed marker is always false for this historical
            # extract and does not distinguish count-method evidence, which is
            # handled by local_method_evidence_pending below.
            stable_signature = _scope_stable_with_missing_middle_pit(
                endpoint_audit,
                area_id,
                members,
                (first_year, middle_year, last_year),
            )
            usable = (
                all(
                    _usable(row, f"{source}_scope_usable")
                    for row in (first, last)
                    for source in ("pit", "hic")
                )
                and _usable(middle, "hic_scope_usable")
            )
            boundary_stable = _boundary_archive_stable(
                archive,
                members,
                ((first_year, middle_year), (middle_year, last_year)),
            )
            cited = bool(_text(custom.get("evidence"))) and bool(_text(custom.get("disposition")))
            if custom:
                disp = str(custom.get("disposition", "held"))
                pit_disp = str(custom.get("pit_disposition", disp))
                reason = str(custom.get("reason", "Curated biennial pair decision."))
                evidence = str(custom.get("evidence", ""))
                flags = str(custom.get("flags", ""))
                if disp == "accepted" and not hic_complete:
                    disp = "unavailable"
                    reason = (
                        "Curated decision cannot restore missing observed year-round "
                        "HIC endpoints."
                    )
                if pit_disp == "accepted" and not pit_complete:
                    pit_disp = "unavailable"
            elif not pit_complete or not hic_complete:
                disp = "unavailable"
                pit_disp = "unavailable" if not pit_complete else "accepted"
                reason = (
                    "One or both endpoints lack observed PIT or year-round HIC values "
                    "for every selected CoC."
                )
                evidence, flags = "", ""
            elif not usable:
                disp = "held"
                pit_disp = "held"
                reason = (
                    "A contributing source scope is unresolved, unsupported, "
                    "or incompatible."
                )
                evidence = "recipes/site-inputs/shelter-capacity-curation/coc-year-scopes.csv"
                flags = "unresolved_source_scope"
            elif not stable_signature:
                disp = "held"
                pit_disp = "held"
                reason = (
                    "Reviewed source scope signatures do not match across both "
                    "endpoints and the middle year."
                )
                evidence = "recipes/site-inputs/shelter-capacity-curation/coc-year-scopes.csv"
                flags = "middle_year_scope_change"
            elif not boundary_stable:
                disp = "held"
                pit_disp = "held"
                reason = (
                    "A member annual archive step is missing or meets the material "
                    "geometry review threshold."
                )
                evidence = (
                    "historical-site-selection/full-period-boundary-curation-20261027/"
                    "corrected/annual-comparisons.csv"
                )
                flags = "middle_year_boundary_review_required"
            else:
                disp = pit_disp = "held"
                reason = LOCAL_METHOD_PENDING_REASON
                evidence = "|".join(
                    _text(row.get("scope_evidence"))
                    for row in scope_rows
                    if _text(row.get("scope_evidence"))
                )
                flags = LOCAL_METHOD_PENDING_FLAG
            endpoint_flags = sorted(
                {
                    flag
                    for row in (first, last)
                    for flag in _text(row.get("flags", "")).split("|")
                    if flag
                }
            )
            combined_flags = "|".join(value for value in (flags, "|".join(endpoint_flags)) if value)
            rows.append({
                "area_id": area_id, "anchor_cbsa": anchor, "first_year": first_year,
                "last_year": last_year, "roster_version": AUGMENTED_ROSTER_VERSION,
                "disposition": disp, "pit_disposition": pit_disp, "reason": reason,
                "evidence": evidence, "flags": combined_flags,
                "pit_complete": bool(pit_complete), "hic_complete": bool(hic_complete),
                "archive_review_threshold_met": False,
                "evidence_based_pair_resolution": bool(cited),
                "first_year_pit_sheltered_exclusion": custom.get(
                    "first_year_pit_sheltered_exclusion", pd.NA
                ),
                "first_year_shelter_beds_exclusion": custom.get(
                    "first_year_shelter_beds_exclusion", pd.NA
                ),
                "middle_year": middle_year,
            })
    ledger = pd.DataFrame(rows, columns=BIENNIAL_PAIR_COLUMNS)
    for field in ("first_year_pit_sheltered_exclusion", "first_year_shelter_beds_exclusion"):
        ledger[field] = pd.array(ledger[field], dtype="Int64")
    return ledger


def read_augmented_msa_biennial_curation(path: Path | str) -> pd.DataFrame:
    """Read the separate biennial pair decisions JSON."""
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    return pd.DataFrame(payload.get("pairs", []))
