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


def _boundary_stable(
    audit: pd.DataFrame, coc_ids: list[str], years: tuple[int, int, int]
) -> bool:
    """Require reviewed per-source boundary vintages to agree across the span."""
    if not {"coc_id", "year"}.issubset(audit.columns):
        return False
    rows = audit.loc[audit["coc_id"].astype(str).isin(coc_ids) & audit["year"].isin(years)]
    if rows.empty:
        return False
    boundary_columns = [
        column for column in ("pit_boundary_vintage", "hic_boundary_vintage")
        if column in rows.columns
    ]
    if not boundary_columns:
        return False
    for coc_id in coc_ids:
        coc_rows = rows.loc[rows["coc_id"].astype(str).eq(coc_id)]
        for year in years:
            year_rows = coc_rows.loc[coc_rows["year"].eq(year)]
            if len(year_rows) != 1:
                return False
        for column in boundary_columns:
            vals = coc_rows.loc[coc_rows["year"].isin(years), column].dropna().astype(str).unique()
            if len(vals) != 1:
                return False
    return True


def build_augmented_msa_biennial_pair_ledger(
    endpoints: pd.DataFrame,
    endpoint_audit: pd.DataFrame,
    curation: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Build a separate biennial ledger with the annual ledger's decision fields.

    The gap list determines eligible areas. Candidate spans cover every pair of
    years two years apart; missing observations make the span unavailable.
    HIC readiness remains independently reported. Curated rows use annual fields.
    """
    required = {"area_id", "anchor_cbsa", "year", "pit_status", "hic_status"}
    absent = required - set(endpoints.columns)
    if absent:
        raise ValueError(f"endpoints is missing required columns: {sorted(absent)}.")
    if endpoints.duplicated(["area_id", "year"]).any():
        raise ValueError("endpoints must contain one row per area_id and year.")
    gaps = _read_gap_list()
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
            scope_reviewed = all(
                row is not None and bool(row.get("scope_reviewed", False))
                for row in scope_rows
            )
            stable_signature = (
                scope_reviewed
                and len({row.get("scope_signature") for row in scope_rows}) == 1
            )
            usable = all(
                _usable(row, f"{source}_scope_usable")
                for row in (first, last)
                for source in ("pit", "hic")
            )
            boundary_stable = _boundary_stable(
                endpoint_audit, members, (first_year, middle_year, last_year)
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
                    "A contributing endpoint source scope is unresolved, unsupported, "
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
                    "Annual boundary evidence does not establish stable member "
                    "geometry across the two-year span and middle year."
                )
                evidence = (
                    "historical-site-selection/full-period-boundary-curation-20261027/"
                    "corrected/annual-comparisons.csv"
                )
                flags = "middle_year_boundary_review_required"
            else:
                disp = pit_disp = "accepted"
                reason = (
                    "Observed endpoints and reviewed, stable source scope and "
                    "boundary vintages support the two-year comparison."
                )
                evidence = "|".join(
                    _text(row.get("scope_evidence"))
                    for row in scope_rows
                    if _text(row.get("scope_evidence"))
                )
                flags = ""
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
