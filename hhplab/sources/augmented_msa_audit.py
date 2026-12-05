"""Informational audits for augmented MSA PIT and HIC endpoint ledgers."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pandas as pd

OCCUPANCY_RATIO_THRESHOLD = 1.3
AUDIT_YEARS = tuple(range(2010, 2026))
MASKED_YEARS = frozenset({2021})
HIC_WORKBOOK = Path("data/raw/hic/2025/2007-2025-HIC-Counts-by-CoC.xlsx")
HIC_WORKBOOK_COC_ID_ALIASES = {(2016, "MO-604A"): "MO-604"}
HIC_WORKBOOK_ZERO_MARKERS = frozenset({"", ".", "-", "—"})

# The 2025 sheet has its header on row 1; all prior sheets use row 2.
HIC_WORKBOOK_COLUMNS = {
    year: {
        "header": 0 if year == 2025 else 1,
        "coc_id": "CoC Number" if year >= 2013 else "CoC",
        "seasonal": (
            "Total Seasonal Beds (ES)" if year >= 2014 else "Total Seasonal ES Beds"
        ),
        "overflow": (
            "Total Overflow Beds (ES)"
            if year >= 2014
            else "Total Overflow/Voucher ES Beds"
            if year == 2010
            else "Total Overflow ES Beds"
        ),
    }
    for year in AUDIT_YEARS
}

ENDPOINT_AUDIT_ADDED_COLUMNS = [
    "seasonal_es_beds",
    "overflow_es_beds",
    "all_columns_shelter_beds",
    "all_columns_source",
    "all_columns_missing_reason",
    "all_columns_rejected_curated_value",
    "all_columns_source_sha256",
    "sheltered_pit_year_round_beds_ratio",
    "sheltered_pit_exceeds_year_round_beds",
    "repeated_unsheltered_count",
    "repeated_year_round_beds",
    "endpoint_audit_flags",
]
AREA_AUDIT_COLUMNS = [
    "area_id", "year", "all_columns_shelter_beds", "all_columns_missing_reason",
    "sheltered_pit_year_round_beds_ratio", "sheltered_pit_exceeds_year_round_beds",
    "repeated_unsheltered_count", "repeated_year_round_beds", "audit_flags",
]
PAIR_AUDIT_COLUMNS = [
    "area_id", "first_year", "last_year", "first_all_columns_shelter_beds",
    "last_all_columns_shelter_beds", "hic_source_set_change", "pit_source_set_change",
    "audit_flags",
]


def load_hud_hic_supplement(workbook_path: Path | str) -> tuple[pd.DataFrame, str]:
    """Read seasonal and overflow ES counts from the 2010–2025 HUD workbook once."""
    path = Path(workbook_path)
    if not path.is_file():
        raise FileNotFoundError(f"Missing HUD HIC workbook {path}.")
    excel = pd.ExcelFile(path)
    pieces = []
    for year, columns in HIC_WORKBOOK_COLUMNS.items():
        if str(year) not in excel.sheet_names:
            raise ValueError(f"HUD HIC workbook is missing required {year} sheet.")
        required = [columns["coc_id"], columns["seasonal"], columns["overflow"]]
        header = columns["header"]
        # pandas parses the one sheet but materializes only the three required columns.
        frame = pd.read_excel(
            excel,
            sheet_name=str(year),
            header=header,
            usecols=required,
        )
        missing = set(required) - set(frame.columns)
        if missing:
            raise ValueError(
                f"HUD HIC workbook {year} sheet is missing columns {sorted(missing)}."
            )
        frame = frame.rename(
            columns={
                columns["coc_id"]: "coc_id",
                columns["seasonal"]: "seasonal_es_beds",
                columns["overflow"]: "overflow_es_beds",
            }
        )
        frame["coc_id"] = frame["coc_id"].astype("string").str.strip().str.upper()
        frame["coc_id"] = frame["coc_id"].map(
            lambda value, source_year=year: HIC_WORKBOOK_COC_ID_ALIASES.get(
                (source_year, value), value
            )
        )
        invalid_coc_label = ~frame["coc_id"].str.fullmatch(r"[A-Z]{2}-[0-9]{3}[A-Z]?", na=False)
        for measure in ("seasonal_es_beds", "overflow_es_beds"):
            raw = frame[measure]
            raw_text = raw.astype("string").str.strip()
            zero_or_blank = raw.isna() | raw_text.isin(HIC_WORKBOOK_ZERO_MARKERS)
            numeric = pd.to_numeric(raw.mask(zero_or_blank), errors="coerce")
            bad_values = ~zero_or_blank & numeric.isna()
            frame[measure] = numeric.fillna(0)
            frame["_hic_workbook_value_unparseable"] = (
                frame.get("_hic_workbook_value_unparseable", False) | bad_values
            )
        frame.loc[invalid_coc_label, "_hic_workbook_value_unparseable"] = False
        frame["year"] = year
        pieces.append(
            frame[
                [
                    "coc_id",
                    "year",
                    "seasonal_es_beds",
                    "overflow_es_beds",
                    "_hic_workbook_value_unparseable",
                ]
            ]
        )
    result = pd.concat(pieces, ignore_index=True)
    result = result.loc[
        result["coc_id"].str.fullmatch(r"[A-Z]{2}-[0-9]{3}[A-Z]?", na=False)
    ]
    if result.duplicated(["coc_id", "year"]).any():
        raise ValueError("HUD HIC workbook contains duplicate CoC/year rows.")
    return result, hashlib.sha256(path.read_bytes()).hexdigest()


def _split_source_ids(value: object) -> list[str]:
    if value is None or pd.isna(value):
        return []
    return [part.strip() for part in str(value).split("|") if part.strip()]


def _text(value: object) -> str:
    return "" if value is None or pd.isna(value) else str(value).strip()


def _flag_list(value: object) -> set[str]:
    return {part for part in _text(value).split("|") if part}


def _valid_number(value: object) -> bool:
    return pd.notna(value) and pd.notna(pd.to_numeric(value, errors="coerce"))


def build_augmented_msa_endpoint_audit(
    endpoint_audit: pd.DataFrame,
    hic_supplement: pd.DataFrame,
    workbook_sha256: str,
) -> pd.DataFrame:
    """Add bed, occupancy, and repeated-value audits to member-CoC endpoints.

    The input rows and primary PIT/HIC values are preserved. A reviewed
    all-columns sensitivity takes precedence unless its note labels it matched.
    """
    required = {
        "area_id", "coc_id", "year", "shelter_beds", "pit_sheltered",
        "pit_unsheltered", "hic_source_coc_ids", "pit_source_coc_ids",
        "hic_count_operation", "pit_count_operation", "hic_sensitivity_shelter_beds",
        "sensitivity_note", "pit_status", "hic_status",
    }
    absent = required - set(endpoint_audit.columns)
    if absent:
        raise ValueError(f"endpoint_audit is missing required columns {sorted(absent)}.")
    if hic_supplement.duplicated(["coc_id", "year"]).any():
        raise ValueError("hic_supplement must have unique coc_id/year rows.")
    lookup = hic_supplement.set_index(["coc_id", "year"])
    result = endpoint_audit.copy()
    seasonal_values = []
    overflow_values = []
    all_beds = []
    sources = []
    reasons = []
    rejected = []
    ratios = []
    occupancy = []
    for row in result.itertuples(index=False):
        year = int(row.year)
        ids = _split_source_ids(row.hic_source_coc_ids)
        supp_rows = [lookup.loc[(source, year)] for source in ids if (source, year) in lookup.index]
        complete = len(supp_rows) == len(ids) and bool(ids)
        parseable = complete and not any(
            bool(item.get("_hic_workbook_value_unparseable", False)) for item in supp_rows
        )
        seasonal = (
            sum(
                float(item["seasonal_es_beds"])
                if pd.notna(item["seasonal_es_beds"])
                else 0
                for item in supp_rows
            )
            if complete
            else pd.NA
        )
        overflow = (
            sum(
                float(item["overflow_es_beds"])
                if pd.notna(item["overflow_es_beds"])
                else 0
                for item in supp_rows
            )
            if complete
            else pd.NA
        )
        curated = row.hic_sensitivity_shelter_beds
        note = _text(row.sensitivity_note).lower()
        bad_curated = pd.notna(curated) and "matched" in note
        if pd.notna(curated) and not bad_curated:
            total = float(curated)
            source = "curated_review"
            reason = ""
        elif row.hic_status != "observed" or not _valid_number(row.shelter_beds):
            total = pd.NA
            source = ""
            reason = "year_round_beds_unavailable"
        elif not ids:
            total = pd.NA
            source = ""
            reason = "hic_source_coc_id_unavailable"
        elif not complete:
            total = pd.NA
            source = ""
            reason = "hic_workbook_row_missing"
        elif not parseable:
            total = pd.NA
            source = ""
            reason = "hic_workbook_measure_unparseable"
        elif complete and _valid_number(row.shelter_beds):
            total = float(row.shelter_beds) + float(seasonal) + float(overflow)
            source = "hud_workbook"
            reason = ""
        else:
            total = pd.NA
            source = ""
            reason = "hic_workbook_measure_unparseable"
        bed_value = row.shelter_beds
        ratio = (
            float(row.pit_sheltered) / float(bed_value)
            if (
                _valid_number(row.pit_sheltered)
                and _valid_number(bed_value)
                and float(bed_value) > 0
            )
            else pd.NA
        )
        ratios.append(ratio)
        occupancy.append(bool(pd.notna(ratio) and ratio > OCCUPANCY_RATIO_THRESHOLD))
        seasonal_values.append(seasonal)
        overflow_values.append(overflow)
        all_beds.append(total)
        sources.append(source)
        reasons.append(reason)
        rejected.append(curated if bad_curated else pd.NA)
    result["seasonal_es_beds"] = seasonal_values
    result["overflow_es_beds"] = overflow_values
    result["all_columns_shelter_beds"] = all_beds
    result["all_columns_source"] = sources
    result["all_columns_missing_reason"] = reasons
    result["all_columns_rejected_curated_value"] = rejected
    result["all_columns_source_sha256"] = workbook_sha256
    result["sheltered_pit_year_round_beds_ratio"] = ratios
    result["sheltered_pit_exceeds_year_round_beds"] = occupancy

    result["repeated_unsheltered_count"] = False
    result["repeated_year_round_beds"] = False
    ordered = result.sort_values(["area_id", "coc_id", "year"])
    for index, row in ordered.iterrows():
        year = int(row["year"])
        if year in MASKED_YEARS or year - 1 in MASKED_YEARS:
            continue
        previous = ordered.loc[
            ordered["area_id"].eq(row["area_id"])
            & ordered["coc_id"].eq(row["coc_id"])
            & pd.to_numeric(ordered["year"], errors="coerce").eq(year - 1)
        ]
        if previous.empty:
            continue
        old = previous.iloc[0]
        for measure, flag, status in (
            ("pit_unsheltered", "repeated_unsheltered_count", "pit_status"),
            ("shelter_beds", "repeated_year_round_beds", "hic_status"),
        ):
            left, right = old[measure], row[measure]
            observed = old[status] == "observed" and row[status] == "observed"
            if (
                observed
                and _valid_number(left)
                and float(left) != 0
                and float(left) == float(right)
            ):
                result.at[index, flag] = True

    result["endpoint_audit_flags"] = result.apply(
        lambda row: "|".join(
            flag for flag, active in (
                (
                    "sheltered_pit_exceeds_year_round_beds",
                    row["sheltered_pit_exceeds_year_round_beds"],
                ),
                ("repeated_unsheltered_count", row["repeated_unsheltered_count"]),
                ("repeated_year_round_beds", row["repeated_year_round_beds"]),
            ) if active
        ),
        axis=1,
    )
    return result


def build_augmented_msa_area_audit(endpoint_audit: pd.DataFrame) -> pd.DataFrame:
    """Return one area/year row with area totals and informational audit flags."""
    rows = []
    for (area_id, year), group in endpoint_audit.groupby(["area_id", "year"], sort=True):
        hic_complete = group["hic_status"].eq("observed").all()
        pit_complete = group["pit_status"].eq("observed").all()
        all_complete = group["all_columns_shelter_beds"].notna().all()
        missing_reasons = sorted(
            set(group.loc[group["all_columns_shelter_beds"].isna(), "all_columns_missing_reason"])
            - {""}
        )
        beds = group["all_columns_shelter_beds"].sum() if all_complete else pd.NA
        year_round = group["shelter_beds"].sum() if hic_complete else pd.NA
        sheltered = group["pit_sheltered"].sum() if pit_complete else pd.NA
        ratio = (
            float(sheltered) / float(year_round)
            if pd.notna(sheltered) and pd.notna(year_round) and float(year_round) > 0
            else pd.NA
        )
        rows.append({
            "area_id": area_id,
            "year": int(year),
            "all_columns_shelter_beds": beds,
            "all_columns_missing_reason": (
                "" if all_complete else "|".join(missing_reasons)
            ),
            "_area_unsheltered": (
                group["pit_unsheltered"].sum() if pit_complete else pd.NA
            ),
            "_area_year_round_beds": year_round,
            "sheltered_pit_year_round_beds_ratio": ratio,
            "sheltered_pit_exceeds_year_round_beds": bool(
                pd.notna(ratio) and ratio > OCCUPANCY_RATIO_THRESHOLD
            ),
            "repeated_unsheltered_count": False,
            "repeated_year_round_beds": False,
        })
    result = pd.DataFrame(rows)
    area_lookup = result.set_index(["area_id", "year"])
    for index, row in result.iterrows():
        year = int(row["year"])
        if year in MASKED_YEARS or year - 1 in MASKED_YEARS:
            continue
        previous_key = (row["area_id"], year - 1)
        if previous_key not in area_lookup.index:
            continue
        previous = area_lookup.loc[previous_key]
        for measure, flag in (
            ("_area_unsheltered", "repeated_unsheltered_count"),
            ("_area_year_round_beds", "repeated_year_round_beds"),
        ):
            current_value = row[measure]
            previous_value = previous[measure]
            if (
                pd.notna(current_value)
                and pd.notna(previous_value)
                and float(current_value) != 0
                and float(current_value) == float(previous_value)
            ):
                result.at[index, flag] = True
    result["audit_flags"] = result.apply(
        lambda row: "|".join(
            flag for flag in (
                "sheltered_pit_exceeds_year_round_beds"
                if row["sheltered_pit_exceeds_year_round_beds"]
                else "",
                "repeated_unsheltered_count" if row["repeated_unsheltered_count"] else "",
                "repeated_year_round_beds" if row["repeated_year_round_beds"] else "",
            ) if flag
        ), axis=1,
    )
    return result[AREA_AUDIT_COLUMNS]


def build_augmented_msa_pair_audit(
    endpoint_audit: pd.DataFrame,
    pair_ledger: pd.DataFrame,
    area_audit: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Return pair-level audit fields without changing pair decisions or counts."""
    areas = area_audit if area_audit is not None else build_augmented_msa_area_audit(endpoint_audit)
    endpoint_lookup = {
        (str(row.area_id), int(row.year)): row for row in areas.itertuples(index=False)
    }
    member_lookup = {
        (str(row.area_id), str(row.coc_id), int(row.year)): row
        for row in endpoint_audit.itertuples(index=False)
    }
    output = []
    for pair in pair_ledger.itertuples(index=False):
        area = str(pair.area_id)
        first_year, last_year = int(pair.first_year), int(pair.last_year)
        first_area = endpoint_lookup.get((area, first_year))
        last_area = endpoint_lookup.get((area, last_year))
        hic_change = False
        pit_change = False
        if pair.disposition == "accepted":
            members = endpoint_audit.loc[endpoint_audit["area_id"].astype(str).eq(area)]
            selected = members.loc[members["year"].isin([first_year, last_year])]
            for coc_id, group in selected.groupby("coc_id"):
                if set(group["year"].astype(int)) != {first_year, last_year}:
                    continue
                left = member_lookup[(area, str(coc_id), first_year)]
                right = member_lookup[(area, str(coc_id), last_year)]
                hic_change |= (
                    sorted(set(_split_source_ids(left.hic_source_coc_ids)))
                    != sorted(set(_split_source_ids(right.hic_source_coc_ids)))
                    or _text(left.hic_count_operation) != _text(right.hic_count_operation)
                )
                pit_change |= (
                    sorted(set(_split_source_ids(left.pit_source_coc_ids)))
                    != sorted(set(_split_source_ids(right.pit_source_coc_ids)))
                    or _text(left.pit_count_operation) != _text(right.pit_count_operation)
                )
        flags: set[str] = set()
        if first_area is not None:
            flags.update(_flag_list(first_area.audit_flags))
        if last_area is not None:
            flags.update(_flag_list(last_area.audit_flags))
        if hic_change:
            flags.add("hic_source_set_change")
        if pit_change:
            flags.add("pit_source_set_change")
        output.append({
            "area_id": area,
            "first_year": first_year,
            "last_year": last_year,
            "first_all_columns_shelter_beds": (
                first_area.all_columns_shelter_beds if first_area else pd.NA
            ),
            "last_all_columns_shelter_beds": (
                last_area.all_columns_shelter_beds if last_area else pd.NA
            ),
            "hic_source_set_change": bool(hic_change),
            "pit_source_set_change": bool(pit_change),
            "audit_flags": "|".join(sorted(flags)),
        })
    return pd.DataFrame(output, columns=PAIR_AUDIT_COLUMNS)
