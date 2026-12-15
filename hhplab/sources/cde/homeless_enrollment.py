"""Normalization for California CDE homeless enrollment download files."""

from __future__ import annotations

import re
from pathlib import Path

import pandas as pd

from hhplab.sources.cde.homeless_enrollment_contract import (
    CA_CDE_HSE_DWELLING_COLUMNS,
    CA_CDE_HSE_FIRST_YEAR,
    CA_CDE_HSE_RAW_COUNT_COLUMNS,
)

RAW_REQUIRED_COLUMNS = (
    "Academic Year",
    "Aggregate Level",
    "County Code",
    "Charter School",
    "DASS",
    "Reporting Category",
    *CA_CDE_HSE_RAW_COUNT_COLUMNS.values(),
)
SUPPRESSION_MARKERS = frozenset({"*"})


def cde_hse_files(path: Path) -> list[Path]:
    """Select only the annual downloads, even in a mixed study directory."""
    candidates = path.iterdir() if path.is_dir() else [path]
    return sorted(
        item for item in candidates
        if item.is_file() and re.fullmatch(r"hse\d{4}\.txt", item.name, re.IGNORECASE)
    )


def read_cde_hse_file(path: Path) -> pd.DataFrame:
    """Read one official tab-separated file while preserving suppression marks."""
    try:
        rows = pd.read_csv(path, sep="\t", dtype=str, encoding="utf-8-sig")
    except UnicodeDecodeError:
        rows = pd.read_csv(path, sep="\t", dtype=str, encoding="cp1252")
    missing = sorted(set(RAW_REQUIRED_COLUMNS) - set(rows.columns))
    if missing:
        raise ValueError(
            f"CDE HSE file {path} is missing required columns {missing}. "
            "Download the Homeless Student Enrollment by Dwelling Type tab-delimited file."
        )
    return rows


def normalize_cde_hse_files(paths: list[Path]) -> pd.DataFrame:
    """Return county, school-year and reporting-category rows from HSE files.

    CDE county codes are alphabetic county order (1–58); California county FIPS
    codes follow the same order using odd three-digit county codes. ``year`` is
    the ending year of the academic year, while ``academic_year`` preserves the
    source vintage label.
    """
    if not paths:
        raise ValueError("No CDE HSE files found. Expected hseYYYY.txt files.")
    output: list[pd.DataFrame] = []
    for path in paths:
        rows = read_cde_hse_file(path)
        county = rows.loc[
            (rows["Aggregate Level"] == "C")
            & (rows["Charter School"].str.strip() == "All")
            & (rows["DASS"].str.strip() == "All")
        ].copy()
        if county.empty:
            raise ValueError(f"CDE HSE file {path} has no county total rows.")
        academic_years = county["Academic Year"].unique()
        if len(academic_years) != 1 or not re.fullmatch(r"\d{4}-\d{2}", str(academic_years[0])):
            raise ValueError(f"CDE HSE file {path} has invalid academic year labels.")
        first_year, ending_two_digit = academic_years[0].split("-")
        ending_year = int(first_year) + 1
        if ending_year < CA_CDE_HSE_FIRST_YEAR or ending_year % 100 != int(ending_two_digit):
            raise ValueError(f"Invalid CDE academic year {academic_years[0]} in {path.name}.")
        if path.stem[3:] != first_year[2:] + ending_two_digit:
            raise ValueError(
                f"CDE HSE file {path.name} does not match academic year {academic_years[0]}."
            )
        county_code_text = county["County Code"].astype("string").str.strip()
        if not county_code_text.str.fullmatch(r"\d+").all():
            raise ValueError(f"CDE HSE file {path} contains invalid county codes.")
        county_code = pd.to_numeric(county_code_text, errors="coerce")
        if county_code.isna().any() or not county_code.between(1, 58).all():
            raise ValueError(f"CDE HSE file {path} contains invalid county codes.")
        county["county_fips"] = county_code.astype(int).map(
            lambda value: f"06{2 * value - 1:03d}"
        )
        county["year"] = ending_year
        county["academic_year"] = academic_years[0]
        county["reporting_category"] = county["Reporting Category"].str.strip()
        if county["reporting_category"].isna().any() or county["reporting_category"].eq("").any():
            raise ValueError(f"CDE HSE file {path} has missing reporting categories.")
        for canonical, raw_column in CA_CDE_HSE_RAW_COUNT_COLUMNS.items():
            values = county[raw_column].astype("string").str.strip()
            county[f"{canonical}_suppressed"] = values.isin(SUPPRESSION_MARKERS)
            numeric_values = pd.to_numeric(
                values.mask(values.isin(SUPPRESSION_MARKERS)).str.replace(",", "", regex=False),
                errors="coerce",
            )
            invalid = numeric_values.isna() & ~values.isin(SUPPRESSION_MARKERS)
            if invalid.any():
                raise ValueError(
                    f"CDE HSE file {path} has blank or unknown {raw_column} values; "
                    "only '*' is a supported suppression marker."
                )
            if (numeric_values.dropna() < 0).any() or (
                numeric_values.dropna() % 1 != 0
            ).any():
                raise ValueError(
                    f"CDE HSE file {path} has negative or fractional {raw_column} counts."
                )
            county[canonical] = numeric_values
        county["dwelling_counts_complete"] = county[
            list(CA_CDE_HSE_DWELLING_COLUMNS)
        ].notna().all(axis=1)
        total_rows = county["reporting_category"].eq("TA")
        counts = county.loc[total_rows, list(CA_CDE_HSE_DWELLING_COLUMNS)]
        homeless = county.loc[total_rows, "homeless_student_enrollment"]
        complete = county.loc[total_rows, "dwelling_counts_complete"] & homeless.notna()
        if not (counts.loc[complete].sum(axis=1) == homeless.loc[complete]).all():
            raise ValueError(
                f"CDE HSE file {path} has county total dwelling counts that do not "
                "reconcile to homeless enrollment. Check source vintage and suppression marks."
            )
        key = ["county_fips", "reporting_category"]
        if county.duplicated(key).any() or county["county_fips"].nunique() != 58:
            raise ValueError(
                f"CDE HSE file {path} must contain one row per county and reporting category."
            )
        total_counties = set(county.loc[total_rows, "county_fips"])
        if len(total_counties) != 58:
            raise ValueError(f"CDE HSE file {path} must include TA totals for all 58 counties.")
        keep = [
            "county_fips", "year", "academic_year", "reporting_category",
            *CA_CDE_HSE_RAW_COUNT_COLUMNS.keys(),
            *[f"{column}_suppressed" for column in CA_CDE_HSE_RAW_COUNT_COLUMNS],
            "dwelling_counts_complete",
        ]
        output.append(county[keep])
    combined = pd.concat(output, ignore_index=True)
    if combined.duplicated(["county_fips", "year", "reporting_category"]).any():
        raise ValueError("CDE HSE input contains duplicate county-year-reporting-category rows.")
    return combined.sort_values(
        ["year", "county_fips", "reporting_category"]
    ).reset_index(drop=True)
