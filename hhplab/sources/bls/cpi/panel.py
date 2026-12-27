"""Apply annual BLS local rent and national CPI changes to panel rows."""

from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Iterable
from typing import Literal

import pandas as pd

from hhplab.sources.bls.cpi.acquisition import (
    CPI_LOCAL_RENT_PATTERN,
    CPI_U_LOCAL_RENT_SOURCE_ID,
)
from hhplab.sources.bls.cpi.geography import compare_endpoints, match_cbsa
from hhplab.sources.bls.cpi.ingest import (
    CPI_U_ALL_ITEMS_SERIES_ID,
    CPI_U_ALL_ITEMS_SOURCE_ID,
)

CPI_PANEL_OUTPUT_COLUMNS: tuple[str, ...] = (
    "cpi_rent_change",
    "cpi_inflation",
    "cpi_real_rent_change",
    "cpi_start_year",
    "cpi_end_year",
    "cpi_area_code",
    "cpi_status",
    "cpi_match_status",
    "cpi_inflation_status",
)
CPI_PANEL_OPTIONAL_OUTPUT_COLUMNS: tuple[str, ...] = ("cpi_real_change",)
_REQUIRED_ANNUAL_COLUMNS = frozenset(
    {
        "source_id",
        "series_id",
        "year",
        "period",
        "value",
        "status",
        "footnote_codes",
        "product",
    }
)
_ANNUAL_STATUSES = frozenset(
    {"observed", "flagged", "outside_coverage", "missing_series", "missing_period", "missing_year"}
)
_ALLOWED_MODES = frozenset({"historical", "legacy_prices"})


def apply_cpi_changes(
    panel: pd.DataFrame,
    annual: pd.DataFrame,
    *,
    anchor_column: str = "msa_id",
    year_column: str = "year",
    counties_column: str | None = None,
    start_counties_column: str | None = None,
    mode: Literal["historical", "legacy_prices"] = "historical",
    year_offset: int = -1,
    nominal_column: str | None = None,
) -> tuple[pd.DataFrame, dict[str, object]]:
    """Join CPI annual levels and derive local, nominal, and real changes.

    Panel year ``Y`` uses the CPI endpoint year ``Y + year_offset``. Both the
    local S03 rent index and national M13 CPI-U are differenced from the prior
    annual level. Historical local rates require independently supplied county
    footprints at both endpoints. ``counties_column`` is the end footprint;
    supply ``start_counties_column`` for the start footprint. ``legacy_prices``
    explicitly permits the frozen proxy map.
    National inflation and optional nominal deflation do not depend on local
    CPI availability or geography.
    """
    _validate_panel(
        panel,
        anchor_column,
        year_column,
        counties_column,
        start_counties_column,
        nominal_column,
    )
    if mode not in _ALLOWED_MODES:
        raise ValueError("mode must be 'historical' or 'legacy_prices'.")
    if start_counties_column is not None and start_counties_column == counties_column:
        raise ValueError("Start and end county footprint columns must be different columns.")
    if isinstance(year_offset, bool) or not isinstance(year_offset, int):
        raise ValueError("year_offset must be an integer.")
    levels = _validated_annual(annual)

    output = panel.copy(deep=True)
    rows: list[dict[str, object]] = []
    for row in panel.itertuples(index=False, name=None):
        values = dict(zip(panel.columns, row, strict=True))
        panel_year = _as_year(values[year_column], year_column)
        end_year = panel_year + year_offset
        start_year = end_year - 1
        anchor = _anchor(values[anchor_column], anchor_column == "geo_id")
        end_counties = _county_set(values[counties_column]) if counties_column is not None else None
        start_counties = (
            _county_set(values[start_counties_column])
            if start_counties_column is not None
            else None
        )

        inflation, inflation_status = _change_from_annual(
            levels, CPI_U_ALL_ITEMS_SERIES_ID, start_year, end_year
        )
        geography_status = "unmatched"
        area_code: str | None = None
        rent_change: float | None = None
        match_status = "unmatched"

        if anchor is not None:
            if mode == "historical":
                pair = compare_endpoints(
                    anchor,
                    start_year,
                    end_year,
                    counties_start=start_counties,
                    counties_end=end_counties,
                )
                geography_status = pair.status
                area_code = pair.end.area_code
                if not pair.comparable:
                    match_status = "proxy_disallowed" if pair.status == "proxy" else pair.status
                elif pair.status == "exact":
                    rent_change, match_status = _change_from_annual(
                        levels, pair.end.series_id, start_year, end_year
                    )
            else:
                match = match_cbsa(anchor, end_year, mode="legacy_prices")
                geography_status = match.status
                area_code = match.area_code
                if match.status != "proxy":
                    match_status = match.status
                elif not match.series_available:
                    match_status = "outside_coverage"
                else:
                    rent_change, match_status = _change_from_annual(
                        levels, match.series_id, start_year, end_year
                    )

        real_rent_change = (
            _real_change(rent_change, inflation)
            if rent_change is not None and inflation is not None
            else None
        )
        record: dict[str, object] = {
            "cpi_rent_change": rent_change,
            "cpi_inflation": inflation,
            "cpi_real_rent_change": real_rent_change,
            "cpi_start_year": start_year,
            "cpi_end_year": end_year,
            "cpi_area_code": area_code,
            "cpi_status": geography_status,
            "cpi_match_status": match_status,
            "cpi_inflation_status": inflation_status,
        }
        if nominal_column is not None:
            nominal = _optional_number(values[nominal_column], nominal_column)
            record["cpi_real_change"] = (
                _real_change(nominal, inflation)
                if nominal is not None and inflation is not None
                else None
            )
        rows.append(record)

    output_columns = list(CPI_PANEL_OUTPUT_COLUMNS)
    if nominal_column is not None:
        output_columns.extend(CPI_PANEL_OPTIONAL_OUTPUT_COLUMNS)
    collisions = sorted(set(output_columns) & set(panel.columns))
    if collisions:
        raise ValueError(f"Panel already contains CPI output column(s): {collisions}.")
    for column in output_columns:
        values = [record[column] for record in rows]
        if column in {
            "cpi_rent_change",
            "cpi_inflation",
            "cpi_real_rent_change",
            "cpi_real_change",
        }:
            output[column] = pd.Series(
                [float("nan") if value is None else float(value) for value in values],
                index=panel.index,
                dtype="float64",
            )
        else:
            output[column] = pd.Series(values, index=panel.index)

    summary = _summary(rows, mode, year_offset, nominal_column is not None)
    return output, summary


def _validate_panel(
    panel: pd.DataFrame,
    anchor_column: str,
    year_column: str,
    counties_column: str | None,
    start_counties_column: str | None,
    nominal_column: str | None,
) -> None:
    if not isinstance(panel, pd.DataFrame):
        raise ValueError("panel must be a pandas DataFrame.")
    required = {anchor_column, year_column}
    if counties_column is not None:
        required.add(counties_column)
    if start_counties_column is not None:
        required.add(start_counties_column)
    if nominal_column is not None:
        required.add(nominal_column)
    missing = sorted(required - set(panel.columns))
    if missing:
        raise ValueError(f"Panel is missing required CPI column(s): {missing}.")
    if len(set(panel.columns)) != len(panel.columns):
        raise ValueError("Panel column names must be unique before applying CPI changes.")


def _validated_annual(annual: pd.DataFrame) -> dict[tuple[str, int], dict[str, object]]:
    if not isinstance(annual, pd.DataFrame):
        raise ValueError("annual must be a pandas DataFrame from the CPI annual snapshot.")
    missing = sorted(_REQUIRED_ANNUAL_COLUMNS - set(annual.columns))
    if missing:
        raise ValueError(f"CPI annual data is missing required columns: {missing}.")
    duplicate_columns = annual.columns.duplicated()
    if duplicate_columns.any():
        raise ValueError("CPI annual column names must be unique.")

    indexed: dict[tuple[str, int], dict[str, object]] = {}
    duplicate_keys: list[tuple[str, int, str]] = []
    for row in annual.to_dict(orient="records"):
        series_id = row["series_id"]
        if not isinstance(series_id, str):
            raise ValueError("CPI annual series_id values must be strings.")
        series_id = series_id.strip()
        year = _as_year(row["year"], "annual year")
        period = str(row["period"]).strip()
        product = str(row["product"]).strip()
        footnotes = "" if pd.isna(row["footnote_codes"]) else str(row["footnote_codes"]).strip()
        status = str(row["status"]).strip()

        if series_id == CPI_U_ALL_ITEMS_SERIES_ID:
            expected_source = CPI_U_ALL_ITEMS_SOURCE_ID
            expected_product, expected_period = expected_source.split("/")[1], "M13"
        elif CPI_LOCAL_RENT_PATTERN.fullmatch(series_id):
            expected_source = CPI_U_LOCAL_RENT_SOURCE_ID
            expected_product, expected_period = expected_source.split("/")[1], "S03"
        else:
            raise ValueError(f"Unsupported CPI annual series_id {series_id!r}.")
        if product != expected_product or period != expected_period:
            raise ValueError(
                f"CPI annual {series_id} must use product {expected_product!r} and "
                f"period {expected_period!r}."
            )
        if str(row["source_id"]).strip() != expected_source:
            raise ValueError(f"CPI annual {series_id} must use source_id {expected_source!r}.")
        if "seasonal_adjustment" in row and row["seasonal_adjustment"] not in {
            "not_seasonally_adjusted",
            "U",
            "",
            None,
        }:
            raise ValueError(f"CPI annual {series_id} must be unadjusted (NSA).")
        if "periodicity_code" in row:
            expected_periodicity = "R" if series_id == CPI_U_ALL_ITEMS_SERIES_ID else "S"
            if str(row["periodicity_code"]).strip() != expected_periodicity:
                raise ValueError(f"CPI annual {series_id} has the wrong periodicity code.")
        if status not in _ANNUAL_STATUSES:
            raise ValueError(f"Unsupported CPI annual status {status!r} for {series_id} {year}.")
        key = (series_id, year)
        if key in indexed:
            duplicate_keys.append((series_id, year, period))
            continue
        value = _optional_number(row["value"], f"{series_id} {year} value")
        if status == "observed":
            if value is None or value <= 0 or footnotes:
                raise ValueError(
                    f"Observed CPI annual row {series_id} {year} must have a positive value "
                    "and no flags."
                )
        elif status == "flagged":
            if not footnotes:
                raise ValueError(f"Flagged CPI annual row {series_id} {year} has no footnote code.")
            if value is not None and value <= 0:
                raise ValueError(
                    f"Flagged CPI annual row {series_id} {year} must have a positive value."
                )
        elif value is not None:
            raise ValueError(
                f"Non-observed CPI annual row {series_id} {year} must not carry a usable value."
            )
        indexed[key] = {
            "status": status,
            "value": value,
            "footnote_codes": footnotes,
            "period": period,
            "product": product,
        }
    if duplicate_keys:
        raise ValueError(
            f"CPI annual data contains duplicate series/year keys: {duplicate_keys[:5]}."
        )
    return indexed


def _change_from_annual(
    levels: dict[tuple[str, int], dict[str, object]],
    series_id: str | None,
    start_year: int,
    end_year: int,
) -> tuple[float | None, str]:
    if series_id is None:
        return None, "unmatched"
    start = levels.get((series_id, start_year))
    end = levels.get((series_id, end_year))
    if start is None or end is None:
        return None, "missing_row"
    for endpoint in (start, end):
        if endpoint["status"] != "observed":
            return None, str(endpoint["status"])
    start_value = float(start["value"])
    end_value = float(end["value"])
    return end_value / start_value - 1.0, "observed"


def _real_change(nominal: float, inflation: float) -> float:
    denominator = 1.0 + inflation
    if denominator <= 0:
        raise ValueError("CPI inflation implies a nonpositive deflator.")
    return (1.0 + nominal) / denominator - 1.0


def _as_year(value: object, label: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{label} must be an integer year.")
    try:
        number = int(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{label} must be an integer year.") from exc
    if isinstance(value, float) and not value.is_integer():
        raise ValueError(f"{label} must be an integer year.")
    if str(number) != str(value).strip() and not isinstance(value, (int, float)):
        raise ValueError(f"{label} must be an integer year.")
    return number


def _anchor(value: object, permit_augmented: bool) -> str | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    if permit_augmented and text.startswith("augmented-"):
        text = text.removeprefix("augmented-")
    if not re.fullmatch(r"[0-9]{1,5}", text):
        return None
    return text.zfill(5)


def _county_set(value: object) -> frozenset[str] | None:
    if value is None:
        return None
    if isinstance(value, str):
        raw: Iterable[object] = re.split(r"[\s,;|]+", value.strip())
    elif isinstance(value, Iterable):
        raw = value
    elif pd.isna(value):
        return None
    else:
        raise ValueError("counties_column values must be county FIPS sets or delimited strings.")
    counties = set()
    for item in raw:
        if item is None or (isinstance(item, float) and math.isnan(item)):
            continue
        fips = str(item).strip()
        if not fips:
            continue
        if not fips.isdigit() or len(fips) > 5:
            raise ValueError(f"Invalid county FIPS value {fips!r}.")
        counties.add(fips.zfill(5))
    return frozenset(counties) if counties else None


def _optional_number(value: object, label: str) -> float | None:
    if value is None or pd.isna(value) or (isinstance(value, str) and not value.strip()):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{label} must be numeric or missing.") from exc
    if not math.isfinite(number):
        return None
    return number


def _summary(
    rows: list[dict[str, object]], mode: str, year_offset: int, has_nominal: bool
) -> dict[str, object]:
    status_counts = Counter(str(row["cpi_status"]) for row in rows)
    match_counts = Counter(str(row["cpi_match_status"]) for row in rows)
    inflation_counts = Counter(str(row["cpi_inflation_status"]) for row in rows)
    area_counts = Counter(str(row["cpi_area_code"]) for row in rows if row["cpi_area_code"])
    coverage: dict[str, int] = {
        "cpi_rent_change": sum(row["cpi_rent_change"] is not None for row in rows),
        "cpi_inflation": sum(row["cpi_inflation"] is not None for row in rows),
        "cpi_real_rent_change": sum(row["cpi_real_rent_change"] is not None for row in rows),
    }
    if has_nominal:
        coverage["cpi_real_change"] = sum(row.get("cpi_real_change") is not None for row in rows)
    exclusions = {
        f"local:{status}": count for status, count in match_counts.items() if status != "observed"
    }
    exclusions.update(
        {
            f"inflation:{status}": count
            for status, count in inflation_counts.items()
            if status != "observed"
        }
    )
    return {
        "schema_version": "cpi-panel-summary/1.0",
        "mode": mode,
        "year_offset": year_offset,
        "panel_rows": len(rows),
        "coverage": coverage,
        "geography_status_counts": dict(sorted(status_counts.items())),
        "match_status_counts": dict(sorted(match_counts.items())),
        "inflation_status_counts": dict(sorted(inflation_counts.items())),
        "exclusion_reasons": dict(sorted(exclusions.items())),
        "area_counts": dict(sorted(area_counts.items())),
    }
