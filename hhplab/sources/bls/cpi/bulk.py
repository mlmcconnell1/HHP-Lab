"""Parse retained BLS CPI bulk files into annual, series-keyed observations."""

from __future__ import annotations

import math
import re
from pathlib import Path
from typing import Final

import pandas as pd

from hhplab.sources.bls.cpi.acquisition import (
    CPI_LOCAL_RENT_PATTERN,
    CPI_U_LOCAL_RENT_SOURCE_ID,
)
from hhplab.sources.bls.cpi.ingest import (
    CPI_U_ALL_ITEMS_SERIES_ID,
    CPI_U_ALL_ITEMS_SOURCE_ID,
    CPI_U_PRODUCER,
)

CPI_BULK_COLUMNS: Final[tuple[str, ...]] = (
    "source_id",
    "producer",
    "product",
    "series_id",
    "year",
    "period",
    "value",
    "value_raw",
    "status",
    "footnote_codes",
    "series_footnote_codes",
    "area_code",
    "item_code",
    "item_name",
    "seasonal_adjustment",
    "periodicity_code",
    "series_title",
    "base_period",
    "units",
    "series_begin_year",
    "series_begin_period",
    "series_end_year",
    "series_end_period",
)

_NATIONAL_ITEM = "SA0"
_LOCAL_ITEM = "SEHA"
_SERIES_COLUMNS = (
    "series_id", "area_code", "item_code", "seasonal", "periodicity_code",
    "base_code", "base_period", "series_title", "footnote_codes", "begin_year",
    "begin_period", "end_year", "end_period",
)
_ITEM_COLUMNS = ("item_code", "item_name")
_DATA_COLUMNS = ("series_id", "year", "period", "value", "footnote_codes")


def read_cpi_bulk(
    *,
    data_path: Path,
    series_path: Path,
    item_path: Path,
    series_ids: tuple[str, ...],
    start_year: int,
    end_year: int,
) -> pd.DataFrame:
    """Read complete annual observations without averaging or filling periods.

    A row is returned for every requested series and calendar year. National
    all-items CPI-U uses M13; the local Rent of Primary Residence product uses
    S03. Other observations never substitute for an absent annual period.
    """
    _validate_request(series_ids, start_year, end_year)
    data_path = _require_file(data_path, "data")
    series_path = _require_file(series_path, "series metadata")
    item_path = _require_file(item_path, "item metadata")

    series = _read_table(series_path, _SERIES_COLUMNS, "series metadata")
    items = _read_table(item_path, _ITEM_COLUMNS, "item metadata")
    _reject_duplicate_keys(series, ("series_id",), "series metadata")
    _reject_duplicate_keys(items, ("item_code",), "item metadata")

    requested = set(series_ids)
    selected_series = series[series["series_id"].isin(requested)].copy()
    item_lookup = dict(zip(items["item_code"], items["item_name"], strict=True))
    metadata_by_series: dict[str, dict[str, object]] = {}
    expected_periods: dict[str, str] = {}
    source_ids: dict[str, str] = {}
    products: dict[str, str] = {}

    for series_id in series_ids:
        source_id, product, item_code, expected_period = _product_identity(series_id)
        source_ids[series_id] = source_id
        products[series_id] = product
        expected_periods[series_id] = expected_period
        found = selected_series[selected_series["series_id"] == series_id]
        if found.empty:
            continue
        metadata = found.iloc[0].to_dict()
        if metadata["item_code"] != item_code:
            raise ValueError(
                f"BLS series {series_id} has item {metadata['item_code']!r}; "
                f"expected {item_code!r} for {product}."
            )
        if metadata["area_code"] != series_id[4:8]:
            raise ValueError(f"BLS series {series_id} has inconsistent area_code metadata.")
        for key in ("series_title", "base_period"):
            if not metadata[key]:
                raise ValueError(f"BLS series {series_id} is missing required {key} metadata.")
        if metadata["seasonal"] != "U":
            raise ValueError(
                f"BLS series {series_id} is seasonally adjusted; CPI products require U (NSA)."
            )
        expected_periodicity = "R" if source_id == CPI_U_ALL_ITEMS_SOURCE_ID else "S"
        if metadata["periodicity_code"] != expected_periodicity:
            raise ValueError(
                f"BLS series {series_id} has periodicity {metadata['periodicity_code']!r}; "
                f"expected {expected_periodicity!r}."
            )
        if item_code not in item_lookup:
            raise ValueError(f"BLS item metadata has no definition for {item_code!r}.")
        if not item_lookup[item_code]:
            raise ValueError(f"BLS item metadata has an empty name for {item_code!r}.")
        for key in ("begin_year", "end_year"):
            if not re.fullmatch("[0-9]{4}", metadata[key]):
                raise ValueError(f"BLS series {series_id} has an invalid {key}.")
            metadata[key] = int(metadata[key])
        if metadata["begin_year"] > metadata["end_year"]:
            raise ValueError(f"BLS series {series_id} has reversed year coverage.")
        for key in ("begin_period", "end_period"):
            if not _valid_series_period(metadata[key], expected_period):
                raise ValueError(f"BLS series {series_id} has inconsistent {key} metadata.")
        if (
            metadata["begin_year"] == metadata["end_year"]
            and _period_number(metadata["begin_period"]) > _period_number(metadata["end_period"])
        ):
            raise ValueError(f"BLS series {series_id} has reversed period coverage.")
        metadata["item_name"] = item_lookup[item_code]
        metadata_by_series[series_id] = metadata

    observed = _read_selected_data(data_path, requested)
    _reject_duplicate_keys(observed, ("series_id", "year", "period"), "CPI data")
    for row in observed.itertuples(index=False):
        metadata = metadata_by_series.get(row.series_id)
        if metadata is None:
            raise ValueError(
                f"BLS CPI data contains requested series {row.series_id} without series metadata."
            )
        _validate_observation_coverage(row.series_id, row.year, row.period, metadata)
    observations = {
        (row.series_id, row.year, row.period): row
        for row in observed.itertuples(index=False)
    }
    periods_by_series_year: dict[tuple[str, int], set[str]] = {}
    for row in observed.itertuples(index=False):
        periods_by_series_year.setdefault((row.series_id, row.year), set()).add(row.period)

    rows: list[dict[str, object]] = []
    for series_id in series_ids:
        expected_period = expected_periods[series_id]
        metadata = metadata_by_series.get(series_id)
        for year in range(start_year, end_year + 1):
            observation = observations.get((series_id, year, expected_period))
            status = "observed"
            value: float | None = None
            raw_value: str | None = None
            footnote_codes = ""
            if metadata is None:
                status = "missing_series"
            elif year < metadata["begin_year"] or year > metadata["end_year"]:
                status = "outside_coverage"
            elif observation is not None:
                raw_value = observation.value
                footnote_codes = observation.footnote_codes
                try:
                    value = float(raw_value)
                except (TypeError, ValueError):
                    if not footnote_codes:
                        raise ValueError(
                            f"BLS {series_id} {year} {expected_period} has nonnumeric "
                            f"unflagged value {raw_value!r}."
                        ) from None
                else:
                    if not math.isfinite(value) or value <= 0:
                        raise ValueError(
                            f"BLS {series_id} {year} {expected_period} has a nonpositive or "
                            f"nonfinite index value {raw_value!r}."
                        )
                if footnote_codes:
                    status = "flagged"
            elif periods_by_series_year.get((series_id, year)):
                status = "missing_period"
            else:
                status = "missing_year"

            rows.append(_output_row(
                series_id=series_id,
                source_id=source_ids[series_id],
                product=products[series_id],
                year=year,
                period=expected_period,
                status=status,
                value=value,
                value_raw=raw_value,
                footnote_codes=footnote_codes,
                metadata=metadata,
            ))

    return pd.DataFrame(rows, columns=CPI_BULK_COLUMNS)


def _validate_request(series_ids: tuple[str, ...], start_year: int, end_year: int) -> None:
    if not isinstance(series_ids, tuple) or not series_ids:
        raise ValueError("series_ids must be a non-empty tuple of BLS CPI series IDs.")
    if any(not isinstance(series_id, str) or not series_id.strip() for series_id in series_ids):
        raise ValueError("series_ids must contain non-empty strings.")
    if len(set(series_ids)) != len(series_ids):
        raise ValueError("series_ids must not contain duplicates.")
    if isinstance(start_year, bool) or not isinstance(start_year, int):
        raise ValueError("start_year must be an integer.")
    if isinstance(end_year, bool) or not isinstance(end_year, int):
        raise ValueError("end_year must be an integer.")
    if start_year < 1900 or end_year < start_year:
        raise ValueError("Use a valid CPI year range with start_year <= end_year.")


def _require_file(path: Path, label: str) -> Path:
    if not isinstance(path, Path) or not path.is_file():
        raise ValueError(f"BLS CPI {label} file not found: {path}")
    return path


def _product_identity(series_id: str) -> tuple[str, str, str, str]:
    if series_id == CPI_U_ALL_ITEMS_SERIES_ID:
        return CPI_U_ALL_ITEMS_SOURCE_ID, "cpi_u_all_items", _NATIONAL_ITEM, "M13"
    if CPI_LOCAL_RENT_PATTERN.fullmatch(series_id):
        return CPI_U_LOCAL_RENT_SOURCE_ID, "cpi_u_local_rent", _LOCAL_ITEM, "S03"
    raise ValueError(
        f"Unsupported BLS CPI series {series_id!r}; use {CPI_U_ALL_ITEMS_SERIES_ID} "
        "or an unadjusted CUUS…SEHA local rent series."
    )


def _read_table(path: Path, required: tuple[str, ...], label: str) -> pd.DataFrame:
    try:
        frame = pd.read_csv(path, sep="\t", dtype=str, keep_default_na=False, skipinitialspace=True)
    except (OSError, UnicodeError, pd.errors.ParserError) as exc:
        raise ValueError(f"Cannot parse BLS CPI {label} file {path}: {exc}") from exc
    frame.columns = frame.columns.astype(str).str.strip()
    missing = sorted(set(required) - set(frame.columns))
    if missing:
        raise ValueError(f"BLS CPI {label} file is missing required columns {missing}.")
    frame = frame.loc[:, list(required)].copy()
    for column in required:
        frame[column] = frame[column].astype(str).str.strip()
    return frame


def _read_selected_data(path: Path, requested: set[str]) -> pd.DataFrame:
    selected: list[pd.DataFrame] = []
    try:
        chunks = pd.read_csv(
            path,
            sep="\t",
            dtype=str,
            keep_default_na=False,
            skipinitialspace=True,
            chunksize=250_000,
        )
        for chunk in chunks:
            chunk.columns = chunk.columns.astype(str).str.strip()
            missing = sorted(set(_DATA_COLUMNS) - set(chunk.columns))
            if missing:
                raise ValueError(f"BLS CPI data file is missing required columns {missing}.")
            chunk = chunk.loc[:, list(_DATA_COLUMNS)].copy()
            chunk["series_id"] = chunk["series_id"].astype(str).str.strip()
            chunk = chunk.loc[chunk["series_id"].isin(requested)].copy()
            if chunk.empty:
                continue
            for column in _DATA_COLUMNS[1:]:
                chunk[column] = chunk[column].astype(str).str.strip()
            year_text = chunk["year"].astype(str)
            if not year_text.str.fullmatch(r"[0-9]{4}").all():
                raise ValueError("BLS CPI data has a selected row with a non-integral year.")
            chunk["year"] = year_text.astype(int)
            selected.append(chunk)
    except (OSError, UnicodeError, pd.errors.ParserError) as exc:
        raise ValueError(f"Cannot parse BLS CPI data file {path}: {exc}") from exc
    if not selected:
        return pd.DataFrame(columns=_DATA_COLUMNS)
    result = pd.concat(selected, ignore_index=True)
    valid_periods = result["period"].str.fullmatch(r"(?:M(?:0[1-9]|1[0-3])|S0[1-3])")
    if not valid_periods.all():
        raise ValueError("BLS CPI data has a selected row with an invalid period code.")
    national_rows = result["series_id"] == CPI_U_ALL_ITEMS_SERIES_ID
    if not result.loc[national_rows, "period"].str.startswith("M").all():
        raise ValueError("National BLS CPI-U data contains a non-monthly period code.")
    if not result.loc[~national_rows, "period"].str.startswith("S").all():
        raise ValueError("Local BLS CPI rent data contains a non-semiannual period code.")
    return result


def _reject_duplicate_keys(frame: pd.DataFrame, keys: tuple[str, ...], label: str) -> None:
    duplicate = frame.duplicated(list(keys), keep=False)
    if duplicate.any():
        rows = frame.loc[duplicate, list(keys)].head(5).to_dict(orient="records")
        raise ValueError(f"BLS CPI {label} contains duplicate keys {keys}: {rows}.")


def _valid_series_period(period: str, expected_period: str) -> bool:
    pattern = r"M(?:0[1-9]|1[0-3])" if expected_period == "M13" else r"S0[1-3]"
    return re.fullmatch(pattern, period) is not None


def _validate_observation_coverage(
    series_id: str, year: int, period: str, metadata: dict[str, object],
) -> None:
    if year < metadata["begin_year"] or year > metadata["end_year"]:
        raise ValueError(
            f"BLS observation {series_id} {year} {period} falls outside series metadata coverage."
        )
    if year == metadata["begin_year"] and _period_number(period) < _period_number(
        str(metadata["begin_period"])
    ):
        raise ValueError(
            f"BLS observation {series_id} {year} {period} precedes series metadata coverage."
        )
    if year == metadata["end_year"] and _period_number(period) > _period_number(
        str(metadata["end_period"])
    ):
        raise ValueError(
            f"BLS observation {series_id} {year} {period} exceeds series metadata coverage."
        )


def _period_number(period: str) -> int:
    return int(period[1:])


def _output_row(
    *,
    series_id: str,
    source_id: str,
    product: str,
    year: int,
    period: str,
    status: str,
    value: float | None,
    value_raw: str | None,
    footnote_codes: str,
    metadata: dict[str, object] | None,
) -> dict[str, object]:
    metadata = metadata or {}
    units = metadata.get("base_period") or None
    return {
        "source_id": source_id,
        "producer": CPI_U_PRODUCER,
        "product": product,
        "series_id": series_id,
        "year": year,
        "period": period,
        "value": value,
        "value_raw": value_raw,
        "status": status,
        "footnote_codes": footnote_codes,
        "series_footnote_codes": metadata.get("footnote_codes", ""),
        "area_code": metadata.get("area_code"),
        "item_code": metadata.get("item_code"),
        "item_name": metadata.get("item_name"),
        "seasonal_adjustment": "not_seasonally_adjusted",
        "periodicity_code": metadata.get("periodicity_code"),
        "series_title": metadata.get("series_title"),
        "base_period": metadata.get("base_period"),
        "units": units,
        "series_begin_year": metadata.get("begin_year"),
        "series_begin_period": metadata.get("begin_period"),
        "series_end_year": metadata.get("end_year"),
        "series_end_period": metadata.get("end_period"),
    }
