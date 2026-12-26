"""Lagged panel associations."""

from __future__ import annotations

import math
import re
from numbers import Integral, Real
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from .contracts import AnalysisError, AnalysisResult, ResolvedSampleFrame
from .persistence import _persist_result, _read_panel, _require_columns

_LAGGED_RESULT_COLUMNS = (
    "analysis",
    "variant",
    "outcome",
    "predictor",
    "lag",
    "n",
    "correlation",
    "status",
    "reason",
)


def lagged_associations_resolved_sample(
    sample: ResolvedSampleFrame,
    *,
    analysis_id: str,
    variant_id: str,
    outcome: str,
    predictors: list[str] | tuple[str, ...],
    lag: int,
) -> pd.DataFrame:
    """Correlate the outcome with exact-calendar-year lagged predictors.

    Pair matching uses only rows in the resolved sample, and the returned
    consumed row keys record the full resolved membership rather than only
    rows that happened to form a complete lag pair.
    """
    if not isinstance(sample, ResolvedSampleFrame):
        raise AnalysisError("lagged associations require a ResolvedSampleFrame")
    sample.validate_frame_identity()
    if not isinstance(lag, int) or isinstance(lag, bool) or lag < 1:
        raise AnalysisError("lagged associations require a positive integral lag")
    if not isinstance(analysis_id, str) or not analysis_id.strip():
        raise AnalysisError("analysis_id must be a non-empty string")
    if not isinstance(variant_id, str) or not variant_id.strip():
        raise AnalysisError("variant_id must be a non-empty string")
    if isinstance(predictors, str) or not predictors:
        raise AnalysisError("lagged predictors must be a non-empty sequence")
    if len(set(predictors)) != len(predictors):
        raise AnalysisError("lagged predictors must be unique")
    selected = list(dict.fromkeys([outcome, *predictors]))
    key_columns = {sample.geo_key, sample.time_key}
    if key_columns.intersection(selected):
        raise AnalysisError("lagged outcome and predictors cannot be panel key columns")
    missing = [column for column in selected if column not in sample.frame]
    if missing:
        raise AnalysisError(
            f"lagged analysis columns are missing from the resolved sample: {missing}"
        )
    work = sample.frame[[sample.geo_key, sample.time_key, *selected]].copy()
    work = _normalize_lagged_panel_keys(
        work, entity_column=sample.geo_key, year_column=sample.time_key
    )
    for column in selected:
        work[column] = _resolved_numeric_values(work[column], column=column)

    base = work[[sample.geo_key, sample.time_key, outcome]]
    rows: list[dict[str, Any]] = []
    for predictor in predictors:
        source = work[[sample.geo_key, sample.time_key, predictor]].rename(
            columns={predictor: "__lagged_value"}
        )
        source["__lag_target_year"] = source[sample.time_key] + lag
        pairs = base.merge(
            source[[sample.geo_key, "__lag_target_year", "__lagged_value"]],
            left_on=[sample.geo_key, sample.time_key],
            right_on=[sample.geo_key, "__lag_target_year"],
            how="inner",
        )[[outcome, "__lagged_value"]].dropna()
        n = len(pairs)
        correlation: float | None = None
        status, reason = "not_evaluated", "no_matching_pairs"
        if n:
            if n < 2:
                reason = "insufficient_pairs"
            elif pairs[outcome].nunique() < 2 or pairs["__lagged_value"].nunique() < 2:
                reason = "constant_input"
            else:
                value = float(pairs[outcome].corr(pairs["__lagged_value"]))
                if np.isfinite(value):
                    correlation, status, reason = value, "evaluated", None
                else:
                    reason = "nonfinite_arithmetic"
        rows.append(
            {
                "analysis": analysis_id,
                "variant": variant_id,
                "outcome": outcome,
                "predictor": predictor,
                "lag": lag,
                "n": n,
                "correlation": correlation,
                "status": status,
                "reason": reason,
            }
        )
    result = pd.DataFrame(rows, columns=_LAGGED_RESULT_COLUMNS)
    result["correlation"] = pd.Series([row["correlation"] for row in rows], dtype=object)
    result.attrs["row_keys"] = sample.row_keys
    return result


def lagged_associations_panel(
    panel_path: Path,
    *,
    outcome: str,
    predictors: list[str],
    lags: list[int],
    entity_column: str = "geo_id",
    year_column: str = "year",
    output_path: Path | None = None,
) -> AnalysisResult:
    """Correlate an outcome with lagged predictor values by entity-year.

    Lags align by exact calendar year: for lag ``L`` the outcome at year ``Y``
    is paired with the predictor at year ``Y - L`` for the same entity. Missing
    intermediate years are never bridged -- e.g. if 2021 is excluded from the
    panel, 2020 and 2022 pair only at lag 2, not lag 1.
    """
    if not lags or any(lag < 1 for lag in lags):
        raise AnalysisError("lagged associations require one or more positive lags.")
    df = _read_panel(panel_path)
    _require_columns(
        df,
        [outcome, *predictors, entity_column, year_column],
        context="lagged",
    )
    work = df[[outcome, *predictors, entity_column, year_column]].copy()
    work = _normalize_lagged_panel_keys(work, entity_column=entity_column, year_column=year_column)
    for column in [outcome, *predictors]:
        work[column] = pd.to_numeric(work[column], errors="coerce")

    rows: list[dict[str, Any]] = []
    base = work[[entity_column, year_column, outcome]]
    for predictor in predictors:
        source = work[[entity_column, year_column, predictor]]
        for lag in sorted(set(lags)):
            # Predictor at year Y - lag pairs with the outcome at year Y, so the
            # lagged source key is source_year + lag.
            lagged = source.assign(__lag_source_year=source[year_column] + lag)
            pair = (
                base.merge(
                    lagged[[entity_column, "__lag_source_year", predictor]],
                    left_on=[entity_column, year_column],
                    right_on=[entity_column, "__lag_source_year"],
                    how="inner",
                )[[outcome, predictor]]
                .dropna()
            )
            rows.append(
                {
                    "outcome": outcome,
                    "predictor": predictor,
                    "lag": lag,
                    "n": int(len(pair)),
                    "correlation": (
                        float(pair[outcome].corr(pair[predictor])) if len(pair) > 1 else np.nan
                    ),
                }
            )
    table = pd.DataFrame(rows)
    return _persist_result(
        table,
        panel_path=panel_path,
        output_path=output_path,
        analysis_type="lagged",
        parameters={
            "outcome": outcome,
            "predictors": predictors,
            "lags": sorted(set(lags)),
            "entity_column": entity_column,
            "year_column": year_column,
        },
        metadata={
            "analysis_type": "lagged",
            "outcome": outcome,
            "predictors": predictors,
            "lags": sorted(set(lags)),
            "association_count": len(rows),
        },
    )


def _python_scalar(value: Any) -> Any:
    return value.item() if isinstance(value, np.generic) else value


def _key_is_null(value: Any) -> bool:
    return value is None or value is pd.NA or (isinstance(value, float) and math.isnan(value))


def _is_valid_entity_key(value: Any) -> bool:
    return not _key_is_null(value) and not isinstance(value, bool) and isinstance(value, (str, int))


def _reject_duplicate_keys(work: pd.DataFrame, *, entity_column: str, year_column: str) -> None:
    duplicate_rows = work[work.duplicated(subset=[entity_column, year_column], keep=False)]
    if duplicate_rows.empty:
        return
    repeated_keys = duplicate_rows[[entity_column, year_column]].drop_duplicates()
    first = tuple(repeated_keys.iloc[0].tolist())
    raise AnalysisError(
        f"lagged panel contains duplicate {entity_column}/{year_column} keys "
        f"({len(duplicate_rows)} rows spanning {len(repeated_keys)} repeated key pairs; "
        f"first repeated key: {first!r}). Aggregate or deduplicate the panel so each "
        f"entity-year appears once before lagged analysis."
    )


def _normalize_lagged_panel_keys(
    work: pd.DataFrame, *, entity_column: str, year_column: str
) -> pd.DataFrame:
    """Validate entity/year key columns and normalize years to integers.

    Rows with null, non-string/non-integer entity keys, or null, non-numeric,
    or non-integral years are rejected because exact calendar alignment is
    meaningless without well-formed keys.
    """
    # Reset to a positional index so error reporting and example extraction use
    # row positions rather than whatever index the caller's panel carries.
    work = work.copy().reset_index(drop=True)
    entities = work[entity_column].map(_python_scalar)
    years_raw = work[year_column].map(_python_scalar)

    bad_entity = entities.map(lambda value: not _is_valid_entity_key(value))
    if bad_entity.any():
        positions = [int(index) for index in bad_entity[bad_entity].index[:5]]
        raise AnalysisError(
            f"lagged entity column {entity_column!r} must contain non-null string or "
            f"integer values; found invalid values at row positions {positions}. "
            f"Clean the entity column before lagged analysis."
        )

    parsed_years: list[int | None] = [_exact_integer_year(value) for value in years_raw]
    invalid_years = pd.Series([value is None for value in parsed_years], dtype=bool)
    if invalid_years.any():
        examples = [years_raw.iloc[index] for index in invalid_years[invalid_years].index[:5]]
        raise AnalysisError(
            f"lagged year column {year_column!r} must contain exact integral years; "
            f"found {int(invalid_years.sum())} invalid value(s), e.g. {examples}. "
            f"Normalize the year column to integer years before lagged analysis."
        )

    work[entity_column] = entities
    work[year_column] = pd.Series([int(value) for value in parsed_years], dtype="int64")
    _reject_duplicate_keys(work, entity_column=entity_column, year_column=year_column)
    return work


def _exact_integer_year(value: Any) -> int | None:
    value = _python_scalar(value)
    if value is None or value is pd.NA or isinstance(value, bool):
        return None
    if isinstance(value, Integral):
        parsed = int(value)
    elif isinstance(value, str):
        text = value.strip()
        if not re.fullmatch(r"[+-]?\d+", text):
            return None
        parsed = int(text)
    elif isinstance(value, Real) and math.isfinite(float(value)) and float(value).is_integer():
        numeric = float(value)
        if abs(numeric) > 2**53:
            return None
        parsed = int(numeric)
    else:
        return None
    if parsed < -(2**63) or parsed > 2**63 - 1:
        return None
    return parsed


def _resolved_numeric_values(series: pd.Series, *, column: str) -> pd.Series:
    """Coerce numeric values while rejecting invalid and nonfinite inputs."""
    converted = pd.to_numeric(series, errors="coerce")
    invalid = series.notna() & converted.isna()
    if invalid.any():
        position = int(invalid[invalid].index[0])
        raise AnalysisError(
            f"lagged column {column!r} contains a nonnumeric value at resolved-sample "
            f"row position {position}"
        )
    finite = converted.dropna().map(lambda value: math.isfinite(float(value)))
    if not finite.all():
        raise AnalysisError(
            f"resolved sample contains a nonfinite value in lagged column {column!r}"
        )
    return converted
