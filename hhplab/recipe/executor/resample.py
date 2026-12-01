"""Resample algorithms: identity, aggregate, allocate, and pop_share enrichment.

Owns the pure transformation logic for moving a dataset from its native
geometry onto a recipe target geometry, plus ``_attach_dynamic_pop_share``
which derives population weights from a transform's declared support
dataset.  ``_execute_resample`` in ``hhplab.recipe.executor`` remains
the orchestration glue that picks the right helper.
"""

from __future__ import annotations

import json
import warnings

import numpy as np
import pandas as pd

from hhplab.artifacts.naming.naming import county_path
from hhplab.geographies.coc.ct_planning_regions import (
    CT_LEGACY_COUNTY_VINTAGE,
    CT_PLANNING_REGION_VINTAGE,
    CtPlanningRegionCrosswalk,
    build_ct_county_planning_region_crosswalk,
    is_ct_legacy_county_fips,
    is_ct_planning_region_fips,
    translate_weights_planning_to_legacy,
)
from hhplab.recipe.executor.annotations import (
    bind_crosswalk_aggregate_contributors,
    bind_source_aggregate_contributors,
    clear_frame_annotation_contract,
    has_applicable_annotation_on_columns,
    is_b2010_coverage_contract,
)
from hhplab.recipe.executor.core import (
    ExecutionContext,
    ExecutorError,
    _get_transform,
    _record_step_note,
)
from hhplab.recipe.executor.inputs import (
    _load_support_dataset_for_year,
    _resolve_geo_column,
    _validate_columns,
)
from hhplab.recipe.planner import ResampleTask
from hhplab.recipe.probes import get_weighted_transform_requirements
from hhplab.schema.columns import (
    ACS1_IMPUTATION_FLAG_COLUMNS,
    ACS1_IMPUTATION_LINEAGE_COLUMNS,
    PIT_OBSERVATION_COLUMNS,
)
from hhplab.schema.contracts import frame_annotation_contract
from hhplab.sources.census.acs.sae import (
    CONTRACT_RENT_BINS,
    CONTRACT_RENT_BINS_EARLY,
    HOUSEHOLD_INCOME_BINS,
    _quantile_from_bins,
)
from hhplab.sources.hud.pit.observation import (
    PIT_SHELTERED_OBSERVED_COLUMN,
    aggregate_pit_count_metadata,
)


def _ct_county_alignment_cache_key(legacy_vintage: int) -> tuple[int, int]:
    """Return the canonical cache key for CT county alignment overlays."""
    return (legacy_vintage, CT_PLANNING_REGION_VINTAGE)


def _needs_ct_planning_to_legacy_alignment(
    *,
    xwalk: pd.DataFrame,
    source_values: pd.Series,
    source_key: str,
) -> bool:
    """Return True when CT planning-region inputs need a legacy-county bridge."""
    if source_key != "county_fips" or source_key not in xwalk.columns:
        return False

    xwalk_has_ct_legacy = xwalk[source_key].dropna().astype(str).map(
        is_ct_legacy_county_fips,
    ).any()
    source_has_ct_planning = source_values.dropna().astype(str).map(
        is_ct_planning_region_fips,
    ).any()
    return bool(xwalk_has_ct_legacy and source_has_ct_planning)


def _load_ct_county_alignment_crosswalk(
    *,
    ctx: ExecutionContext,
    legacy_vintage: int,
) -> CtPlanningRegionCrosswalk:
    """Load and cache the CT planning-region to legacy-county bridge."""
    cache_key = _ct_county_alignment_cache_key(legacy_vintage)
    cached = ctx.ct_county_alignment_cache.get(cache_key)
    if cached is not None:
        return cached

    try:
        crosswalk = build_ct_county_planning_region_crosswalk(
            legacy_county_vintage=legacy_vintage,
            planning_region_vintage=CT_PLANNING_REGION_VINTAGE,
        )
    except (FileNotFoundError, ValueError) as exc:
        legacy_path = county_path(legacy_vintage)
        planning_path = county_path(CT_PLANNING_REGION_VINTAGE)
        raise ExecutorError(
            "Connecticut county alignment is required because the recipe "
            "crosswalk uses legacy county FIPS while the dataset uses "
            "planning-region FIPS. Failed to build the authoritative CT "
            f"county bridge from {legacy_path} and {planning_path}: {exc}"
        ) from exc

    ctx.ct_county_alignment_cache[cache_key] = crosswalk
    return crosswalk


def _translate_ct_planning_values_to_legacy(
    *,
    df: pd.DataFrame,
    geo_col: str,
    value_columns: list[str],
    crosswalk: CtPlanningRegionCrosswalk,
    year_value: int | None = None,
) -> pd.DataFrame:
    """Translate CT planning-region values to legacy counties column by column."""
    translated_parts: list[pd.DataFrame] = []
    for value_col in value_columns:
        translated = translate_weights_planning_to_legacy(
            df[[geo_col, value_col]].rename(
                columns={geo_col: "county_fips", value_col: "weight_value"},
            ),
            crosswalk,
        ).rename(columns={"county_fips": geo_col, "weight_value": value_col})
        translated_parts.append(translated)

    result = translated_parts[0]
    for part in translated_parts[1:]:
        result = result.merge(part, on=geo_col, how="outer")
    if year_value is not None:
        result["year"] = year_value
    return result

# Maps geometry types to the column name used as join key in crosswalks.
_XWALK_JOIN_KEYS: dict[str, str] = {
    "tract": "tract_geoid",
    "county": "county_fips",
    "coc": "coc_id",
    "metro": "metro_id",
    "msa": "msa_id",
}

# Columns in crosswalks that are NOT the target geography identifier.
_XWALK_NON_GEO_COLS: set[str] = {
    "tract_geoid",
    "county_fips",
    "area_share",
    "pop_share",
    "intersection_area",
    "tract_area",
    "county_area",
    "coc_area",
    "geo_area",
    "boundary_vintage",
    "tract_vintage",
    "definition_version",
    "cbsa_code",
    "county_vintage",
    "allocation_method",
    "share_column",
    "share_denominator",
    "allocation_share",
    "intersecting_county_count",
    "intersecting_county_fips",
    "acs_vintage",
    "weighting_method",
    "area_weight",
    "population_weight",
    "household_weight",
    "renter_household_weight",
    "area_denominator",
    "population_denominator",
    "household_denominator",
    "renter_household_denominator",
    "county_area_total",
    "county_population_total",
    "county_household_total",
    "county_renter_household_total",
    "geo_area_total",
    "geo_population_total",
    "geo_household_total",
    "geo_renter_household_total",
    "county_area_coverage_ratio",
    "county_population_coverage_ratio",
    "county_household_coverage_ratio",
    "county_renter_household_coverage_ratio",
    "tract_count",
    "missing_population_tract_count",
    "missing_household_tract_count",
    "missing_renter_household_tract_count",
}

_ACS1_IMPUTATION_PASSTHROUGH_COLUMNS: tuple[str, ...] = (
    *ACS1_IMPUTATION_LINEAGE_COLUMNS,
    *ACS1_IMPUTATION_FLAG_COLUMNS,
    "acs1_control_geo_type",
    "acs1_control_geo_id",
    "acs1_control_reason",
    "acs1_control_policy_id",
    "acs1_control_ct_bridge_status",
    "control_geo_type",
    "control_geo_id",
    "fallback_reason",
)

_CONTRACT_RENT_BINS: tuple[tuple[str, float, float | None], ...] = tuple(
    (column.removeprefix("sae_"), lower, upper)
    for column, lower, upper in CONTRACT_RENT_BINS
)
_CONTRACT_RENT_BINS_EARLY: tuple[tuple[str, float, float | None], ...] = tuple(
    (column.removeprefix("sae_"), lower, upper)
    for column, lower, upper in CONTRACT_RENT_BINS_EARLY
)
_HOUSEHOLD_INCOME_BINS: tuple[tuple[str, float, float | None], ...] = tuple(
    (column.removeprefix("sae_"), lower, upper)
    for column, lower, upper in HOUSEHOLD_INCOME_BINS
)
_DISTRIBUTION_BIN_LAYOUTS: dict[str, tuple[tuple[tuple[str, float, float | None], ...], ...]] = {
    "contract_rent": (_CONTRACT_RENT_BINS, _CONTRACT_RENT_BINS_EARLY),
    "household_income": (_HOUSEHOLD_INCOME_BINS,),
}
_DISTRIBUTION_TOTAL_COLUMNS: dict[str, str] = {
    "contract_rent": "contract_rent_distribution_with_cash_rent",
    "household_income": "household_income_total",
}


def _distribution_bin_layout_name(
    family: object,
    bins: tuple[tuple[str, float, float | None], ...],
) -> str:
    if family == "contract_rent":
        return "early_2000_plus" if bins == _CONTRACT_RENT_BINS_EARLY else "modern_3500_plus"
    if family == "household_income":
        return "standard_200000_plus"
    return "standard"


def derived_measure_required_columns(
    config: dict[str, object],
    *,
    available_columns: set[str] | None = None,
) -> list[str]:
    """Return source columns required by one aggregate derived-measure config."""
    measure_type = str(config.get("type", "rate_from_weighted_counts"))
    if measure_type == "rate_from_weighted_counts":
        return [
            str(column_name)
            for column_name in [
                config.get("source_rate_column"),
                config.get("denominator_column"),
                config.get("source_numerator_column"),
                *(config.get("source_numerator_columns") or []),
            ]
            if column_name is not None
        ]
    if measure_type == "quantile_from_distribution":
        total_column, bins = _distribution_total_and_bins(
            config,
            available_columns=available_columns,
        )
        return [total_column, *[column for column, _, _ in bins]]
    raise ExecutorError(f"Unsupported derived measure type {measure_type!r}.")


def _detect_xwalk_target_col(
    xwalk: pd.DataFrame,
    source_key: str,
) -> str:
    """Detect the target geography column in a crosswalk.

    Finds the geo-ID column by looking for known candidates that aren't
    the source join key.  Raises ``ExecutorError`` when no candidate is
    found, rather than silently returning a default that may not exist.
    """
    candidates = [
        c
        for c in xwalk.columns
        if c not in _XWALK_NON_GEO_COLS
        and c != source_key
        and c in {"coc_id", "metro_id", "msa_id", "geo_id"}
    ]
    if len(candidates) == 1:
        return candidates[0]
    # Prefer more specific names
    for c in ("coc_id", "metro_id", "msa_id", "geo_id"):
        if c in candidates:
            return c
    raise ExecutorError(
        f"Cannot detect target geography column in crosswalk. "
        f"Columns: {list(xwalk.columns)}, source_key: {source_key!r}. "
        f"Expected one of: coc_id, metro_id, msa_id, geo_id."
    )


def _distribution_total_and_bins(
    config: dict[str, object],
    *,
    available_columns: set[str] | None = None,
) -> tuple[str, tuple[tuple[str, float, float | None], ...]]:
    family = str(config.get("distribution_family") or "")
    if family not in _DISTRIBUTION_BIN_LAYOUTS:
        supported = ", ".join(sorted(_DISTRIBUTION_BIN_LAYOUTS))
        raise ExecutorError(
            "Unsupported distribution_family "
            f"{family!r} for quantile_from_distribution. Supported: {supported}."
        )
    total_column = str(config.get("total_column") or _DISTRIBUTION_TOTAL_COLUMNS[family])
    layouts = _DISTRIBUTION_BIN_LAYOUTS[family]
    if available_columns is not None:
        for bins in layouts:
            if total_column in available_columns and all(
                column in available_columns for column, _, _ in bins
            ):
                return total_column, bins
    return total_column, layouts[0]


def _attach_dynamic_pop_share(
    *,
    xwalk: pd.DataFrame,
    task: ResampleTask,
    ctx: ExecutionContext,
    step_notes: list[str] | None = None,
) -> pd.DataFrame:
    """Populate pop_share from a transform's declared population source."""
    if task.transform_id is None:
        return xwalk
    if "pop_share" in xwalk.columns and xwalk["pop_share"].notna().any():
        return xwalk

    transform = _get_transform(ctx.recipe, task.transform_id)
    reqs = get_weighted_transform_requirements(transform)
    if reqs is None:
        return xwalk
    population_source, population_field = reqs

    source_key = _XWALK_JOIN_KEYS.get(task.effective_geometry.type)
    if source_key is None or source_key not in xwalk.columns:
        raise ExecutorError(
            f"Transform '{task.transform_id}' cannot derive pop_share for "
            f"geometry type '{task.effective_geometry.type}'."
        )

    weights_df = _load_support_dataset_for_year(
        ctx=ctx,
        dataset_id=population_source,
        year=task.year,
    )
    weights_geo_col = _resolve_geo_column(
        weights_df,
        ctx.recipe.datasets[population_source].geo_column,
    )
    if population_field not in weights_df.columns:
        raise ExecutorError(
            f"Dataset '{population_source}' year {task.year}: missing "
            f"population field '{population_field}'. "
            f"Available: {sorted(weights_df.columns)}"
        )

    target_col = _detect_xwalk_target_col(xwalk, source_key)
    weights = weights_df[[weights_geo_col, population_field]].copy()
    if _needs_ct_planning_to_legacy_alignment(
        xwalk=xwalk,
        source_values=weights[weights_geo_col],
        source_key=source_key,
    ):
        legacy_vintage = (
            int(task.effective_geometry.vintage)
            if task.effective_geometry.vintage is not None
            else CT_LEGACY_COUNTY_VINTAGE
        )
        ct_bridge = _load_ct_county_alignment_crosswalk(
            ctx=ctx,
            legacy_vintage=legacy_vintage,
        )
        _record_step_note(
            ctx,
            step_notes,
            "Connecticut special-case alignment applied: translated "
            f"planning-region population_source '{population_source}' to "
            "legacy counties before deriving pop_share.",
        )
        weights = _translate_ct_planning_values_to_legacy(
            df=weights,
            geo_col=weights_geo_col,
            value_columns=[population_field],
            crosswalk=ct_bridge,
            year_value=task.year if "year" in weights_df.columns else None,
        )
    weights = weights.rename(columns={weights_geo_col: source_key})
    weights[population_field] = pd.to_numeric(
        weights[population_field],
        errors="coerce",
    )

    enriched = xwalk.merge(weights, on=source_key, how="left")
    group_sum = enriched.groupby(target_col)[population_field].transform("sum")
    enriched["pop_share"] = np.where(
        group_sum > 0,
        enriched[population_field] / group_sum,
        np.nan,
    )
    enriched.attrs = xwalk.attrs.copy()
    enriched.attrs["dynamic_pop_share"] = True
    return enriched.drop(columns=[population_field])


def _resample_identity(
    df: pd.DataFrame,
    task: ResampleTask,
) -> pd.DataFrame:
    """Identity resample: passthrough with column standardisation."""
    geo_col = _resolve_geo_column(df, task.geo_column)
    derived_measures = task.derived_measures or {}
    derived_required_columns = sorted(
        {
            column_name
            for config in derived_measures.values()
            for column_name in derived_measure_required_columns(
                config,
                available_columns=set(df.columns),
            )
        }
    )
    _validate_columns(
        df,
        [*task.measures, *derived_required_columns],
        task.dataset_id,
        task.year,
    )
    observation_measures = set(task.measures).intersection(
        {*PIT_OBSERVATION_COLUMNS, PIT_SHELTERED_OBSERVED_COLUMN}
    )
    if observation_measures:
        raise ExecutorError(
            "PIT observation metadata cannot be configured as numeric measures: "
            f"{sorted(observation_measures)}. Keep these columns as metadata."
        )

    passthrough_cols = (
        [
            column for column in df.columns
            if column not in {geo_col, "geo_id", *task.measures, task.year_column, "year"}
        ]
        if task.preserve_metadata
        else [
            column
            for column in (
                *_ACS1_IMPUTATION_PASSTHROUGH_COLUMNS,
                *PIT_OBSERVATION_COLUMNS,
                PIT_SHELTERED_OBSERVED_COLUMN,
            )
            if column in df.columns and column not in task.measures
        ]
    )
    cols = [geo_col] + task.measures + passthrough_cols
    if (
        task.year_column == "acs1_vintage"
        and task.year_column in df.columns
        and task.year_column not in cols
    ):
        cols.insert(1, task.year_column)
    if "year" in df.columns and "year" not in cols:
        insert_at = 2 if len(cols) > 1 and cols[1] == task.year_column else 1
        cols.insert(insert_at, "year")

    result = df[cols].copy()
    if derived_measures:
        derived = _derive_identity_measures(df, task)
        for column in derived.columns:
            result[column] = derived[column].to_numpy()
    if geo_col != "geo_id":
        result = result.rename(columns={geo_col: "geo_id"})
    if task.preserve_metadata and geo_col == "area_id":
        result["area_id"] = result["geo_id"]
    if "year" not in result.columns:
        result["year"] = task.year
    return result


def _derive_identity_measures(
    df: pd.DataFrame,
    task: ResampleTask,
) -> pd.DataFrame:
    """Derive row-wise measures for identity-resampled native geography data."""
    rows: dict[str, list[object]] = {}
    for output_name, config in (task.derived_measures or {}).items():
        derived_type = config.get("type", "rate_from_weighted_counts")
        if derived_type != "quantile_from_distribution":
            raise ExecutorError(
                f"Identity resample for '{task.dataset_id}' year {task.year}: "
                f"derived measure '{output_name}' uses unsupported type "
                f"{derived_type!r}. Identity resampling supports only "
                "quantile_from_distribution derived measures."
            )
        total_column, bins = _distribution_total_and_bins(
            config,
            available_columns=set(df.columns),
        )
        values: list[object] = []
        diagnostics: list[str] = []
        for _, row in df.iterrows():
            value, diagnostic = _quantile_from_bins(
                row,
                total_column=total_column,
                bins=bins,
                quantile=float(config["quantile"]),
            )
            diagnostic["family"] = config.get("distribution_family")
            diagnostic["total_column"] = total_column
            diagnostic["bin_layout"] = _distribution_bin_layout_name(
                config.get("distribution_family"),
                bins,
            )
            values.append(value)
            diagnostics.append(json.dumps(diagnostic, sort_keys=True))
        rows[output_name] = values
        diagnostic_output = config.get("diagnostic_output_column")
        if diagnostic_output is not None:
            rows[str(diagnostic_output)] = diagnostics
    return pd.DataFrame(rows, index=df.index)


def _metadata_value(series: pd.Series) -> object:
    values = sorted(series.dropna().astype(str).unique())
    if not values:
        return None
    if len(values) == 1:
        return values[0]
    return json.dumps(values)


def _flag_value(series: pd.Series) -> object:
    nonmissing = series.dropna()
    if nonmissing.empty:
        return None
    return bool(nonmissing.astype(bool).any())


def _aggregate_acs1_imputation_passthrough(
    merged: pd.DataFrame,
    *,
    target_col: str,
) -> pd.DataFrame | None:
    columns = [
        column for column in _ACS1_IMPUTATION_PASSTHROUGH_COLUMNS if column in merged.columns
    ]
    if not columns:
        return None

    rows: list[dict[str, object]] = []
    for geo_id, group in merged.groupby(target_col):
        row: dict[str, object] = {target_col: geo_id}
        for column in columns:
            if column in ACS1_IMPUTATION_FLAG_COLUMNS:
                row[column] = _flag_value(group[column])
            else:
                row[column] = _metadata_value(group[column])
        rows.append(row)
    return pd.DataFrame(rows)


def _aggregate_pit_observation_passthrough(
    merged: pd.DataFrame,
    xwalk: pd.DataFrame,
    *,
    target_col: str,
    source_key: str,
    weight_column: str,
) -> pd.DataFrame | None:
    """Carry PIT declarations through additive rollups using expected members."""
    pit_metadata_columns = [*PIT_OBSERVATION_COLUMNS, PIT_SHELTERED_OBSERVED_COLUMN]
    observation_columns = [column for column in pit_metadata_columns if column in merged]
    if not observation_columns:
        return None
    if not any(column in {"pit_total", "pit_sheltered", "pit_unsheltered"} for column in merged):
        return None

    positive_members = xwalk.loc[
        pd.to_numeric(xwalk[weight_column], errors="coerce").gt(0),
        [target_col, source_key],
    ].dropna().drop_duplicates()
    expected_by_target = {
        target: set(group[source_key].astype(str))
        for target, group in positive_members.groupby(target_col)
    }

    rows: list[dict[str, object]] = []
    for target, group in merged.groupby(target_col, sort=False):
        expected = expected_by_target.get(target, set())
        contributors = group.loc[
            pd.to_numeric(group[weight_column], errors="coerce").gt(0)
        ].copy()
        contributors["coc_id"] = contributors[source_key].astype(str)
        metadata = aggregate_pit_count_metadata(
            contributors,
            expected_coc_count=len(expected),
            expected_coc_ids=expected,
        )
        rows.append({target_col: target, **metadata})
    result = pd.DataFrame(rows, columns=[target_col, *pit_metadata_columns])
    result["count_types"] = result["count_types"].astype("string")
    for column in (
        *PIT_OBSERVATION_COLUMNS[1:],
        PIT_SHELTERED_OBSERVED_COLUMN,
    ):
        result[column] = result[column].astype("boolean")
    return result


def _resample_aggregate(
    df: pd.DataFrame,
    xwalk: pd.DataFrame,
    task: ResampleTask,
) -> pd.DataFrame:
    """Aggregate resample: many-to-few via crosswalk weights."""
    geo_col = _resolve_geo_column(df, task.geo_column)
    derived_measures = task.derived_measures or {}
    derived_required_columns = sorted(
        {
            column_name
            for config in derived_measures.values()
            for column_name in derived_measure_required_columns(
                config,
                available_columns=set(df.columns),
            )
        }
    )
    _validate_columns(
        df,
        [*task.measures, *derived_required_columns],
        task.dataset_id,
        task.year,
    )
    observation_measures = set(task.measures).intersection(
        {*PIT_OBSERVATION_COLUMNS, PIT_SHELTERED_OBSERVED_COLUMN}
    )
    if observation_measures:
        raise ExecutorError(
            "PIT observation metadata cannot be configured as numeric measures: "
            f"{sorted(observation_measures)}. Keep these columns as metadata."
        )

    # Determine join key in crosswalk based on effective geometry type
    geo_type = task.effective_geometry.type
    xwalk_key = _XWALK_JOIN_KEYS.get(geo_type)
    if xwalk_key is None or xwalk_key not in xwalk.columns:
        raise ExecutorError(
            f"Resample aggregate for '{task.dataset_id}' year {task.year}: "
            f"crosswalk does not have expected join key '{xwalk_key}' "
            f"for geometry type '{geo_type}'. "
            f"Crosswalk columns: {sorted(xwalk.columns)}"
        )

    base_weight_col = task.weight_column or "area_share"
    if base_weight_col not in xwalk.columns:
        declared_weight_col = (
            str(xwalk["share_column"].dropna().iloc[0])
            if "share_column" in xwalk.columns and xwalk["share_column"].notna().any()
            else None
        )
        if declared_weight_col is not None and declared_weight_col in xwalk.columns:
            base_weight_col = declared_weight_col
    if base_weight_col not in xwalk.columns:
        raise ExecutorError(
            "Crosswalk missing weight column for aggregate resampling. "
            f"Available: {sorted(xwalk.columns)}"
        )
    pit_measure_columns = {"pit_total", "pit_sheltered", "pit_unsheltered"}
    selected_pit_measures = pit_measure_columns.intersection(task.measures)
    has_pit_source_metadata = bool(
        {*PIT_OBSERVATION_COLUMNS, PIT_SHELTERED_OBSERVED_COLUMN}.intersection(df.columns)
    )
    if has_pit_source_metadata and selected_pit_measures:
        crosswalk_weights = pd.to_numeric(xwalk[base_weight_col], errors="coerce").to_numpy(
            dtype="float64"
        )
        if not np.isfinite(crosswalk_weights).all() or (crosswalk_weights < 0).any():
            raise ExecutorError(
                "PIT additive rollups require finite, nonnegative crosswalk weights "
                f"in '{base_weight_col}' so contributor status matches the numeric sum."
            )
    has_pop_share = "pop_share" in xwalk.columns and xwalk["pop_share"].notna().any()

    # Detect the target geography column in the crosswalk
    target_col = _detect_xwalk_target_col(xwalk, xwalk_key)
    xwalk_contract = frame_annotation_contract(xwalk)
    annual_notes = (
        xwalk_contract if xwalk_contract is not None
        and not is_b2010_coverage_contract(xwalk_contract) else None
    )
    if annual_notes is not None and "coc_id" not in {xwalk_key, target_col}:
        raise ExecutorError(
            "Annual HUD crosswalk annotation bindings require CoC contributor IDs."
        )

    # Merge dataset with crosswalk
    xwalk_cols = [target_col, xwalk_key, base_weight_col]
    if "pop_share" in xwalk.columns and base_weight_col != "pop_share":
        xwalk_cols.append("pop_share")
    merged = df.merge(
        xwalk[xwalk_cols],
        left_on=geo_col,
        right_on=xwalk_key,
        how="inner",
    )

    if merged.empty:
        raise ExecutorError(
            f"Resample aggregate for '{task.dataset_id}' year {task.year}: "
            f"zero rows after joining dataset ({geo_col}) with crosswalk "
            f"({xwalk_key}). Check that geo-ID formats match."
        )

    # Resolve per-measure aggregation methods
    measure_aggs: dict[str, str] = task.measure_aggregations or {m: "sum" for m in task.measures}
    has_pit_metadata = bool(
        {*PIT_OBSERVATION_COLUMNS, PIT_SHELTERED_OBSERVED_COLUMN}.intersection(merged.columns)
    )
    if has_pit_metadata and selected_pit_measures:
        unsupported = sorted(
            measure for measure in selected_pit_measures
            if measure_aggs.get(measure, "sum") != "sum"
        )
        if unsupported:
            raise ExecutorError(
                "PIT observation metadata can only accompany additive sum rollups; "
                f"unsupported aggregation for {unsupported}."
            )

    source_year_col = None
    if frame_annotation_contract(df) is not None:
        source_year_col = next(
            (column for column in (task.year_column, "year") if column in merged.columns),
            None,
        )
        if source_year_col is None:
            raise ExecutorError(
                "Annotated aggregate input needs a retained source-year column."
            )
        acs_passthrough = [
            column for column in _ACS1_IMPUTATION_PASSTHROUGH_COLUMNS
            if column in merged.columns
        ]
        pit_passthrough = (
            [*PIT_OBSERVATION_COLUMNS, PIT_SHELTERED_OBSERVED_COLUMN]
            if has_pit_metadata and selected_pit_measures else []
        )
        for columns, operation in (
            (acs_passthrough, "ACS1 imputation metadata"),
            (pit_passthrough, "PIT observation metadata"),
        ):
            if columns and has_applicable_annotation_on_columns(
                df, columns, geography_column=geo_col, year_column=source_year_col,
            ):
                raise ExecutorError(
                    f"Annotated aggregate input has a caveat bound to {operation}; "
                    "that passthrough operation does not yet map its exact source "
                    "dependencies. Prepare the metadata with its annotations upstream."
                )

    numeric_columns = list(dict.fromkeys([*task.measures, *derived_required_columns]))

    # Convert measures to float64 to handle nullable Pandas types (Int64, Float64)
    for m in numeric_columns:
        before_notna = merged[m].notna().sum()
        merged[m] = pd.to_numeric(merged[m], errors="coerce").astype("float64")
        lost = before_notna - merged[m].notna().sum()
        if lost > 0:
            warnings.warn(
                f"Dataset '{task.dataset_id}' year {task.year}: "
                f"{lost} non-numeric value(s) in measure '{m}' coerced to NaN.",
                stacklevel=2,
            )
    merged[base_weight_col] = merged[base_weight_col].astype("float64")
    if "pop_share" in merged.columns:
        merged["pop_share"] = pd.to_numeric(merged["pop_share"], errors="coerce").astype("float64")
    # Group measures by aggregation method for efficient dispatch
    agg_groups: dict[str, list[str]] = {}
    for m, agg in measure_aggs.items():
        agg_groups.setdefault(agg, []).append(m)

    # Aggregate per geography unit, per method
    result_parts: list[pd.DataFrame] = []
    for agg, measures in agg_groups.items():
        if agg == "sum":
            part = merged.copy()
            for m in measures:
                part[m] = part[m] * part[base_weight_col]
            result_parts.append(
                part.groupby(target_col)[measures].sum(min_count=1).reset_index(),
            )
        elif agg == "mean":
            result_parts.append(merged.groupby(target_col)[measures].mean().reset_index())
        elif agg == "weighted_mean":
            weight_col = "pop_share" if has_pop_share else base_weight_col
            rows = []
            for geo_id, group in merged.groupby(target_col):
                w = group[weight_col].values
                w_sum = w.sum()
                row: dict[str, object] = {target_col: geo_id}
                for m in measures:
                    vals = group[m].values
                    mask = ~np.isnan(vals)
                    if w_sum > 0 and mask.any():
                        row[m] = (vals[mask] * w[mask]).sum() / w[mask].sum()
                    else:
                        row[m] = None
                rows.append(row)
            result_parts.append(pd.DataFrame(rows))
        else:
            raise ExecutorError(
                f"Unsupported aggregation method '{agg}' for dataset '{task.dataset_id}'."
            )

    if derived_measures:
        weight_col = base_weight_col
        derived_rows = []
        for geo_id, group in merged.groupby(target_col):
            row: dict[str, object] = {target_col: geo_id}
            weight = group[weight_col]
            for output_name, config in derived_measures.items():
                derived_type = config.get("type", "rate_from_weighted_counts")
                if derived_type == "quantile_from_distribution":
                    total_column, bins = _distribution_total_and_bins(
                        config,
                        available_columns=set(group.columns),
                    )
                    weighted_distribution: dict[str, object] = {}
                    distribution_columns = [total_column, *[column for column, _, _ in bins]]
                    valid_weight = weight.notna()
                    for column in distribution_columns:
                        valid = group[column].notna() & valid_weight
                        weighted_distribution[column] = (
                            group.loc[valid, column] * weight.loc[valid]
                        ).sum()
                    value, diagnostic = _quantile_from_bins(
                        pd.Series(weighted_distribution),
                        total_column=total_column,
                        bins=bins,
                        quantile=float(config["quantile"]),
                    )
                    diagnostic["family"] = config.get("distribution_family")
                    diagnostic["total_column"] = total_column
                    diagnostic["bin_layout"] = _distribution_bin_layout_name(
                        config.get("distribution_family"),
                        bins,
                    )
                    row[output_name] = value
                    diagnostic_output = config.get("diagnostic_output_column")
                    if diagnostic_output is not None:
                        row[str(diagnostic_output)] = json.dumps(diagnostic, sort_keys=True)
                    continue

                if derived_type != "rate_from_weighted_counts":
                    raise ExecutorError(
                        f"Unsupported derived measure type "
                        f"{derived_type!r} for '{output_name}'."
                    )
                denom_col = str(config["denominator_column"])
                numerator_col = config.get("source_numerator_column")
                numerator_cols = config.get("source_numerator_columns")
                numerator_output = config.get("numerator_output_column")
                if numerator_cols is not None:
                    numerator_cols = [str(column) for column in numerator_cols]
                    valid = group[denom_col].notna() & weight.notna()
                    for column in numerator_cols:
                        valid &= group[column].notna()
                    weighted_numerator = (
                        group.loc[valid, numerator_cols].sum(axis=1) * weight.loc[valid]
                    ).sum()
                elif numerator_col is not None:
                    numerator_col = str(numerator_col)
                    valid = group[numerator_col].notna() & group[denom_col].notna() & weight.notna()
                    weighted_numerator = (group.loc[valid, numerator_col] * weight.loc[valid]).sum()
                else:
                    rate_col = str(config["source_rate_column"])
                    valid = group[rate_col].notna() & group[denom_col].notna() & weight.notna()
                    weighted_numerator = (
                        group.loc[valid, rate_col] * group.loc[valid, denom_col] * weight.loc[valid]
                    ).sum()
                weighted_denominator = (group.loc[valid, denom_col] * weight.loc[valid]).sum()
                if numerator_output is not None:
                    row[str(numerator_output)] = weighted_numerator
                row[output_name] = (
                    weighted_numerator / weighted_denominator if weighted_denominator > 0 else None
                )
            derived_rows.append(row)
        result_parts.append(pd.DataFrame(derived_rows))

    passthrough_part = _aggregate_acs1_imputation_passthrough(
        merged,
        target_col=target_col,
    )
    if passthrough_part is not None:
        result_parts.append(passthrough_part)

    pit_passthrough = None
    if has_pit_metadata and selected_pit_measures:
        pit_passthrough = _aggregate_pit_observation_passthrough(
            merged,
            xwalk,
            target_col=target_col,
            source_key=xwalk_key,
            weight_column=base_weight_col,
        )
        if pit_passthrough is not None:
            result_parts.append(pit_passthrough)

    # Merge all result parts on target column
    result = result_parts[0]
    for part in result_parts[1:]:
        result = result.merge(part, on=target_col, how="outer")

    if target_col != "geo_id":
        result = result.rename(columns={target_col: "geo_id"})
    result["year"] = task.year
    if source_year_col is not None:
        clear_frame_annotation_contract(result)
    if annual_notes is not None:
        pairs = list(dict.fromkeys(["coc_id", target_col]))
        contributor_rows = merged[pairs].assign(year=task.year)
        contributors = {}
        for measure in task.measures:
            agg = measure_aggs.get(measure, "sum")
            contributor_weight = (
                "pop_share" if agg == "weighted_mean" and has_pop_share
                else base_weight_col
            )
            valid = merged[measure].notna()
            if agg != "mean":
                valid &= merged[contributor_weight].gt(0)
            uses_membership = agg == "mean" or (
                contributor_weight == "pop_share" and xwalk.attrs.get("dynamic_pop_share")
            )
            contributors[measure] = (
                None if uses_membership else contributor_weight, contributor_rows.loc[valid],
            )
        weight = merged[base_weight_col].gt(0)
        for output_name, config in derived_measures.items():
            derived_type = config.get("type", "rate_from_weighted_counts")
            if derived_type == "quantile_from_distribution":
                total_column, bins = _distribution_total_and_bins(
                    config, available_columns=set(merged.columns)
                )
                columns = [total_column, *[column for column, _, _ in bins]]
                valid = weight & merged[columns].notna().any(axis=1)
                entry = (base_weight_col, contributor_rows.loc[valid])
                contributors[str(output_name)] = entry
                diagnostic_output = config.get("diagnostic_output_column")
                if diagnostic_output is not None:
                    contributors[str(diagnostic_output)] = entry
                continue
            denominator = str(config["denominator_column"])
            numerator_columns = config.get("source_numerator_columns")
            numerator_column = config.get("source_numerator_column")
            if numerator_columns is not None:
                required = [denominator, *[str(column) for column in numerator_columns]]
            elif numerator_column is not None:
                required = [denominator, str(numerator_column)]
            else:
                required = [
                    denominator,
                    str(config["source_rate_column"]),
                ]
            valid = weight & merged[required].notna().all(axis=1)
            entry = (base_weight_col, contributor_rows.loc[valid])
            contributors[str(output_name)] = entry
            numerator_output = config.get("numerator_output_column")
            if numerator_output is not None:
                contributors[str(numerator_output)] = entry
        if pit_passthrough is not None:
            expected = xwalk.loc[
                pd.to_numeric(xwalk[base_weight_col], errors="coerce").gt(0), pairs,
            ].assign(year=task.year)
            for column in pit_passthrough.columns.drop(target_col):
                contributors[column] = (base_weight_col, expected)
        result = bind_crosswalk_aggregate_contributors(
            result,
            annual_notes,
            contributors,
            target_geo_column=target_col,
        )
    if source_year_col is not None:
        source_contributors: dict[str, tuple[str, pd.DataFrame]] = {}
        for measure in task.measures:
            aggregation = measure_aggs.get(measure, "sum")
            valid = merged[measure].notna()
            weight_for_measure = (
                "pop_share" if aggregation == "weighted_mean" and has_pop_share
                else base_weight_col
            )
            if aggregation != "mean":
                effective_weight = pd.to_numeric(merged[weight_for_measure], errors="coerce")
                valid &= effective_weight.notna() & effective_weight.ne(0)
            rows = merged.loc[valid, [geo_col, source_year_col, target_col]].copy()
            rows["_output_year"] = task.year
            rows = rows.rename(columns={target_col: "output_geo", "_output_year": "output_year"})
            source_contributors[measure] = (measure, rows)
        if source_contributors:
            result = bind_source_aggregate_contributors(
                result, df, source_contributors,
                source_geo_column=geo_col, source_year_column=source_year_col,
                output_geo_column="output_geo", output_year_column="output_year",
            )
    return result


def _resample_allocate(
    df: pd.DataFrame,
    xwalk: pd.DataFrame,
    task: ResampleTask,
) -> pd.DataFrame:
    """Allocate resample: few-to-many via crosswalk weights."""
    geo_col = _resolve_geo_column(df, task.geo_column)
    _validate_columns(df, task.measures, task.dataset_id, task.year)
    observation_measures = set(task.measures).intersection(
        {*PIT_OBSERVATION_COLUMNS, PIT_SHELTERED_OBSERVED_COLUMN}
    )
    if observation_measures:
        raise ExecutorError(
            "PIT observation metadata cannot be configured as numeric measures: "
            f"{sorted(observation_measures)}. Keep these columns as metadata."
        )
    if {*PIT_OBSERVATION_COLUMNS, PIT_SHELTERED_OBSERVED_COLUMN}.intersection(df.columns):
        raise ExecutorError(
            "Recipe allocate resampling does not support contributor-aware PIT metadata. "
            "Use identity or additive aggregate resampling for PIT inputs."
        )

    # For allocate, the target geometry is finer-grained.
    # The crosswalk connects target (fine) <-> source (coarse).
    target_type = task.to_geometry.type
    target_key = _XWALK_JOIN_KEYS.get(target_type)
    if target_key is None or target_key not in xwalk.columns:
        raise ExecutorError(
            f"Resample allocate for '{task.dataset_id}' year {task.year}: "
            f"crosswalk does not have target key '{target_key}' "
            f"for target geometry '{target_type}'. "
            f"Crosswalk columns: {sorted(xwalk.columns)}"
        )

    weight_col = "area_share"
    if weight_col not in xwalk.columns:
        raise ExecutorError(
            f"Crosswalk missing weight column '{weight_col}'. Available: {sorted(xwalk.columns)}"
        )

    # Detect the source geography column in the crosswalk
    source_col = _detect_xwalk_target_col(xwalk, target_key)

    # Merge dataset (coarse) with crosswalk
    merged = df.merge(
        xwalk[[source_col, target_key, weight_col]],
        left_on=geo_col,
        right_on=source_col,
        how="inner",
    )

    if merged.empty:
        raise ExecutorError(
            f"Resample allocate for '{task.dataset_id}' year {task.year}: zero rows after join."
        )

    # Allocate: distribute source value by weight
    for m in task.measures:
        merged[m] = merged[m] * merged[weight_col]

    result = merged[[target_key] + task.measures].copy()
    result = result.rename(columns={target_key: "geo_id"})
    result["year"] = task.year
    if frame_annotation_contract(df) is not None:
        if result.duplicated(["geo_id", "year"]).any():
            raise ExecutorError(
                "Annotated allocate resampling produced duplicate output geography/year cells; "
                "the exact source dependencies cannot be represented unambiguously."
            )
        clear_frame_annotation_contract(result)
        source_year_col = next(
            (column for column in (task.year_column, "year") if column in merged.columns),
            None,
        )
        if source_year_col is None:
            raise ExecutorError(
                "Annotated allocate input needs a retained source-year column so "
                "exact contributing cells can be rebound."
            )
        source_contributors: dict[str, tuple[str, pd.DataFrame]] = {}
        effective_weight = pd.to_numeric(merged[weight_col], errors="coerce")
        for measure in task.measures:
            valid = merged[measure].notna() & effective_weight.notna() & effective_weight.ne(0)
            rows = merged.loc[valid, [geo_col, source_year_col, target_key]].copy()
            rows["output_year"] = task.year
            rows = rows.rename(columns={target_key: "output_geo"})
            source_contributors[measure] = (measure, rows)
        result = bind_source_aggregate_contributors(
            result, df, source_contributors,
            source_geo_column=geo_col, source_year_column=source_year_col,
            output_geo_column="output_geo", output_year_column="output_year",
        )
    return result
