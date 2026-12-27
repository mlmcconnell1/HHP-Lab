"""Recipe execution orchestrator.

Given a validated RecipeV1 and pipeline id, resolves the execution plan
via the planner and executes materialize → resample → join tasks in
deterministic order.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pyarrow as pa
import typer

from hhplab.geographies.coc.ct_planning_regions import CT_LEGACY_COUNTY_VINTAGE
from hhplab.recipe.cache import RecipeCache
from hhplab.recipe.executor import population as population_execution
from hhplab.recipe.executor.annotations import (
    bind_b2010_panel_coverage,
    frame_column_map,
    has_annotations,
    propagate_annotations,
    reassign_annotation_year,
    renamed_column_map,
    resolve_annotation_geo_column,
    resolve_b2010_crosswalk_coverage,
)
from hhplab.recipe.executor.core import (
    ExecutionContext,
    ExecutorError,
    PipelineResult,
    StepResult,
    _classify_path,
    _echo,
    _get_transform,
    _record_step_note,
)
from hhplab.recipe.executor.inputs import (
    _apply_temporal_filter,
    _filter_to_year,
    _load_support_dataset_for_year,
    _reject_implicit_static_broadcast,
    _resolve_geo_column,
    _resolve_year_column,
    _validate_columns,
    _validate_input_dataset_provenance,
    validate_prepared_panel_input,
)
from hhplab.recipe.executor.inputs import (
    record_dataset_year_metadata as _record_dataset_year_metadata,
)
from hhplab.recipe.executor.manifest import (
    _build_manifest,
    _build_provenance,
    _deduplicate_assets,
    _recipe_output_dirname,
    _resolve_containment_output_file,
    _resolve_map_output_file,
    _resolve_msa_coc_coverage_output_file,  # noqa: F401
    _resolve_panel_output_file,
    _resolve_pipeline_target,
    _target_geometry_metadata,
    resolve_pipeline_artifacts,
)
from hhplab.recipe.executor.panel import (
    AssembledPanel as _AssembledPanel,  # noqa: F401  (public re-export)
)
from hhplab.recipe.executor.panel import (
    apply_cohort_selector as _apply_cohort_selector,  # noqa: F401  (public re-export)
)
from hhplab.recipe.executor.panel import (
    assemble_panel as _assemble_panel,  # noqa: F401  (public re-export)
)
from hhplab.recipe.executor.panel import (
    canonicalize_panel_for_target as _canonicalize_panel_for_target,  # noqa: F401
)
from hhplab.recipe.executor.panel import (
    resolve_panel_aliases as _resolve_panel_aliases,  # noqa: F401
)
from hhplab.recipe.executor.persistence import (
    persist_containment as _persist_containment,
)
from hhplab.recipe.executor.persistence import (
    persist_diagnostics as _persist_diagnostics,
)
from hhplab.recipe.executor.persistence import (
    persist_msa_coc_coverage as _persist_msa_coc_coverage,
)
from hhplab.recipe.executor.persistence import (
    persist_msa_coc_sites as _persist_msa_coc_sites,
)
from hhplab.recipe.executor.persistence import (
    persist_outputs as _persist_outputs,
)
from hhplab.recipe.executor.resample import (
    _XWALK_JOIN_KEYS,
    _XWALK_NON_GEO_COLS,
    _attach_dynamic_pop_share,
    _detect_xwalk_target_col,
    _load_ct_county_alignment_crosswalk,
    _needs_ct_planning_to_legacy_alignment,
    _resample_aggregate,
    _resample_allocate,
    _resample_identity,
    _translate_ct_planning_values_to_legacy,
    derived_measure_required_columns,
)
from hhplab.recipe.executor.transforms import (
    _generated_metro_transform_path,
    _identify_coc_and_base,
    _identify_metro_and_base,
    _identify_msa_and_base,
    _materialize_generated_metro_transform,
    _materialize_generated_msa_transform,
    _resolve_metro_transform_df,
    _resolve_transform_path,
)
from hhplab.recipe.manifest import (
    AssetRecord,
)
from hhplab.recipe.planner import (
    ExecutionPlan,
    JoinTask,
    MaterializeTask,
    PlannerError,
    ResampleTask,
    resolve_plan,
)
from hhplab.recipe.recipe_schema import (
    RecipeV1,
    TemporalFilter,
)
from hhplab.storage.config import StorageConfig, load_config

# Re-export the core primitives so ``from hhplab.recipe.executor import
# ExecutorError`` (and similar imports used by tests, the CLI, and third-
# party callers) keep resolving.  The canonical home is ``executor.core``;
# importing from there avoids the partial-initialization cycle that used
# to hit direct submodule imports (coclab-l6be).
__all__ = [
    "ExecutionContext",
    "ExecutorError",
    "PipelineResult",
    "StepResult",
    "_classify_path",
    "_echo",
    "_get_transform",
    "_record_step_note",
    # Submodule re-exports preserved for backwards compatibility.
    "_XWALK_JOIN_KEYS",
    "_XWALK_NON_GEO_COLS",
    "_AssembledPanel",
    "_apply_cohort_selector",
    "_apply_temporal_filter",
    "_assemble_panel",
    "_attach_dynamic_pop_share",
    "_build_manifest",
    "_build_provenance",
    "_canonicalize_panel_for_target",
    "_deduplicate_assets",
    "_detect_xwalk_target_col",
    "_filter_to_year",
    "_generated_metro_transform_path",
    "_identify_coc_and_base",
    "_identify_metro_and_base",
    "_identify_msa_and_base",
    "_load_ct_county_alignment_crosswalk",
    "_load_support_dataset_for_year",
    "_materialize_generated_metro_transform",
    "_materialize_generated_msa_transform",
    "_needs_ct_planning_to_legacy_alignment",
    "_resolve_map_output_file",
    "_resolve_containment_output_file",
    "_persist_diagnostics",
    "_persist_containment",
    "_persist_outputs",
    "_recipe_output_dirname",
    "_reject_implicit_static_broadcast",
    "_resample_aggregate",
    "_resample_allocate",
    "_resample_identity",
    "_resolve_geo_column",
    "_resolve_metro_transform_df",
    "_resolve_panel_aliases",
    "_resolve_panel_output_file",
    "_resolve_pipeline_target",
    "_resolve_transform_path",
    "_resolve_year_column",
    "_target_geometry_metadata",
    "_translate_ct_planning_values_to_legacy",
    "_validate_columns",
    # Orchestration entry points defined in this module.
    "execute_recipe",
    "resolve_pipeline_artifacts",
]

_is_pep_decennial_tract_mediated_population_task = (
    population_execution.is_pep_decennial_tract_mediated_population_task
)
_normalize_recipe_population_measure = population_execution.normalize_recipe_population_measure
_rename_conflicting_population_columns = population_execution.rename_conflicting_population_columns
_resample_pep_decennial_tract_mediated_population = (
    population_execution.resample_pep_decennial_tract_mediated_population
)


# ---------------------------------------------------------------------------
# Step executors
# ---------------------------------------------------------------------------


def _execute_materialize(
    task: MaterializeTask,
    ctx: ExecutionContext,
) -> StepResult:
    """Resolve or verify transform artifacts on disk.

    For each transform_id, maps the transform spec to a canonical
    crosswalk file path and checks whether it exists.  Stores resolved
    paths in ``ctx.transform_paths`` for subsequent resample steps.
    """
    detail = f"materialize transforms: {task.transform_ids}"
    _echo(ctx, f"  [materialize] {detail}")

    for tid in task.transform_ids:
        generation_error: str | None = None
        transform = None
        for candidate in ctx.recipe.transforms:
            if candidate.id == tid:
                transform = candidate
                break
        try:
            path = _resolve_transform_path(
                tid,
                ctx.recipe,
                ctx.project_root,
            )
        except ExecutorError as exc:
            return StepResult(
                step_kind="materialize",
                detail=detail,
                success=False,
                error=str(exc),
            )

        metro_ref, _base_ref = (
            _identify_metro_and_base(transform.from_, transform.to)
            if transform is not None
            else (None, None)
        )
        msa_ref, _msa_base_ref = (
            _identify_msa_and_base(transform.from_, transform.to)
            if transform is not None
            else (None, None)
        )
        if metro_ref is not None and not path.exists():
            try:
                path = _materialize_generated_metro_transform(
                    tid,
                    ctx.recipe,
                    ctx.project_root,
                )
            except ExecutorError as exc:
                generation_error = str(exc)
        elif msa_ref is not None:
            try:
                path = _materialize_generated_msa_transform(
                    tid,
                    ctx.recipe,
                    ctx.project_root,
                )
            except ExecutorError as exc:
                generation_error = str(exc)

        if path.exists():
            _echo(ctx, f"    reuse: {path.relative_to(ctx.project_root)}")
            ctx.transform_paths[tid] = path
            identity = ctx.cache.file_identity(path)
            xwalk_root, xwalk_rel = _classify_path(path, ctx)
            ctx.consumed_assets.append(
                AssetRecord(
                    role="crosswalk",
                    path=xwalk_rel,
                    sha256=identity.sha256,
                    size=identity.size,
                    root=xwalk_root,
                    transform_id=tid,
                )
            )
        else:
            return StepResult(
                step_kind="materialize",
                detail=detail,
                success=False,
                error=(
                    generation_error
                    if generation_error is not None
                    else (
                        f"Transform '{tid}' artifact not found at "
                        f"{path.relative_to(ctx.project_root)}. "
                        "Run 'hhplab generate xwalks' to build CoC crosswalks "
                        "first, or ensure the metro definition artifacts exist "
                        "for metro transforms."
                    )
                ),
            )

    return StepResult(step_kind="materialize", detail=detail, success=True)


def _execute_resample(
    task: ResampleTask,
    ctx: ExecutionContext,
) -> StepResult:
    """Execute a resample step (identity/aggregate/allocate).

    Loads the input dataset, applies the resampling method, validates
    required columns, and stores the result in ``ctx.intermediates``.
    """
    detail = f"resample {task.dataset_id} year={task.year} method={task.method}"
    step_notes: list[str] = []
    if task.transform_id:
        detail += f" via={task.transform_id}"
    if task.weighting_variety:
        detail += f" weighting={task.weighting_variety}"
    _echo(ctx, f"  [resample] {detail}")

    # Load input dataset
    if task.input_path is None:
        return StepResult(
            step_kind="resample",
            detail=detail,
            success=False,
            error=(
                f"Dataset '{task.dataset_id}' year {task.year}: no input path resolved by planner."
            ),
        )

    input_file = ctx.project_root / task.input_path
    if not input_file.exists():
        return StepResult(
            step_kind="resample",
            detail=detail,
            success=False,
            error=(
                f"Dataset '{task.dataset_id}' year {task.year}: "
                f"input file not found at {task.input_path}"
            ),
        )

    try:
        _validate_input_dataset_provenance(
            ctx=ctx,
            dataset_id=task.dataset_id,
            effective_geometry=task.effective_geometry,
            input_path=task.input_path,
        )
        dataset_spec = ctx.recipe.datasets.get(task.dataset_id)
        if (
            dataset_spec is not None
            and dataset_spec.provider == "hhplab"
            and dataset_spec.product == "prepared_panel"
        ):
            df = validate_prepared_panel_input(dataset_spec, ctx.project_root)
        else:
            df = ctx.cache.read_parquet(input_file)
        if (
            ctx.recipe.datasets.get(task.dataset_id) is not None
            and ctx.recipe.datasets[task.dataset_id].provider == "hhplab"
            and ctx.recipe.datasets[task.dataset_id].product == "augmented_msa_panel"
        ):
            from hhplab.recipe.schema_common import expand_year_spec as expand_augmented_year_spec
            from hhplab.sources.augmented_msa_panel import validate_augmented_msa_panel_frame

            spec = ctx.recipe.datasets[task.dataset_id]
            validate_augmented_msa_panel_frame(
                df,
                roster_version=str(spec.params["roster_version"]),
                area_ids=spec.params.get("area_ids"),
                required_measures=spec.params.get("required_measures"),
                years=sorted({
                    year for year in expand_augmented_year_spec(ctx.recipe.universe)
                    if spec.years is None or year in expand_augmented_year_spec(spec.years)
                }),
                label=f"Dataset '{task.dataset_id}' at {task.input_path}",
            )
    except (FileNotFoundError, OSError, pa.ArrowInvalid) as exc:
        return StepResult(
            step_kind="resample",
            detail=detail,
            success=False,
            error=(
                f"Dataset '{task.dataset_id}' year {task.year}: "
                f"failed to read {task.input_path}: {exc}"
            ),
        )
    except (ExecutorError, ValueError) as exc:
        return StepResult(
            step_kind="resample",
            detail=detail,
            success=False,
            error=str(exc),
        )

    # Record consumed asset (deduplicated by path later in manifest)
    identity = ctx.cache.file_identity(input_file)
    ds_root, ds_rel = _classify_path(input_file, ctx)
    ctx.consumed_assets.append(
        AssetRecord(
            role="dataset",
            path=ds_rel,
            sha256=identity.sha256,
            size=identity.size,
            root=ds_root,
            dataset_id=task.dataset_id,
        )
    )

    # Apply temporal filter if declared for this dataset
    filt = ctx.recipe.filters.get(task.dataset_id)
    if filt is not None and isinstance(filt, TemporalFilter):
        try:
            df = _apply_temporal_filter(
                df,
                filt,
                task.year,
                task.dataset_id,
                year_column=task.year_column,
                geo_column=task.geo_column,
            )
        except (ExecutorError, ValueError) as exc:
            return StepResult(
                step_kind="resample",
                detail=detail,
                success=False,
                error=str(exc),
            )

    source_df = df.copy()

    dataset_spec = ctx.recipe.datasets.get(task.dataset_id)
    if (
        dataset_spec is not None
        and dataset_spec.provider == "hhplab"
        and dataset_spec.product == "augmented_msa_panel"
    ):
        required_measures = dataset_spec.params.get("required_measures", [])
        missing_required = sorted(set(required_measures) - set(df.columns))
        if missing_required:
            return StepResult(
                step_kind="resample",
                detail=detail,
                success=False,
                error=(
                    f"Augmented MSA dataset '{task.dataset_id}' is missing required measure "
                    f"columns {missing_required}; rebuild the panel from the pinned roster "
                    "and controls."
                ),
            )
        selected_area_ids = dataset_spec.params.get("area_ids")
        if selected_area_ids is not None:
            df = df.loc[df["area_id"].astype(str).isin(selected_area_ids)].copy()
        period = dataset_spec.params.get("unemployment_period", "annual_M13")
        selected_rate = f"unemployment_rate_{period.lower()}"
        if selected_rate not in df:
            return StepResult(
                step_kind="resample",
                detail=detail,
                success=False,
                error=(
                    f"Augmented MSA dataset '{task.dataset_id}' lacks {selected_rate!r} for "
                    f"unemployment_period={period!r}; rebuild controls with the pinned inputs."
                ),
            )
        df["unemployment_rate"] = df[selected_rate]
        df["unemployment_rate_period"] = period
        source_df = df.copy()

    if has_annotations(df) and task.method != "identity" and task.derived_measures:
        return StepResult(
            step_kind="resample",
            detail=detail,
            success=False,
            error=(
                f"Dataset '{task.dataset_id}' year {task.year}: annotated {task.method!r} "
                "resampling with derived measures is unsupported because exact source "
                "dependencies for derived outputs are not mapped. Split the operation "
                "or prepare the annotated derived artifact upstream."
            ),
        )

    # Filter to the target year if the dataset has a year column
    year_col = _resolve_year_column(df, task.year_column)
    static_broadcast_error = _reject_implicit_static_broadcast(
        ctx=ctx,
        task=task,
        year_column=year_col,
    )
    if static_broadcast_error is not None:
        return StepResult(
            step_kind="resample",
            detail=detail,
            success=False,
            error=static_broadcast_error,
        )
    if year_col is not None:
        resolved_vintage = None
        filtered_df = _filter_to_year(df, year_col, task.year)
        if filtered_df.empty:
            ds = ctx.recipe.datasets.get(task.dataset_id)
            unique_year_values: list[str] = []
            if (
                ds is not None
                and ds.provider == "census"
                and ds.product == "acs1"
                and year_col == "acs1_vintage"
            ):
                source_years = df[year_col].dropna()
                if not source_years.empty:
                    numeric_years = pd.to_numeric(source_years, errors="coerce")
                    if numeric_years.notna().all():
                        unique_year_values = [
                            str(int(value))
                            for value in sorted(numeric_years.astype("int64").unique())
                        ]
                    else:
                        unique_year_values = sorted(source_years.astype(str).unique().tolist())
            if len(unique_year_values) == 1:
                resolved_vintage = unique_year_values[0]
                df = df.copy()
                _record_step_note(
                    ctx,
                    step_notes,
                    f"Dataset '{task.dataset_id}' year {task.year}: using lagged "
                    f"ACS1 vintage {resolved_vintage} from the resolved input file.",
                )
            else:
                return StepResult(
                    step_kind="resample",
                    detail=detail,
                    success=False,
                    error=(
                        f"Dataset '{task.dataset_id}' year {task.year}: "
                        f"no rows after filtering {year_col}=={task.year}."
                    ),
                )
        else:
            df = filtered_df
        if has_annotations(df):
            source_year_col = "year" if "year" in df.columns else year_col
            source_years = pd.to_numeric(
                df[source_year_col],
                errors="coerce",
            )
            if source_years.isna().any() or not source_years.eq(task.year).all():
                expected_vintage = task.year - 1
                known_acs_lag = (
                    task.method == "identity"
                    and resolved_vintage == str(expected_vintage)
                    and source_years.notna().all()
                    and source_years.eq(expected_vintage).all()
                )
                if not known_acs_lag:
                    return StepResult(
                        step_kind="resample", detail=detail, success=False,
                        error=(
                            f"Dataset '{task.dataset_id}' year {task.year}: annotated input "
                            "would change its source year keys. Materialize an explicit "
                            "annotation year mapping before applying a lag or year reassignment."
                        ),
                    )
                try:
                    source_geo = resolve_annotation_geo_column(df, task.geo_column)
                    if source_geo is None:
                        raise ValueError("annotated ACS1 input requires a resolved geography key")
                    df = reassign_annotation_year(
                        df,
                        geography_column=source_geo,
                        source_year_column=source_year_col,
                        target_year=task.year,
                    )
                except ValueError as exc:
                    return StepResult(
                        step_kind="resample", detail=detail, success=False, error=str(exc),
                    )
        df = df.copy()
        df["year"] = task.year

    _record_dataset_year_metadata(task=task, ctx=ctx, df=df)

    try:
        if task.method == "identity":
            result_df = _resample_identity(df, task)
            source_geo = (
                resolve_annotation_geo_column(df, task.geo_column)
                if has_annotations(df)
                else _resolve_geo_column(df, task.geo_column)
            )
            if source_geo is None:
                raise ValueError(
                    "annotated identity resampling requires a resolved source geography key"
                )
            source_columns = frame_column_map(df, result_df)
            if source_geo in df.columns and "geo_id" in result_df.columns:
                source_columns[source_geo] = "geo_id"
            annotation_sources = [(df, source_columns, source_geo, "year")]
            for output_name, config in (task.derived_measures or {}).items():
                required_columns = derived_measure_required_columns(
                    config, available_columns=set(df.columns),
                )
                for destination in (output_name, config.get("diagnostic_output_column")):
                    if destination is not None and destination in result_df.columns:
                        aliases = {column: destination for column in required_columns}
                        annotation_sources.append((df, aliases, source_geo, "year"))
            result_df = propagate_annotations(
                result_df, annotation_sources,
                output_geo_column="geo_id",
            )
        elif task.method in ("aggregate", "allocate"):
            # Load crosswalk
            if task.transform_id is None:
                return StepResult(
                    step_kind="resample",
                    detail=detail,
                    success=False,
                    error=(
                        f"Dataset '{task.dataset_id}' year {task.year}: "
                        f"method={task.method} requires a transform but "
                        f"none was resolved."
                    ),
                )
            xwalk_path = ctx.transform_paths.get(task.transform_id)
            if xwalk_path is None:
                return StepResult(
                    step_kind="resample",
                    detail=detail,
                    success=False,
                    error=(
                        f"Transform '{task.transform_id}' not materialized. "
                        f"Ensure a materialize step runs first."
                    ),
                )
            try:
                xwalk = ctx.cache.read_parquet(
                    xwalk_path, reject_annotations=task.method != "aggregate"
                )
                boundary_coverage = (
                    resolve_b2010_crosswalk_coverage(xwalk, xwalk_path, ctx)
                    if task.method == "aggregate" else None
                )
                xwalk = _attach_dynamic_pop_share(
                    xwalk=xwalk,
                    task=task,
                    ctx=ctx,
                    step_notes=step_notes,
                )
            except (FileNotFoundError, OSError, pa.ArrowInvalid) as exc:
                return StepResult(
                    step_kind="resample",
                    detail=detail,
                    success=False,
                    error=(
                        f"Dataset '{task.dataset_id}' year {task.year}: "
                        f"failed to read crosswalk "
                        f"'{task.transform_id}': {exc}"
                    ),
                )
            except ExecutorError as exc:
                return StepResult(
                    step_kind="resample",
                    detail=detail,
                    success=False,
                    error=str(exc),
                )

            if task.method == "aggregate":
                if _is_pep_decennial_tract_mediated_population_task(task, ctx):
                    if has_annotations(df):
                        raise ExecutorError(
                            "Annotated source inputs cannot use the decennial PEP tract-mediated "
                            "population transform until exact county-to-tract dependencies are "
                            "mapped. Prepare the transformed population artifact upstream."
                        )
                    result_df = _resample_pep_decennial_tract_mediated_population(
                        source_df,
                        xwalk,
                        task,
                    )
                else:
                    if task.effective_geometry.type == "county":
                        measure_aggs = task.measure_aggregations or {
                            measure: "sum" for measure in task.measures
                        }
                        non_sum_measures = [
                            measure
                            for measure in task.measures
                            if measure_aggs.get(measure, "sum") != "sum"
                        ]
                        if task.derived_measures:
                            non_sum_measures.extend(sorted(task.derived_measures))
                        geo_col = _resolve_geo_column(df, task.geo_column)
                        if _needs_ct_planning_to_legacy_alignment(
                            xwalk=xwalk,
                            source_values=df[geo_col],
                            source_key="county_fips",
                        ):
                            if has_annotations(df):
                                raise ExecutorError(
                                    "Annotated inputs cannot use the Connecticut planning-region "
                                    "to legacy-county value remap because exact annotation "
                                    "dependencies are not mapped. Prepare the remapped artifact "
                                    "with annotations before recipe execution."
                                )
                            if non_sum_measures:
                                raise ExecutorError(
                                    f"Resample aggregate for '{task.dataset_id}' "
                                    f"year {task.year}: Connecticut planning-region "
                                    "county inputs require legacy-county alignment, "
                                    "but the current recipe uses non-sum measures "
                                    f"{non_sum_measures}. Add an explicit CT "
                                    "compatibility mapping for those measures."
                                )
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
                                "Connecticut special-case alignment applied: "
                                f"translated planning-region dataset "
                                f"'{task.dataset_id}' to legacy counties before "
                                "aggregate resampling.",
                            )
                            derived_required_columns = (
                                sorted(
                                    {
                                        column_name
                                        for config in task.derived_measures.values()
                                        for column_name in derived_measure_required_columns(
                                            config,
                                            available_columns=set(df.columns),
                                        )
                                    }
                                )
                                if task.derived_measures
                                else []
                            )
                            value_columns = list(
                                dict.fromkeys(
                                    [
                                        *task.measures,
                                        *derived_required_columns,
                                    ]
                                )
                            )
                            df = _translate_ct_planning_values_to_legacy(
                                df=df[[geo_col, *value_columns]].copy(),
                                geo_col=geo_col,
                                value_columns=value_columns,
                                crosswalk=ct_bridge,
                                year_value=task.year if "year" in df.columns else None,
                            )
                    result_df = _resample_aggregate(df, xwalk, task)
                bind_b2010_panel_coverage(
                    result_df, boundary_coverage, geo_column="geo_id",
                    columns=[column for column in result_df if column not in {"geo_id", "year"}],
                )
            else:
                result_df = _resample_allocate(df, xwalk, task)
        else:
            return StepResult(
                step_kind="resample",
                detail=detail,
                success=False,
                error=f"Unknown resample method '{task.method}'.",
            )
    except (ExecutorError, ValueError) as exc:
        return StepResult(
            step_kind="resample",
            detail=detail,
            success=False,
            error=str(exc),
            notes=step_notes,
        )
    try:
        before_population_normalization = result_df
        result_df = _normalize_recipe_population_measure(
            result_df,
            task=task,
            ctx=ctx,
        )
        if has_annotations(before_population_normalization):
            result_df = propagate_annotations(
                result_df,
                [(before_population_normalization, frame_column_map(
                    before_population_normalization,
                    result_df,
                    aliases={"population": "total_population"},
                ))],
            )
    except ValueError as exc:
        return StepResult(
            step_kind="resample",
            detail=detail,
            success=False,
            error=str(exc),
            notes=step_notes,
        )

    # Store intermediate. Multi-variety tract-mediated resamples reuse the same
    # dataset/year key, so keep each requested variety as side-by-side columns.
    intermediate_key = (task.dataset_id, task.year)
    if task.weighting_variety is not None and task.weighting_variety_count > 1:
        suffix = f"__w{task.weighting_variety}"
        derived_output_cols = []
        for output_name, config in (task.derived_measures or {}).items():
            derived_output_cols.append(output_name)
            numerator_output = config.get("numerator_output_column")
            if numerator_output is not None:
                derived_output_cols.append(str(numerator_output))
        rename_cols = {
            measure: f"{measure}{suffix}"
            for measure in [*task.measures, *derived_output_cols]
            if measure in result_df.columns
        }
        original_result = result_df
        result_df = result_df.rename(columns=rename_cols)
        result_df = propagate_annotations(
            result_df,
            [(original_result, frame_column_map(
                original_result, result_df, aliases=rename_cols,
            ))],
        )
        if intermediate_key in ctx.intermediates:
            merge_keys = [
                key
                for key in ("geo_id", "year")
                if key in ctx.intermediates[intermediate_key].columns and key in result_df.columns
            ]
            if not merge_keys:
                return StepResult(
                    step_kind="resample",
                    detail=detail,
                    success=False,
                    error=(
                        f"Dataset '{task.dataset_id}' year {task.year}: "
                        "cannot merge tract-mediated weighting varieties "
                        "because no common geo/year keys are present."
                    ),
                    notes=step_notes,
                )
            prior = ctx.intermediates[intermediate_key]
            current = result_df
            result_df = prior.merge(
                current,
                on=merge_keys,
                how="outer",
            )
            result_df = propagate_annotations(
                result_df,
                [
                    (prior, frame_column_map(prior, result_df, suffix="_x")),
                    (current, frame_column_map(current, result_df, suffix="_y")),
                ],
            )
    ctx.intermediates[intermediate_key] = result_df
    return StepResult(
        step_kind="resample",
        detail=detail,
        success=True,
        notes=step_notes,
    )


def _execute_join(
    task: JoinTask,
    ctx: ExecutionContext,
) -> StepResult:
    """Execute a join step (merge resampled datasets for a year).

    Looks up intermediates for each dataset at the given year and
    performs an outer join on the specified keys.  Stores the result
    back in ``ctx.intermediates`` keyed as ``("__joined__", year)``.
    """
    detail = f"join datasets={task.datasets} year={task.year} on={task.join_on}"
    _echo(ctx, f"  [join] {detail}")

    frames: list[pd.DataFrame] = []
    for ds_id in task.datasets:
        key = (ds_id, task.year)
        if key not in ctx.intermediates:
            return StepResult(
                step_kind="join",
                detail=detail,
                success=False,
                error=(
                    f"Intermediate for dataset '{ds_id}' year {task.year} "
                    f"not found. Ensure a resample step produces it first."
                ),
            )
        frames.append(ctx.intermediates[key])

    if not frames:
        return StepResult(
            step_kind="join",
            detail=detail,
            success=False,
            error="No datasets to join.",
        )
    original_frames = list(frames)
    frames = _rename_conflicting_population_columns(frames, task.datasets, ctx)
    try:
        frames = [
            propagate_annotations(
                renamed,
                [(original, renamed_column_map(original, renamed))],
            )
            for original, renamed in zip(original_frames, frames, strict=True)
        ]
    except ValueError as exc:
        return StepResult(
            step_kind="join",
            detail=detail,
            success=False,
            error=f"Cannot preserve annotated bindings through population aliases: {exc}",
        )

    # Use the available join keys that exist in all frames
    join_keys = [k for k in task.join_on if all(k in f.columns for f in frames)]
    if not join_keys:
        return StepResult(
            step_kind="join",
            detail=detail,
            success=False,
            error=(
                f"None of the join keys {task.join_on} are present in all intermediate datasets."
            ),
        )

    # Progressive outer join
    merged = frames[0]
    source_maps: list[tuple[pd.DataFrame, dict[str, str]]] = [
        (frames[0], {column: column for column in frames[0].columns})
    ]
    for frame in frames[1:]:
        overlap = (set(merged.columns) & set(frame.columns)) - set(join_keys)
        merged = merged.merge(frame, on=join_keys, how="outer")
        for _source, column_map in source_maps:
            for source_column, output_column in column_map.items():
                if output_column in overlap:
                    column_map[source_column] = f"{output_column}_x"
        right_map = {
            column: f"{column}_y" if column in overlap else column
            for column in frame.columns
        }
        source_maps.append((frame, right_map))
    try:
        merged = propagate_annotations(merged, source_maps)
    except ValueError as exc:
        return StepResult(
            step_kind="join",
            detail=detail,
            success=False,
            error=f"Cannot preserve annotated bindings through join: {exc}",
        )

    ctx.intermediates[("__joined__", task.year)] = merged
    return StepResult(step_kind="join", detail=detail, success=True)


# ---------------------------------------------------------------------------
# Output persistence
# ---------------------------------------------------------------------------

# Panel assembly lives in ``executor.panel`` and the persistence path
# (parquet writes, manifest sidecar, diagnostics JSON) lives in
# ``executor.persistence``.  Both are imported at the top of this module
# and re-exported under their original underscored names for backwards
# compatibility with tests and CLI callers.


def _persist_map_output(
    plan: ExecutionPlan,
    ctx: ExecutionContext,
) -> StepResult:
    """Render a recipe-native HTML map artifact."""
    output_file = _resolve_map_output_file(
        ctx.recipe,
        plan.pipeline_id,
        ctx.project_root,
        storage_config=ctx.storage_config,
    )
    _pipeline, target = _resolve_pipeline_target(ctx.recipe, plan.pipeline_id)
    try:
        from hhplab.viz.map_folium import render_recipe_map

        rendered = render_recipe_map(
            target,
            project_root=ctx.project_root,
            out_html=output_file,
        )
    except (FileNotFoundError, ValueError) as exc:
        return StepResult(
            step_kind="persist_map",
            detail=f"persist map: {output_file}",
            success=False,
            error=str(exc),
        )

    try:
        display = str(rendered.relative_to(ctx.project_root))
    except ValueError:
        display = str(rendered)

    return StepResult(
        step_kind="persist_map",
        detail=f"persist map: {display}",
        success=True,
    )


# ---------------------------------------------------------------------------
# Pipeline orchestrator
# ---------------------------------------------------------------------------


def _execute_plan(
    plan: ExecutionPlan,
    recipe: RecipeV1,
    project_root: Path,
    *,
    cache: RecipeCache | None = None,
    quiet: bool = False,
    storage_config: StorageConfig | None = None,
) -> PipelineResult:
    """Execute all tasks in a resolved plan in deterministic order.

    Order: materialize → resample → join → persist.
    Stops on first failure and reports context.
    """
    ctx = ExecutionContext(
        project_root=project_root,
        recipe=recipe,
        cache=cache or RecipeCache(),
        storage_config=storage_config,
        quiet=quiet,
    )
    result = PipelineResult(pipeline_id=plan.pipeline_id)

    # Phase 1: materialize
    for task in plan.materialize_tasks:
        step = _execute_materialize(task, ctx)
        result.steps.append(step)
        if not step.success:
            return result

    # Phase 2: resample
    for task in plan.resample_tasks:
        step = _execute_resample(task, ctx)
        result.steps.append(step)
        if not step.success:
            return result

    # Phase 3: join
    for task in plan.join_tasks:
        step = _execute_join(task, ctx)
        result.steps.append(step)
        if not step.success:
            return result

    # A versioned materialized panel is already joined by area/year at its
    # source boundary. Let it serve directly as the pipeline result when it is
    # the only resampled dataset, while keeping ordinary recipes' explicit
    # join behavior unchanged.
    if not plan.join_tasks:
        tasks_by_year: dict[int, list[ResampleTask]] = {}
        for task in plan.resample_tasks:
            tasks_by_year.setdefault(task.year, []).append(task)
        for year, tasks in tasks_by_year.items():
            if len(tasks) != 1 or not tasks[0].preserve_metadata:
                continue
            source = ctx.intermediates.get((tasks[0].dataset_id, year))
            if source is not None:
                ctx.intermediates[("__joined__", year)] = source

    # Phase 4: persist declared outputs.
    pipeline = next(
        (p for p in ctx.recipe.pipelines if p.id == plan.pipeline_id),
        None,
    )
    target = None
    if pipeline is not None:
        target = next(
            (t for t in ctx.recipe.targets if t.id == pipeline.target),
            None,
        )
    declared_outputs = target.outputs if target is not None else ["panel"]

    has_msa_coc_panel = target is not None and target.msa_coc_panel is not None
    has_msa_fractional_rollup = target is not None and target.msa_fractional_rollup is not None
    has_materialized_identity_panel = any(
        task.preserve_metadata for task in plan.resample_tasks
    ) and not plan.join_tasks
    if (
        plan.join_tasks
        or has_msa_coc_panel
        or has_msa_fractional_rollup
        or has_materialized_identity_panel
    ):
        if "panel" in declared_outputs:
            step = _persist_outputs(plan, ctx)
            result.steps.append(step)
            if not step.success:
                return result

        if "diagnostics" in declared_outputs:
            step = _persist_diagnostics(plan, ctx)
            result.steps.append(step)
            if not step.success:
                return result

    if "map" in declared_outputs:
        step = _persist_map_output(plan, ctx)
        result.steps.append(step)
        if not step.success:
            return result

    if "containment" in declared_outputs:
        step = _persist_containment(plan, ctx)
        result.steps.append(step)
        if not step.success:
            return result

    if "msa_coc_sites" in declared_outputs:
        step = _persist_msa_coc_sites(plan, ctx)
        result.steps.append(step)
        if not step.success:
            return result

    if "msa_coc_coverage" in declared_outputs:
        step = _persist_msa_coc_coverage(plan, ctx)
        result.steps.append(step)
        if not step.success:
            return result

    return result


def execute_recipe(
    recipe: RecipeV1,
    project_root: Path | None = None,
    *,
    cache: RecipeCache | None = None,
    quiet: bool = False,
    storage_config: StorageConfig | None = None,
) -> list[PipelineResult]:
    """Execute all pipelines in a recipe.

    Parameters
    ----------
    recipe : RecipeV1
        A validated recipe.
    project_root : Path | None
        Project root for resolving dataset paths.  Defaults to cwd.
    cache : RecipeCache | None
        Asset cache.  Pass ``RecipeCache(enabled=False)`` to disable
        caching.  Defaults to an enabled cache.
    quiet : bool
        Suppress progress output (for JSON mode).
    storage_config : StorageConfig | None
        Storage root configuration.  Defaults to ``load_config()``.

    Returns
    -------
    list[PipelineResult]
        One result per pipeline.

    Raises
    ------
    ExecutorError
        If a planner or runtime error occurs.  The message includes
        pipeline and step context for actionable diagnostics.  The
        exception's ``partial_results`` attribute contains results for
        all pipelines (including the failed ones), so callers can
        inspect what succeeded.
    """
    if project_root is None:
        project_root = Path.cwd()
    if cache is None:
        cache = RecipeCache()
    if storage_config is None:
        storage_config = load_config(
            project_root=project_root,
            recipe_output_root=recipe.output_root,
            recipe_base_dir=recipe.source_base_dir,
        )

    results: list[PipelineResult] = []
    errors: list[str] = []

    def _log(msg: str) -> None:
        if not quiet:
            typer.echo(msg)

    for pipeline in recipe.pipelines:
        _log(f"\nExecuting pipeline '{pipeline.id}'...")

        # Resolve the execution plan
        try:
            plan = resolve_plan(recipe, pipeline.id)
        except PlannerError as exc:
            msg = f"Pipeline '{pipeline.id}': planning failed: {exc}"
            errors.append(msg)
            _log(f"  {msg}")
            # Record a failed result so partial_results is complete
            results.append(
                PipelineResult(
                    pipeline_id=pipeline.id,
                    steps=[
                        StepResult(
                            step_kind="plan",
                            detail=f"planning failed: {exc}",
                            success=False,
                            error=str(exc),
                        )
                    ],
                )
            )
            continue

        task_count = len(plan.materialize_tasks) + len(plan.resample_tasks) + len(plan.join_tasks)
        _log(f"  Resolved {task_count} tasks")

        # Execute the plan
        result = _execute_plan(
            plan,
            recipe,
            project_root,
            cache=cache,
            quiet=quiet,
            storage_config=storage_config,
        )
        results.append(result)

        if result.success:
            _log(f"  Pipeline '{pipeline.id}' completed: {len(result.steps)} steps OK")
        else:
            failed = next(s for s in result.steps if not s.success)
            msg = f"Pipeline '{pipeline.id}': step failed: [{failed.step_kind}] {failed.detail}" + (
                f" — {failed.error}" if failed.error else ""
            )
            errors.append(msg)

    if errors:
        raise ExecutorError(
            "; ".join(errors),
            partial_results=results,
        )

    return results
