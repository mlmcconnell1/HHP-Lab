"""CLI command group for aggregating source datasets into standalone CoC artifacts.

Provides commands for ACS, ZORI, PEP, and PIT aggregation. These
commands validate inputs, resolve explicit year parameters, and delegate
to the corresponding pipeline module.

Outputs go to ``data/curated/<dataset>/``. For end-to-end orchestration,
prefer ``hhplab build recipe`` which materializes recipe outputs under
the configured recipe output root.
"""

from __future__ import annotations

import hashlib
import tempfile
from pathlib import Path
from typing import Annotated, Literal

import pandas as pd
import typer

from hhplab.recipe.year_spec import parse_year_spec
from hhplab.storage.paths import curated_root

aggregate_app = typer.Typer(
    name="aggregate",
    help=(
        "Create standalone CoC analysis inputs for inspection or as prerequisites. "
        "Use `build recipe` for production panel builds."
    ),
    no_args_is_help=True,
)

# ---------------------------------------------------------------------------
# Valid alignment modes per dataset
# ---------------------------------------------------------------------------

PEP_ALIGN_MODES = ("as_of_july", "lagged")
PIT_ALIGN_MODES = ("point_in_time_jan", "to_calendar_year")
ACS_ALIGN_MODES = ("vintage_end_year", "window_center_year")
ZORI_ALIGN_MODES = ("monthly_native", "pit_january", "calendar_year_average")
CDC_OVERDOSE_ALIGN_MODES = ("january_trailing_12_months",)
COVARIATE_ALIGN_MODES = ("native_year",)


# ---------------------------------------------------------------------------
def _validate_align(align: str, valid_modes: tuple[str, ...], dataset: str) -> None:
    """Validate that *align* is one of *valid_modes* for *dataset*."""
    if align not in valid_modes:
        typer.echo(
            f"Error: Invalid alignment mode '{align}' for {dataset}. "
            f"Valid modes: {', '.join(valid_modes)}",
            err=True,
        )
        raise typer.Exit(2)


def _resolve_years(years: str | None) -> list[int]:
    """Parse the required ``--years`` spec."""
    if years is not None:
        try:
            return parse_year_spec(years)
        except ValueError as exc:
            typer.echo(f"Error: {exc}", err=True)
            raise typer.Exit(2) from exc

    typer.echo(
        "Error: --years is required. Use an explicit year spec such as '2018-2024'.",
        err=True,
    )
    raise typer.Exit(2)


def _parse_column_list(columns: str) -> tuple[str, ...]:
    parsed = tuple(column.strip() for column in columns.split(",") if column.strip())
    if not parsed:
        typer.echo(
            "Error: --columns must contain at least one additive measure column.",
            err=True,
        )
        raise typer.Exit(2)
    return parsed


def _resolve_boundary_vintage_map(
    years: list[int],
    boundary_vintages: str | None,
) -> dict[int, str]:
    """Resolve PIT year -> CoC boundary vintage mapping."""
    if boundary_vintages is None:
        return {year: str(year) for year in years}

    resolved: dict[int, str] = {}
    requested = set(years)
    for raw_token in boundary_vintages.split(","):
        token = raw_token.strip()
        if not token:
            continue
        if ":" in token:
            year_spec, boundary = token.split(":", maxsplit=1)
            boundary = boundary.strip()
        else:
            year_spec = token
            boundary = token
        if not boundary:
            raise ValueError(
                f"Invalid --boundary-vintages token {token!r}: boundary vintage is empty."
            )
        try:
            token_years = parse_year_spec(year_spec.strip())
        except ValueError as exc:
            raise ValueError(
                f"Invalid --boundary-vintages token {token!r}: {exc}"
            ) from exc
        for year in token_years:
            if year not in requested:
                continue
            if year in resolved:
                raise ValueError(
                    f"Year {year} appears in multiple --boundary-vintages tokens."
                )
            resolved[year] = boundary
    missing = sorted(requested - set(resolved))
    if missing:
        raise ValueError(
            "--boundary-vintages must cover every requested year. "
            f"Missing years: {missing}."
        )
    return resolved


def _resolve_source_dataset_id(source: Path, source_dataset_id: str | None) -> str:
    if source_dataset_id:
        return source_dataset_id
    if source.parent.name and source.parent.name != ".":
        return source.parent.name
    return source.stem.split("__", maxsplit=1)[0]


def _resolve_coc_measure_year_column(df: pd.DataFrame, requested: str | None) -> str:
    if requested is not None:
        if requested in df.columns:
            return requested
        typer.echo(
            f"Error: --year-column '{requested}' not found. Available: {list(df.columns)}",
            err=True,
        )
        raise typer.Exit(2)
    if "year" in df.columns:
        return "year"
    fallback_columns = [column for column in ("hic_year", "pit_year") if column in df.columns]
    if len(fallback_columns) == 1:
        return fallback_columns[0]
    year_like_columns = [
        column
        for column in df.columns
        if column.endswith("_year") and pd.api.types.is_numeric_dtype(df[column])
    ]
    if len(year_like_columns) == 1:
        return year_like_columns[0]
    typer.echo(
        "Error: CoC measure source must have a year column. Use --year-column to select "
        f"one. Available: {list(df.columns)}",
        err=True,
    )
    raise typer.Exit(2)


def _format_bad_year_values(values: pd.Series, *, limit: int = 5) -> str:
    normalized = values.astype("string").fillna("<null>")
    unique_values = normalized.drop_duplicates().head(limit).tolist()
    suffix = ", ..." if values.drop_duplicates().shape[0] > limit else ""
    return ", ".join(str(value) for value in unique_values) + suffix


def _coerce_coc_measure_years(source_df: pd.DataFrame, year_column: str) -> list[int]:
    raw_years = source_df[year_column]
    numeric_years = pd.to_numeric(raw_years, errors="coerce")
    invalid_mask = numeric_years.isna() | ((numeric_years % 1) != 0)
    if invalid_mask.any():
        invalid_values = _format_bad_year_values(raw_years.loc[invalid_mask])
        raise ValueError(
            f"Source year column '{year_column}' must contain non-null integer years. "
            f"Invalid values: {invalid_values}. Clean the source parquet or pass "
            "--year-column with a numeric year column."
        )
    return sorted({int(year) for year in numeric_years.astype(int).unique()})


def _emit_coc_measure_error(message: str, *, output_json: bool, exit_code: int) -> None:
    if output_json:
        import json

        typer.echo(json.dumps({"status": "error", "message": message}))
    else:
        typer.echo(f"Error: {message}", err=True)
    raise typer.Exit(exit_code)


def _resolve_rollup_boundary_vintage(
    boundary_vintage: str | None,
    years: list[int],
) -> str:
    if boundary_vintage is not None:
        return str(boundary_vintage)
    if len(set(years)) == 1:
        return str(years[0])
    raise ValueError(
        "--boundary-vintage is required when the source contains multiple years.",
    )


def _covariate_coverage_warnings(
    coverage_policy: dict[str, object] | None,
) -> list[dict[str, object]]:
    if not coverage_policy:
        return []
    below_count = int(coverage_policy.get("below_threshold_count") or 0)
    if below_count == 0 or coverage_policy.get("action") != "warn":
        return []
    return [
        {
            "code": "covariate_msa_partial_coverage",
            "message": (
                f"{below_count} MSA covariate row(s) have coverage_ratio below "
                f"{coverage_policy.get('min_coverage_ratio')}; inspect or filter before "
                "interpreting cross-MSA comparisons."
            ),
            "below_threshold_count": below_count,
            "min_coverage_ratio": coverage_policy.get("min_coverage_ratio"),
            "min_observed_coverage_ratio": coverage_policy.get(
                "min_observed_coverage_ratio"
            ),
        }
    ]


@aggregate_app.command("covariate")
def aggregate_covariate(
    source: Annotated[
        str,
        typer.Option("--source", help="Covariate source id; see `hhplab list covariates`."),
    ],
    align: Annotated[
        str,
        typer.Option("--align", help="Temporal alignment mode. One of: native_year."),
    ] = "native_year",
    years: Annotated[
        str | None,
        typer.Option("--years", help="Optional year spec such as '2018-2024'."),
    ] = None,
    curated_path: Annotated[
        Path | None,
        typer.Option("--curated-path", help="Curated covariate parquet path."),
    ] = None,
    output_dir: Annotated[
        Path | None,
        typer.Option("--output-dir", "-o", help="Output directory for panel artifact."),
    ] = None,
    target_geo: Annotated[
        str,
        typer.Option(
            "--target-geo",
            help="Target geography for covariate output: coc, county, state, or msa.",
        ),
    ] = "coc",
    msa_definition_version: Annotated[
        str,
        typer.Option(
            "--msa-definition-version",
            help="MSA definition version for --target-geo msa.",
        ),
    ] = "census_msa_2023",
    county_population_path: Annotated[
        Path | None,
        typer.Option(
            "--county-population-path",
            help="PEP county population parquet used as weights for --target-geo msa.",
        ),
    ] = None,
    data_root: Annotated[
        Path | None,
        typer.Option("--data-root", help="Data root containing curated MSA/PEP artifacts."),
    ] = None,
    min_coverage_ratio: Annotated[
        float | None,
        typer.Option(
            "--min-coverage-ratio",
            help=(
                "Minimum acceptable coverage_ratio for --target-geo msa. "
                "Defaults to 1.0 for warning/reporting; pass null from API callers "
                "or omit dropping to keep all rows."
            ),
        ),
    ] = 1.0,
    drop_below_min_coverage: Annotated[
        bool,
        typer.Option(
            "--drop-below-min-coverage",
            help="Drop MSA covariate rows whose coverage_ratio is below --min-coverage-ratio.",
        ),
    ] = False,
    force: Annotated[
        bool,
        typer.Option("--force", "-f", help="Rebuild even if output already exists."),
    ] = False,
    output_json: Annotated[
        bool,
        typer.Option("--json", help="Emit structured JSON."),
    ] = False,
) -> None:
    """Validate and materialize an expanded covariate source as panel-ready parquet."""
    import json

    from hhplab.covariates.aggregate import (
        aggregate_covariate_source,
        default_covariate_panel_path,
    )
    from hhplab.storage.provenance import read_provenance

    _validate_align(align, COVARIATE_ALIGN_MODES, "covariate")
    parsed_years = parse_year_spec(years) if years is not None else None
    try:
        expected_output_path = default_covariate_panel_path(source, output_dir=output_dir)
        skipped_existing_output = expected_output_path.exists() and not force
        result_path = aggregate_covariate_source(
            source,
            curated_path=curated_path,
            output_dir=output_dir,
            years=parsed_years,
            target_geo=target_geo,
            msa_definition_version=msa_definition_version,
            county_population_path=county_population_path,
            data_root=data_root,
            min_coverage_ratio=min_coverage_ratio,
            drop_below_min_coverage=drop_below_min_coverage,
            force=force,
        )
        row_count = len(pd.read_parquet(result_path))
        provenance = read_provenance(result_path)
        provenance_extra = provenance.extra if provenance is not None else {}
        coverage_policy = provenance_extra.get("coverage_policy")
        coverage_diagnostics = provenance_extra.get("coverage_diagnostics")
    except (FileNotFoundError, KeyError, ValueError) as exc:
        if output_json:
            typer.echo(json.dumps({"status": "error", "message": str(exc)}))
            raise typer.Exit(2) from exc
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(2) from exc

    payload = {
        "status": "ok",
        "dataset": "covariate",
        "source_id": source,
        "align": align,
        "target_geo": target_geo,
        "msa_definition_version": msa_definition_version if target_geo == "msa" else None,
        "county_population_path": (
            str(county_population_path) if county_population_path is not None else None
        ),
        "years": parsed_years,
        "output_path": str(result_path),
        "rebuilt": not skipped_existing_output,
        "skipped_existing_output": skipped_existing_output,
        "row_count": row_count,
        "coverage_policy": coverage_policy,
        "coverage_diagnostics": coverage_diagnostics,
        "warnings": _covariate_coverage_warnings(coverage_policy),
    }
    if output_json:
        typer.echo(json.dumps(payload))
        return
    if skipped_existing_output:
        typer.echo(
            "Covariate aggregation skipped existing output; pass --force to rebuild: "
            f"{result_path}"
        )
        return
    typer.echo(f"Covariate aggregation complete: {result_path}")


# ---------------------------------------------------------------------------
# cdc-overdose
# ---------------------------------------------------------------------------


@aggregate_app.command("cdc-overdose")
def aggregate_cdc_overdose(
    align: Annotated[
        str,
        typer.Option(
            "--align",
            help="Temporal alignment mode. One of: january_trailing_12_months.",
        ),
    ] = "january_trailing_12_months",
    years: Annotated[
        str | None,
        typer.Option(
            "--years",
            help="Year spec (e.g. '2020-2025'). January rows are used for each year.",
        ),
    ] = None,
    geo_type: Annotated[
        str,
        typer.Option(
            "--geo-type",
            help="Target geography. One of: county, msa.",
        ),
    ] = "msa",
    definition_version: Annotated[
        str,
        typer.Option(
            "--definition-version",
            help="MSA definition version to use when --geo-type=msa.",
        ),
    ] = "census_msa_2023",
    counties: Annotated[
        str,
        typer.Option(
            "--counties",
            help="County vintage label for output provenance and filenames.",
        ),
    ] = "2023",
    min_coverage: Annotated[
        float,
        typer.Option(
            "--min-coverage",
            help="Minimum population-weighted coverage ratio for valid MSA-year output.",
        ),
    ] = 0.0,
    county_population_path: Annotated[
        Path | None,
        typer.Option(
            "--county-population-path",
            help=(
                "Optional PEP county population parquet for MSA coverage weights. "
                "If omitted, curated PEP county files are discovered."
            ),
        ),
    ] = None,
    raw_path: Annotated[
        Path,
        typer.Option(
            "--raw-path",
            help="Path to the CDC VSRR county overdose CSV.",
        ),
    ] = Path("data/raw/cdc/VSRR_Provisional_County-Level_Drug_Overdose_Death_Counts.csv"),
    output_json: Annotated[
        bool,
        typer.Option(
            "--json",
            help="Emit a structured JSON summary instead of human-readable text.",
        ),
    ] = False,
) -> None:
    """Aggregate CDC county overdose counts to MSAs using January annual values."""
    _validate_align(align, CDC_OVERDOSE_ALIGN_MODES, "cdc-overdose")
    parsed_years = _resolve_years(years)
    if geo_type not in {"county", "msa"}:
        msg = "Invalid --geo-type. Use one of: county, msa."
        if output_json:
            import json

            typer.echo(json.dumps({"status": "error", "message": msg}))
            raise typer.Exit(2)
        typer.echo(f"Error: {msg}", err=True)
        raise typer.Exit(2)

    if min_coverage < 0 or min_coverage > 1:
        msg = "--min-coverage must be between 0 and 1."
        if output_json:
            import json

            typer.echo(json.dumps({"status": "error", "message": msg}))
            raise typer.Exit(2)
        typer.echo(f"Error: {msg}", err=True)
        raise typer.Exit(2)

    from hhplab.sources.cdc.overdose import (
        ingest_and_aggregate_overdose_to_msa,
        ingest_county_overdose,
    )
    from hhplab.sources.census.pep.pep_aggregate import load_pep_county

    output_dir = curated_root() / "cdc"
    try:
        if geo_type == "county":
            county_df, county_path = ingest_county_overdose(
                raw_path=raw_path,
                years=parsed_years,
                reference_month=1,
                county_vintage=counties,
                output_dir=output_dir,
            )
            outputs = {"county": str(county_path)}
            row_counts = {"county": len(county_df)}
            msa_count = None
        else:
            county_df, msa_df, county_path, msa_path = ingest_and_aggregate_overdose_to_msa(
                raw_path=raw_path,
                years=parsed_years,
                reference_month=1,
                definition_version=definition_version,
                county_vintage=counties,
                min_coverage=min_coverage,
                county_population=(
                    None
                    if county_population_path is None
                    else load_pep_county(county_population_path)
                ),
                output_dir=output_dir,
            )
            outputs = {"county": str(county_path), "msa": str(msa_path)}
            row_counts = {"county": len(county_df), "msa": len(msa_df)}
            msa_count = int(msa_df["msa_id"].nunique())
    except (FileNotFoundError, ValueError) as exc:
        if output_json:
            import json

            typer.echo(json.dumps({"status": "error", "message": str(exc)}))
            raise typer.Exit(1) from exc
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(1) from exc

    if output_json:
        import json

        typer.echo(
            json.dumps(
                {
                    "status": "ok",
                    "dataset": "cdc-overdose",
                    "geo_type": geo_type,
                    "years": parsed_years,
                    "align": align,
                    "definition_version": definition_version if geo_type == "msa" else None,
                    "county_vintage": counties,
                    "min_coverage": min_coverage if geo_type == "msa" else None,
                    "county_population_path": str(county_population_path)
                    if county_population_path is not None
                    else None,
                    "row_counts": row_counts,
                    "msa_count": msa_count,
                    "outputs": outputs,
                }
            )
        )
        return

    typer.echo(
        "CDC overdose aggregation complete "
        f"({geo_type}, years {parsed_years[0]}-{parsed_years[-1]})."
    )
    for label, path in outputs.items():
        typer.echo(f"  Wrote {label}: {path}")


# ---------------------------------------------------------------------------
# pep
# ---------------------------------------------------------------------------


@aggregate_app.command("pep")
def aggregate_pep(
    align: Annotated[
        str,
        typer.Option(
            "--align",
            help=("Temporal alignment mode. One of: as_of_july, lagged."),
        ),
    ] = "as_of_july",
    years: Annotated[
        str | None,
        typer.Option(
            "--years",
            help="Year spec (e.g. '2018-2024').",
        ),
    ] = None,
    lag_months: Annotated[
        int,
        typer.Option(
            "--lag-months",
            help=("Lag in months for --align=lagged (0-12). 0 = current year, 12 = previous year."),
        ),
    ] = 0,
    weightings: Annotated[
        list[str] | None,
        typer.Option(
            "--weighting",
            "-w",
            help=(
                "Weighting method or crosswalk weight column. Repeat for "
                "side-by-side outputs. Defaults to area_share for back-compat; "
                "area_share is deprecated for analytical population panels."
            ),
        ),
    ] = None,
    min_coverage: Annotated[
        float,
        typer.Option(
            "--min-coverage",
            help="Minimum coverage ratio for valid output row.",
        ),
    ] = 0.95,
    target_geo: Annotated[
        str,
        typer.Option("--target-geo", help="Target geography: coc or msa."),
    ] = "coc",
    msa_definition_version: Annotated[
        str,
        typer.Option(
            "--msa-definition-version",
            help="MSA definition version for --target-geo msa.",
        ),
    ] = "census_msa_2023",
    county_vintage: Annotated[
        str | None,
        typer.Option("--counties", help="County vintage token for MSA output naming."),
    ] = None,
) -> None:
    """Aggregate PEP population estimates into curated geography artifacts.

    CoC outputs use one file per boundary year. MSA outputs sum county
    membership into one canonical PEP MSA file per requested year.
    """
    _validate_align(align, PEP_ALIGN_MODES, "pep")
    parsed_years = _resolve_years(years)
    if target_geo not in {"coc", "msa"}:
        typer.echo(f"Error: Invalid --target-geo '{target_geo}'. Use one of: coc, msa.", err=True)
        raise typer.Exit(2)

    if lag_months < 0 or lag_months > 12:
        typer.echo(
            "Error: --lag-months must be between 0 and 12.",
            err=True,
        )
        raise typer.Exit(2)
    if align != "lagged" and lag_months != 0:
        typer.echo(
            "Error: --lag-months is only valid when --align=lagged.",
            err=True,
        )
        raise typer.Exit(2)

    output_dir = curated_root() / "pep"
    typer.echo(f"Aggregating PEP to {target_geo.upper()} (curated output, align '{align}')...")

    from hhplab.sources.census.pep.pep_aggregate import (
        DIRECT_COUNTY_AREA_DEPRECATION_NOTICE,
        aggregate_pep_to_coc_many,
        aggregate_pep_to_msa,
        build_lagged_pep_series,
        is_deprecated_direct_county_area_weighting,
        load_pep_county,
    )

    pep_source_df = pd.DataFrame()
    selected_weightings = weightings or ["area_share"]
    if target_geo == "coc" and any(
        is_deprecated_direct_county_area_weighting(w) for w in selected_weightings
    ):
        typer.echo(f"Warning: {DIRECT_COUNTY_AREA_DEPRECATION_NOTICE}", err=True)
    if align == "lagged":
        try:
            pep_source_df = load_pep_county()
        except FileNotFoundError as exc:
            typer.echo(f"Error: {exc}", err=True)
            typer.echo("Ensure PEP data and crosswalks are available.", err=True)
            raise typer.Exit(1) from exc
    all_outputs: list[str] = []
    materialized: list[int] = []

    for build_year in parsed_years:
        boundary_vintage = str(build_year)
        resolved_county_vintage = str(
            county_vintage or (2023 if target_geo == "msa" else build_year)
        )
        display_weightings = ["population"] if target_geo == "msa" else selected_weightings
        pep_path: Path | None = None
        pep_year = build_year

        try:
            if align == "lagged":
                weight_prev = lag_months / 12.0
                typer.echo(
                    f"  B{build_year}: lag {lag_months} months "
                    f"(w_current={1.0 - weight_prev:.3f}, w_previous={weight_prev:.3f}), "
                    f"counties {resolved_county_vintage}, weights {', '.join(display_weightings)}"
                )
                if lag_months > 0:
                    lagged_series = build_lagged_pep_series(
                        pep_df=pep_source_df,
                        target_year=build_year,
                        lag_months=lag_months,
                    )
                    with tempfile.NamedTemporaryFile(
                        prefix=f"pep_lagged_{build_year}_",
                        suffix=".parquet",
                        delete=False,
                    ) as tmp:
                        pep_path = Path(tmp.name)
                    lagged_series.to_parquet(pep_path, index=False)
            else:
                typer.echo(
                    f"  Y{build_year}: PEP year {pep_year}, counties {resolved_county_vintage}, "
                    f"weights {', '.join(display_weightings)}"
                )

            if target_geo == "msa":
                if selected_weightings != ["area_share"]:
                    typer.echo(
                        "Error: --target-geo msa uses county membership sums and does "
                        "not support --weighting.",
                        err=True,
                    )
                    raise typer.Exit(2)
                result_paths = {
                    "population": aggregate_pep_to_msa(
                        year=pep_year,
                        definition_version=msa_definition_version,
                        county_vintage=resolved_county_vintage,
                        pep_path=pep_path,
                        min_coverage=min_coverage,
                        output_dir=output_dir,
                        force=True,
                    )
                }
            else:
                result_paths = aggregate_pep_to_coc_many(
                    boundary_vintage=boundary_vintage,
                    county_vintage=resolved_county_vintage,
                    weightings=selected_weightings,
                    pep_path=pep_path,
                    start_year=pep_year,
                    end_year=pep_year,
                    min_coverage=min_coverage,
                    output_dir=output_dir,
                    force=True,
                )

            for result_path in result_paths.values():
                all_outputs.append(str(result_path))
            materialized.append(build_year)
            for weighting, result_path in result_paths.items():
                typer.echo(f"    Wrote ({weighting}): {result_path.name}")

        except FileNotFoundError as exc:
            typer.echo(f"Error: {exc}", err=True)
            typer.echo("Ensure PEP data and crosswalks are available.", err=True)
            raise typer.Exit(1) from exc
        except Exception as exc:
            typer.echo(f"Error: {exc}", err=True)
            raise typer.Exit(1) from exc
        finally:
            if pep_path is not None and pep_path.exists():
                pep_path.unlink()

    typer.echo(f"PEP aggregation complete ({len(materialized)} years). Output in: {output_dir}")


# ---------------------------------------------------------------------------
# pit
# ---------------------------------------------------------------------------


@aggregate_app.command("pit")
def aggregate_pit(
    align: Annotated[
        str,
        typer.Option(
            "--align",
            help=("Temporal alignment mode. One of: point_in_time_jan, to_calendar_year."),
        ),
    ] = "point_in_time_jan",
    years: Annotated[
        str | None,
        typer.Option(
            "--years",
            help="Year spec (e.g. '2018-2024').",
        ),
    ] = None,
    geo_type: Annotated[
        str,
        typer.Option(
            "--geo-type",
            help="Target analysis geography. One of: coc, msa.",
        ),
    ] = "coc",
    definition_version: Annotated[
        str,
        typer.Option(
            "--definition-version",
            help="MSA definition version to use when --geo-type=msa.",
        ),
    ] = "census_msa_2023",
    counties: Annotated[
        int | None,
        typer.Option(
            "--counties",
            help="County geometry vintage for the CoC-to-MSA crosswalk. Defaults to the PIT year.",
        ),
    ] = None,
    boundary_vintages: Annotated[
        str | None,
        typer.Option(
            "--boundary-vintages",
            help=(
                "Optional PIT-year to CoC-boundary map for --geo-type=msa, e.g. "
                "'2015-2019:2019,2020,2022-2025:2020'. Defaults to each PIT year."
            ),
        ),
    ] = None,
    pit_vintage: Annotated[
        int | None,
        typer.Option(
            "--pit-vintage",
            help=(
                "Select this cumulative HUD input vintage for CoC or MSA aggregation; "
                "bypasses annual and default-latest input selection."
            ),
        ),
    ] = None,
    allocation_basis: Annotated[
        Literal["area", "block_population"],
        typer.Option(
            "--allocation-basis",
            help="CoC-to-MSA allocation basis for --geo-type=msa.",
        ),
    ] = "area",
    blocks: Annotated[
        int,
        typer.Option(
            "--blocks",
            help="Block geometry vintage for --allocation-basis block_population.",
        ),
    ] = 2020,
    decennial: Annotated[
        int,
        typer.Option(
            "--decennial",
            help="Decennial population vintage for --allocation-basis block_population.",
        ),
    ] = 2020,
    output_json: Annotated[
        bool,
        typer.Option("--json", help="Emit structured JSON."),
    ] = False,
) -> None:
    """Aggregate PIT counts into curated CoC or MSA artifacts.

    PIT data already contains coc_id, so this command filters and
    aligns PIT count data to the build's year scope.  Produces one
    output file per year for downstream panel assembly.
    """
    _validate_align(align, PIT_ALIGN_MODES, "pit")
    parsed_years = _resolve_years(years)
    if geo_type not in {"coc", "msa"}:
        message = "--geo-type must be one of: coc, msa"
        if output_json:
            import json

            typer.echo(json.dumps({"status": "error", "message": message}))
        else:
            typer.echo(f"Error: {message}", err=True)
        raise typer.Exit(2)
    try:
        boundary_map = _resolve_boundary_vintage_map(parsed_years, boundary_vintages)
    except ValueError as exc:
        if output_json:
            import json

            typer.echo(json.dumps({"status": "error", "message": str(exc)}))
        else:
            typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(2) from exc

    output_dir = curated_root() / "pit"
    output_dir.mkdir(parents=True, exist_ok=True)

    target_label = "CoC" if geo_type == "coc" else "MSA"
    if not output_json:
        typer.echo(f"Aggregating PIT to {target_label} (curated output, align '{align}')...")
        typer.echo(f"  Years: {parsed_years}")

    from hhplab.artifacts.naming.naming import (
        coc_pit_filename,
        discover_pit_vintages,
        msa_coc_block_population_xwalk_path,
        msa_coc_xwalk_path,
        msa_pit_filename,
        pit_path,
        pit_vintage_path,
    )
    from hhplab.geographies.msa import read_coc_msa_crosswalk
    from hhplab.sources.hud.pit import aggregate_pit_to_msa, save_msa_pit
    from hhplab.storage.provenance import (
        ProvenanceBlock,
        read_provenance,
        write_parquet_with_provenance,
    )

    # --- Load all available PIT data for requested years ---
    collected: dict[int, pd.DataFrame] = {}
    collected_sources: dict[int, Path] = {}
    collected_vintages: dict[int, int | None] = {}
    lineage_by_year: dict[int, dict[str, object]] = {}
    missing: list[int] = []

    # An explicit release pin selects only that cumulative artifact.
    if pit_vintage is not None:
        vpath = pit_vintage_path(pit_vintage)
        if Path(vpath).exists():
            vdf = pd.read_parquet(vpath)
            if "pit_year" in vdf.columns:
                available = set(
                    pd.to_numeric(vdf["pit_year"], errors="coerce")
                    .dropna()
                    .astype(int)
                )
                for year in parsed_years:
                    if year not in available:
                        missing.append(year)
                        continue
                    ydf = vdf[pd.to_numeric(vdf["pit_year"], errors="coerce").eq(year)].copy()
                    if align == "to_calendar_year" and "calendar_year" not in ydf.columns:
                        ydf["calendar_year"] = year
                    collected[year] = ydf
                    collected_sources[year] = Path(vpath)
                    collected_vintages[year] = pit_vintage
        else:
            missing.extend(parsed_years)
    else:
        # Pass 1: use individual year files when no explicit workbook release was requested.
        for year in parsed_years:
            src = pit_path(year)
            if geo_type == "msa":
                coc_aligned_candidate = output_dir / coc_pit_filename(
                    year, boundary_map[year]
                )
                if coc_aligned_candidate.exists():
                    src = coc_aligned_candidate
            if not Path(src).exists():
                missing.append(year)
                continue
            df = pd.read_parquet(src)
            if align == "to_calendar_year":
                df = df.copy()
                if "calendar_year" not in df.columns:
                    df["calendar_year"] = year
            collected[year] = df
            collected_sources[year] = Path(src)
            collected_vintages[year] = None

    # Pass 2: fall back to cumulative files for missing years when release is not pinned.
    if missing and pit_vintage is None:
        vintages = discover_pit_vintages()
        still_missing = set(missing)

        for vintage in vintages:
            if not still_missing:
                break
            vpath = pit_vintage_path(vintage)
            if not vpath.exists():
                continue
            vdf = pd.read_parquet(vpath)
            if "pit_year" not in vdf.columns:
                continue
            available = set(vdf["pit_year"].unique()) & still_missing
            if not available:
                continue

            if not output_json:
                typer.echo(f"  Using vintage P{vintage} for years: {sorted(available)}")

            for year in sorted(available):
                ydf = vdf[vdf["pit_year"] == year].copy()
                if align == "to_calendar_year" and "calendar_year" not in ydf.columns:
                    ydf["calendar_year"] = year
                collected[year] = ydf
                collected_sources[year] = Path(vpath)
                collected_vintages[year] = vintage
                still_missing.discard(year)

        missing = sorted(still_missing)

    if missing:
        if not output_json:
            typer.echo(
                f"Warning: PIT data missing for years: {missing}",
                err=True,
            )

    if not collected:
        message = "No PIT data found for any requested year."
        if output_json:
            import json

            typer.echo(
                json.dumps(
                    {
                        "status": "error",
                        "message": message,
                        "years_requested": parsed_years,
                        "missing_years": missing,
                    }
                )
            )
        else:
            typer.echo(f"Error: {message}", err=True)
        raise typer.Exit(1)

    # --- Write one file per boundary year ---
    all_outputs: list[str] = []
    for year in sorted(collected):
        df = collected[year]
        if geo_type == "coc":
            boundary_vintage = boundary_map[year]
            out_name = coc_pit_filename(year, boundary_vintage)
            out_path = output_dir / out_name
            source_path = collected_sources[year]
            input_provenance = read_provenance(source_path)
            input_extra = input_provenance.extra if input_provenance is not None else {}
            inherited_lineage = input_extra.get("source_provenance") or {}
            embedded_vintage = input_extra.get(
                "pit_vintage",
                input_extra.get("source_vintage", inherited_lineage.get("input_pit_vintage")),
            )
            selected_vintage = collected_vintages.get(year)
            resolved_pit_vintage = (
                pit_vintage if pit_vintage is not None
                else embedded_vintage if embedded_vintage is not None
                else selected_vintage
            )
            if resolved_pit_vintage is not None and str(resolved_pit_vintage).isdigit():
                resolved_pit_vintage = int(resolved_pit_vintage)
            source_lineage = {
                "input_path": str(source_path.resolve()),
                "input_parquet_sha256": hashlib.sha256(source_path.read_bytes()).hexdigest(),
                "input_pit_vintage": resolved_pit_vintage,
                "input_vintage_basis": (
                    "explicit_cli" if pit_vintage is not None
                    else "embedded_provenance" if embedded_vintage is not None
                    else "cumulative_filename" if collected_vintages.get(year) is not None
                    else "unknown"
                ),
                "raw_workbook_path": input_extra.get(
                    "raw_workbook_path", inherited_lineage.get("raw_workbook_path")
                ),
                "raw_workbook_sha256": input_extra.get(
                    "raw_workbook_sha256",
                    input_extra.get(
                        "source_sha256", inherited_lineage.get("raw_workbook_sha256")
                    ),
                ),
                "count_types_policy": input_extra.get(
                    "count_types_policy", inherited_lineage.get("count_types_policy")
                ),
                "upstream_source_provenance": inherited_lineage or None,
            }
            lineage_by_year[year] = source_lineage
            write_parquet_with_provenance(
                df,
                out_path,
                ProvenanceBlock(
                    boundary_vintage=boundary_vintage,
                    geo_type="coc",
                    extra={
                        "dataset_type": "coc_pit",
                        "pit_year": int(year),
                        "source_provenance": source_lineage,
                    },
                ),
            )
        else:
            boundary_vintage = boundary_map[year]
            county_vintage = str(counties if counties is not None else year)
            try:
                crosswalk = read_coc_msa_crosswalk(
                    boundary_vintage,
                    definition_version,
                    county_vintage,
                    allocation_basis=allocation_basis,
                    block_vintage=str(blocks),
                    decennial_vintage=str(decennial),
                )
            except FileNotFoundError as exc:
                if output_json:
                    import json

                    typer.echo(json.dumps({"status": "error", "message": str(exc)}))
                else:
                    typer.echo(f"Error: {exc}", err=True)
                raise typer.Exit(1) from exc

            if allocation_basis == "area":
                crosswalk_path = msa_coc_xwalk_path(
                    boundary_vintage, definition_version, county_vintage
                )
            else:
                crosswalk_path = msa_coc_block_population_xwalk_path(
                    boundary_vintage,
                    definition_version,
                    county_vintage,
                    str(blocks),
                    str(decennial),
                )
            source_path = collected_sources[year]
            input_provenance = read_provenance(source_path)
            input_extra = input_provenance.extra if input_provenance is not None else {}
            inherited_lineage = input_extra.get("source_provenance") or {}
            embedded_vintage = input_extra.get(
                "pit_vintage",
                input_extra.get("source_vintage", inherited_lineage.get("input_pit_vintage")),
            )
            selected_vintage = collected_vintages.get(year)
            resolved_pit_vintage = (
                pit_vintage if pit_vintage is not None
                else embedded_vintage if embedded_vintage is not None
                else selected_vintage
            )
            if resolved_pit_vintage is not None and str(resolved_pit_vintage).isdigit():
                resolved_pit_vintage = int(resolved_pit_vintage)
            vintage_basis = (
                "explicit_cli" if pit_vintage is not None
                else "embedded_provenance" if embedded_vintage is not None
                else "cumulative_filename" if selected_vintage is not None
                else "unknown"
            )
            source_lineage = {
                "input_path": str(source_path.resolve()),
                "input_parquet_sha256": hashlib.sha256(source_path.read_bytes()).hexdigest(),
                "input_pit_vintage": resolved_pit_vintage,
                "input_vintage_basis": vintage_basis,
                "raw_workbook_path": input_extra.get(
                    "raw_workbook_path", inherited_lineage.get("raw_workbook_path")
                ),
                "raw_workbook_sha256": input_extra.get(
                    "raw_workbook_sha256",
                    input_extra.get(
                        "source_sha256", inherited_lineage.get("raw_workbook_sha256")
                    ),
                ),
                "count_types_policy": input_extra.get(
                    "count_types_policy", inherited_lineage.get("count_types_policy")
                ),
                "upstream_source_provenance": inherited_lineage or None,
                "crosswalk_path": str(crosswalk_path.resolve()),
                "crosswalk_sha256": hashlib.sha256(crosswalk_path.read_bytes()).hexdigest(),
                "allocation_basis": allocation_basis,
                "count_types_aggregation": {
                    "policy": "all-positive-allocation-members-required",
                    "observed": (
                        "true only when every expected member declares an observed "
                        "unsheltered count"
                    ),
                    "complete_unsheltered_sample": (
                        "requires observed=true, partial=false, carried_forward=false"
                    ),
                    "carried_or_partial": "true if any included member has the flag",
                    "unknown_or_missing_member": "nullable flags remain unknown",
                    "zero_allocation_members": "excluded from expected contributors",
                },
            }
            lineage_by_year[year] = source_lineage

            try:
                msa_df = aggregate_pit_to_msa(
                    df,
                    crosswalk,
                    definition_version=definition_version,
                    boundary_vintage=boundary_vintage,
                    county_vintage=county_vintage,
                )
            except ValueError as exc:
                if output_json:
                    import json

                    typer.echo(json.dumps({"status": "error", "message": str(exc)}))
                else:
                    typer.echo(f"Error: {exc}", err=True)
                raise typer.Exit(1) from exc

            out_name = msa_pit_filename(
                year,
                definition_version,
                boundary_vintage,
                county_vintage,
            )
            out_path = output_dir / out_name
            save_msa_pit(
                msa_df,
                pit_year=year,
                definition_version=definition_version,
                boundary_vintage=boundary_vintage,
                county_vintage=county_vintage,
                source_provenance=source_lineage,
                output_dir=output_dir,
            )

        all_outputs.append(str(out_path))

    materialized = sorted(int(k) for k in collected.keys())
    total_records = sum(len(df) for df in collected.values())
    sample_df = next(iter(collected.values()))
    source_coc_count = sample_df["coc_id"].nunique() if "coc_id" in sample_df.columns else "n/a"
    payload = {
        "status": "ok",
        "alignment": align,
        "geo_type": geo_type,
        "target_label": target_label,
        "years_requested": parsed_years,
        "years_materialized": materialized,
        "missing_years": missing,
        "output_dir": str(output_dir),
        "outputs": all_outputs,
        "file_count": len(materialized),
        "source_coc_count": (
            int(source_coc_count) if source_coc_count != "n/a" else source_coc_count
        ),
        "source_record_count": int(total_records),
        "boundary_vintages": {str(year): boundary_map[year] for year in materialized},
        "allocation_basis": allocation_basis if geo_type == "msa" else None,
        "definition_version": definition_version if geo_type == "msa" else None,
        "county_vintage": str(counties) if geo_type == "msa" and counties is not None else None,
        "source_lineage": {str(year): lineage_by_year[year] for year in materialized
                            if year in lineage_by_year},
    }
    if output_json:
        import json

        typer.echo(json.dumps(payload))
        return

    typer.echo(f"Wrote PIT aggregate: {len(materialized)} files to {output_dir}")
    if geo_type == "coc":
        typer.echo(f"  CoCs: {source_coc_count}, Records: {total_records:,}")
    else:
        typer.echo(
            f"  Source CoCs: {source_coc_count}, Records: {total_records:,}, "
            f"MSA definition: {definition_version}"
        )


@aggregate_app.command("coc-measure")
def aggregate_coc_measure(
    source: Annotated[
        Path,
        typer.Option(
            "--source",
            help="CoC-year parquet source with coc_id, a year column, and additive measures.",
        ),
    ],
    columns: Annotated[
        str,
        typer.Option(
            "--columns",
            help="Comma-separated additive measure columns to roll up.",
        ),
    ],
    geo_type: Annotated[
        str,
        typer.Option("--geo-type", help="Target analysis geography. Currently only: msa."),
    ] = "msa",
    source_dataset_id: Annotated[
        str | None,
        typer.Option(
            "--source-dataset-id",
            help="Dataset id recorded in output/provenance. Defaults to the source directory.",
        ),
    ] = None,
    year_column: Annotated[
        str | None,
        typer.Option(
            "--year-column",
            help="Source year column. Defaults to year, hic_year, pit_year, or one *_year column.",
        ),
    ] = None,
    coc_id_column: Annotated[
        str,
        typer.Option("--coc-id-column", help="Source CoC identifier column."),
    ] = "coc_id",
    definition_version: Annotated[
        str,
        typer.Option("--definition-version", help="MSA definition version."),
    ] = "census_msa_2023",
    boundary_vintage: Annotated[
        str | None,
        typer.Option(
            "--boundary-vintage",
            help="CoC boundary vintage for the CoC-to-MSA crosswalk.",
        ),
    ] = None,
    counties: Annotated[
        int | None,
        typer.Option(
            "--counties",
            help=(
                "County geometry vintage for the CoC-to-MSA crosswalk. "
                "Defaults to boundary vintage."
            ),
        ),
    ] = None,
    allocation_basis: Annotated[
        Literal["area", "block_population"],
        typer.Option("--allocation-basis", help="CoC-to-MSA allocation basis."),
    ] = "area",
    blocks: Annotated[
        int,
        typer.Option("--blocks", help="Block geometry vintage for block-population crosswalks."),
    ] = 2020,
    decennial: Annotated[
        int,
        typer.Option(
            "--decennial",
            help="Decennial population vintage for block-population crosswalks.",
        ),
    ] = 2020,
    output_dir: Annotated[
        Path | None,
        typer.Option(
            "--output-dir",
            "-o",
            help="Output directory. Defaults to data/curated/<source_dataset_id>.",
        ),
    ] = None,
    output_json: Annotated[
        bool,
        typer.Option("--json", help="Emit structured JSON."),
    ] = False,
) -> None:
    """Roll up additive CoC-year measures to MSA-year rows."""
    if geo_type != "msa":
        msg = "Invalid --geo-type. Generic CoC measure rollup currently supports only: msa."
        if output_json:
            import json

            typer.echo(json.dumps({"status": "error", "message": msg}))
        else:
            typer.echo(f"Error: {msg}", err=True)
        raise typer.Exit(2)

    if not source.exists():
        msg = f"Source parquet not found: {source}"
        if output_json:
            import json

            typer.echo(json.dumps({"status": "error", "message": msg}))
        else:
            typer.echo(f"Error: {msg}", err=True)
        raise typer.Exit(1)

    measure_columns = _parse_column_list(columns)
    dataset_id = _resolve_source_dataset_id(source, source_dataset_id)
    resolved_output_dir = output_dir if output_dir is not None else curated_root() / dataset_id
    resolved_output_dir.mkdir(parents=True, exist_ok=True)

    try:
        source_df = pd.read_parquet(source)
    except Exception as exc:
        msg = f"Could not read source parquet {source}: {exc}"
        if output_json:
            import json

            typer.echo(json.dumps({"status": "error", "message": msg}))
        else:
            typer.echo(f"Error: {msg}", err=True)
        raise typer.Exit(1) from exc

    resolved_year_column = _resolve_coc_measure_year_column(source_df, year_column)
    try:
        years = _coerce_coc_measure_years(source_df, resolved_year_column)
    except ValueError as exc:
        _emit_coc_measure_error(str(exc), output_json=output_json, exit_code=1)
    if not years:
        msg = f"Source parquet has no rows: {source}"
        if output_json:
            import json

            typer.echo(json.dumps({"status": "error", "message": msg}))
        else:
            typer.echo(f"Error: {msg}", err=True)
        raise typer.Exit(1)

    try:
        resolved_boundary = _resolve_rollup_boundary_vintage(boundary_vintage, years)
    except ValueError as exc:
        _emit_coc_measure_error(str(exc), output_json=output_json, exit_code=2)
    resolved_county = str(counties if counties is not None else resolved_boundary)

    from hhplab.artifacts.naming.naming import msa_fractional_rollup_filename
    from hhplab.geographies.msa import (
        aggregate_coc_to_msa_fractional_rollup,
        read_coc_msa_crosswalk,
    )
    from hhplab.storage.provenance import (
        msa_fractional_rollup_provenance,
        write_parquet_with_provenance,
    )

    try:
        crosswalk = read_coc_msa_crosswalk(
            resolved_boundary,
            definition_version,
            resolved_county,
            allocation_basis=allocation_basis,
            block_vintage=str(blocks),
            decennial_vintage=str(decennial),
        )
        rollup = aggregate_coc_to_msa_fractional_rollup(
            source_df,
            crosswalk,
            additive_measure_columns=measure_columns,
            source_dataset_id=dataset_id,
            year_column=resolved_year_column,
            source_coc_id_column=coc_id_column,
        )
    except (FileNotFoundError, ValueError) as exc:
        if output_json:
            import json

            typer.echo(json.dumps({"status": "error", "message": str(exc)}))
        else:
            typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(1) from exc

    output_path = resolved_output_dir / msa_fractional_rollup_filename(
        min(years),
        max(years),
        dataset_id,
        allocation_basis,
        resolved_boundary,
        definition_version,
        resolved_county,
        block_vintage=str(blocks) if allocation_basis == "block_population" else None,
        decennial_vintage=str(decennial) if allocation_basis == "block_population" else None,
    )
    provenance = msa_fractional_rollup_provenance(
        allocation_basis=allocation_basis,
        denominator_source=(
            "pl_94_171_block_population"
            if allocation_basis == "block_population"
            else "geometry_area"
        ),
        boundary_vintage=resolved_boundary,
        county_vintage=resolved_county,
        msa_definition_version=definition_version,
        source_dataset_id=dataset_id,
        source_additive_measure_columns=measure_columns,
        block_vintage=str(blocks) if allocation_basis == "block_population" else None,
        decennial_vintage=str(decennial) if allocation_basis == "block_population" else None,
        input_artifacts={"source": str(source)},
    )
    write_parquet_with_provenance(rollup, output_path, provenance)

    payload = {
        "status": "ok",
        "output_path": str(output_path),
        "source_path": str(source),
        "source_dataset_id": dataset_id,
        "geo_type": "msa",
        "years": years,
        "row_count": int(len(rollup)),
        "msa_count": int(rollup["msa_id"].nunique()) if "msa_id" in rollup.columns else 0,
        "source_coc_count": (
            int(source_df[coc_id_column].nunique()) if coc_id_column in source_df.columns else 0
        ),
        "additive_measure_columns": list(measure_columns),
        "allocation_basis": allocation_basis,
        "boundary_vintage": resolved_boundary,
        "county_vintage": resolved_county,
        "definition_version": definition_version,
    }
    if output_json:
        import json

        typer.echo(json.dumps(payload))
        return

    typer.echo(f"Wrote CoC measure MSA rollup: {output_path}")
    typer.echo(
        f"  Source CoCs: {payload['source_coc_count']}, MSAs: {payload['msa_count']}, "
        f"Rows: {payload['row_count']}"
    )


# ---------------------------------------------------------------------------
# acs
# ---------------------------------------------------------------------------


@aggregate_app.command("acs")
def aggregate_acs(
    align: Annotated[
        str,
        typer.Option(
            "--align",
            help=("Temporal alignment mode. One of: vintage_end_year, window_center_year."),
        ),
    ] = "vintage_end_year",
    years: Annotated[
        str | None,
        typer.Option(
            "--years",
            help="Year spec (e.g. '2018-2024').",
        ),
    ] = None,
    weighting: Annotated[
        str,
        typer.Option(
            "--weighting",
            "-w",
            help="Weighting method: 'area' (default) or 'population'.",
        ),
    ] = "area",
    tracts: Annotated[
        int | None,
        typer.Option(
            "--tracts",
            "-t",
            help=(
                "Census tract vintage for crosswalk. Defaults to most recent "
                "decennial <= ACS end year."
            ),
        ),
    ] = None,
    target_geo: Annotated[
        str,
        typer.Option(
            "--target-geo",
            help="Target geography. One of: coc, msa.",
        ),
    ] = "coc",
    definition_version: Annotated[
        str,
        typer.Option(
            "--definition-version",
            help="MSA definition version to use when --target-geo=msa.",
        ),
    ] = "census_msa_2023",
    output_json: Annotated[
        bool,
        typer.Option(
            "--json",
            help="Emit a structured JSON summary instead of human-readable text.",
        ),
    ] = False,
) -> None:
    """Aggregate cached ACS tract data into analysis-geography artifacts.

    Reads pre-ingested ACS tract files from disk and aggregates to CoC or MSA
    level using curated crosswalks/membership.  No Census API calls are made.  If cached
    ingest files are missing, the command fails with instructions to
    run ``hhplab ingest acs5-tract`` first.

    Iterates over years using each as the boundary vintage (hub).
    For each boundary year, the ACS vintage is derived from the alignment
    mode and a crosswalk is resolved from the xwalks directory.
    """
    _validate_align(align, ACS_ALIGN_MODES, "acs")
    parsed_years = _resolve_years(years)

    if weighting not in ("area", "population"):
        if output_json:
            import json

            msg = f"Invalid weighting '{weighting}'. Use 'area' or 'population'."
            typer.echo(json.dumps({"status": "error", "message": msg}))
            raise typer.Exit(2)
        typer.echo(
            f"Error: Invalid weighting '{weighting}'. Use 'area' or 'population'.",
            err=True,
        )
        raise typer.Exit(2)
    if target_geo not in ("coc", "msa"):
        if output_json:
            import json

            msg = f"Invalid --target-geo '{target_geo}'. Use one of: coc, msa."
            typer.echo(json.dumps({"status": "error", "message": msg}))
            raise typer.Exit(2)
        typer.echo(
            f"Error: Invalid --target-geo '{target_geo}'. Use one of: coc, msa.",
            err=True,
        )
        raise typer.Exit(2)

    curated_dir = curated_root()
    output_dir = curated_dir / "measures"
    geo_label = "MSA" if target_geo == "msa" else "CoC"
    typer.echo(f"Aggregating ACS to {geo_label} (curated output, align '{align}')...")

    import pandas as pd

    from hhplab.artifacts.naming.naming import (
        measures_filename,
        msa_measures_filename,
        tract_xwalk_filename,
    )
    from hhplab.geographies.msa.msa_io import read_msa_county_membership
    from hhplab.sources.census.acs.acs_aggregate import (
        _maybe_remap_ct_planning_regions,
        aggregate_to_coc,
        aggregate_to_geo,
    )
    from hhplab.sources.census.acs.ingest.tract_population import get_output_path
    from hhplab.sources.census.acs.translate import default_tract_vintage_for_acs
    from hhplab.storage.provenance import ProvenanceBlock, write_parquet_with_provenance

    def build_msa_tract_crosswalk(
        acs_data: pd.DataFrame,
        membership: pd.DataFrame,
    ) -> pd.DataFrame:
        required = {"msa_id", "county_fips"}
        missing = sorted(required - set(membership.columns))
        if missing:
            raise ValueError(
                "MSA county membership is missing required columns "
                f"{missing}. Available columns: {list(membership.columns)}"
            )
        tracts = acs_data[["GEOID"]].drop_duplicates().copy()
        tracts["GEOID"] = tracts["GEOID"].astype(str).str.zfill(11)
        tracts["county_fips"] = tracts["GEOID"].str[:5]
        selected_membership = membership[["msa_id", "county_fips"]].drop_duplicates().copy()
        selected_membership["msa_id"] = selected_membership["msa_id"].astype(str).str.zfill(5)
        selected_membership["county_fips"] = (
            selected_membership["county_fips"].astype(str).str.zfill(5)
        )
        xwalk = selected_membership.merge(tracts, on="county_fips", how="inner")
        xwalk["area_share"] = 1.0
        if weighting == "population" and "total_population" in acs_data.columns:
            tract_pop = acs_data[["GEOID", "total_population"]].copy()
            tract_pop["GEOID"] = tract_pop["GEOID"].astype(str).str.zfill(11)
            xwalk = xwalk.merge(tract_pop, on="GEOID", how="left")
            totals = xwalk.groupby("msa_id")["total_population"].transform("sum")
            xwalk["pop_share"] = xwalk["total_population"] / totals.where(totals > 0)
            xwalk["pop_share"] = xwalk["pop_share"].fillna(0.0)
            xwalk = xwalk.drop(columns=["total_population"])
        elif weighting == "population":
            raise ValueError(
                "Population weighting requires total_population in the cached ACS tract file."
            )
        return xwalk.rename(columns={"GEOID": "tract_geoid"})[
            ["msa_id", "tract_geoid", "area_share"]
            + (["pop_share"] if weighting == "population" else [])
        ]

    def decennial_floor(year: int) -> int:
        return year - (year % 10)

    all_outputs: list[str] = []
    materialized: list[int] = []
    total_row_count = 0
    total_coc_count = 0

    for build_year in parsed_years:
        boundary_vintage = str(build_year)

        # Derive ACS vintage from alignment mode
        if align == "vintage_end_year":
            acs_vintage = f"{build_year - 4}-{build_year}"
        else:  # window_center_year
            acs_vintage = f"{build_year - 2}-{build_year + 2}"

        tract_vintage = tracts if tracts is not None else default_tract_vintage_for_acs(acs_vintage)

        # --- Resolve cached ACS tract data file (NO API) ---
        acs_cache_path = get_output_path(acs_vintage, str(tract_vintage))
        if not acs_cache_path.exists():
            if output_json:
                import json

                typer.echo(
                    json.dumps(
                        {
                            "status": "error",
                            "message": f"Cached ACS tract file not found: {acs_cache_path}",
                            "boundary_vintage": boundary_vintage,
                            "acs_vintage": acs_vintage,
                            "remedy": (
                                f"hhplab ingest acs5-tract"
                                f" --acs {acs_vintage}"
                                f" --tracts {tract_vintage}"
                            ),
                        }
                    )
                )
                raise typer.Exit(1)
            typer.echo(
                f"Error: Cached ACS tract file not found: {acs_cache_path}",
                err=True,
            )
            typer.echo(
                f"Run: hhplab ingest acs5-tract --acs {acs_vintage} --tracts {tract_vintage}",
                err=True,
            )
            raise typer.Exit(1)

        # --- Resolve target geography mapping ---
        xwalk_path = curated_dir / "xwalks" / tract_xwalk_filename(boundary_vintage, tract_vintage)
        msa_membership_path = None

        if target_geo == "coc" and not xwalk_path.exists():
            if output_json:
                import json

                typer.echo(
                    json.dumps(
                        {
                            "status": "error",
                            "message": f"Crosswalk not found: {xwalk_path}",
                            "boundary_vintage": boundary_vintage,
                            "acs_vintage": acs_vintage,
                            "tract_vintage": str(tract_vintage),
                            "remedy": (
                                f"hhplab generate xwalks"
                                f" --boundary {boundary_vintage}"
                                f" --tracts {tract_vintage}"
                            ),
                        }
                    )
                )
                raise typer.Exit(1)
            typer.echo(
                f"Error: Crosswalk not found: {xwalk_path}",
                err=True,
            )
            if isinstance(tract_vintage, int) and tract_vintage % 10 != 0:
                suggested = decennial_floor(tract_vintage)
                typer.echo(
                    "The requested census tract year wasn't found and isn't on a decennial. "
                    f"Did you mean to request {suggested}?",
                    err=True,
                )
            typer.echo(
                f"Run: hhplab generate xwalks --boundary {boundary_vintage} "
                f"--tracts {tract_vintage}",
                err=True,
            )
            raise typer.Exit(1)

        if target_geo == "msa":
            from hhplab.artifacts.naming.naming import msa_county_membership_path

            msa_membership_path = msa_county_membership_path(definition_version)
            if not msa_membership_path.exists():
                if output_json:
                    import json

                    typer.echo(
                        json.dumps(
                            {
                                "status": "error",
                                "message": (
                                    "MSA county membership artifact not found: "
                                    f"{msa_membership_path}"
                                ),
                                "definition_version": definition_version,
                                "remedy": (
                                    f"hhplab generate msa --definition-version {definition_version}"
                                ),
                            }
                        )
                    )
                    raise typer.Exit(1)
                typer.echo(
                    f"Error: MSA county membership artifact not found: {msa_membership_path}",
                    err=True,
                )
                typer.echo(
                    f"Run: hhplab generate msa --definition-version {definition_version}",
                    err=True,
                )
                raise typer.Exit(1)

        typer.echo(f"  B{build_year}: ACS {acs_vintage} (tracts {tract_vintage})...")
        try:
            # Load cached data and crosswalk
            acs_data = pd.read_parquet(acs_cache_path)

            # Rename tract_geoid → GEOID for aggregate_to_coc compatibility
            if "tract_geoid" in acs_data.columns and "GEOID" not in acs_data.columns:
                acs_data = acs_data.rename(columns={"tract_geoid": "GEOID"})
            if "GEOID" in acs_data.columns:
                acs_data["GEOID"] = acs_data["GEOID"].astype(str).str.zfill(11)

            if target_geo == "coc":
                crosswalk = pd.read_parquet(xwalk_path)
                # Handle CT planning region GEOID remapping
                acs_data = _maybe_remap_ct_planning_regions(acs_data, crosswalk, acs_vintage)
                measures = aggregate_to_coc(acs_data, crosswalk, weighting=weighting)
                id_col = "coc_id"
                provenance_extra = {
                    "dataset_type": "coc_measures",
                    "source": "cached_ingest",
                    "crosswalk_path": str(xwalk_path),
                    "acs_cache_path": str(acs_cache_path),
                }
            else:
                membership = read_msa_county_membership(definition_version)
                crosswalk = build_msa_tract_crosswalk(acs_data, membership)
                measures = aggregate_to_geo(
                    acs_data,
                    crosswalk,
                    weighting=weighting,
                    geo_id_col="msa_id",
                )
                measures["definition_version"] = definition_version
                id_col = "msa_id"
                provenance_extra = {
                    "dataset_type": "msa_measures",
                    "source": "cached_ingest",
                    "definition_version": definition_version,
                    "msa_membership_path": str(msa_membership_path),
                    "acs_cache_path": str(acs_cache_path),
                }

            # Add vintage columns
            measures["boundary_vintage"] = boundary_vintage
            measures["acs_vintage"] = acs_vintage

            # Reorder columns
            col_order = [
                id_col,
                "boundary_vintage",
                "acs_vintage",
                "definition_version",
                "weighting_method",
            ]
            col_order = [c for c in col_order if c in measures.columns]
            measures = measures[col_order + [c for c in measures.columns if c not in col_order]]

            # Write output
            output_dir.mkdir(parents=True, exist_ok=True)

            tv_str = str(tract_vintage)
            if "tract_vintage" in crosswalk.columns:
                tv_str = str(crosswalk["tract_vintage"].iloc[0])

            if target_geo == "msa":
                filename = msa_measures_filename(acs_vintage, definition_version, tv_str)
            else:
                filename = measures_filename(acs_vintage, boundary_vintage, tv_str)
            out_path = output_dir / filename

            provenance = ProvenanceBlock(
                boundary_vintage=boundary_vintage,
                tract_vintage=tv_str,
                acs_vintage=acs_vintage,
                weighting=weighting,
                geo_type=target_geo,
                definition_version=definition_version if target_geo == "msa" else None,
                extra=provenance_extra,
            )
            write_parquet_with_provenance(measures, out_path, provenance)

            all_outputs.append(str(out_path))
            materialized.append(build_year)
            total_row_count += len(measures)
            if id_col in measures.columns:
                total_coc_count = measures[id_col].nunique()
            typer.echo(f"    Wrote: {out_path.name}")

        except Exception as exc:
            if output_json:
                import json

                typer.echo(
                    json.dumps(
                        {
                            "status": "error",
                            "message": f"Error aggregating ACS {acs_vintage}: {exc}",
                            "boundary_vintage": boundary_vintage,
                            "acs_vintage": acs_vintage,
                        }
                    )
                )
                raise typer.Exit(1) from exc
            typer.echo(f"Error aggregating ACS {acs_vintage}: {exc}", err=True)
            raise typer.Exit(1) from exc

    if output_json:
        import json

        typer.echo(
            json.dumps(
                {
                    "status": "ok",
                    "alignment": align,
                    "weighting": weighting,
                    "target_geo": target_geo,
                    "definition_version": definition_version if target_geo == "msa" else None,
                    "years_requested": parsed_years,
                    "years_materialized": materialized,
                    "output_path": str(output_dir),
                    "coc_count": total_coc_count if target_geo == "coc" else None,
                    "geo_count": total_coc_count,
                    "row_count": total_row_count,
                    "outputs": all_outputs,
                }
            )
        )
    else:
        typer.echo(f"ACS aggregation complete ({len(materialized)} years). Output in: {output_dir}")


# ---------------------------------------------------------------------------
# zori
# ---------------------------------------------------------------------------


@aggregate_app.command("zori")
def aggregate_zori(
    align: Annotated[
        str,
        typer.Option(
            "--align",
            help=(
                "Temporal alignment mode. "
                "One of: monthly_native, pit_january, calendar_year_average."
            ),
        ),
    ] = "monthly_native",
    years: Annotated[
        str | None,
        typer.Option(
            "--years",
            help="Year spec (e.g. '2018-2024').",
        ),
    ] = None,
    weighting: Annotated[
        str,
        typer.Option(
            "--weighting",
            "-w",
            help="Weighting: renter_households (default), housing_units, population, equal.",
        ),
    ] = "renter_households",
    target_geo: Annotated[
        str,
        typer.Option("--target-geo", help="Target geography: coc or msa."),
    ] = "coc",
    msa_definition_version: Annotated[
        str,
        typer.Option(
            "--msa-definition-version",
            help="MSA definition version for --target-geo msa.",
        ),
    ] = "census_msa_2023",
    county_population_path: Annotated[
        Path | None,
        typer.Option(
            "--county-population-path",
            help="PEP county population parquet used as weights for --target-geo msa.",
        ),
    ] = None,
    zori_path: Annotated[
        Path | None,
        typer.Option("--zori-path", help="County ZORI parquet path. Defaults to curated ZORI."),
    ] = None,
    county_vintage: Annotated[
        str,
        typer.Option("--counties", help="County vintage token for MSA output naming."),
    ] = "2023",
    min_coverage_ratio: Annotated[
        float | None,
        typer.Option(
            "--min-coverage-ratio",
            help="Optional minimum MSA covered-population share; below-threshold ZORI is null.",
        ),
    ] = None,
    balanced_composition: Annotated[
        bool,
        typer.Option(
            "--balanced-composition/--expanding-composition",
            help=(
                "For MSA panels, fix county composition to counties present in "
                "all requested years."
            ),
        ),
    ] = True,
    output_json: Annotated[
        bool,
        typer.Option("--json", help="Emit structured JSON."),
    ] = False,
) -> None:
    """Aggregate ZORI rent indices into CoC artifacts.

    Iterates over years using each as the boundary vintage (hub).
    County vintage and ACS vintage for weights are derived from the
    boundary year. Resulting yearly or monthly CoC artifacts can be used
    directly in CoC panels or as curated inputs to metro workflows.
    """
    _validate_align(align, ZORI_ALIGN_MODES, "zori")
    parsed_years = _resolve_years(years)
    if target_geo not in {"coc", "msa"}:
        message = f"Invalid --target-geo '{target_geo}'. Use one of: coc, msa."
        if output_json:
            import json

            typer.echo(json.dumps({"status": "error", "message": message}))
        else:
            typer.echo(f"Error: {message}", err=True)
        raise typer.Exit(2)

    # Map alignment mode to pipeline parameters
    to_yearly = align != "monthly_native"
    yearly_method_map = {
        "pit_january": "pit_january",
        "calendar_year_average": "calendar_mean",
    }
    yearly_method = yearly_method_map.get(align, "pit_january")

    output_dir = curated_root() / "zori"
    if target_geo == "msa":
        if align == "monthly_native":
            message = (
                "MSA ZORI aggregation produces yearly panel rows. Use "
                "--align pit_january or --align calendar_year_average."
            )
            if output_json:
                import json

                typer.echo(json.dumps({"status": "error", "message": message}))
            else:
                typer.echo(f"Error: {message}", err=True)
            raise typer.Exit(2)

        try:
            import hashlib
            import re

            from hhplab.artifacts.naming.naming import (
                msa_county_membership_path,
                msa_zori_yearly_filename,
            )
            from hhplab.sources.census.pep.pep_aggregate import (
                load_pep_county_inputs,
                resolve_pep_county_paths,
            )
            from hhplab.sources.zori.zori_aggregate import (
                load_zori,
                resolve_zori_path,
            )
            from hhplab.sources.zori.zori_metro import (
                aggregate_yearly_zori_to_msa,
                to_msa_zori_yearly_artifact,
            )
            from hhplab.storage.provenance import (
                ProvenanceBlock,
                read_provenance,
                write_parquet_with_provenance,
            )

            membership_path = msa_county_membership_path(msa_definition_version)
            if not membership_path.exists():
                raise FileNotFoundError(
                    "MSA county membership artifact not found: "
                    f"{membership_path}. Run: hhplab generate msa --definition-version "
                    f"{msa_definition_version}"
                )
            resolved_zori_path = resolve_zori_path(
                "county", zori_path=zori_path, output_dir=output_dir
            ).resolve()
            pep_input_paths = [
                path.resolve()
                for path in resolve_pep_county_paths(pep_path=county_population_path)
            ]

            def file_sha256(path: Path) -> str:
                with path.open("rb") as source_file:
                    return hashlib.file_digest(source_file, "sha256").hexdigest()

            def input_vintage(path: Path, metadata_key: str) -> str | None:
                pattern = r"__v(\d{4})" if metadata_key == "vintage" else r"__Z(\d{4})"
                match = re.search(pattern, path.name)
                if match:
                    return match.group(1)
                source_provenance = read_provenance(path)
                if source_provenance is None:
                    return None
                value = source_provenance.extra.get(metadata_key)
                return None if value is None else str(value)

            input_paths = [resolved_zori_path, *pep_input_paths]
            initial_hashes = {path: file_sha256(path) for path in input_paths}
            zori_input_identity = {
                "path": str(resolved_zori_path),
                "vintage": input_vintage(resolved_zori_path, "max_year"),
                "sha256": initial_hashes[resolved_zori_path],
            }
            pep_input_identities = [
                {
                    "path": str(pep_input_path),
                    "vintage": input_vintage(pep_input_path, "vintage"),
                    "sha256": initial_hashes[pep_input_path],
                }
                for pep_input_path in pep_input_paths
            ]

            zori_df = load_zori("county", zori_path=resolved_zori_path, output_dir=output_dir)
            zori_df = zori_df.copy()
            zori_df["date"] = pd.to_datetime(zori_df["date"])
            zori_df["year"] = zori_df["date"].dt.year
            zori_df = zori_df[zori_df["year"].isin(parsed_years)]
            if yearly_method == "pit_january":
                zori_yearly = zori_df[zori_df["date"].dt.month == 1][
                    ["geo_id", "year", "zori"]
                ].rename(columns={"geo_id": "county_fips"})
            else:
                zori_yearly = (
                    zori_df.groupby(["geo_id", "year"], as_index=False)["zori"]
                    .mean()
                    .rename(columns={"geo_id": "county_fips"})
                )
            county_population = load_pep_county_inputs(pep_input_paths)
            msa_zori = aggregate_yearly_zori_to_msa(
                zori_yearly,
                county_population,
                msa_definition_version=msa_definition_version,
                years=parsed_years,
                min_coverage=min_coverage_ratio,
                balanced_composition=balanced_composition,
            )
            msa_zori_artifact = to_msa_zori_yearly_artifact(msa_zori)

            changed_inputs = [
                str(path)
                for path in input_paths
                if file_sha256(path) != initial_hashes[path]
            ]
            if changed_inputs:
                raise RuntimeError(
                    "A ZORI/PEP source changed while MSA aggregation was running; "
                    "no output was written. Re-run after the inputs stop changing. "
                    f"Changed input(s): {changed_inputs}"
                )
            support_by_msa = msa_zori.groupby("msa_id")["county_count"].sum()
            empty_support_msa_ids = sorted(
                support_by_msa[support_by_msa == 0].index.astype(str).tolist()
            )
            if not balanced_composition:
                balanced_support_status = "not_applicable"
            elif (
                empty_support_msa_ids
                and len(empty_support_msa_ids) == len(support_by_msa)
            ):
                balanced_support_status = "empty"
            elif empty_support_msa_ids:
                balanced_support_status = "partial"
            else:
                balanced_support_status = "available"
            output_dir.mkdir(parents=True, exist_ok=True)
            out_path = output_dir / msa_zori_yearly_filename(
                parsed_years[0],
                parsed_years[-1],
                msa_definition_version,
                county_vintage,
                "population",
                yearly_method,
                balanced_composition=balanced_composition,
            )
            provenance = ProvenanceBlock(
                geo_type="msa",
                definition_version=msa_definition_version,
                weighting="population",
                extra={
                    "dataset": "msa_zori_yearly",
                    "target_geo": "msa",
                    "alignment": align,
                    "yearly_method": yearly_method,
                    "balanced_composition": balanced_composition,
                    "msa_membership_path": str(membership_path),
                    "county_population_path": (
                        str(county_population_path) if county_population_path else None
                    ),
                    "pep_input_identities": pep_input_identities,
                    "zori_path": str(resolved_zori_path),
                    "zori_input_identity": zori_input_identity,
                    "balanced_support_status": balanced_support_status,
                    "empty_support_msa_ids": empty_support_msa_ids,
                    "min_coverage_ratio": min_coverage_ratio,
                },
            )
            write_parquet_with_provenance(msa_zori_artifact, out_path, provenance)
        except Exception as exc:
            if output_json:
                import json

                typer.echo(json.dumps({"status": "error", "message": str(exc)}))
            else:
                typer.echo(f"Error: {exc}", err=True)
            raise typer.Exit(1) from exc

        if output_json:
            import json

            non_null_zori_by_year = {
                str(year): int(count)
                for year, count in (
                    msa_zori.assign(_has_zori=msa_zori["zori_coc"].notna())
                    .groupby("year")["_has_zori"]
                    .sum()
                    .items()
                )
            }
            non_null_zori_by_year = {
                str(year): non_null_zori_by_year.get(str(year), 0) for year in parsed_years
            }
            typer.echo(
                json.dumps(
                    {
                        "status": (
                            "empty_balanced_support" if balanced_support_status == "empty" else "ok"
                        ),
                        "alignment": align,
                        "target_geo": "msa",
                        "definition_version": msa_definition_version,
                        "years_requested": parsed_years,
                        "years_materialized": parsed_years,
                        "output_path": str(out_path),
                        "row_count": len(msa_zori),
                        "geo_count": int(msa_zori_artifact["msa_id"].nunique()),
                        "non_null_zori_by_year": non_null_zori_by_year,
                        "min_coverage_ratio": min_coverage_ratio,
                        "balanced_composition": balanced_composition,
                        "balanced_support_status": balanced_support_status,
                        "empty_support_msa_ids": empty_support_msa_ids,
                        "zori_input_identity": zori_input_identity,
                        "pep_input_identities": pep_input_identities,
                    }
                )
            )
        else:
            if balanced_support_status == "empty":
                typer.echo(
                    "WARNING: Balanced county support is empty for every MSA. "
                    "The output retains diagnostic rows, but no balanced ZORI values are usable."
                )
            elif balanced_support_status == "partial":
                typer.echo(
                    "WARNING: Balanced county support is empty for some MSAs: "
                    f"{', '.join(empty_support_msa_ids)}. Other MSAs have contributing counties."
                )
            typer.echo(f"MSA ZORI aggregation complete. Wrote: {out_path}")
        return

    typer.echo(f"Aggregating ZORI to CoC (curated output, align '{align}')...")

    from hhplab.sources.zori.zori_aggregate import aggregate_zori_to_coc

    all_outputs: list[str] = []
    materialized: list[int] = []

    for build_year in parsed_years:
        boundary_vintage = str(build_year)
        county_vintage = str(build_year)
        acs_vintage = f"{build_year - 4}-{build_year}"

        typer.echo(
            f"  B{build_year}: counties {county_vintage}, ACS {acs_vintage}, weight {weighting}"
        )
        if to_yearly:
            typer.echo(f"    Yearly collapse: {yearly_method}")

        try:
            result_path = aggregate_zori_to_coc(
                boundary=boundary_vintage,
                counties=county_vintage,
                acs_vintage=acs_vintage,
                weighting=weighting,
                output_dir=output_dir,
                to_yearly=to_yearly,
                yearly_method=yearly_method,
                force=True,
            )

            all_outputs.append(str(result_path))
            materialized.append(build_year)
            typer.echo(f"    Wrote: {result_path.name}")

        except FileNotFoundError as exc:
            typer.echo(f"Error: {exc}", err=True)
            typer.echo("Ensure ZORI data, crosswalks, and ACS weights are available.", err=True)
            raise typer.Exit(1) from exc
        except Exception as exc:
            typer.echo(f"Error: {exc}", err=True)
            raise typer.Exit(1) from exc

    typer.echo(f"ZORI aggregation complete ({len(materialized)} years). Output in: {output_dir}")
