"""Audit every tabular file in a release package against source terms."""

from __future__ import annotations

import csv
import hashlib
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from hhplab.results.lineage import declared_source_terms
from hhplab.schema.measures import PANEL_MEASURE_DICTIONARY
from hhplab.schema.redistribution import (
    ArtifactScope,
    RedistributionStatus,
    SourceRedistribution,
    combine_source_terms,
)
from hhplab.schema.results import LAGGED_ASSOCIATIONS_COLUMNS

# These columns are record keys, result statistics, curation decisions, or
# provenance fields. They do not carry a source measure value. An unlisted
# column is reported as unmapped and fails the audit until its meaning is
# reviewed and added to the measure dictionaries or this narrow structural set.
NON_MEASURE_COLUMNS = frozenset(
    {
        "absorbed", "analysis", "analysis_flags", "area_id", "area_name",
        "area_type", "areas", "anchor_cbsa", "base_term", "bed_count_sensitivity",
        "bed_count_sensitivity_evidence", "boundary_endpoints_to_review",
        "boundary_residual", "boundary_vintage", "cbsa_code", "ci_hi", "ci_level",
        "ci_lo", "ci_low", "ci_method", "ci_high", "cohort", "col_a", "col_b",
        "common_triplet", "complete_counts", "complete_controls", "count_method_change",
        "count_method_evidence", "county_fips", "county_vintage", "coverage_year",
        "dec5_disposition", "dec5_flags", "dec5_pit_disposition", "definition_version",
        "design_rank", "disposition", "evidence", "evidence_based_pair_resolution",
        "evidence_refs", "exclusion_reason", "first_year", "first_year_pit_sheltered_exclusion",
        "first_year_shelter_beds_exclusion", "fit", "frozen_coc_ids", "geo_id",
        "geo_type", "group", "hic_complete", "hic_count_operation", "hic_geometry_status",
        "hic_preaggregated_source_coc_ids", "hic_source_coc_ids", "hic_source_set_change",
        "hic_source_refs", "hic_source_boundary_vintage", "hic_status", "included",
        "inference_method", "k_dof", "kind", "last_year", "larger_adjacent_gis_signals",
        "local_method_evidence", "max_flag_level", "measure", "middle_year",
        "missing_counties", "msa_id", "msa_name", "n", "n_areas", "n_clusters",
        "no_adjacent_gis_measurement", "observed_years", "old_year", "new_year",
        "note", "n_pairs", "pair_count", "pair_key", "panel", "pit_classification_evidence",
        "pit_classification_flag", "pit_classification_note", "pit_complete",
        "pit_count_operation", "pit_geometry_status", "pit_preaggregated_source_coc_ids",
        "pit_reason_category", "pit_source_coc_ids", "pit_source_refs", "pit_source_set_change",
        "pit_source_boundary_vintage", "pit_status", "pit_disposition", "p_reason",
        "p_status", "pattern", "period", "reason", "reason_category", "release_disposition",
        "release_flags",
        "release_pit_disposition", "review", "review_ge_1pct_and_1km2", "reviewed_on",
        "r", "r2", "r2_reason", "r2_status", "r2_within", "r2_within_reason",
        "r2_within_status", "roster_version", "row", "sample", "sample_rule",
        "sample_source", "scope", "scope_basis", "scope_review_question", "se",
        "source", "source_gaps", "source_ref", "source_vintage", "standard_annual_unemployment",
        "stat", "status", "strict_boundary_subset", "study_area_id", "successor_coc_id",
        "symmetric_difference_union_fraction", "term", "working_scope_status", "year",
        "years_observed", "years_without_observed_unsheltered", "zori_min_coverage",
        "absolute_1000_flagged", "archive_review_threshold_met", "column", "df", "df_resid",
        "element", "eligible", "endpoint_evidence", "first_hic_operations", "first_hic_status",
        "first_pit_hic_gaps", "first_pit_operations", "first_pit_status", "first_pit_vintage",
        "first_population_missing_county_years", "first_population_vintage",
        "first_unemployment_months", "flags", "hic_observed_mask", "hold_or_missing_reason",
        "known_incompatible_endpoints", "last_hic_operations", "last_hic_override_ref",
        "last_hic_status", "last_pit_hic_gaps", "last_pit_operations", "last_pit_override_ref",
        "last_pit_vintage", "last_population_missing_county_years", "last_population_vintage",
        "last_unemployment_months", "pair_sensitivity_note", "pit_count_sensitivity",
        "pit_observed_mask", "sheltered_status", "sheltered_complete", "sheltered_disposition",
        "sheltered_flags", "sheltered_max_flag_level", "sheltered_reason",
        "sheltered_eligible", "unsheltered_eligible", "sheltered_analysis_flags",
        "sheltered_exclusion_reason",
        "population_vintage", "relative_60pct_flagged", "sensitivity_note", "source_coc_ids",
        "source_digests_matched_2023_25", "source_ref_matched_2023_25",
        "source_vintage_matched_2023_25",
        "source_digests_annual_m13", "source_digests_matched_2024_25", "source_inputs_available",
        "source_ref_annual_m13", "source_ref_matched_2024_25", "source_vintage_annual_m13",
        "source_vintage_matched_2024_25", "unemployment_comparison", "unemployment_month_count",
        "unemployment_period",
        "value", "variant", "p", "estimate", "role", "first_year_prior", "last_year_prior",
        "year_prior",
        "definition_version_used", "hic_operations", "pit_vintage",
        "population_missing_county_years", "unemployment_months", "pit_operations",
        "hic_override_ref", "pit_hic_gaps", "pit_override_ref", "source_digests",
    }
)

_PREFIXES = ("release_", "dec5_", "first_", "last_", "lag_", "d_", "log_", "ln_")
_SUFFIXES = (
    "_prior",
    "_annual_m13",
    "_matched_2023_25",
    "_matched_2024_25",
    "_zori",
    "_per_100",
    "_for_pair",
    "_hud",
)
_EXACT_COLUMN_SOURCES: dict[str, tuple[str, ...]] = {
    "sheltered_pit_year_round_beds_ratio": ("hud/hic", "hud/pit"),
    "sheltered_pit_exceeds_year_round_beds": ("hud/hic", "hud/pit"),
    "sheltered_count": ("hud/pit",),
    "sheltered_count_adjusted": ("hud/pit", "hhplab/augmented_msa_count_curation"),
    "pit_sensitivity_total": ("hud/pit",),
    "pit_sensitivity_unsheltered": ("hud/pit",),
    "all_column_beds": ("hud/hic",),
    "unsheltered_pit": ("hud/pit",),
    "zori": ("zillow/zori",),
    "zori_calendar_mean": ("zillow/zori",),
    "coverage_ratio_zori": ("zillow/zori",),
    "rent_to_income": ("zillow/zori", "census/acs5"),
    "unemployment_rate_annual_m13": (
        "bls/laus",
        "fred/bls_laus_supplement",
        "usda/ers_county_laus",
    ),
    "unemployment_rate_matched_2023_25": ("bls/laus", "fred/bls_laus_supplement"),
    "unemployment_rate_matched_2024_25": (
        "bls/laus",
        "fred/bls_laus_supplement",
        "usda/ers_county_laus",
    ),
    "beds": ("hud/hic",),
    "shelter_beds": ("hud/hic",),
    "all_columns_shelter_beds": ("hud/hic",),
    "first_january_population": ("census/pep",),
    "last_january_population": ("census/pep",),
    "january_population": ("census/pep",),
    "unemployment_rate_for_pair": (
        "bls/laus",
        "fred/bls_laus_supplement",
        "usda/ers_county_laus",
    ),
    "unemployment_for_pair": (
        "bls/laus",
        "fred/bls_laus_supplement",
        "usda/ers_county_laus",
    ),
    "all_columns_beds": ("hud/hic",),
    "sensitivity_beds": ("hud/hic",),
    "unemployment": (
        "bls/laus",
        "fred/bls_laus_supplement",
        "usda/ers_county_laus",
    ),
    "d_unemployment": (
        "bls/laus",
        "fred/bls_laus_supplement",
        "usda/ers_county_laus",
    ),
    "d_unemployment_for_pair": (
        "bls/laus",
        "fred/bls_laus_supplement",
        "usda/ers_county_laus",
    ),
    "sensitivity_first_shelter_beds": ("hud/hic",),
    "sensitivity_last_shelter_beds": ("hud/hic",),
    "hic_sensitivity_shelter_beds": ("hud/hic",),
    "first_year_pit_sheltered_exclusion": ("hud/pit",),
    "first_year_shelter_beds_exclusion": ("hud/hic",),
}
_EXACT_COLUMN_MEASURES: dict[str, tuple[str, ...]] = {
    "sheltered_pit_year_round_beds_ratio": ("hic:hic_total_beds", "pit:pit_sheltered"),
    "sheltered_pit_exceeds_year_round_beds": ("hic:hic_total_beds", "pit:pit_sheltered"),
    "sheltered_count": ("pit:pit_sheltered",),
    "sheltered_count_adjusted": ("pit:pit_sheltered",),
    "pit_sensitivity_total": ("pit:pit_total",),
    "pit_sensitivity_unsheltered": ("pit:pit_unsheltered",),
    "all_column_beds": ("hic:hic_total_beds",),
    "unsheltered_pit": ("pit:pit_unsheltered",),
    "zori": ("zori:zori_coc",),
    "zori_calendar_mean": ("zori:zori_coc",),
    "coverage_ratio_zori": ("zori:zori_coverage_ratio",),
    "rent_to_income": ("zori_acs5:rent_to_income",),
    "unemployment_rate_annual_m13": ("laus:unemployment_rate",),
    "unemployment_rate_matched_2023_25": ("laus:unemployment_rate",),
    "unemployment_rate_matched_2024_25": ("laus:unemployment_rate",),
    "beds": ("hic:hic_total_beds",),
    "shelter_beds": ("hic:hic_total_beds",),
    "all_columns_shelter_beds": ("hic:hic_total_beds",),
    "first_january_population": ("pep:population",),
    "last_january_population": ("pep:population",),
    "january_population": ("pep:population",),
    "unemployment_rate_for_pair": ("laus:unemployment_rate",),
    "unemployment_for_pair": ("laus:unemployment_rate",),
    "all_columns_beds": ("hic:hic_total_beds",),
    "sensitivity_beds": ("hic:hic_total_beds",),
    "unemployment": ("laus:unemployment_rate",),
    "d_unemployment": ("laus:unemployment_rate",),
    "d_unemployment_for_pair": ("laus:unemployment_rate",),
    "sensitivity_first_shelter_beds": ("hic:hic_total_beds",),
    "sensitivity_last_shelter_beds": ("hic:hic_total_beds",),
    "hic_sensitivity_shelter_beds": ("hic:hic_total_beds",),
    "first_year_pit_sheltered_exclusion": ("pit:pit_sheltered",),
    "first_year_shelter_beds_exclusion": ("hic:hic_total_beds",),
}
_RESULT_AGGREGATE_FILES = frozenset(
    {
        "coefficients.csv",
        "correlations.csv",
        "descriptive.csv",
        "descriptive_stats.parquet",
        "fit.csv",
        "regression_estimates.parquet",
        "regression_fit.parquet",
    }
)


@dataclass(frozen=True)
class PackageAuditReport:
    """Machine-readable result for a complete package table scan."""

    package: str
    status: str
    audited_tables_sha256: str
    files: tuple[dict[str, Any], ...]
    errors: tuple[str, ...] = ()

    @property
    def exit_code(self) -> int:
        return 0 if self.status == "pass" else 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "package": self.package,
            "status": self.status,
            "audited_tables_sha256": self.audited_tables_sha256,
            "file_count": len(self.files),
            "files": [dict(item) for item in self.files],
            "errors": list(self.errors),
            "exit_code": self.exit_code,
        }


def _measure_entries_by_column() -> dict[str, tuple[Any, ...]]:
    entries: dict[str, list[Any]] = defaultdict(list)
    for entry in PANEL_MEASURE_DICTIONARY:
        entries[entry.column].append(entry)
    return {column: tuple(values) for column, values in entries.items()}


_MEASURE_ENTRIES = _measure_entries_by_column()


def _column_candidates(column: str) -> tuple[str, ...]:
    """Generate every canonical candidate by stripping known transforms."""
    pending = [column]
    seen = {column}
    for candidate in pending:
        for prefix in _PREFIXES:
            if candidate.startswith(prefix):
                stripped = candidate[len(prefix) :]
                if stripped not in seen:
                    seen.add(stripped)
                    pending.append(stripped)
        for suffix in _SUFFIXES:
            if candidate.endswith(suffix):
                stripped = candidate[: -len(suffix)]
                if stripped not in seen:
                    seen.add(stripped)
                    pending.append(stripped)
    return tuple(pending)


def _measure_mapping(column: str) -> tuple[tuple[str, ...], tuple[str, ...]] | None:
    candidates = _column_candidates(column)
    for candidate in candidates:
        exact_sources = _EXACT_COLUMN_SOURCES.get(candidate)
        if exact_sources is not None:
            return _EXACT_COLUMN_MEASURES[candidate], exact_sources
        if candidate.endswith("_zori"):
            return ("zori:zori_coc",), ("zillow/zori",)
        entries = _MEASURE_ENTRIES.get(candidate)
        if entries:
            source_ids = {
                f"{entry.source_provider}/{entry.source_product}" for entry in entries
            }
            measure_ids = {entry.measure_id for entry in entries}
            return tuple(sorted(measure_ids)), tuple(sorted(source_ids))
    aliases = {
        "beds": "shelter_beds",
        "unsheltered": "pit_unsheltered",
        "sheltered": "pit_sheltered",
    }
    for candidate in candidates:
        if candidate in aliases:
            entries = _MEASURE_ENTRIES.get(aliases[candidate])
            if entries:
                return tuple(sorted({entry.measure_id for entry in entries})), tuple(
                    sorted(
                        {
                            f"{entry.source_provider}/{entry.source_product}"
                            for entry in entries
                        }
                    )
                )
    return None


def _measure_sources(column: str) -> tuple[str, ...] | None:
    """Return exact source identities for a measure column, if known."""
    mapping = _measure_mapping(column)
    return mapping[1] if mapping is not None else None


def _structural_name(column: str) -> str:
    return next(
        (candidate for candidate in _column_candidates(column) if candidate in NON_MEASURE_COLUMNS),
        column,
    )


def _publication_metadata(path: Path, columns: list[str]) -> set[str]:
    """Recognize administrative fields only in the corresponding export schemas."""
    if path.name == "study-exclusions.csv" and {"anchor_cbsa", "reason", "scope"} <= set(columns):
        return {"decision", "decided_on"}
    if not {"analysis", "variant", "result_key", "row_address"} <= set(columns):
        return set()
    if path.name == "research-fit.csv":
        return {"result_key", "row_address"}
    if path.name == "research-coefficients.csv":
        return {"result_key", "row_address", "units"}
    if path.name.endswith("-estimates.csv") and {"term", "estimate"} <= set(columns):
        return {"result_key", "row_address", "units", "finding_id"}
    return set()


def _scope_for(path: Path, columns: list[str]) -> ArtifactScope:
    row_keys = {"geo_id", "area_id", "anchor_cbsa", "msa_id", "county_fips", "pair_key"}
    if path.name in _RESULT_AGGREGATE_FILES and row_keys.isdisjoint(columns):
        return ArtifactScope.AGGREGATE
    return ArtifactScope.ROW_LEVEL


def _table_schema(path: Path) -> tuple[list[str], bool]:
    """Return validated table columns and whether the table contains zero rows."""
    if path.suffix.lower() == ".parquet":
        with pq.ParquetFile(path) as table:
            schema = table.schema_arrow
            columns = schema.names
            is_empty = table.metadata.num_rows == 0
            if not columns:
                raise ValueError("Parquet has no columns")
            for field in schema:
                # Results V2 stores absorbed fixed-effect names as a string list.
                if field.name == "absorbed" and field.type == pa.list_(pa.string()):
                    continue
                if pa.types.is_nested(field.type):
                    raise ValueError(f"unreviewed nested Parquet column: {field.name}")
    else:
        with path.open("r", encoding="utf-8-sig", newline="") as stream:
            reader = csv.reader(stream, strict=True)
            columns = next(reader, [])
            if not columns:
                raise ValueError("CSV is empty or has no header row")
            if any(not name.strip() for name in columns):
                raise ValueError("CSV has an empty column header")
            if len(columns) != len(set(columns)):
                raise ValueError("CSV has duplicate column headers")
            is_empty = True
            for row_number, row in enumerate(reader, start=2):
                if len(row) != len(columns):
                    raise ValueError(
                        f"CSV row {row_number} has {len(row)} fields; expected {len(columns)}"
                    )
                is_empty = False
    if any(not name.strip() for name in columns):
        raise ValueError("Parquet has an empty column name")
    if len(columns) != len(set(columns)):
        raise ValueError("table has duplicate column names")
    return columns, is_empty


def _is_canonical_empty_lagged_table(
    path: Path, columns: list[str], is_empty: bool,
) -> bool:
    """Recognize only the named, canonical, zero-row lagged result exports."""
    if path.name not in {"lagged_associations.csv", "lagged_associations.parquet"}:
        return False
    return is_empty and tuple(columns) == LAGGED_ASSOCIATIONS_COLUMNS


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _package_digest(root: Path, paths: list[Path]) -> str:
    digest = hashlib.sha256()
    for path in paths:
        relative = path.relative_to(root).as_posix().encode("utf-8")
        content_digest = bytes.fromhex(_file_sha256(path))
        digest.update(len(relative).to_bytes(8, "big"))
        digest.update(relative)
        digest.update(content_digest)
    return digest.hexdigest()


def _audit_file(root: Path, path: Path) -> dict[str, Any]:
    relative = path.relative_to(root).as_posix()
    columns, is_empty = _table_schema(path)
    scope = _scope_for(path, columns)
    metadata = _publication_metadata(path, columns)
    if _is_canonical_empty_lagged_table(path, columns, is_empty):
        metadata.update(columns)
    columns_by_source: dict[str, list[dict[str, Any]]] = defaultdict(list)
    unmapped: list[str] = []
    structural: list[str] = []
    terms_by_source: dict[str, SourceRedistribution] = {}
    decisions: list[bool] = []
    for column in columns:
        mapping = _measure_mapping(column)
        if mapping is None:
            if column not in metadata and _structural_name(column) not in NON_MEASURE_COLUMNS:
                unmapped.append(column)
                decisions.append(False)
            else:
                structural.append(column)
            continue
        measure_ids, sources = mapping
        source_terms = declared_source_terms(sources)
        combined = combine_source_terms(source_terms)
        terms_by_source.update(source_terms)
        allowed = (
            combined.row_level is RedistributionStatus.ALLOWED
            if scope is ArtifactScope.ROW_LEVEL
            else combined.aggregate is RedistributionStatus.ALLOWED
        )
        decisions.append(allowed)
        for source_id in sources:
            columns_by_source[source_id].append(
                {
                    "column": column,
                    "measure": list(measure_ids),
                    "terms": source_terms[source_id].to_dict(),
                    "scope_allowed": allowed,
                }
            )
    terms = combine_source_terms(terms_by_source).to_dict() if terms_by_source else None
    status = "pass" if all(decisions) and not unmapped else "fail"
    return {
        "path": relative,
        "scope": scope.value,
        "columns_by_source": {
            source: columns_by_source[source] for source in sorted(columns_by_source)
        },
        "terms": terms,
        "non_measure_columns": sorted(structural),
        "unmapped_columns": sorted(unmapped),
        "status": status,
    }


def audit_package(package_dir: Path | str) -> PackageAuditReport:
    """Audit all CSV and Parquet table schemas in a package directory."""
    requested_root = Path(package_dir)
    if requested_root.is_symlink():
        raise ValueError("release package path must not be a symlink")
    root = requested_root.resolve()
    if not root.is_dir():
        raise FileNotFoundError(f"Release package directory does not exist: {root}")
    errors: list[str] = []
    descendants = [
        directory / name
        for directory, _, names in root.walk(on_error=lambda exc: errors.append(str(exc)))
        for name in names
    ]
    paths = sorted(
        path
        for path in descendants
        if path.suffix.lower() in {".csv", ".parquet"}
    )
    errors.extend(
        f"{path.relative_to(root).as_posix()}: linked package paths are not permitted"
        for path in sorted(descendants)
        if path.is_symlink()
    )
    file_reports: list[dict[str, Any]] = []
    for path in paths:
        if path.is_symlink():
            continue
        try:
            if not path.is_file():
                raise ValueError("tabular package path is not a regular file")
            file_reports.append(_audit_file(root, path))
        except (OSError, ValueError, TypeError, csv.Error) as exc:
            errors.append(f"{path.relative_to(root).as_posix()}: {type(exc).__name__}: {exc}")
    try:
        audited_digest = _package_digest(
            root, [path for path in paths if not path.is_symlink() and path.is_file()]
        )
    except OSError as exc:
        audited_digest = ""
        errors.append(f"could not compute audited table digest: {type(exc).__name__}: {exc}")
    passed = bool(paths) and not errors and all(
        report["status"] == "pass" for report in file_reports
    )
    return PackageAuditReport(
        package=str(root),
        status="pass" if passed else "fail",
        audited_tables_sha256=audited_digest,
        files=tuple(file_reports),
        errors=tuple(errors),
    )
