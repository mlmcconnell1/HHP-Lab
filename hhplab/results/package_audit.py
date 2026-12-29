"""Audit every tabular file in a release package against source terms."""

from __future__ import annotations

import csv
import hashlib
import json
import math
import os
import re
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import pyarrow as pa
import pyarrow.parquet as pq

from hhplab.results.lineage import (
    RESEARCH_EVIDENCE,
    RESEARCH_MEASURES,
    ZORI_SOURCE_IDS,
    declared_source_terms,
    mpi_count_fields,
    policy_rules_for_sources,
)
from hhplab.results.source_records import (
    SOURCE_CREDITS_SCHEMA,
    _safe_public_url,
    build_public_source_credits,
)
from hhplab.schema.measures import PANEL_MEASURE_DICTIONARY
from hhplab.schema.redistribution import (
    ArtifactScope,
    LicensePolicy,
    PermissionRecord,
    RedistributionStatus,
    SourceRedistribution,
    UseCategory,
    combine_source_terms,
    evaluate_use,
    load_license_rules,
    merge_license_policy,
)
from hhplab.schema.results import (
    LAGGED_ASSOCIATIONS_COLUMNS,
    RESEARCH_CSV_SCHEMAS,
    RESULT_TABLE_SCHEMAS,
    canonical_bytes,
    csv_label,
    validate_result_rows,
)

# These columns are record keys, result statistics, curation decisions, or
# provenance fields. They do not carry a source measure value. An unlisted
# column is reported as unmapped and fails the audit until its meaning is
# reviewed and added to the measure dictionaries or this narrow structural set.
NON_MEASURE_COLUMNS = frozenset(
    {
        "analysis", "analysis_flags", "area_id", "area_name",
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

_CANONICAL_RESULT_FIELDS = {
    "correlations": frozenset({"partial_controls", "control_rank"}),
    "regression_fit": frozenset(
        {
            "absorbed", "adjusted_r_squared", "adjusted_r_squared_status",
            "adjusted_r_squared_reason",
        }
    ),
}
_CANONICAL_RESULT_TABLES = {
    "correlations.csv": "correlations",
    "correlations.parquet": "correlations",
    "regression_fit.parquet": "regression_fit",
    "fit.csv": "regression_fit",
}
_HISTORICAL_REGRESSION_FIT_COLUMNS = (
    "analysis",
    "variant",
    "sample_source",
    "n",
    "n_clusters",
    "design_rank",
    "k_dof",
    "df_resid",
    "r2",
    "r2_status",
    "r2_reason",
    "r2_within",
    "r2_within_status",
    "r2_within_reason",
    "absorbed",
)
# QCEW and historical metro studies also absorb metro IDs and state/region
# by year. Keep this narrower than the recipe's arbitrary categorical columns.
_REVIEWED_REGRESSION_FE_NAMES = frozenset(
    {"geography", "year", "geo_id", "area_id", "msa_id", "primary_state_year", "region_year"}
)
_ADJUSTED_R_SQUARED_REASONS = frozenset(
    {
        "2sls_r_squared_not_reported",
        "nonfinite_arithmetic",
        "nonfinite_fit_statistic",
        "nonpositive_residual_degrees_of_freedom",
        "r_squared_unavailable",
        "zero_total_sum_squares",
    }
)
_CONTROL_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")

_BACKING_NOTE_CITATION_COLUMNS = (
    "investigation",
    "method_reference",
    "method_sha256",
    "source_sha256",
    "row_selector",
    "fields",
    "values_sha256",
)
_BACKING_NOTE_ID = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*\Z")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_ZORI_SOURCE_ID = "zillow/zori"


def _zori_required_credit() -> str:
    credits = build_public_source_credits([_ZORI_SOURCE_ID])["sources"]
    return next(item["credit"] for item in credits if item["source_id"] in ZORI_SOURCE_IDS)


def _is_backing_note_citation_path(relative: str) -> bool:
    parts = relative.split("/")
    return (
        len(parts) == 6
        and parts[0] == "findings"
        and bool(_BACKING_NOTE_ID.fullmatch(parts[1]))
        and parts[2] == "backing-notes"
        and bool(_BACKING_NOTE_ID.fullmatch(parts[3]))
        and parts[4] == "assets"
        and bool(parts[5])
    )


def _citation_json(value: str, *, field: str) -> Any:
    def unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, item in pairs:
            if key in result:
                raise ValueError(f"duplicate key in {field}")
            result[key] = item
        return result

    try:
        return json.loads(value, object_pairs_hook=unique_pairs)
    except (json.JSONDecodeError, TypeError) as exc:
        raise ValueError(f"invalid JSON in citation {field}") from exc


def _citation_reference(path: Path, relative: str) -> str:
    """Find the one sidecar that declares this investigation-named evidence asset."""
    if not _is_backing_note_citation_path(relative):
        raise ValueError("unexpected Backing Note citation path")
    parts = relative.split("/")
    note_id, asset_name = parts[3], parts[5]
    note_root = path.parent.parent
    matches: list[str] = []
    digest = _file_sha256(path)
    sidecars = sorted(note_root.glob("r*.json"))
    for sidecar in sidecars:
        if sidecar.is_symlink():
            raise ValueError("Backing Note citation sidecar must not be a symlink")
        revision_match = re.fullmatch(r"r([1-9][0-9]*)\.json", sidecar.name)
        if revision_match is None:
            continue
        try:
            record = _citation_json(sidecar.read_text(encoding="utf-8"), field="sidecar")
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("invalid Backing Note citation sidecar") from exc
        if (not isinstance(record, dict) or record.get("note_id") != note_id
                or type(record.get("revision")) is not int
                or record.get("revision") != int(revision_match.group(1))):
            continue
        note_asset_path = "/".join(parts[2:])
        assets = record.get("assets")
        if not isinstance(assets, list) or assets.count(note_asset_path) != 1:
            continue
        for investigation in record.get("investigation_records", []):
            if not isinstance(investigation, dict):
                continue
            identifier = investigation.get("id")
            revision = investigation.get("revision")
            evidence = investigation.get("evidence", [])
            if (identifier != Path(asset_name).stem or type(revision) is not int
                    or revision < 1 or not isinstance(evidence, list)):
                continue
            reference = f"{identifier}@{revision}"
            if (not isinstance(record.get("investigations"), list)
                    or record["investigations"].count(reference) != 1):
                continue
            if any(
                isinstance(item, dict)
                and isinstance(item.get("path"), str)
                and Path(item["path"]).name == asset_name
                and item.get("permission") == "public"
                and item.get("sha256") == digest
                for item in evidence
            ):
                matches.append(reference)
    if len(matches) != 1:
        raise ValueError("citation index needs one matching public Backing Note evidence record")
    return matches[0]


def _validate_citation_index(path: Path, relative: str, columns: list[str]) -> int:
    """Validate the closed citation-index format and its Backing Note bindings."""
    if columns != list(_BACKING_NOTE_CITATION_COLUMNS):
        raise ValueError("untrusted Backing Note citation index schema or path")

    table_rows: list[dict[str, str]] = []
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        for row_number, row in enumerate(reader, start=2):
            if None in row or any(value is None for value in row.values()):
                raise ValueError(f"citation row {row_number} has missing or extra fields")
            table_rows.append(row)
    if not table_rows:
        raise ValueError("Backing Note citation index must contain at least one reference")

    reference = _citation_reference(path, relative)
    for row_number, row in enumerate(table_rows, start=2):
        for name in _BACKING_NOTE_CITATION_COLUMNS:
            if not row[name].strip():
                raise ValueError(f"citation row {row_number} has an empty {name}")
        ref = row["investigation"]
        match = re.fullmatch(r"([a-z0-9]+(?:-[a-z0-9]+)*)@([1-9][0-9]*)", ref)
        if match is None or ref != reference:
            raise ValueError(f"citation row {row_number} has an invalid investigation reference")
        method_reference = row["method_reference"]
        method_parts = method_reference.split("/")
        if ("\\" in method_reference or ":" in method_reference or method_reference.startswith("/")
                or any(part in {"", ".", ".."} for part in method_parts)):
            raise ValueError(f"citation row {row_number} has an unsafe method reference")
        if not _SHA256.fullmatch(row["method_sha256"]):
            raise ValueError(f"citation row {row_number} has an invalid method digest")
        if not _SHA256.fullmatch(row["source_sha256"]):
            raise ValueError(f"citation row {row_number} has an invalid source digest")
        selector = _citation_json(row["row_selector"], field="row_selector")
        if (not isinstance(selector, dict) or not selector
                or any(not isinstance(key, str) or not key.strip() for key in selector)
                or any(not isinstance(value, (str, int, float, bool))
                       or isinstance(value, str) and not value.strip()
                       or isinstance(value, float) and not math.isfinite(value)
                       for value in selector.values())):
            raise ValueError(f"citation row {row_number} has an invalid row selector")
        fields = _citation_json(row["fields"], field="fields")
        if (not isinstance(fields, list) or not fields
                or any(not isinstance(value, str) or not value.strip() for value in fields)
                or fields != sorted(set(fields)) or set(fields) & set(selector)):
            raise ValueError(f"citation row {row_number} has invalid or unordered fields")
        if not _SHA256.fullmatch(row["values_sha256"]):
            raise ValueError(f"citation row {row_number} has an invalid values digest")

    return len(table_rows)


@dataclass(frozen=True)
class PackageAuditReport:
    """Machine-readable result for a complete package table scan."""

    package: str
    status: str
    audited_tables_sha256: str
    files: tuple[dict[str, Any], ...]
    errors: tuple[str, ...] = ()
    column_map_sha256: str | None = None
    credit_source_count: int = 0
    credit_warnings: tuple[str, ...] = ()
    source_credits: dict[str, Any] | None = None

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
            "credit_source_count": self.credit_source_count,
            "credit_warnings": list(self.credit_warnings),
            **({"source_credits": self.source_credits} if self.source_credits is not None else {}),
            "exit_code": self.exit_code,
            **({"column_map_sha256": self.column_map_sha256} if self.column_map_sha256 else {}),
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


def _is_zori_original_column(column: str) -> bool:
    """Recognize raw ZORI names after standard lag/prefix/suffix wrappers."""
    return any(
        (candidate in RESEARCH_MEASURES and RESEARCH_MEASURES[candidate] == "zori")
        or (candidate.endswith("_zori") and candidate not in {
            "coverage_ratio_zori", "rent_to_income_zori",
        })
        for candidate in _column_candidates(column)
    )


def _measure_mapping(column: str) -> tuple[tuple[str, ...], tuple[str, ...]] | None:
    candidates = _column_candidates(column)
    for candidate in candidates:
        if candidate in RESEARCH_MEASURES:
            product = RESEARCH_MEASURES[candidate]
            if product == "zori":
                return ("zori:zori_coc",), (_ZORI_SOURCE_ID,)
            return (f"{product}:{candidate}",), (product,)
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
            allowed_list = None
            if path.name == "regression_fit.parquet" and tuple(columns) in (
                _HISTORICAL_REGRESSION_FIT_COLUMNS,
                RESULT_TABLE_SCHEMAS["regression_fit"].column_names,
            ):
                allowed_list = "absorbed"
            elif (
                path.name == "correlations.parquet"
                and tuple(columns) == RESULT_TABLE_SCHEMAS["correlations"].column_names
            ):
                allowed_list = "partial_controls"
            problems = []
            for field in schema:
                if field.name == allowed_list and field.type == pa.list_(pa.string()):
                    continue
                if pa.types.is_nested(field.type):
                    problems.append(f"unreviewed nested Parquet column: {field.name}")
            if problems:
                raise ValueError(", ".join(problems))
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


def _validated_result_fields(path: Path, columns: list[str]) -> frozenset[str]:
    """Grant structural status only for complete, validated Results exports."""
    table_name = _CANONICAL_RESULT_TABLES.get(path.name)
    if table_name is None or _CANONICAL_RESULT_FIELDS[table_name].isdisjoint(columns):
        return frozenset()
    historical = (
        table_name == "regression_fit" and tuple(columns) == _HISTORICAL_REGRESSION_FIT_COLUMNS
    )
    schema = RESULT_TABLE_SCHEMAS[table_name]
    if not historical and tuple(columns) != schema.column_names:
        raise ValueError(f"{path.name} does not match the canonical ordered Results schema")
    contracts = tuple(contract for contract in schema.columns if contract.name in columns)
    if path.suffix.lower() == ".parquet":
        with pq.ParquetFile(path) as parquet:
            fields = {field.name: field for field in parquet.schema_arrow}
            expected_types = {
                "string": pa.string(),
                "integer": pa.int64(),
                "number": pa.float64(),
                "string_array": pa.list_(pa.string()),
            }
            for contract in contracts:
                if fields[contract.name].type != expected_types[contract.value_type]:
                    raise ValueError(
                        f"{path.name}.{contract.name} has invalid type "
                        f"{fields[contract.name].type}; expected "
                        f"{expected_types[contract.value_type]}"
                    )
            for batch in parquet.iter_batches(batch_size=4096):
                _validate_canonical_result_rows(table_name, batch.to_pylist(), historical)
    else:
        with path.open("r", encoding="utf-8-sig", newline="") as stream:
            for raw in csv.DictReader(stream, strict=True):
                converted = {}
                for contract in contracts:
                    value = raw[contract.name]
                    # Mirror report._display_cell, including the two null encodings.
                    null_label = "" if contract.name.endswith("reason") else "Not evaluated"
                    if contract.nullable and (
                        value == null_label or (historical and value == "Not evaluated")
                    ):
                        converted[contract.name] = None
                    elif contract.value_type == "integer":
                        converted[contract.name] = int(value)
                    elif contract.value_type == "number":
                        converted[contract.name] = float(value)
                    elif contract.value_type == "string_array":
                        try:
                            converted[contract.name] = json.loads(value)
                        except RecursionError as exc:
                            raise ValueError("excessive nesting in Results array") from exc
                    else:
                        converted[contract.name] = value
                _validate_canonical_result_rows(table_name, [converted], historical)
    return _CANONICAL_RESULT_FIELDS[table_name].intersection(columns)


def _validate_canonical_result_rows(
    table_name: str, rows: list[dict[str, Any]], historical: bool,
) -> None:
    if historical:
        # The older fit omitted adjusted R². Supply a null state only to the
        # in-memory validator. No extra fields are credited or written.
        for row in rows:
            row.update(
                adjusted_r_squared=None,
                adjusted_r_squared_status="not_evaluated",
                adjusted_r_squared_reason="r_squared_unavailable",
            )
    try:
        validate_result_rows(table_name, rows)
        for row in rows:
            if table_name == "correlations":
                controls = row["partial_controls"]
                if any(not _CONTROL_IDENTIFIER.fullmatch(name) for name in controls):
                    raise ValueError("partial controls must be simple column identifiers")
                if set(controls).intersection({row["col_a"], row["col_b"]}):
                    raise ValueError("partial controls must be distinct from correlation columns")
                if controls and row["kind"] != "pearson":
                    raise ValueError("partial controls require Pearson correlations")
            elif table_name == "regression_fit":
                absorbed = row["absorbed"]
                names = set(absorbed)
                if len(names) != len(absorbed) or not names <= _REVIEWED_REGRESSION_FE_NAMES:
                    raise ValueError("absorbed must contain distinct reviewed fixed-effect names")
                adjusted = row["adjusted_r_squared"]
                reason = row["adjusted_r_squared_reason"]
                if adjusted is not None and adjusted > 1:
                    raise ValueError("adjusted_r_squared exceeds one")
                if reason is not None and reason not in _ADJUSTED_R_SQUARED_REASONS:
                    raise ValueError("adjusted_r_squared_reason is not a known estimator reason")
    except (TypeError, ValueError) as exc:
        raise ValueError(f"invalid canonical {table_name} table: {exc}") from exc


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _validate_research_csv(path: Path, parent: Path, artifact: dict[str, Any]) -> None:
    """Check generated research CSV rows against their exact Results parquet parent."""
    schema = RESEARCH_CSV_SCHEMAS[artifact["path"]]
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        if tuple(reader.fieldnames or ()) != schema:
            raise ValueError("research CSV does not match its exact statistical schema")
        csv_rows = list(reader)
    parent_rows = pq.read_table(parent).to_pylist()
    row_filter = artifact.get("row_filter")
    if not isinstance(row_filter, dict):
        raise ValueError("research CSV has no valid parent row filter")
    table_kind = "estimate" if path.name == "research-coefficients.csv" else "fit"
    if row_filter.get("table") != table_kind:
        raise ValueError("research CSV parent row filter names the wrong table")
    result_keys = row_filter.get("result_keys")
    if not isinstance(result_keys, list) or not result_keys or any(
        not isinstance(value, str) for value in result_keys
    ):
        raise ValueError("research CSV parent row filter has invalid result keys")

    def result_key(row: dict[str, Any]) -> str:
        return f"{row['analysis']}@{row['variant']}"

    selected = [row for row in parent_rows if result_key(row) in result_keys]
    expected_filter = {
        "table": table_kind,
        "result_keys": list(dict.fromkeys(result_key(row) for row in selected)),
    }
    keys = ["analysis", "variant"]
    if table_kind == "estimate":
        keys.extend(["term", "base_term"])
        for key in ("term", "base_term"):
            expected_filter[key + "s"] = list(dict.fromkeys(row[key] for row in selected))
    if not selected or len(selected) != len(csv_rows):
        raise ValueError("research CSV rows do not match the selected parent rows")
    if row_filter != expected_filter or artifact.get("strict_disposition") != "included":
        raise ValueError("research artifact declaration does not match its selected parent rows")
    if len({row["row_address"] for row in csv_rows}) != len(csv_rows):
        raise ValueError("research CSV contains duplicate parent row addresses")
    for actual, source in zip(csv_rows, selected, strict=True):
        identity = {key: source[key] for key in keys}
        expected = {key: csv_label(value) for key, value in identity.items()}
        expected["result_key"] = csv_label(result_key(source))
        expected["row_address"] = f"{artifact['source_table']}?{urlencode(identity)}"
        # The publication asset hash pins unit labels supplied by the publisher.
        if "units" in schema:
            if not actual["units"].strip():
                raise ValueError("research CSV has an empty unit label")
            expected["units"] = actual["units"]
        for field in set(schema) - expected.keys():
            value = source[field]
            expected[field] = (
                "" if value is None or not math.isfinite(value) else format(float(value), ".17g")
            )
        if actual != expected:
            raise ValueError("research CSV statistics or row identity differ from parent")


def _model_output_assumptions(
    permissions: PermissionRecord, parent_path: str, decisions: list[dict[str, Any]],
) -> list[str]:
    """Check the same strict parent and provenance for all model downloads."""
    parents = permissions.parents_for_path(parent_path)
    if len(parents) != 1:
        raise ValueError(f"{parent_path} requires one permission parent")
    parent = parents[0]
    use = parent.strict_use_decision
    if (parent.path != parent_path or parent.scope is not ArtifactScope.AGGREGATE
            or parent.strict_disposition.value != "included" or use is None
            or use.use is not UseCategory.MODEL_OUTPUTS or use.effective_action != "allow"):
        raise ValueError(f"{parent_path} lacks strict aggregate model_outputs permission")
    assumptions = sorted(use.assumed_sources)
    matching = [item for item in decisions if item.get("path") == parent_path]
    if len(matching) != 1:
        raise ValueError(f"{parent_path} requires one provenance decision")
    decision = matching[0]
    if (decision.get("strict_disposition") != "included"
            or decision.get("parents") != [parent_path]
            or decision.get("assumed_sources") != assumptions
            or decision.get("sources") != {
                source: permissions.sources[source].to_dict() for source in parent.sources
            }):
        raise ValueError(f"{parent_path} provenance permission does not match expanded bundle")
    return assumptions


def _bind_forest_assets(
    finding: Path, publication: Path, expanded: Path, provenance: dict[str, Any],
    by_path: dict[Path, dict[str, Any]], permissions: PermissionRecord,
) -> None:
    """Accept only exact publisher outputs reproduced from independent reviewed inputs."""
    from hhplab.results.publish import replay_publication_forests

    parent_path = "results/regression_estimates.parquet"
    assumptions = _model_output_assumptions(
        permissions, parent_path, provenance["permission_decisions"],
    )
    assets, expected = replay_publication_forests(publication, expanded)
    for key in ("bundle", "reproducibility", "artifacts"):
        if canonical_bytes(provenance.get(key)) != canonical_bytes(expected[key]):
            raise ValueError(f"forest replay mismatch in {key}")
    for name, digest in expected["source_files"].items():
        if provenance["source_files"].get(name) != digest:
            raise ValueError("forest source digest does not match reviewed publication")
    for decision in expected["permission_decisions"]:
        matches = [item for item in provenance["permission_decisions"]
                   if item["path"] == decision["path"]]
        if len(matches) != 1:
            raise ValueError("expected one permission decision per forest input")
        actual = dict(matches[0])
        actual.pop("source_credits", None)
        if canonical_bytes(actual) != canonical_bytes(decision):
            raise ValueError("forest input permission differs from public replay")

    # Exact bytes bind column order, every decimal and selector, and the SVG
    # metadata and geometry. Never give these column names a global exemption.
    verified = []
    for relative, raw in assets.items():
        path = finding / relative
        digest = hashlib.sha256(raw).hexdigest()
        if (digest != provenance["asset_sha256"].get(relative)
                or not path.is_file() or _file_sha256(path) != digest):
            raise ValueError(f"{relative} differs from the verified forest asset")
        if relative.endswith(".csv"):
            report = by_path[path]
            if (report["columns_by_source"] or report["terms"] is not None
                    or report["permission_assumptions"]):
                raise ValueError("forest CSV cannot use column overrides")
            verified.append((report, digest))
    for report, digest in verified:
        report.update(
            scope="aggregate", status="pass",
            non_measure_columns=sorted(report["non_measure_columns"] + report["unmapped_columns"]),
            unmapped_columns=[],
            artifact_use={
                "use": "model_outputs", "source_table": parent_path, "sha256": digest,
                "assumed_sources": assumptions,
            },
        )


def _research_artifact_bindings(
    root: Path, reports: list[dict[str, Any]], forest_sources: Sequence[Path | str] = (),
) -> list[str]:
    """Attach artifact-level use metadata after verifying provenance and bundle permissions."""
    errors = []
    by_path = {root / row["path"]: row for row in reports}
    records = set(root.rglob("provenance.json"))
    reviewed = {}
    for source in forest_sources:
        publication = Path(source).absolute()
        slug = publication.parent.name
        record = root / "findings" / slug / "provenance.json"
        if (publication.resolve().is_relative_to(root) or not slug or ".." in publication.parts
                or publication.name != "publication.yaml" or record in reviewed):
            return ["Supply one external reviewed publication.yaml per forest finding."]
        reviewed[record] = publication
        records.add(record)
    for path in by_path:
        parts = path.relative_to(root).parts
        if (len(parts) == 4 and parts[0] == "findings"
                and "/".join(parts[2:]) in RESEARCH_CSV_SCHEMAS):
            records.add(path.parent.parent / "provenance.json")
    for provenance_path in sorted(records):
        finding = provenance_path.parent
        try:
            provenance = json.loads(provenance_path.read_text(encoding="utf-8"))
            artifacts = provenance.get("artifacts", [])
            publication = reviewed.get(provenance_path)
            if publication is None and any(
                isinstance(item, dict) and isinstance(item.get("row_filter"), dict)
                and "forest_id" in item["row_filter"] for item in artifacts
            ):
                raise ValueError("forest artifacts require a reviewed --forest-source")
            research_artifacts = [
                artifact for artifact in artifacts
                if isinstance(artifact, dict)
                and artifact.get("path") in RESEARCH_CSV_SCHEMAS
            ]
            canonical_files = {
                name: finding / name for name in RESEARCH_CSV_SCHEMAS
                if finding / name in by_path
            }
            declared_paths = [item.get("path") for item in research_artifacts]
            if not canonical_files and not research_artifacts and publication is None:
                continue
            if len(declared_paths) != len(set(declared_paths)):
                raise ValueError("provenance has duplicate research artifact declarations")
            if set(declared_paths) != set(canonical_files):
                raise ValueError("provenance research artifacts do not match canonical CSV files")
            bundle_record = provenance.get("bundle")
            decisions = provenance.get("permission_decisions")
            asset_sha256 = provenance.get("asset_sha256")
            if not isinstance(bundle_record, dict) or not isinstance(decisions, list):
                raise ValueError("provenance bundle or permission records are invalid")
            if not isinstance(asset_sha256, dict):
                raise ValueError("provenance has no asset digest map")
            bundle_digest = bundle_record.get("manifest_sha256")
            if not isinstance(bundle_digest, str) or not _SHA256.fullmatch(bundle_digest):
                raise ValueError("provenance has an invalid bundle manifest digest")
            matches = []
            for manifest_path in root.rglob("manifest.sha256"):
                try:
                    digest_text = manifest_path.read_text(encoding="ascii").split()[0]
                except (OSError, UnicodeError, IndexError):
                    continue
                if digest_text == bundle_digest:
                    matches.append(manifest_path.parent)
            if len(matches) != 1:
                raise ValueError("provenance does not identify exactly one expanded bundle")
            expanded = matches[0]
            manifest_bytes = (expanded / "manifest.json").read_bytes()
            if hashlib.sha256(manifest_bytes).hexdigest() != bundle_digest:
                raise ValueError("expanded bundle manifest digest does not match provenance")
            manifest = json.loads(manifest_bytes)
            manifest_files = {item["path"]: item["sha256"] for item in manifest["files"]}
            if len(manifest_files) != len(manifest["files"]):
                raise ValueError("duplicate expanded bundle manifest entry")
            permissions_path = expanded / "permissions.json"
            permissions_bytes = permissions_path.read_bytes()
            permissions_sha = hashlib.sha256(permissions_bytes).hexdigest()
            if permissions_sha != manifest_files.get("permissions.json"):
                raise ValueError("expanded bundle permissions digest does not match its manifest")
            permission_record = PermissionRecord.from_dict(json.loads(permissions_bytes))
            if permission_record.private or permission_record.allow_unknown_aggregates:
                raise ValueError("research exports require public permissions without overrides")
            if publication is not None:
                if not expanded.is_relative_to(root / "expanded"):
                    raise ValueError("forest replay requires a public run under expanded/")
                _bind_forest_assets(
                    finding, publication, expanded, provenance, by_path, permission_record,
                )
            for artifact in research_artifacts:
                relative = artifact["path"]
                csv_path = canonical_files[relative]
                report = by_path[csv_path]
                if (report["columns_by_source"] or report["permission_assumptions"]
                        or report["terms"] is not None
                        or report["non_measure_columns"] != sorted(RESEARCH_CSV_SCHEMAS[relative])):
                    raise ValueError(f"{relative} must contain only reviewed statistical fields")
                parent_path = artifact.get("source_table")
                expected_parent = (
                    "results/regression_estimates.parquet"
                    if relative.endswith("research-coefficients.csv")
                    else "results/regression_fit.parquet"
                )
                if parent_path != expected_parent:
                    raise ValueError(f"{relative} names the wrong statistical parent")
                parent = expanded / parent_path
                if not parent.is_file():
                    raise ValueError(f"expanded bundle is missing {parent_path}")
                if (parent_path not in manifest_files
                        or _file_sha256(parent) != manifest_files[parent_path]):
                    raise ValueError(f"expanded bundle parent digest is invalid: {parent_path}")
                csv_digest = _file_sha256(csv_path)
                if csv_digest != asset_sha256.get(relative):
                    raise ValueError(f"{relative} digest does not match provenance asset_sha256")
                _validate_research_csv(csv_path, parent, artifact)
                assumptions = _model_output_assumptions(permission_record, parent_path, decisions)
                report.update(
                    scope="aggregate",
                    artifact_use={
                        "use": "model_outputs", "source_table": parent_path,
                        "sha256": csv_digest, "assumed_sources": assumptions,
                    },
                )
        except (OSError, KeyError, TypeError, ValueError, IndexError, AttributeError) as exc:
            errors.append(f"{provenance_path.relative_to(root).as_posix()}: {exc}")
    return errors


def _package_digest(root: Path, paths: list[Path]) -> str:
    digest = hashlib.sha256()
    for path in paths:
        relative = path.relative_to(root).as_posix().encode("utf-8")
        content_digest = bytes.fromhex(_file_sha256(path))
        digest.update(len(relative).to_bytes(8, "big"))
        digest.update(relative)
        digest.update(content_digest)
    return digest.hexdigest()


def _reviewed_columns(
    path: Path, table_digest: str,
) -> tuple[dict[tuple[str, str], list[str]], str]:
    """Accept only explicit dependencies for exact package paths and table bytes."""
    raw = path.read_bytes()
    review = json.loads(raw)
    if (not isinstance(review, dict) or not table_digest
            or review.get("audited_tables_sha256") != table_digest):
        raise ValueError("Column map does not match audited tables")
    rules = review.get("rules")
    if not isinstance(rules, list) or not rules:
        raise ValueError("Missing column map rules")
    mapped = {}
    for rule in rules:
        if (not isinstance(rule, dict) or set(rule) != {"paths", "columns", "inputs"}
                or not all(isinstance(v, list) and v and all(isinstance(s, str) and s for s in v)
                           for v in rule.values())):
            raise ValueError("Expected paths, columns and inputs in each column map rule")
        for name in rule["inputs"]:
            if _measure_mapping(name) is None:
                raise ValueError(f"Unknown source measure column: {name}")
        for relative in rule["paths"]:
            for column in rule["columns"]:
                if (relative, column) in mapped:
                    raise ValueError(f"Duplicate column mapping: {relative} {column}")
                mapped[relative, column] = rule["inputs"]
    return mapped, hashlib.sha256(raw).hexdigest()


def _mpi_singletons(path: Path, fields: dict[str, str]) -> set[str]:
    """Read contributor diagnostics without retaining any source values."""
    if not fields:
        return set()
    if path.suffix.lower() == ".parquet":
        with pq.ParquetFile(path) as table:
            return {
                name for batch in table.iter_batches(columns=list(fields.values()))
                for name, field in fields.items() if 1 in batch.column(field).to_pylist()
            }
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return {
            name for row in csv.DictReader(stream)
            for name, field in fields.items() if float(row[field] or 0) == 1
        }


def _audit_file(
    root: Path, path: Path, reviewed: dict[tuple[str, str], list[str]] | None = None,
    *, reviewed_table_digest: bool = False,
    use_decision: Any | None = None,
    license_policy: LicensePolicy | None = None,
) -> dict[str, Any]:
    relative = path.relative_to(root).as_posix()
    columns, is_empty = _table_schema(path)
    # A column map is not proof of a replay. Enforce this even if someone
    # stripped the artifact records from the finding's provenance.
    if (reviewed and re.fullmatch(r"findings/[^/]+/data/[^/]+\.csv", relative)
            and {"replay_sha256", "roster_sha256", "membership_sha256"} <= set(columns)
            and any((relative, column) in reviewed for column in columns)):
        raise ValueError("Forest downloads require --forest-source instead of column mappings")
    counters = mpi_count_fields(columns)
    singletons = _mpi_singletons(path, counters)
    citation_count = 0
    if (path.suffix.lower() == ".csv" and _is_backing_note_citation_path(relative)
            and {"method_sha256", "values_sha256", "row_selector"}.intersection(columns)):
        if not reviewed_table_digest:
            raise ValueError("citation index exemption requires a reviewed package table digest")
        citation_count = _validate_citation_index(path, relative, columns)
    scope = _scope_for(path, columns)
    metadata = _publication_metadata(path, columns)
    metadata.update(_validated_result_fields(path, columns))
    if _is_canonical_empty_lagged_table(path, columns, is_empty):
        metadata.update(columns)
    columns_by_source: dict[str, list[dict[str, Any]]] = defaultdict(list)
    unmapped: list[str] = []
    structural: list[str] = []
    terms_by_source: dict[str, SourceRedistribution] = {}
    decisions: list[bool] = []
    assumptions: set[str] = set()
    for column in columns:
        if citation_count or column in counters.values():
            structural.append(column)
            continue
        mapping = _measure_mapping(column)
        if reviewed and (relative, column) in reviewed:
            if (mapping is not None or column in metadata
                    or _structural_name(column) in NON_MEASURE_COLUMNS):
                raise ValueError(f"Column map cannot override a known column: {column}")
            measures: set[str] = set()
            products: set[str] = set()
            for name in reviewed.pop((relative, column)):
                dependency = _measure_mapping(name)
                if dependency is None:
                    raise ValueError(f"Unknown source measure column: {name}")
                measures.update(dependency[0])
                products.update(dependency[1])
            mapping = tuple(sorted(measures)), tuple(sorted(products))
        if mapping is None:
            if column not in metadata and _structural_name(column) not in NON_MEASURE_COLUMNS:
                unmapped.append(column)
                decisions.append(False)
            else:
                structural.append(column)
            continue
        measure_ids, sources = mapping
        source_terms = declared_source_terms(sources)
        terms_by_source.update(source_terms)
        transformations = _column_transformations(column)
        table_use = (
            UseCategory.MODEL_OUTPUTS
            if any(
                token in relative.lower()
                for token in ("coefficient", "regression", "estimate", "model")
            )
            else UseCategory.TRANSFORMED_OBSERVATIONS
            if transformations
            else UseCategory.AGGREGATES
            if scope is ArtifactScope.AGGREGATE
            else UseCategory.ORIGINAL_REDISTRIBUTION
        )
        policy_findings = {
            finding.source_id: finding for finding in getattr(use_decision, "findings", ())
        }
        if use_decision is not None:
            policy_sources = [policy_findings.get(source_id) for source_id in sources]
            statuses = [
                source_terms[source_id].row_level
                if scope is ArtifactScope.ROW_LEVEL else source_terms[source_id].aggregate
                for source_id in sources
            ]
            source_allowed = {
                source_id: (
                    item is not None and item.status != "restricted"
                    and status is not RedistributionStatus.RESTRICTED
                )
                for source_id, item, status in zip(
                    sources, policy_sources, statuses, strict=True
                )
            }
            assumptions.update(
                item.source_id for item in policy_sources if item is not None and item.assumed
            )
        else:
            policy = merge_license_policy(source_terms, None, table_use, scope)
            if license_policy is not None:
                policy = LicensePolicy(
                    license_policy.policy_version,
                    (*policy.rules, *policy_rules_for_sources(license_policy, sources)),
                )
            evaluated = evaluate_use(
                policy, sources, table_use,
                artifact_scope=scope,
                transformations=transformations,
            )
            statuses = [
                source_terms[source_id].row_level
                if scope is ArtifactScope.ROW_LEVEL else source_terms[source_id].aggregate
                for source_id in sources
            ]
            findings = {item.source_id: item for item in evaluated.findings}
            source_allowed = {
                source_id: (
                    findings[source_id].status != "restricted"
                    and status is not RedistributionStatus.RESTRICTED
                )
                for source_id, status in zip(sources, statuses, strict=True)
            }
            assumptions.update(
                source_id for source_id, status in zip(sources, statuses, strict=True)
                if status is RedistributionStatus.UNKNOWN
            )
            assumptions.update(evaluated.assumed_sources)
        # A named input field remains source data even in a file named like
        # a model table. A reviewed dependency on it is a different case.
        exposed = next((
            RESEARCH_MEASURES[name] for name in _column_candidates(column)
            if name in RESEARCH_MEASURES
        ), None)
        zori_exposed = exposed == "zori" or (
            exposed is None and _is_zori_original_column(column)
        )
        if exposed:
            exposed_sources = ZORI_SOURCE_IDS if exposed == "zori" else {exposed}
            for source_id in exposed_sources:
                source_allowed[source_id] = False
                assumptions.discard(source_id)
        elif zori_exposed:
            for source_id in ZORI_SOURCE_IDS:
                source_allowed[source_id] = False
                assumptions.discard(source_id)
        allowed = all(source_allowed.values())
        decisions.append(allowed)
        for source_id in sources:
            columns_by_source[source_id].append(
                {
                    "column": column,
                    "measure": list(measure_ids),
                    "terms": source_terms[source_id].to_dict(),
                    "scope_allowed": source_allowed[source_id],
                    **({"exposure": "source_observation"}
                       if source_id == exposed or (source_id in ZORI_SOURCE_IDS and zori_exposed)
                       else {}),
                    **({"single_source": True} if column in singletons else {}),
                    **({"permission_assumption": True} if source_id in assumptions else {}),
                }
            )
    terms = combine_source_terms(terms_by_source).to_dict() if terms_by_source else None
    status = "pass" if all(decisions) and not unmapped else "fail"
    return {
        "path": relative,
        **({"citation_index": {
            "references": citation_count,
            "binding": "reviewed_table_digest_and_note_evidence",
            "source_values_recomputed": False,
        }} if citation_count else {}),
        "scope": scope.value,
        "columns_by_source": {
            source: columns_by_source[source] for source in sorted(columns_by_source)
        },
        "terms": terms,
        "non_measure_columns": sorted(structural),
        "unmapped_columns": sorted(unmapped),
        "permission_assumptions": sorted(assumptions),
        "status": status,
    }


def audit_package(
    package_dir: Path | str, *, column_map: Path | str | None = None,
    forest_sources: Sequence[Path | str] = (),
) -> PackageAuditReport:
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
    reviewed: dict[tuple[str, str], list[str]] = {}
    map_digest = None
    if column_map is not None and not errors:
        original_digest = _package_digest(root, [p for p in paths if p.is_file()])
        reviewed, map_digest = _reviewed_columns(Path(column_map), original_digest)
    file_reports: list[dict[str, Any]] = []
    reviewed_table_digest = map_digest is not None
    permission_record = None
    license_policy = None
    configured_policy = os.environ.get("HHPLAB_LICENSE_RULES")
    if configured_policy:
        try:
            license_policy = load_license_rules(configured_policy)
        except (OSError, ValueError) as exc:
            errors.append(f"could not load HHPLAB_LICENSE_RULES: {type(exc).__name__}: {exc}")
    permission_path = root / "permissions.json"
    if permission_path.exists():
        try:
            permission_record = PermissionRecord.from_dict(
                json.loads(permission_path.read_text(encoding="utf-8"))
            )
        except (OSError, UnicodeError, json.JSONDecodeError, TypeError, ValueError) as exc:
            errors.append(f"permissions.json: invalid frozen permission record: {exc}")
    if license_policy is None and permission_record is not None:
        license_policy = permission_record.license_policy
    for path in paths:
        if path.is_symlink():
            continue
        try:
            if not path.is_file():
                raise ValueError("tabular package path is not a regular file")
            file_reports.append(
                _audit_file(
                    root, path, reviewed, reviewed_table_digest=reviewed_table_digest,
                    use_decision=(
                        next(
                            ((artifact.strict_use_decision or artifact.use_decision)
                             for artifact in permission_record.artifacts
                             if artifact.path == path.relative_to(root).as_posix()),
                            None,
                        )
                        if permission_record is not None else None
                    ),
                    license_policy=license_policy,
                )
            )
        except (OSError, ValueError, TypeError, csv.Error) as exc:
            errors.append(f"{path.relative_to(root).as_posix()}: {type(exc).__name__}: {exc}")
    try:
        audited_digest = _package_digest(
            root, [path for path in paths if not path.is_symlink() and path.is_file()]
        )
    except OSError as exc:
        audited_digest = ""
        errors.append(f"could not compute audited table digest: {type(exc).__name__}: {exc}")
    if reviewed:
        errors.append(f"Unused column mappings: {sorted(reviewed)}")
    if map_digest and original_digest != audited_digest:
        errors.append("Package tables changed during column review")
    credit_source_count, credit_warnings, credit_errors, source_credits = _audit_source_credits(
        root, file_reports, license_policy=license_policy,
    )
    errors.extend(credit_errors)
    nested_warnings = []
    nested_records = []
    for provenance in sorted(root.rglob("provenance.json")):
        finding = provenance.parent
        if finding == root:
            continue
        prefix = finding.relative_to(root).as_posix() + "/"
        reports = [item for item in file_reports if item["path"].startswith(prefix)]
        _, notices, problems, nested = _audit_source_credits(
            finding, reports, license_policy=license_policy,
        )
        if nested and not problems:
            nested_records.append((prefix, nested))
        errors.extend(prefix + problem for problem in problems)
        nested_warnings.extend(prefix + notice for notice in notices)
    if not any(path.is_symlink() for path in descendants):
        errors.extend(_research_artifact_bindings(root, file_reports, forest_sources))
    if not credit_source_count and not credit_errors:
        try:
            source_credits = _inferred_source_credits(
                file_reports, license_policy=license_policy,
            )
        except ValueError as exc:
            errors.append(f"could not build source credits: {exc}")
            source_credits = None
        if source_credits is not None:
            credit_source_count = len(source_credits["sources"])
            credit_warnings = tuple(source_credits["warnings"])
    credit_warnings = tuple(credit_warnings) + tuple(nested_warnings)
    if nested_records:
        combined = {}
        if source_credits:
            nested_records.append(("", source_credits))
        for prefix, record in nested_records:
            for source in record["sources"]:
                identity = tuple(source.get(field) for field in (
                    "source_id", "version", "vintage", "license_name", "license_version",
                    "license_url", "credit", "credit_type", "placement", "modification_notice",
                ))
                entry = combined.setdefault(identity, {**source, "artifacts": []})
                for artifact in source["artifacts"]:
                    ref = {"id": prefix + artifact["id"], "path": prefix + artifact["path"]}
                    if ref not in entry["artifacts"]:
                        entry["artifacts"].append(ref)
        credit_source_count = len(combined)
        source_credits = {
            "schema_version": SOURCE_CREDITS_SCHEMA,
            "status": "partial" if credit_warnings else "complete",
            "sources": list(combined.values()), "warnings": list(credit_warnings),
        }
    errors.extend(_zori_credit_errors(root, file_reports, source_credits))
    passed = bool(paths) and not errors and all(
        report["status"] == "pass" for report in file_reports
    )
    return PackageAuditReport(
        package=str(root),
        status="pass" if passed else "fail",
        audited_tables_sha256=audited_digest,
        files=tuple(file_reports),
        errors=tuple(errors),
        column_map_sha256=map_digest,
        credit_source_count=credit_source_count,
        credit_warnings=tuple(credit_warnings),
        source_credits=source_credits,
    )


def _zori_credit_errors(
    root: Path, file_reports: list[dict[str, Any]], source_credits: dict[str, Any] | None,
) -> list[str]:
    """Require the reviewed Zillow wording in every package that uses ZORI."""
    contributes_zori = any(
        ZORI_SOURCE_IDS.intersection(report.get("columns_by_source", {}))
        for report in file_reports
    )
    sources = source_credits.get("sources", []) if isinstance(source_credits, dict) else []
    contributes_zori = contributes_zori or any(
        isinstance(item, dict) and item.get("source_id") in ZORI_SOURCE_IDS for item in sources
    )
    if not contributes_zori:
        return []
    zori_credits = [
        item for item in sources
        if isinstance(item, dict) and item.get("source_id") in ZORI_SOURCE_IDS
    ]
    errors = []
    if not zori_credits:
        return [f"{_ZORI_SOURCE_ID}: required public credit record is missing"]
    required_credit = _zori_required_credit()
    for zori_credit in zori_credits:
        source_id = zori_credit["source_id"]
        if zori_credit.get("credit") != required_credit:
            errors.append(f"{source_id}: required credit must be {required_credit!r}")
        if zori_credit.get("credit_type") != "required":
            errors.append(f"{source_id}: required credit type is missing")
        if zori_credit.get("placement", "source_list") not in {"source_list", "download_metadata"}:
            errors.append(f"{source_id}: required credit placement cannot be verified")
    page = root / "index.md"
    if not page.exists():
        page = root / "README.md"
    try:
        page_has_credit = (
            page.is_file() and not page.is_symlink()
            and required_credit in page.read_text(encoding="utf-8")
        )
    except (OSError, UnicodeError):
        page_has_credit = False
    if not page_has_credit:
        errors.append(f"{_ZORI_SOURCE_ID}: required credit wording is missing from {page.name}")
    return errors


def _canonical_public_source_id(source_id: str) -> str:
    """Collapse reviewed source aliases when checking citation coverage."""
    return _ZORI_SOURCE_ID if source_id in ZORI_SOURCE_IDS else source_id


def _audit_source_credits(
    root: Path, file_reports: list[dict[str, Any]],
    *, license_policy: LicensePolicy | None = None,
) -> tuple[int, list[str], list[str], dict[str, Any] | None]:
    """Validate an additive public source-credit sidecar when one is present."""
    path = root / "sources.json"
    decisions = []
    if (root / "provenance.json").is_symlink():
        return 0, [], ["provenance.json must be a regular file"], None
    if path.exists() and (root / "provenance.json").exists():
        return 0, [], ["Conflicting source credit locations in finding"], None
    if not path.exists():
        provenance_path = root / "provenance.json"
        if not provenance_path.exists():
            return 0, [], [], None
        try:
            provenance = json.loads(provenance_path.read_text(encoding="utf-8"))
            decisions = provenance.get("permission_decisions", [])
            if not isinstance(decisions, list) or any(
                not isinstance(item, dict) or not isinstance(item.get("sources", {}), dict)
                for item in decisions
            ):
                raise ValueError("invalid permission decisions")
            if sum("source_credits" in item for item in decisions) > 1:
                raise ValueError("duplicate source credit records")
            record = next(
                (
                    item["source_credits"] for item in decisions
                    if isinstance(item, dict) and isinstance(item.get("source_credits"), dict)
                ),
                None,
            )
        except (OSError, UnicodeError, ValueError, AttributeError, TypeError):
            return 0, [], ["provenance.json: could not read embedded source credits"], None
        if record is None:
            known_sources = {
                source_id for item in decisions if isinstance(item, dict)
                for source_id in item.get("sources", {})
            }
            return (
                0,
                [],
                [f"Source credits are missing for contributing sources: {sorted(known_sources)}"]
                if known_sources else [],
                None,
            )
    else:
        record = None
    errors: list[str] = []
    warnings: list[str] = []
    try:
        if path.exists():
            if path.is_symlink() or not path.is_file():
                raise ValueError("source credit record must be a regular file")
            record = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(record, dict) or record.get("schema_version") != SOURCE_CREDITS_SCHEMA:
            raise ValueError("unsupported source credit schema")
        sources = record.get("sources")
        if not isinstance(sources, list):
            raise ValueError("source credit record has no sources list")
        seen = set()
        attribution_by_source = _rule_attributions(license_policy, {
            item.get("source_id") for item in sources if isinstance(item, dict)
        })
        from hhplab.results.source_records import build_public_source_credits

        expected = {
            item["source_id"]: item
            for item in build_public_source_credits(
                [item.get("source_id") for item in sources if isinstance(item, dict)],
                attribution_by_source=attribution_by_source,
            )["sources"]
        }
        for source in sources:
            if not isinstance(source, dict):
                raise ValueError("source credit entries must be objects")
            source_id = source.get("source_id")
            if not isinstance(source_id, str) or not source_id.strip() or source_id in seen:
                raise ValueError("source credit IDs must be unique non-empty strings")
            seen.add(source_id)
            for field in (
                "producer", "title", "credit", "credit_type", "license_status", "version",
                "vintage", "license_name", "license_version", "license_url", "modification_notice",
            ):
                if field in source and not isinstance(source[field], str):
                    raise ValueError(f"source credit {field} must be text")
            if source.get("credit_type") not in {"required", "requested", "courtesy"}:
                raise ValueError(f"invalid credit type for {source_id}")
            placement = source.get("placement", "source_list")
            if placement not in {"source_list", "download_metadata", "all_public_outputs",
                                 "tables_and_figures"}:
                raise ValueError(f"invalid credit placement for {source_id}")
            if source.get("credit_type") == "required" and placement not in {
                "source_list", "download_metadata"
            }:
                errors.append(
                    f"{source_id}: required credit placement {placement!r} cannot be verified."
                )
            for field in ("source_url", "license_url", "doi"):
                if source.get(field):
                    _safe_public_url(source[field], field=field)
            expected_source = expected.get(source_id, {})
            if source_id in RESEARCH_EVIDENCE:
                for field in ("redistribution", "use_notice", "version", "vintage"):
                    if source.get(field) != expected_source.get(field):
                        errors.append(f"{source_id}: incorrect public {field}")
            for field in (
                "producer", "title", "distributor", "source_url", "license_name",
                "license_version", "license_url", "credit", "credit_type",
                "modification_notice", "placement",
            ):
                if field in expected_source and source.get(field) != expected_source[field]:
                    errors.append(
                        f"{source_id}: public credit {field} differs from reviewed metadata."
                    )
            artifacts = source.get("artifacts", [])
            if not isinstance(artifacts, list):
                raise ValueError(f"artifact mappings are invalid for {source_id}")
            for artifact in artifacts:
                if (not isinstance(artifact, dict)
                        or not isinstance(artifact.get("id"), str)
                        or not isinstance(artifact.get("path"), str)):
                    raise ValueError(f"artifact mappings are invalid for {source_id}")
                artifact_path = artifact["path"]
                target = root / artifact_path
                if (Path(artifact_path).is_absolute() or ".." in Path(artifact_path).parts
                        or not target.resolve().is_relative_to(root.resolve())):
                    raise ValueError(f"unsafe artifact path for {source_id}")
                if not target.is_file():
                    errors.append(f"{source_id}: missing credited artifact {artifact_path}")
            if not source.get("producer") or not source.get("title"):
                warnings.append(f"{source_id}: producer or dataset title is incomplete.")
            if source.get("credit_type") == "required" and placement == "source_list":
                page = root / "index.md"
                if source_id in ZORI_SOURCE_IDS and not page.exists():
                    page = root / "README.md"
                if not page.is_file() or source.get("credit", "") not in page.read_text(
                    encoding="utf-8"
                ):
                    errors.append(
                        f"{source_id}: required credit wording is missing from {page.name}"
                    )
        covered = {
            _canonical_public_source_id(source_id)
            for report in file_reports
            for source_id in report.get("columns_by_source", {})
        }
        covered.update(
            _canonical_public_source_id(source)
            for item in decisions for source in item.get("sources", {})
        )
        for decision in decisions:
            for source_id, terms in decision.get("sources", {}).items():
                if source_id not in RESEARCH_EVIDENCE:
                    continue
                is_zori = source_id in ZORI_SOURCE_IDS
                uses = [
                    use for use in decision.get("source_uses", [])
                    if isinstance(use, dict) and use.get("source_id") == source_id
                ]
                if (not isinstance(terms, dict) or terms.get("row_level") != "restricted"
                        or (is_zori and terms.get("aggregate") != "allowed")
                        or decision.get("strict_disposition") != "included"
                        or not uses or any(
                            use.get("action") != "allow"
                            or use.get("use") not in {
                                UseCategory.AGGREGATES, UseCategory.MODEL_OUTPUTS,
                                UseCategory.NARRATIVE_FIGURES, UseCategory.TRANSFORMED_OBSERVATIONS,
                            }
                            or (is_zori and use.get("use") == UseCategory.TRANSFORMED_OBSERVATIONS)
                            or not use.get("policy_version")
                            or not isinstance(use.get("assumed"), bool)
                            for use in uses
                        )
                        or any(use["assumed"] for use in uses)
                        != (source_id in decision.get("assumed_sources", []))):
                    errors.append(f"{source_id}: invalid or missing public use decision")
                if is_zori and (
                    any(use.get("assumed") for use in uses)
                    or any(
                        _canonical_public_source_id(assumed) == _ZORI_SOURCE_ID
                        for assumed in decision.get("assumed_sources", [])
                    )
                ):
                    errors.append(
                        f"{source_id}: ZORI public use must not rely on assumed permission"
                    )
        credited = {_canonical_public_source_id(source_id) for source_id in seen}
        missing = covered - credited
        if missing:
            errors.append(f"Source credits omit contributing sources: {sorted(missing)}")
        warnings.extend(item for item in record.get("warnings", []) if isinstance(item, str))
    except (OSError, UnicodeError, json.JSONDecodeError, TypeError, ValueError) as exc:
        errors.append(f"sources.json: invalid public source credits: {exc}")
        return 0, warnings, errors, None
    return len(sources), sorted(set(warnings)), errors, record


def _inferred_source_credits(
    file_reports: list[dict[str, Any]], *, license_policy: LicensePolicy | None = None,
) -> dict[str, Any] | None:
    """Return portable credit metadata in an audit report for legacy packages."""
    from hhplab.results.source_records import build_public_source_credits

    source_ids = {
        source_id
        for report in file_reports
        for source_id in report.get("columns_by_source", {})
    }
    if not source_ids:
        return None
    artifacts: dict[str, list[str]] = defaultdict(list)
    terms: dict[str, dict[str, str]] = {}
    for report in file_reports:
        for source_id, columns in report.get("columns_by_source", {}).items():
            artifacts[source_id].append(report["path"])
            for column in columns:
                source_terms = column.get("terms", {})
                terms[source_id] = {
                    "row_level": source_terms.get("row_level", "unknown"),
                    "aggregate": source_terms.get("aggregate", "unknown"),
                }
    return build_public_source_credits(
        source_ids,
        artifacts_by_source=artifacts,
        terms_by_source=terms,
        attribution_by_source=_rule_attributions(license_policy, source_ids),
    )


def _rule_attributions(
    license_policy: LicensePolicy | None, source_ids: set[str],
) -> dict[str, dict[str, str]]:
    if license_policy is None:
        return {}
    values: dict[str, dict[str, str]] = {}
    for source_id in sorted(source_ids):
        for rule in policy_rules_for_sources(license_policy, [source_id]):
            if not rule.attribution:
                continue
            current = values.setdefault(source_id, {})
            for key, value in rule.attribution.items():
                previous = current.get(key)
                if previous is not None and previous != value:
                    raise ValueError(
                        f"{source_id}: conflicting required public attribution in license rules"
                    )
                current[key] = value
    return values


def _column_transformations(column: str) -> tuple[str, ...]:
    """Conservatively name common transforms visible in exported column names."""
    transformations = set()
    candidates = _column_candidates(column)
    if len(candidates) > 1:
        transformations.add("derived")
    if column.startswith("d_") or column.endswith("_diff"):
        transformations.add("difference")
    if column.startswith(("log_", "ln_")):
        transformations.add("log")
    if column.endswith(("_ratio", "_per_100", "_per_capita", "_share")):
        transformations.add("ratio")
    if column.endswith(("_annual_mean", "_annual_m13", "_calendar_mean")):
        transformations.add("annual_mean")
    return tuple(sorted(transformations))
