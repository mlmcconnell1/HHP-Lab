"""Reproduce the augmented-MSA shelter-capacity pilot after recipe inputs exist."""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import shlex
import shutil
import subprocess
import sys
from collections.abc import Sequence
from hashlib import sha256
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from hhplab.recipe.loader import load_recipe
from hhplab.results.lineage import SOURCE_TERMS_WITHHELD_CODE
from hhplab.results.package_audit import audit_package
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle
from hhplab.sources.augmented_msa_controls import LAUS_MATCHED_YEAR_PAIRS
from hhplab.sources.augmented_msa_counts import FIRST_YEAR_COUNT_EXCLUSIONS
from hhplab.sources.augmented_msa_flags import FLAG_LEVEL_ORDER, max_flag_level
from hhplab.storage.provenance import ProvenanceBlock, write_parquet_with_provenance

OUTPUT_ROOT = Path.home() / "HHP-Output"
PACKAGE = OUTPUT_ROOT / "augmented-msa-v1-20261201"
INPUTS = PACKAGE / "recipe-inputs-release"
BENCHMARK = OUTPUT_ROOT / "shelter-capacity-subst-fd-trial-20261130"
STUDY_EXCLUSIONS_PATH = (
    Path(__file__).resolve().parents[1]
    / "recipes/site-inputs/augmented-msa/study-exclusions.csv"
)
ACCEPTED = "accepted"
CONTROLS = ["d_population", "d_unemployment"]
PANEL_NAME = "augmented_msa_panel_v1.parquet"
LEDGER_NAME = "augmented_msa_pair_ledger_v1.parquet"
# The relative screen scales bed changes to the area's starting inventory.
RELATIVE_BED_CHANGE_THRESHOLD = 0.60
# Keep the original 1,000-bed screen to show its large-metro sensitivity explicitly.
ABSOLUTE_BED_CHANGE_THRESHOLD = 1000
SHELTERED_EXCESS_FLAGS = frozenset(
    {"sheltered_exceeds_year_round_beds", "sheltered_non_year_round_capacity"}
)
MIN_FIT_PAIRS = 10
STUDY_EXCLUSION_COLUMNS = (
    "area_id",
    "anchor_cbsa",
    "area_name",
    "decision",
    "reason",
    "evidence",
    "decided_on",
    "scope",
)
BENCHMARK_PAIR_KEY_COLUMNS = ("msa_id", "first_year", "last_year")
BENCHMARK_FLOAT_ABS_TOLERANCE = 1e-9
BENCHMARK_ENDPOINT_COLUMNS = (
    "first_pit_unsheltered",
    "last_pit_unsheltered",
    "first_shelter_beds",
    "last_shelter_beds",
    "first_january_population",
    "last_january_population",
    "first_unemployment_rate",
    "last_unemployment_rate",
)
BENCHMARK_FLOAT_ENDPOINT_COLUMNS = frozenset(
    {
        "first_january_population",
        "last_january_population",
        "first_unemployment_rate",
        "last_unemployment_rate",
    }
)
# The public pair and triplet ledgers are human-readable evidence files. Keep
# their model inputs, endpoints, decisions, identifiers, flags, and source
# references without publishing unrelated joined panel measures.
PUBLIC_SIDEFILE_COLUMNS = (
    "area_id",
    "anchor_cbsa",
    "msa_id",
    "geo_id",
    "pair_key",
    "common_triplet",
    "year",
    "first_year",
    "last_year",
    "d_unsheltered",
    "d_beds",
    "d_all_columns_beds",
    "d_sensitivity_beds",
    "d_beds_per_100",
    "lag_d_beds_per_100",
    "lag_d_beds",
    "lag_d_all_columns_beds",
    "lag_d_sensitivity_beds",
    "d_population",
    "d_unemployment",
    "first_year_pit_sheltered_exclusion",
    "first_year_shelter_beds_exclusion",
    "first_pit_total",
    "first_pit_sheltered",
    "sensitivity_first_shelter_beds",
    "sensitivity_last_shelter_beds",
    "pair_sensitivity_note",
    "first_pit_unsheltered",
    "last_pit_unsheltered",
    "first_shelter_beds",
    "last_shelter_beds",
    "first_population",
    "last_population",
    "first_january_population",
    "last_january_population",
    "first_unemployment_rate",
    "last_unemployment_rate",
    "first_pit_status",
    "last_pit_status",
    "first_hic_status",
    "last_hic_status",
    "first_pit_source_refs",
    "last_pit_source_refs",
    "first_hic_source_refs",
    "last_hic_source_refs",
    "first_source_coc_ids",
    "last_source_coc_ids",
    "first_source_ref_annual_m13",
    "last_source_ref_annual_m13",
    "first_source_ref_matched_2024_25",
    "last_source_ref_matched_2024_25",
    "first_source_vintage_annual_m13",
    "last_source_vintage_annual_m13",
    "first_source_vintage_matched_2024_25",
    "last_source_vintage_matched_2024_25",
    "first_source_digests_annual_m13",
    "last_source_digests_annual_m13",
    "first_source_digests_matched_2024_25",
    "last_source_digests_matched_2024_25",
    "first_source_ref_matched_2023_25",
    "last_source_ref_matched_2023_25",
    "first_source_vintage_matched_2023_25",
    "last_source_vintage_matched_2023_25",
    "first_source_digests_matched_2023_25",
    "last_source_digests_matched_2023_25",
    "unemployment_period",
    "disposition",
    "pit_disposition",
    "eligible",
    "exclusion_reason",
    "hold_or_missing_reason",
    "reason",
    "evidence",
    "analysis_flags",
    "flags",
    "max_flag_level",
    "first_pit_vintage",
    "last_pit_vintage",
    "first_population_vintage",
    "last_population_vintage",
    "first_pit_operations",
    "last_pit_operations",
    "first_hic_operations",
    "last_hic_operations",
    "frozen_coc_ids",
    "source_gaps",
)
PUBLIC_SOURCE_PANEL_COLUMNS = (
    "area_id",
    "anchor_cbsa",
    "year",
    "pit_unsheltered",
    "pit_total",
    "pit_sheltered",
    "shelter_beds",
    "all_columns_shelter_beds",
    "pit_sensitivity_total",
    "pit_sensitivity_unsheltered",
    "hic_sensitivity_shelter_beds",
    "sensitivity_note",
    "population",
    "population_vintage",
    "pit_status",
    "hic_status",
    "pit_observed_mask",
    "hic_observed_mask",
    "flags",
    "source_coc_ids",
    "pit_source_refs",
    "hic_source_refs",
    "endpoint_evidence",
    "source_ref_annual_m13",
    "source_digests_annual_m13",
    "source_vintage_annual_m13",
    "unemployment_rate_annual_m13",
    "source_ref_matched_2024_25",
    "source_digests_matched_2024_25",
    "source_vintage_matched_2024_25",
    "unemployment_rate_matched_2024_25",
    "source_ref_matched_2023_25",
    "source_digests_matched_2023_25",
    "source_vintage_matched_2023_25",
    "unemployment_rate_matched_2023_25",
    "geo_id",
    "definition_version_used",
)
PUBLIC_SOURCE_LEDGER_COLUMNS = (
    "area_id",
    "anchor_cbsa",
    "first_year",
    "last_year",
    "roster_version",
    "disposition",
    "pit_disposition",
    "reason",
    "evidence",
    "flags",
    "pit_complete",
    "hic_complete",
    "archive_review_threshold_met",
    "evidence_based_pair_resolution",
    "first_year_pit_sheltered_exclusion",
    "first_year_shelter_beds_exclusion",
    "sensitivity_first_shelter_beds",
    "sensitivity_last_shelter_beds",
    "pair_sensitivity_note",
)
PUBLIC_SOURCE_BENCHMARK_COLUMNS = (
    *BENCHMARK_PAIR_KEY_COLUMNS,
    *BENCHMARK_ENDPOINT_COLUMNS,
    "year",
    "d_unsheltered",
    "d_beds",
    "d_population",
    "d_unemployment",
    "d_unemployment_for_pair",
    "msa_name",
    "frozen_coc_ids",
    "source_inputs_available",
    "disposition",
    "source_gaps",
    "known_incompatible_endpoints",
    "boundary_endpoints_to_review",
    "count_method_change",
    "pit_classification_note",
    "bed_count_sensitivity",
    "first_pit_vintage",
    "first_population_vintage",
    "last_pit_vintage",
    "last_population_vintage",
    "first_pit_operations",
    "first_hic_operations",
    "last_pit_operations",
    "last_hic_operations",
    "first_pit_hic_gaps",
    "last_pit_hic_gaps",
    "first_population_missing_county_years",
    "last_population_missing_county_years",
    "unemployment_comparison",
    "unemployment_month_count",
    "first_unemployment_rate_for_pair",
    "last_unemployment_rate_for_pair",
    "first_unemployment_months",
    "last_unemployment_months",
    "bed_count_sensitivity_evidence",
    "pit_count_sensitivity",
    "last_pit_unsheltered_hud",
    "last_shelter_beds_hud",
    "last_pit_override_ref",
    "last_hic_override_ref",
)
PUBLIC_SOURCE_ACCEPTED_COLUMNS = (
    *BENCHMARK_PAIR_KEY_COLUMNS,
    *BENCHMARK_ENDPOINT_COLUMNS,
)
PUBLIC_SHELTERED_SIDEFILE_COLUMNS = (
    "d_sheltered",
    "first_sheltered_count",
    "first_sheltered_count_adjusted",
    "last_sheltered_count",
    "sheltered_disposition",
    "sheltered_reason",
    "sheltered_complete",
    "sheltered_eligible",
    "sheltered_flags",
    "sheltered_analysis_flags",
    "sheltered_max_flag_level",
    "sheltered_exclusion_reason",
)
PUBLIC_SHELTERED_PANEL_COLUMNS = (
    "sheltered_count",
    "sheltered_status",
    "sheltered_pit_year_round_beds_ratio",
    "sheltered_pit_exceeds_year_round_beds",
)
PUBLIC_SHELTERED_LEDGER_COLUMNS = (
    "sheltered_disposition",
    "sheltered_reason",
    "sheltered_flags",
    "sheltered_complete",
    "sheltered_max_flag_level",
)
REPLAY_ENVIRONMENT_PACKAGES = (
    "numpy",
    "pandas",
    "pyarrow",
    "PyYAML",
    "scipy",
    "statsmodels",
)


def _hash(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


def _txt(value: object) -> str:
    return "" if value is None or pd.isna(value) else str(value)


def _flags(*values: object) -> str:
    ignored = {"", "false", "0", "no", "none", "nan"}
    return "|".join(
        sorted(
            {
                part
                for value in values
                for part in _txt(value).split("|")
                if part.strip().lower() not in ignored
            }
        )
    )


def read_study_exclusions(path: Path = STUDY_EXCLUSIONS_PATH) -> dict[str, dict[str, str]]:
    if not path.is_file():
        raise FileNotFoundError(
            f"Study exclusion curation file is missing: {path}. "
            "Restore recipes/site-inputs/augmented-msa/study-exclusions.csv."
        )
    exclusions = pd.read_csv(path, dtype={"area_id": str, "anchor_cbsa": str})
    missing = set(STUDY_EXCLUSION_COLUMNS) - set(exclusions.columns)
    if missing:
        raise ValueError(f"Study exclusion file {path} is missing columns: {sorted(missing)}")
    if exclusions["anchor_cbsa"].duplicated().any():
        raise ValueError(f"Study exclusion file {path} has duplicate anchor_cbsa values.")
    invalid_scope = ~exclusions["scope"].isin({"all", "benchmark"})
    if invalid_scope.any():
        values = sorted(exclusions.loc[invalid_scope, "scope"].astype(str).unique())
        raise ValueError(f"Study exclusion file {path} has invalid scope values: {values}")
    augmented = exclusions.loc[exclusions.scope.eq("all")]
    return {
        "augmented": dict(zip(augmented.anchor_cbsa, augmented.area_name, strict=True)),
        "benchmark": dict(zip(exclusions.anchor_cbsa, exclusions.area_name, strict=True)),
    }


def benchmark_common_areas(
    frame: pd.DataFrame, benchmark: pd.DataFrame
) -> pd.DataFrame:
    """Keep rows whose area anchor occurs in the eligible benchmark package."""
    benchmark_areas = set(benchmark.loc[benchmark.eligible, "msa_id"].astype(str))
    return frame.loc[frame["anchor_cbsa"].astype(str).isin(benchmark_areas)].copy()


def _benchmark_pair_keys(frame: pd.DataFrame) -> pd.Series:
    return pd.Series(
        [
            f"{msa_id}:{int(first_year)}:{int(last_year)}"
            for msa_id, first_year, last_year in zip(
                frame.msa_id.astype(str), frame.first_year, frame.last_year, strict=True
            )
        ],
        index=frame.index,
        dtype="string",
    )


def validate_benchmark_acceptance(
    accepted_csv: pd.DataFrame,
    benchmark_panel: pd.DataFrame,
    exclusions: dict[str, str],
) -> None:
    """Require the frozen acceptance CSV to match the eligible Parquet rows."""
    required_columns = {*BENCHMARK_PAIR_KEY_COLUMNS, *BENCHMARK_ENDPOINT_COLUMNS}
    missing_csv = sorted(required_columns - set(accepted_csv.columns))
    missing_panel = sorted(required_columns - set(benchmark_panel.columns))
    if missing_csv or missing_panel:
        raise ValueError(
            "Benchmark acceptance contract cannot be checked: "
            f"CSV missing columns {missing_csv}; Parquet missing columns {missing_panel}. "
            "Restore the release CSV and Parquet from the same frozen benchmark build."
        )

    csv = accepted_csv.copy()
    panel = benchmark_panel.copy()
    csv["msa_id"] = csv.msa_id.astype(str)
    panel["msa_id"] = panel.msa_id.astype(str)
    csv["pair_key"] = _benchmark_pair_keys(csv)
    panel["pair_key"] = _benchmark_pair_keys(panel)

    duplicate_csv = sorted(csv.loc[csv.pair_key.duplicated(keep=False), "pair_key"].unique())
    duplicate_panel = sorted(
        panel.loc[panel.pair_key.duplicated(keep=False), "pair_key"].unique()
    )
    if duplicate_csv or duplicate_panel:
        raise ValueError(
            "Benchmark acceptance contract has duplicate pair keys: "
            f"CSV={duplicate_csv[:20]}, Parquet={duplicate_panel[:20]}. "
            "Deduplicate each artifact by (msa_id, first_year, last_year) and regenerate "
            "the accepted CSV from the pinned Parquet."
        )

    expected = panel.loc[~panel.msa_id.isin(exclusions)].copy()
    expected_keys = set(expected.pair_key)
    accepted_keys = set(csv.pair_key)
    missing_keys = sorted(expected_keys - accepted_keys)
    extra_keys = sorted(accepted_keys - expected_keys)
    if missing_keys or extra_keys:
        raise ValueError(
            "Benchmark acceptance contract has mismatched accepted pair keys: "
            f"missing from CSV={missing_keys[:20]}, "
            f"absent from eligible Parquet={extra_keys[:20]}. "
            "Regenerate inputs/accepted-pairs.csv from the supplied benchmark Parquet and "
            "study exclusions, then rerun the replay."
        )

    expected = expected.set_index("pair_key").sort_index()
    csv = csv.set_index("pair_key").sort_index()
    changed: list[str] = []
    for column in BENCHMARK_ENDPOINT_COLUMNS:
        left = expected[column]
        right = csv[column]
        if column in BENCHMARK_FLOAT_ENDPOINT_COLUMNS:
            equal = np.isclose(
                left.to_numpy(dtype=float),
                right.to_numpy(dtype=float),
                rtol=0,
                atol=BENCHMARK_FLOAT_ABS_TOLERANCE,
                equal_nan=True,
            )
        else:
            equal = left.eq(right) | (left.isna() & right.isna())
        changed.extend(f"{key} ({column})" for key in expected.index[~equal])
    if changed:
        raise ValueError(
            "Benchmark acceptance contract has changed endpoint values: "
            f"{changed[:20]}. Restore the CSV values from the pinned benchmark Parquet "
            "and rerun the replay."
        )


def replay_environment() -> dict[str, object]:
    """Return runtime versions and the checked-out HHP-Lab revision for provenance."""
    repository_root = Path(__file__).resolve().parents[1]
    revision = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=repository_root,
        check=False,
        capture_output=True,
        text=True,
    )
    status = subprocess.run(
        [
            "git",
            "status",
            "--porcelain",
            "--untracked-files=no",
            "--",
            "hhplab/",
            "scripts/",
            "recipes/",
        ],
        cwd=repository_root,
        check=False,
        capture_output=True,
        text=True,
    )
    modified_paths = [line[3:].strip() for line in status.stdout.splitlines() if line.strip()]
    uv_lock = repository_root / "uv.lock"
    package_versions = {}
    for package in REPLAY_ENVIRONMENT_PACKAGES:
        try:
            package_versions[package] = importlib.metadata.version(package)
        except importlib.metadata.PackageNotFoundError:
            package_versions[package] = "not-installed"
    return {
        "hhplab_git_revision": revision.stdout.strip() if revision.returncode == 0 else "unknown",
        "python_version": sys.version.split()[0],
        "package_versions": package_versions,
        "working_tree_dirty": bool(modified_paths),
        "modified_paths": modified_paths,
        "uv_lock_sha256": _hash(uv_lock) if uv_lock.is_file() else "missing",
    }


def relative_bed_change_share(
    frame: pd.DataFrame,
    *,
    change_column: str = "d_beds",
    first_beds_column: str = "first_shelter_beds",
) -> pd.Series:
    """Absolute bed change divided by first-year area year-round beds."""
    first_beds = frame[first_beds_column]
    return frame[change_column].abs().div(first_beds.where(first_beds.gt(0)))


def within_relative_bed_change(
    frame: pd.DataFrame,
    *,
    change_column: str = "d_beds",
    first_beds_column: str = "first_shelter_beds",
) -> pd.Series:
    return relative_bed_change_share(
        frame, change_column=change_column, first_beds_column=first_beds_column
    ).le(RELATIVE_BED_CHANGE_THRESHOLD)


def within_absolute_bed_change(
    frame: pd.DataFrame, *, change_column: str = "d_beds"
) -> pd.Series:
    return frame[change_column].abs().le(ABSOLUTE_BED_CHANGE_THRESHOLD)


def within_combined_bed_change(
    frame: pd.DataFrame,
    *,
    change_column: str = "d_beds",
    first_beds_column: str = "first_shelter_beds",
) -> pd.Series:
    """Keep pairs that pass both screens, dropping flags from either rule."""
    passes_absolute = within_absolute_bed_change(frame, change_column=change_column)
    passes_relative = within_relative_bed_change(
        frame, change_column=change_column, first_beds_column=first_beds_column
    )
    return passes_absolute & passes_relative


def has_sheltered_excess_flags(
    frame: pd.DataFrame, *, column: str = "analysis_flags"
) -> pd.Series:
    """Mark rows carrying a reviewed sheltered-count excess/capacity flag."""
    return frame[column].fillna("").map(
        lambda value: bool(SHELTERED_EXCESS_FLAGS & set(str(value).split("|")))
    )


def substitute_bed_change(frame: pd.DataFrame, alternative_column: str) -> tuple[pd.DataFrame, int]:
    """Use an alternative bed change where available and primary beds elsewhere."""
    if alternative_column not in frame:
        raise ValueError(f"Cannot substitute beds: column {alternative_column!r} is missing.")
    result = frame.copy()
    has_alternative = result[alternative_column].notna()
    result["d_beds"] = result[alternative_column].where(has_alternative, result["d_beds"])
    return result, int(has_alternative.sum())


def fit_skip_reason(
    frame: pd.DataFrame,
    *,
    lagged: bool = False,
    adjust_current_beds: bool = False,
) -> str:
    """Return a reason when a fit is too small or slopes are unidentified."""
    n_pairs = len(frame)
    if n_pairs < MIN_FIT_PAIRS:
        return f"below_min_fit_pairs:{n_pairs}<{MIN_FIT_PAIRS}"
    exposure = "lag_d_beds" if lagged else "d_beds"
    design_columns = [exposure, *CONTROLS]
    if adjust_current_beds:
        design_columns.append("d_beds")
    within_year = frame[design_columns].astype(float) - frame.groupby("year")[
        design_columns
    ].transform("mean").astype(float)
    rank = int(np.linalg.matrix_rank(within_year.to_numpy()))
    if rank < len(design_columns):
        return f"rank_deficient_after_year_effects:{rank}/{len(design_columns)}"
    return ""


def build_augmented_pairs(
    panel_path: Path,
    ledger_path: Path,
    exclusions: dict[str, str] | None = None,
    *,
    outcome: str = "unsheltered",
) -> pd.DataFrame:
    if outcome not in {"unsheltered", "sheltered"}:
        raise ValueError("Outcome must be 'unsheltered' or 'sheltered'.")
    exclusions = read_study_exclusions()["augmented"] if exclusions is None else exclusions
    panel = pd.read_parquet(panel_path)
    ledger = pd.read_parquet(ledger_path)
    needed = {
        "area_id",
        "anchor_cbsa",
        "year",
        "pit_unsheltered",
        "shelter_beds",
        "population",
        "pit_status",
        "hic_status",
        "unemployment_rate_annual_m13",
        "unemployment_rate_matched_2024_25",
    }
    if missing := needed - set(panel.columns):
        raise ValueError(f"Panel is missing {sorted(missing)}; wait for recipe-input generation.")
    if panel.duplicated(["area_id", "year"]).any():
        raise ValueError("Panel needs unique area_id/year rows.")
    first = panel.rename(
        columns={
            c: (
                "first_panel_all_columns_shelter_beds"
                if c == "all_columns_shelter_beds"
                else "first_" + c
            )
            for c in panel.columns
            if c not in {"area_id", "anchor_cbsa"}
        }
    )
    last = panel.rename(
        columns={
            c: (
                "last_panel_all_columns_shelter_beds"
                if c == "all_columns_shelter_beds"
                else "last_" + c
            )
            for c in panel.columns
            if c not in {"area_id"}
        }
    )
    pairs = ledger.merge(
        first, on=["area_id", "anchor_cbsa", "first_year"], how="left", validate="many_to_one"
    )
    pairs = pairs.merge(last, on=["area_id", "last_year"], how="left", validate="many_to_one")
    required_ledger = {"disposition", "reason", "flags"}
    if missing := required_ledger - set(pairs.columns):
        raise ValueError(f"Pair ledger is missing {sorted(missing)}.")
    # Keep the published panel counts available to other pairs using the same year.
    for field, count_columns in FIRST_YEAR_COUNT_EXCLUSIONS.items():
        if field not in pairs or not pairs[field].notna().any():
            continue
        exclusion = pairs[field].fillna(0).astype(int)
        for column in count_columns:
            pairs[f"first_{column}"] = pairs[f"first_{column}"] - exclusion
    pairs["year"] = pairs["last_year"].astype(int)
    pairs["msa_id"] = pairs["anchor_cbsa"].astype(str)
    pairs["d_unsheltered"] = pairs["last_pit_unsheltered"] - pairs["first_pit_unsheltered"]
    if outcome == "sheltered" and {
        "first_sheltered_count",
        "last_sheltered_count",
    } <= set(pairs):
        first_exclusion = pairs.get(
            "first_year_pit_sheltered_exclusion", pd.Series(0, index=pairs.index)
        ).fillna(0)
        pairs["first_sheltered_count_adjusted"] = (
            pairs["first_sheltered_count"] - first_exclusion
        )
        pairs["d_sheltered"] = (
            pairs["last_sheltered_count"] - pairs["first_sheltered_count_adjusted"]
        )
    pairs["d_beds"] = pairs["last_shelter_beds"] - pairs["first_shelter_beds"]
    if {
        "first_panel_all_columns_shelter_beds",
        "last_panel_all_columns_shelter_beds",
    } <= set(pairs):
        pairs["d_all_columns_beds"] = (
            pairs["last_panel_all_columns_shelter_beds"]
            - pairs["first_panel_all_columns_shelter_beds"]
        )
    if {"sensitivity_first_shelter_beds", "sensitivity_last_shelter_beds"} <= set(pairs):
        pairs["d_sensitivity_beds"] = (
            pairs["sensitivity_last_shelter_beds"] - pairs["sensitivity_first_shelter_beds"]
        )
    pairs["d_population"] = pairs["last_population"] - pairs["first_population"]
    # No comparable M13 value exists for 2025. Only a supported pair can supply its rates.
    annual = pairs["last_year"].lt(2025)
    for endpoint in ("first", "last"):
        rates = pairs[f"{endpoint}_unemployment_rate_annual_m13"]
        pairs[f"{endpoint}_unemployment_rate"] = rates.astype(float).where(annual)
    pairs["unemployment_period"] = np.where(annual, "annual_M13", "unavailable")
    for period, (first_year, last_year) in LAUS_MATCHED_YEAR_PAIRS.items():
        selected = pairs["first_year"].eq(first_year) & pairs["last_year"].eq(last_year)
        for endpoint in ("first", "last"):
            column = f"{endpoint}_unemployment_rate_{period}"
            if column in pairs:
                pairs.loc[selected, f"{endpoint}_unemployment_rate"] = pairs.loc[selected, column]
        pairs.loc[selected, "unemployment_period"] = period
    pairs["d_unemployment"] = pairs["last_unemployment_rate"] - pairs["first_unemployment_rate"]
    pairs["complete_counts"] = pairs[["d_unsheltered", "d_beds"]].notna().all(axis=1)
    pairs["complete_controls"] = np.isfinite(
        pairs[CONTROLS].to_numpy(dtype=float, na_value=np.nan)
    ).all(axis=1)
    pairs["exclusion_reason"] = pairs["msa_id"].map(exclusions).fillna("")
    pairs["eligible"] = (
        pairs.disposition.eq(ACCEPTED)
        & pairs.complete_counts
        & pairs.complete_controls
        & pairs.exclusion_reason.eq("")
    )
    pairs["hold_or_missing_reason"] = np.select(
        [
            pairs.disposition.ne(ACCEPTED),
            ~pairs.complete_counts,
            ~pairs.complete_controls,
            pairs.exclusion_reason.ne(""),
        ],
        [
            pairs.reason.fillna("Pair is not accepted"),
            "Missing endpoint counts",
            "Missing controls",
            pairs.exclusion_reason,
        ],
        default="",
    )
    pairs["analysis_flags"] = pairs["flags"].fillna("")
    if "max_flag_level" not in pairs:
        pairs["max_flag_level"] = pairs["analysis_flags"].map(max_flag_level)
    if outcome == "sheltered":
        pairs["unsheltered_eligible"] = pairs["eligible"]
        required_sheltered = {
            "d_sheltered",
            "sheltered_disposition",
            "sheltered_reason",
            "sheltered_complete",
            "sheltered_flags",
        }
        if missing := required_sheltered - set(pairs.columns):
            raise ValueError(
                f"Sheltered outcome inputs are missing {sorted(missing)}; "
                "use recipe-inputs-sheltered2."
            )
        pairs["sheltered_exclusion_reason"] = pairs["msa_id"].map(exclusions).fillna("")
        counts_present = (
            pairs.sheltered_complete.eq(True).fillna(False)
            & pairs["d_sheltered"].notna()
            & pairs["d_beds"].notna()
        )
        pairs["sheltered_eligible"] = (
            pairs.sheltered_disposition.eq(ACCEPTED)
            & counts_present
            & pairs.complete_controls
            & pairs.sheltered_exclusion_reason.eq("")
        )
        pairs["sheltered_analysis_flags"] = pairs.sheltered_flags.fillna("")
        pairs["sheltered_max_flag_level"] = pairs.get(
            "sheltered_max_flag_level", pairs["sheltered_analysis_flags"].map(max_flag_level)
        )
        pairs["eligible"] = pairs["sheltered_eligible"]
        pairs["analysis_flags"] = pairs["sheltered_analysis_flags"]
        pairs["max_flag_level"] = pairs["sheltered_max_flag_level"]
        pairs["hold_or_missing_reason"] = np.select(
            [
                pairs.sheltered_disposition.ne(ACCEPTED),
                ~counts_present,
                ~pairs.complete_controls,
                pairs.sheltered_exclusion_reason.ne(""),
            ],
            [
                pairs.sheltered_reason.fillna("Sheltered pair is not accepted"),
                "Missing sheltered endpoint counts or bed inventory",
                "Missing controls",
                pairs.sheltered_exclusion_reason,
            ],
            default="",
        )
    return pairs


def build_triplets(pairs: pd.DataFrame, area_key: str) -> pd.DataFrame:
    usable = pairs.loc[pairs.eligible].copy()
    prior = usable.add_suffix("_prior")
    triplets = usable.merge(
        prior,
        left_on=[area_key, "first_year"],
        right_on=[area_key + "_prior", "last_year_prior"],
        how="inner",
        validate="one_to_one",
    )
    triplets["lag_d_beds"] = triplets["d_beds_prior"]
    for exposure in ("d_all_columns_beds", "d_sensitivity_beds"):
        if exposure in triplets:
            triplets[f"lag_{exposure}"] = triplets[f"{exposure}_prior"]
    triplets["year"] = triplets["last_year"]
    triplets["analysis_flags"] = [
        _flags(a, b)
        for a, b in zip(triplets.analysis_flags, triplets.analysis_flags_prior, strict=True)
    ]
    triplets["max_flag_level"] = [
        max((a, b), key=FLAG_LEVEL_ORDER.__getitem__)
        for a, b in zip(
            triplets.max_flag_level, triplets.max_flag_level_prior, strict=True
        )
    ]
    return triplets


def public_sidefile(frame: pd.DataFrame, *, sheltered: bool = False) -> pd.DataFrame:
    """Project a joined pair or triplet frame to its declared public columns."""
    columns = PUBLIC_SIDEFILE_COLUMNS
    if sheltered:
        columns += PUBLIC_SHELTERED_SIDEFILE_COLUMNS
    prior = tuple(f"{column}_prior" for column in columns)
    return public_source_frame(frame, columns + prior)


def public_source_frame(frame: pd.DataFrame, columns: Sequence[str]) -> pd.DataFrame:
    """Project a copied replay input to its declared public fields."""
    selected = [column for column in columns if column in frame]
    return frame.loc[:, selected].copy()


# Strict public mode may omit these inputs by design.
PUBLIC_WITHHOLDING_REASONS = frozenset({
    SOURCE_TERMS_WITHHELD_CODE,
    "withheld_input",
    "required_panel_withheld",
    "required_site_source_withheld",
    "required_site_universe_inputs_withheld",
})


def verification_acceptable(verification: dict, *, public: bool) -> bool:
    """Whether a bundle verification report lets the run continue.

    Integrity must pass. Private runs need a full replay. A strict public run may
    replay only partially, but only because source terms withheld artifacts:
    no differences, no errors, and every unavailable artifact withheld.
    """
    if verification.get("integrity") != "pass":
        return False
    reproducibility = verification.get("reproducibility")
    if reproducibility == "pass":
        return True
    if not public or reproducibility != "partial":
        return False
    if verification.get("differences") or verification.get("errors"):
        return False
    unavailable = verification.get("unavailable") or ()
    return bool(unavailable) and all(
        item.get("reason") in PUBLIC_WITHHOLDING_REASONS for item in unavailable
    )


def panel_source_lineage(
    sample_columns: Sequence[str], geo: str = "geo_id", outcome: str = "d_unsheltered"
) -> dict[str, tuple[str, ...]]:
    """Per-column Results V2 source lineage for the shelter pilot panel.

    Identifier and time columns enter the model (clustering and year effects),
    so they carry sources too; descriptive sample columns do not. ``geo`` is the
    panel's native key (``area_id`` or ``msa_id``), kept beside its ``geo_id``
    copy because the recipe's panel policy keys the target on it.
    """
    geo_sources = ("hhplab/augmented_msa_roster", "census/msa_2023", "hud/coc_boundaries")
    return {
        "geo_id": geo_sources,
        geo: geo_sources,
        "year": ("hud/pit", "hud/hic"),
        **{column: () for column in sample_columns},
        outcome: ("hud/pit", "hhplab/augmented_msa_count_curation"),
        "d_beds_per_100": ("hud/hic", "hhplab/augmented_msa_count_curation"),
        "lag_d_beds_per_100": ("hud/hic", "hhplab/augmented_msa_count_curation"),
        "d_population": (
            "census/pep", "census/pep_subcounty", "census/tiger_county",
            "census/blocks_2020", "census/msa_2023", "hud/coc_boundaries",
            "hhplab/augmented_msa_roster",
        ),
        "d_unemployment": (
            "usda/ers_county_laus", "bls/laus", "fred/bls_laus_supplement",
            "census/pep", "hhplab/augmented_msa_roster",
        ),
    }


def _runner(
    frame: pd.DataFrame,
    *,
    label: str,
    out: Path,
    geo: str,
    geometry: dict,
    lagged: bool = False,
    adjust_current_beds: bool = False,
    outcome: str = "d_unsheltered",
    public: bool = False,
) -> dict:
    reason = fit_skip_reason(
        frame, lagged=lagged, adjust_current_beds=adjust_current_beds
    )
    if reason:
        return {
            "label": label,
            "status": "skipped",
            "n_pairs": len(frame),
            "n_areas": int(frame[geo].nunique()),
            "reason": reason,
        }
    panel = frame.copy()
    panel["geo_id"] = panel[geo].astype(str)
    panel["d_beds_per_100"] = panel["d_beds"] / 100
    lagged_beds = (
        panel["lag_d_beds"] if "lag_d_beds" in panel else pd.Series(np.nan, index=panel.index)
    )
    panel["lag_d_beds_per_100"] = lagged_beds / 100
    sample_columns = [
        column
        for column in ("first_year", "last_year", "analysis_flags", "max_flag_level")
        if column in panel
    ]
    if outcome not in {"d_unsheltered", "d_sheltered"}:
        raise ValueError(f"Unsupported pilot outcome {outcome!r}.")
    model_columns = [outcome, "d_beds_per_100", "lag_d_beds_per_100", *CONTROLS]
    key_columns = ["geo_id"] if geo == "geo_id" else ["geo_id", geo]
    panel = panel[[*key_columns, "year", *sample_columns, *model_columns]].copy()
    panel.attrs["results_source_lineage_by_column"] = panel_source_lineage(
        sample_columns, geo, outcome
    )
    exp = "lag_d_beds_per_100" if lagged else "d_beds_per_100"
    predictors = [exp, "d_beds_per_100"] if adjust_current_beds else [exp]
    start = 2012 if lagged else 2011
    recipe = {
        "version": 2,
        "id": f"augmented-shelter-{label}",
        "title": f"Shelter pilot: {label}",
        "authors": ["Matt McConnell"],
        "universe": {"range": f"{start}-2025"},
        "targets": [
            {
                "id": "cbsa",
                "geometry": geometry,
                "outputs": ["panel"],
                "panel_policy": {"column_aliases": {"geo_id": geo}},
            }
        ],
        "datasets": {
            "pilot": {
                "provider": "hhplab",
                "product": "shelter_pilot_panel",
                "version": 1,
                "years": f"{start}-2025",
                "native_geometry": geometry,
                "path": f"{label}.parquet",
                "geo_column": geo,
                "year_column": "year",
            }
        },
        "pipelines": [
            {
                "id": "load",
                "target": "cbsa",
                "steps": [
                    {
                        "resample": {
                            "dataset": "pilot",
                            "to_geometry": geometry,
                            "method": "identity",
                            "measures": [
                outcome,
                                "d_beds_per_100",
                                "lag_d_beds_per_100",
                                *CONTROLS,
                            ],
                        }
                    },
                    {"join": {"datasets": ["pilot"], "join_on": ["geo_id", "year"]}},
                ],
            }
        ],
        "panels": {"cbsa": {"ref": {"pipeline": "load"}, "geo_key": geo, "time_key": "year"}},
        "analyses": [
            {
                "id": "subst_fd",
                "method": "regression",
                "input": "panels.cbsa",
                "sample": {"years": {"from": start, "to": 2025}},
                "outcome": outcome,
                "predictors": predictors,
                "controls": CONTROLS,
                "fixed_effects": ["year"],
                "inference": {"method": "clustered", "cluster_by": "geography"},
            }
        ],
        "results": {
            "bundle_dir": f"bundles/{label}",
            "include_panels": ["cbsa"],
            "report": {"title": f"Shelter capacity pilot: {label}"},
        },
    }
    panel_path = out / f"{label}.parquet"
    provenance = ProvenanceBlock(
        geo_type=geometry["type"],
        definition_version=geometry["source"],
        boundary_vintage="2024" if geometry["type"] == "metro" else None,
        extra={
            "dataset_type": "augmented_shelter_pilot_panel",
            "pilot_label": label,
            "native_geometry": geometry,
        },
    )
    write_parquet_with_provenance(panel, panel_path, provenance)
    panel.attrs["results_panel_provenance"] = provenance.to_dict()
    panel.attrs["results_source_parquet_bytes"] = panel_path.read_bytes()
    spec_path = out / f"{label}.yaml"
    original = yaml.safe_dump(recipe, sort_keys=False).encode()
    spec_path.write_bytes(original)
    result = run_results(
        load_recipe(spec_path),
        original_recipe_bytes=original,
        outputs_root=out,
        project_root=out,
        panel_frames={"cbsa": panel},
        private=not public,
    )
    if result["statuses"]["execution_status"] != "complete":
        raise RuntimeError(f"Results V2 run {label} failed: {result}")
    verification = verify_bundle(Path(result["bundle_path"])).to_dict()
    if not verification_acceptable(verification, public=public):
        raise RuntimeError(f"Bundle verification failed for {label}: {verification}")
    return {
        "label": label,
        "status": "complete",
        "n_pairs": len(frame),
        "n_areas": int(frame[geo].nunique()),
        "bundle": result["bundle_path"],
        "verification": verification,
    }


def write_public_receipt(out: Path) -> dict:
    """Persist failed audits too, so the rejected columns are inspectable."""
    report = audit_package(out).to_dict()
    report["package"] = "."
    receipt = out / "verification_receipt.json"
    receipt.write_text(json.dumps({"package_audit": report}, indent=2) + "\n", encoding="utf-8")
    if report["status"] != "pass":
        raise RuntimeError(f"Public package audit failed. Review {receipt} before release.")
    return {key: report[key] for key in ("status", "file_count", "audited_tables_sha256")}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=INPUTS)
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=PACKAGE / "shelter-pilot-release",
    )
    parser.add_argument(
        "--benchmark-panel",
        type=Path,
        default=BENCHMARK / "shelter_capacity_pairs__Y2011-2025@B2024.parquet",
    )
    parser.add_argument(
        "--benchmark-accepted", type=Path, default=BENCHMARK / "inputs/accepted-pairs.csv"
    )
    parser.add_argument(
        "--public",
        action="store_true",
        help="Write a strict public candidate bundle; unresolved source terms are withheld.",
    )
    parser.add_argument(
        "--outcome",
        choices=("unsheltered", "sheltered"),
        default="unsheltered",
        help="Count outcome to model. Sheltered requires recipe-inputs-sheltered2.",
    )
    args = parser.parse_args()
    out = args.output_dir.resolve()
    panel_path, ledger_path = args.input_dir / PANEL_NAME, args.input_dir / LEDGER_NAME
    exclusions = read_study_exclusions()
    benchmark_path = args.benchmark_panel
    benchmark = pd.read_parquet(benchmark_path)
    benchmark["msa_id"] = benchmark["msa_id"].astype(str)
    if not args.benchmark_accepted.is_file():
        raise FileNotFoundError(
            f"Benchmark acceptance CSV is missing: {args.benchmark_accepted}. "
            "Restore inputs/accepted-pairs.csv from the pinned benchmark build."
        )
    accepted_csv = pd.read_csv(args.benchmark_accepted, dtype={"msa_id": str})
    validate_benchmark_acceptance(accepted_csv, benchmark, exclusions["benchmark"])
    environment = replay_environment()
    benchmark["exclusion_reason"] = benchmark.msa_id.map(exclusions["benchmark"]).fillna("")
    benchmark["eligible"] = benchmark.exclusion_reason.eq("")
    benchmark["analysis_flags"] = benchmark.apply(
        lambda r: _flags(
            r.get("count_method_change"),
            r.get("pit_classification_note"),
            r.get("bed_count_sensitivity"),
        ),
        axis=1,
    )
    # Benchmark annotations are narrative notes, not normalized augmented-MSA flags.
    benchmark["max_flag_level"] = "none"
    if out.exists() and any(out.iterdir()):
        raise FileExistsError(f"Output directory must be empty: {out}")
    out.mkdir(parents=True, exist_ok=True)
    augmented = build_augmented_pairs(
        panel_path, ledger_path, exclusions["augmented"], outcome=args.outcome
    )
    augmented["pair_key"] = [
        f"{geo}:{start}:{end}"
        for geo, start, end in zip(
            augmented.msa_id, augmented.first_year, augmented.last_year, strict=True
        )
    ]
    benchmark["pair_key"] = [
        f"{geo}:{start}:{end}"
        for geo, start, end in zip(
            benchmark.msa_id, benchmark.first_year, benchmark.last_year, strict=True
        )
    ]
    common = set(augmented.loc[augmented.eligible, "pair_key"]) & set(
        benchmark.loc[benchmark.eligible, "pair_key"]
    )
    aug_common = augmented.loc[augmented.eligible & augmented.pair_key.isin(common)]
    bench_common = benchmark.loc[benchmark.eligible & benchmark.pair_key.isin(common)]
    aug_benchmark_areas = benchmark_common_areas(augmented.loc[augmented.eligible], benchmark)
    aug_triplets, bench_triplets = (
        build_triplets(augmented, "area_id"),
        build_triplets(benchmark, "msa_id"),
    )
    alternative_bed_samples = {}
    bed_substitution_counts = {}
    eligible_augmented = augmented.loc[augmented.eligible].copy()
    for exposure, label in (
        ("d_all_columns_beds", "augmented-all-columns"),
        ("d_sensitivity_beds", "augmented-matched-category-sensitivity"),
    ):
        if args.outcome == "sheltered" or exposure not in eligible_augmented:
            continue
        substituted_pairs, n_substituted = substitute_bed_change(eligible_augmented, exposure)
        alternative_bed_samples[label] = {
            "pairs": substituted_pairs,
            "triplets": build_triplets(substituted_pairs, "area_id"),
        }
        bed_substitution_counts[label] = {
            "eligible_pairs": len(substituted_pairs),
            "pairs_using_alternative_beds": n_substituted,
            "pairs_using_primary_beds": len(substituted_pairs) - n_substituted,
        }
    aug_trip_benchmark_areas = benchmark_common_areas(
        aug_triplets, benchmark
    )
    benchmark_area_ids = set(benchmark.loc[benchmark.eligible, "msa_id"].astype(str))
    new_area_pairs = augmented.loc[
        augmented.eligible & ~augmented.anchor_cbsa.astype(str).isin(benchmark_area_ids)
    ]
    flag_comparison = []
    for cohort, frame, key_column, first_beds_column in (
        ("augmented", augmented, "area_id", "first_shelter_beds"),
        ("benchmark", benchmark, "msa_id", "first_shelter_beds"),
    ):
        flagged = frame.loc[frame.eligible].copy()
        flagged["pair_key"] = [
            f"{geo}:{start}:{end}"
            for geo, start, end in zip(
                flagged[key_column], flagged.first_year, flagged.last_year, strict=True
            )
        ]
        flagged["absolute_1000_flagged"] = flagged.d_beds.abs().gt(
            ABSOLUTE_BED_CHANGE_THRESHOLD
        )
        flagged["relative_60pct_flagged"] = relative_bed_change_share(
            flagged, first_beds_column=first_beds_column
        ).gt(RELATIVE_BED_CHANGE_THRESHOLD)
        flagged["cohort"] = cohort
        flag_comparison.append(
            flagged[["cohort", "pair_key", "absolute_1000_flagged", "relative_60pct_flagged"]]
        )
    pd.concat(flag_comparison, ignore_index=True).to_csv(
        out / "bed_change_flag_comparison.csv", index=False
    )

    def triplet_key(frame: pd.DataFrame) -> list[str]:
        return [
            f"{geo}:{start}:{middle}:{end}"
            for geo, start, middle, end in zip(
                frame.msa_id,
                frame.first_year_prior,
                frame.first_year,
                frame.last_year,
                strict=True,
            )
        ]

    aug_triplets["common_triplet"] = triplet_key(aug_triplets)
    bench_triplets["common_triplet"] = triplet_key(bench_triplets)
    common_triplets = set(aug_triplets.common_triplet) & set(bench_triplets.common_triplet)
    aug_trip_common = aug_triplets.loc[aug_triplets.common_triplet.isin(common_triplets)]
    bench_trip_common = bench_triplets.loc[bench_triplets.common_triplet.isin(common_triplets)]
    for name, data in (
        ("augmented_pairs", augmented),
        ("benchmark_pairs", benchmark),
        ("augmented_common_pairs", aug_common),
        ("benchmark_common_pairs", bench_common),
        ("augmented_triplets", aug_triplets),
        ("benchmark_triplets", bench_triplets),
        ("augmented_common_triplets", aug_trip_common),
        ("benchmark_common_triplets", bench_trip_common),
    ):
        sidefile = (
            public_sidefile(data, sheltered=args.outcome == "sheltered")
            if args.public
            else data
        )
        sidefile.to_csv(out / f"{name}.csv", index=False)
    geometry_aug = {"type": "augmented_msa", "source": "augmented_msa_v1"}
    geometry_old = {"type": "metro", "source": "census_msa_2023"}
    outputs = []
    for label, data, geo, geometry, lagged in (
        ("benchmark-all", benchmark.loc[benchmark.eligible], "msa_id", geometry_old, False),
        ("benchmark-common", bench_common, "msa_id", geometry_old, False),
        ("augmented-all", augmented.loc[augmented.eligible], "area_id", geometry_aug, False),
        ("augmented-common", aug_common, "area_id", geometry_aug, False),
        ("benchmark-lag-all", bench_triplets, "msa_id", geometry_old, True),
        ("benchmark-lag-common", bench_trip_common, "msa_id", geometry_old, True),
        ("augmented-lag-all", aug_triplets, "area_id", geometry_aug, True),
        ("augmented-lag-common", aug_trip_common, "area_id", geometry_aug, True),
        (
            "augmented-unflagged",
            augmented.loc[augmented.eligible & augmented.analysis_flags.eq("")],
            "area_id",
            geometry_aug,
            False,
        ),
        (
            "augmented-no-caution",
            augmented.loc[
                augmented.eligible
                & augmented.max_flag_level.map(FLAG_LEVEL_ORDER.__getitem__).lt(
                    FLAG_LEVEL_ORDER["caution"]
                )
            ],
            "area_id",
            geometry_aug,
            False,
        ),
        (
            "augmented-no-material",
            augmented.loc[
                augmented.eligible
                & augmented.max_flag_level.map(FLAG_LEVEL_ORDER.__getitem__).lt(
                    FLAG_LEVEL_ORDER["material"]
                )
            ],
            "area_id",
            geometry_aug,
            False,
        ),
        (
            "augmented-no-relative-bed-change-over-60pct",
            augmented.loc[augmented.eligible & within_relative_bed_change(augmented)],
            "area_id",
            geometry_aug,
            False,
        ),
        (
            "augmented-no-absolute-bed-change-over-1000",
            augmented.loc[augmented.eligible & within_absolute_bed_change(augmented)],
            "area_id",
            geometry_aug,
            False,
        ),
        (
            "augmented-no-either-bed-change-rule",
            augmented.loc[augmented.eligible & within_combined_bed_change(augmented)],
            "area_id",
            geometry_aug,
            False,
        ),
        (
            "benchmark-unflagged",
            benchmark.loc[benchmark.eligible & benchmark.analysis_flags.eq("")],
            "msa_id",
            geometry_old,
            False,
        ),
        (
            "benchmark-no-relative-bed-change-over-60pct",
            benchmark.loc[benchmark.eligible & within_relative_bed_change(benchmark)],
            "msa_id",
            geometry_old,
            False,
        ),
        (
            "benchmark-no-absolute-bed-change-over-1000",
            benchmark.loc[benchmark.eligible & within_absolute_bed_change(benchmark)],
            "msa_id",
            geometry_old,
            False,
        ),
        (
            "benchmark-no-either-bed-change-rule",
            benchmark.loc[benchmark.eligible & within_combined_bed_change(benchmark)],
            "msa_id",
            geometry_old,
            False,
        ),
        (
            "augmented-no-denver",
            augmented.loc[augmented.eligible & ~augmented.anchor_cbsa.astype(str).eq("19740")],
            "area_id",
            geometry_aug,
            False,
        ),
        (
            "augmented-benchmark-common-areas-only",
            aug_benchmark_areas,
            "area_id",
            geometry_aug,
            False,
        ),
        (
            "augmented-lag-unflagged",
            aug_triplets.loc[aug_triplets.analysis_flags.eq("")],
            "area_id",
            geometry_aug,
            True,
        ),
        (
            "augmented-lag-no-caution",
            aug_triplets.loc[
                aug_triplets.max_flag_level.map(FLAG_LEVEL_ORDER.__getitem__).lt(
                    FLAG_LEVEL_ORDER["caution"]
                )
            ],
            "area_id",
            geometry_aug,
            True,
        ),
        (
            "augmented-lag-no-material",
            aug_triplets.loc[
                aug_triplets.max_flag_level.map(FLAG_LEVEL_ORDER.__getitem__).lt(
                    FLAG_LEVEL_ORDER["material"]
                )
            ],
            "area_id",
            geometry_aug,
            True,
        ),
        (
            "augmented-lag-no-relative-bed-change-over-60pct",
            aug_triplets.loc[
                within_relative_bed_change(aug_triplets)
                & within_relative_bed_change(
                    aug_triplets,
                    change_column="d_beds_prior",
                    first_beds_column="first_shelter_beds_prior",
                )
            ],
            "area_id",
            geometry_aug,
            True,
        ),
        (
            "augmented-lag-no-absolute-bed-change-over-1000",
            aug_triplets.loc[
                within_absolute_bed_change(aug_triplets)
                & within_absolute_bed_change(aug_triplets, change_column="d_beds_prior")
            ],
            "area_id",
            geometry_aug,
            True,
        ),
        (
            "augmented-lag-no-either-bed-change-rule",
            aug_triplets.loc[
                within_combined_bed_change(aug_triplets)
                & within_combined_bed_change(
                    aug_triplets,
                    change_column="d_beds_prior",
                    first_beds_column="first_shelter_beds_prior",
                )
            ],
            "area_id",
            geometry_aug,
            True,
        ),
        (
            "benchmark-lag-unflagged",
            bench_triplets.loc[bench_triplets.analysis_flags.eq("")],
            "msa_id",
            geometry_old,
            True,
        ),
        (
            "benchmark-lag-no-relative-bed-change-over-60pct",
            bench_triplets.loc[
                within_relative_bed_change(bench_triplets)
                & within_relative_bed_change(
                    bench_triplets,
                    change_column="d_beds_prior",
                    first_beds_column="first_shelter_beds_prior",
                )
            ],
            "msa_id",
            geometry_old,
            True,
        ),
        (
            "benchmark-lag-no-absolute-bed-change-over-1000",
            bench_triplets.loc[
                within_absolute_bed_change(bench_triplets)
                & within_absolute_bed_change(bench_triplets, change_column="d_beds_prior")
            ],
            "msa_id",
            geometry_old,
            True,
        ),
        (
            "benchmark-lag-no-either-bed-change-rule",
            bench_triplets.loc[
                within_combined_bed_change(bench_triplets)
                & within_combined_bed_change(
                    bench_triplets,
                    change_column="d_beds_prior",
                    first_beds_column="first_shelter_beds_prior",
                )
            ],
            "msa_id",
            geometry_old,
            True,
        ),
        (
            "augmented-lag-no-denver",
            aug_triplets.loc[~aug_triplets.anchor_cbsa.astype(str).eq("19740")],
            "area_id",
            geometry_aug,
            True,
        ),
        (
            "augmented-lag-benchmark-common-areas-only",
            aug_trip_benchmark_areas,
            "area_id",
            geometry_aug,
            True,
        ),
    ):
        if args.outcome == "unsheltered":
            outputs.append(
                _runner(
                    data, label=label, out=out, geo=geo, geometry=geometry,
                    lagged=lagged, public=args.public,
                )
            )
    if args.outcome == "unsheltered":
        outputs.append(
            _runner(
                aug_triplets,
                label="augmented-lag-adjust-current-beds",
                out=out,
                geo="area_id",
                geometry=geometry_aug,
                lagged=True,
                adjust_current_beds=True,
                public=args.public,
            )
        )
        for label, sample in alternative_bed_samples.items():
            robust_pairs = sample["pairs"]
            outputs.append(
                _runner(
                    robust_pairs,
                    label=label,
                    out=out,
                    geo="area_id",
                    geometry=geometry_aug,
                    public=args.public,
                )
            )
            robust_triplets = sample["triplets"]
            outputs.append(
                _runner(
                    robust_triplets,
                    label=f"{label}-lag",
                    out=out,
                    geo="area_id",
                    geometry=geometry_aug,
                    lagged=True,
                    public=args.public,
                )
            )
    else:
        sheltered = augmented.loc[augmented.sheltered_eligible].copy()
        sheltered_triplets = build_triplets(sheltered, "area_id")
        common_outcome_pairs = sheltered.loc[sheltered.unsheltered_eligible]
        common_outcome_triplets = build_triplets(
            common_outcome_pairs.assign(eligible=True), "area_id"
        )
        no_excess = sheltered.loc[~has_sheltered_excess_flags(sheltered)]
        no_excess_triplets = sheltered_triplets.loc[
            ~has_sheltered_excess_flags(sheltered_triplets)
            & ~has_sheltered_excess_flags(
                sheltered_triplets, column="analysis_flags_prior"
            )
        ]
        no_caution = sheltered.loc[
            sheltered.sheltered_max_flag_level.map(FLAG_LEVEL_ORDER.__getitem__).lt(
                FLAG_LEVEL_ORDER["caution"]
            )
        ]
        no_caution_triplets = build_triplets(no_caution, "area_id")
        no_huge_beds = sheltered.loc[within_absolute_bed_change(sheltered)]
        no_huge_beds_triplets = sheltered_triplets.loc[
            within_absolute_bed_change(sheltered_triplets, change_column="lag_d_beds")
        ]
        no_nyc_chicago = sheltered.loc[
            ~sheltered.anchor_cbsa.astype(str).isin({"16980", "35620"})
        ]
        no_nyc_chicago_triplets = build_triplets(no_nyc_chicago, "area_id")
        for label, sample, lagged in (
            ("sheltered-all", sheltered, False),
            ("sheltered-unsheltered-common", common_outcome_pairs, False),
            ("sheltered-no-excess-occupancy", no_excess, False),
            ("sheltered-no-caution-material", no_caution, False),
            ("sheltered-no-bed-change-over-1000", no_huge_beds, False),
            ("sheltered-no-nyc-chicago", no_nyc_chicago, False),
            ("sheltered-lag-all", sheltered_triplets, True),
            ("sheltered-lag-unsheltered-common", common_outcome_triplets, True),
            ("sheltered-lag-no-excess-occupancy", no_excess_triplets, True),
            ("sheltered-lag-no-caution-material", no_caution_triplets, True),
            ("sheltered-lag-no-bed-change-over-1000", no_huge_beds_triplets, True),
            ("sheltered-lag-no-nyc-chicago", no_nyc_chicago_triplets, True),
        ):
            outputs.append(
                _runner(
                    sample,
                    label=label,
                    out=out,
                    geo="area_id",
                    geometry=geometry_aug,
                    lagged=lagged,
                    outcome="d_sheltered",
                    public=args.public,
                )
            )
    benchmark["disposition"] = np.where(
        benchmark.exclusion_reason.eq(""), "accepted", "excluded_by_shelter_design"
    )
    benchmark["hold_or_missing_reason"] = benchmark.exclusion_reason
    if args.outcome == "sheltered":
        coverage = augmented.assign(
            panel="augmented_sheltered",
            disposition=augmented.sheltered_disposition,
        )
    else:
        coverage = pd.concat(
            [augmented.assign(panel="augmented"), benchmark.assign(panel="benchmark")],
            ignore_index=True,
            sort=False,
        )
    coverage.groupby(
        ["panel", "first_year", "last_year", "disposition"], dropna=False
    ).size().rename("pair_count").reset_index().to_csv(
        out / "cohort_year_coverage.csv", index=False
    )
    if args.outcome == "sheltered":
        augmented[
            [
                "area_id",
                "anchor_cbsa",
                "first_year",
                "last_year",
                "sheltered_disposition",
                "sheltered_reason",
                "sheltered_flags",
                "sheltered_complete",
                "sheltered_eligible",
                "sheltered_exclusion_reason",
                "hold_or_missing_reason",
            ]
        ].to_csv(out / "pair_coverage_reasons.csv", index=False)
    else:
        augmented[
            [
                "area_id",
                "anchor_cbsa",
                "first_year",
                "last_year",
                "disposition",
                "reason",
                "flags",
                "complete_counts",
                "eligible",
                "exclusion_reason",
                "hold_or_missing_reason",
            ]
        ].to_csv(out / "pair_coverage_reasons.csv", index=False)
    benchmark[
        [
            "msa_id",
            "first_year",
            "last_year",
            "disposition",
            "analysis_flags",
            "exclusion_reason",
            "hold_or_missing_reason",
        ]
    ].to_csv(out / "benchmark_pair_coverage_reasons.csv", index=False)
    estimates = []
    withheld_estimates = []
    skipped_fits = [record for record in outputs if record["status"] == "skipped"]
    pd.DataFrame(
        [
            {
                "fit": record["label"],
                "n_pairs": record["n_pairs"],
                "n_areas": record["n_areas"],
                "reason": record["reason"],
            }
            for record in skipped_fits
        ],
        columns=["fit", "n_pairs", "n_areas", "reason"],
    ).to_csv(out / "skipped_fits.csv", index=False)
    for record in outputs:
        if record["status"] == "skipped":
            continue
        bundle = Path(record["bundle"])
        coefficient_path = bundle / "tables/coefficients.csv"
        fit_path = bundle / "tables/fit.csv"
        if not (coefficient_path.is_file() and fit_path.is_file()):
            if not args.public:
                raise RuntimeError(f"Private bundle {bundle} is missing its fit tables.")
            # Strict public mode withholds tables whose sources lack redistribution terms.
            withheld_estimates.append(
                {
                    "fit": record["label"],
                    "n_pairs": record["n_pairs"],
                    "n_areas": record["n_areas"],
                    "reason": SOURCE_TERMS_WITHHELD_CODE,
                }
            )
            continue
        coefficient = pd.read_csv(coefficient_path)
        fit = pd.read_csv(fit_path)
        exposure_term = coefficient.loc[coefficient.role.eq("predictor")].iloc[0].to_dict()
        fit_row = fit.iloc[0].to_dict()
        estimates.append(
            {
                "sample": record["label"],
                "term": exposure_term["term"],
                "estimate": exposure_term["estimate"],
                "se": exposure_term["se"],
                "ci_lo": exposure_term["ci_lo"],
                "ci_hi": exposure_term["ci_hi"],
                "ci_level": exposure_term["ci_level"],
                "p": exposure_term["p"],
                "n": fit_row["n"],
                "n_clusters": fit_row["n_clusters"],
                "areas": fit_row["n_clusters"],
            }
        )
    pd.DataFrame(
        estimates,
        columns=[
            "sample", "term", "estimate", "se", "ci_lo", "ci_hi", "ci_level",
            "p", "n", "n_clusters", "areas",
        ],
    ).to_csv(out / "coefficient_comparison.csv", index=False)
    pd.DataFrame(
        withheld_estimates, columns=["fit", "n_pairs", "n_areas", "reason"]
    ).to_csv(out / "withheld_estimates.csv", index=False)
    source = out / "source"
    source.mkdir()
    source_inputs = (
        (PANEL_NAME, panel_path),
        (LEDGER_NAME, args.input_dir / LEDGER_NAME),
        ("benchmark_pairs.parquet", benchmark_path),
        ("benchmark_accepted_pairs.csv", args.benchmark_accepted),
    )
    if args.public:
        source_frames = {
            PANEL_NAME: public_source_frame(
                pd.read_parquet(panel_path),
                PUBLIC_SOURCE_PANEL_COLUMNS
                + (PUBLIC_SHELTERED_PANEL_COLUMNS if args.outcome == "sheltered" else ()),
            ),
            LEDGER_NAME: public_source_frame(
                pd.read_parquet(args.input_dir / LEDGER_NAME),
                PUBLIC_SOURCE_LEDGER_COLUMNS
                + (PUBLIC_SHELTERED_LEDGER_COLUMNS if args.outcome == "sheltered" else ()),
            ),
            "benchmark_pairs.parquet": public_source_frame(
                pd.read_parquet(benchmark_path), PUBLIC_SOURCE_BENCHMARK_COLUMNS
            ),
        }
        for name, path in source_inputs[:3]:
            write_parquet_with_provenance(
                source_frames[name],
                source / name,
                ProvenanceBlock(
                    extra={
                        "source_file": name,
                        "source_sha256": _hash(path),
                        "public_projection": True,
                    }
                ),
            )
        source_frames["benchmark_accepted_pairs.csv"] = public_source_frame(
            accepted_csv, PUBLIC_SOURCE_ACCEPTED_COLUMNS
        )
        source_frames["benchmark_accepted_pairs.csv"].to_csv(
            source / "benchmark_accepted_pairs.csv", index=False
        )
    else:
        for name, path in source_inputs:
            shutil.copyfile(path, source / name)
    rendered_rows = []
    for row in estimates:
        rendered_rows.append(
            f"| {row['sample']} | {row['n']} | {row['n_clusters']} | {row['estimate']:.2f} | "
            f"[{row['ci_lo']:.2f}, {row['ci_hi']:.2f}] |"
        )
    disposition_column = (
        "sheltered_disposition" if args.outcome == "sheltered" else "disposition"
    )
    without_controls = augmented.loc[
        augmented[disposition_column].eq(ACCEPTED) & ~augmented.complete_controls
    ]
    n_accepted = int(augmented[disposition_column].eq(ACCEPTED).sum())
    n_held = int(augmented[disposition_column].eq("held").sum())
    n_unavailable = int(augmented[disposition_column].eq("unavailable").sum())
    n_benchmark = int(benchmark.eligible.sum())
    new_triplet_count = int(
        (~aug_triplets.anchor_cbsa.astype(str).isin(benchmark_area_ids)).sum()
    )
    supplemental_north_port = augmented.loc[
        augmented.eligible & augmented.anchor_cbsa.eq("35840") & augmented.last_year.eq(2025)
    ]
    north_port_note = (
        "The BLS county series published through FRED supply the two recent North Port "
        "comparisons with Manatee and Sarasota county counts."
        if not supplemental_north_port.empty
        and (
            supplemental_north_port["last_source_vintage_matched_2024_25"]
            .str.contains("FRED", na=False)
            .any()
        )
        else ""
    )
    study_scope = (
        "The sheltered endpoint exclusion is subtracted from the first sheltered count once. "
        "Sheltered eligibility, flags, and reasons use the sheltered-specific pair ledger."
        if args.outcome == "sheltered"
        else (
            "The 2024–25 pair uses January–September and November–December in both years. "
            "Earlier pairs use the full annual unemployment averages. Bridgeport (14860) "
            "stays outside the shelter study sample. Manchester–Nashua (31700) is included "
            "through its documented 11-municipality reporting footprint, with controls for "
            "the same towns; it is left out of the frozen benchmark comparison only."
        )
    )
    coverage_summary = (
        f"The sheltered ledger has {n_accepted} accepted, {n_held} held, and "
        f"{n_unavailable} unavailable pairs. {len(without_controls)} accepted pairs have "
        "incomplete controls."
        if args.outcome == "sheltered"
        else (
            f"The augmented ledger has {n_accepted} accepted, {n_held} held, and "
            f"{n_unavailable} unavailable pairs. {len(without_controls)} accepted pairs have "
            f"incomplete controls. The benchmark has {n_benchmark} eligible pairs, including "
            f"{len(common)} eligible in both samples. {north_port_note}"
        )
    )
    coverage_details = (
        "The [sheltered pair ledger](pair_coverage_reasons.csv) records the sheltered-specific "
        "decision, flags, and reason for each pair. Pair and triplet tables carry those flags."
        if args.outcome == "sheltered"
        else (
            f"Areas present in the augmented scope but absent from the benchmark contribute "
            f"{len(new_area_pairs)} pairs and {new_triplet_count} lag triplets. "
            f"The benchmark-common-areas-only fits retain "
            f"{aug_benchmark_areas.anchor_cbsa.nunique()} augmented areas and "
            f"{aug_trip_benchmark_areas.anchor_cbsa.nunique()} areas in the lag fit."
        )
    )
    sensitivity_summary = (
        "The six same-year fits and their six lagged counterparts compare all accepted pairs, "
        "overlap with the unsheltered sample, omit sheltered excess/capacity flags, omit caution "
        "and material flags, omit bed changes over 1,000 (lagged exposure for lag fits), and "
        "omit New York and Chicago."
        if args.outcome == "sheltered"
        else (
            "Unflagged fits retain the historical definition: they omit any pair with a flag. "
            "No-caution fits omit pairs or triplets whose strongest flag is caution or material; "
            "no-material fits omit only pairs or triplets whose strongest flag is material. "
            "Relative bed-change fits omit a pair when the absolute bed change exceeds "
            f"{RELATIVE_BED_CHANGE_THRESHOLD:.0%} of first-year area year-round beds. "
            f"Absolute fits omit changes greater than {ABSOLUTE_BED_CHANGE_THRESHOLD:,} beds. "
            "Combined fits omit pairs that cross either threshold. All three fit families include "
            "augmented, benchmark, and lagged samples. Pair flags under both screens are listed in "
            "bed_change_flag_comparison.csv."
        )
    )
    readme = [
        "# Augmented MSA shelter-capacity pilot",
        "",
        f"The `subst_fd` model estimates the association between the change in {args.outcome} PIT "
        "counts and the change in year-round shelter beds, per 100 beds. It adjusts for changes "
        "in population and unemployment, includes outcome-year fixed effects, and clusters "
        "standard errors by geography. The lag model uses the previous pair’s bed change "
        "with the current pair’s outcome and controls. Lag rows require two eligible "
        "adjacent pairs.",
        "",
        study_scope,
        "",
        "## Estimates",
        "",
        f"Coefficients show the change in the {args.outcome} count per 100 additional beds. "
        "Intervals are 95% clustered Wald intervals. `N` is the sample size and `Areas` is the "
        "number of geography clusters.",
        "",
        *(
            [
                "| Sample | N | Areas | Estimate | 95% CI |",
                "| --- | ---: | ---: | ---: | ---: |",
                *rendered_rows,
            ]
            if rendered_rows
            else ["No estimates are shown: every fit's coefficient table was withheld."]
        ),
        "",
        "The [full comparison](coefficient_comparison.csv) includes standard errors, p-values, "
        "and cluster counts. "
        + (
            "All fitted Results V2 bundles passed integrity checks; replay was partial only "
            "where source terms withheld artifacts."
            if args.public
            else "All fitted Results V2 bundles passed integrity and replay checks."
        ),
        "",
        *(
            [
                f"{len(withheld_estimates)} fits have their coefficient tables withheld "
                "because at least one source lacks redistribution terms. "
                "See [withheld_estimates.csv](withheld_estimates.csv).",
                "",
            ]
            if withheld_estimates
            else []
        ),
        f"{len(skipped_fits)} fits were skipped by the minimum sample or rank check. "
        "See [skipped_fits.csv](skipped_fits.csv) for each fit's sample size and reason.",
        "",
        "## Coverage and composition",
        "",
        coverage_summary,
        "",
        coverage_details,
        "",
        "The [coverage matrix](cohort_year_coverage.csv) summarizes pair counts. "
        + (
            "The [benchmark coverage ledger](benchmark_pair_coverage_reasons.csv) remains a "
            "reference for the unsheltered benchmark cohort."
            if args.outcome == "sheltered"
            else "The benchmark ledger records the reason for each hold or exclusion."
        ),
        "",
        "## Sensitivity and reproduction",
        "",
        sensitivity_summary,
        "",
        "Run this command from the repository root to rebuild from the bundled inputs.",
        "",
        "```bash",
        ".venv/bin/python scripts/run_augmented_msa_shelter_pilot.py \\",
        f"  --input-dir {shlex.quote(str(source))} \\",
        f"  --benchmark-panel {shlex.quote(str(source / 'benchmark_pairs.parquet'))} \\",
        f"  --benchmark-accepted {shlex.quote(str(source / 'benchmark_accepted_pairs.csv'))} \\",
        f"  --output-dir {shlex.quote(str(out) + '-replay')}"
        f"{' --outcome sheltered' if args.outcome == 'sheltered' else ''}"
        f"{' --public' if args.public else ''}",
        "```",
        "",
        "The [run manifest](run_manifest.json) records the SHA-256 fingerprints and the "
        "verification outcome for each fit. This replay used HHP-Lab revision "
        f"`{environment['hhplab_git_revision']}`, Python `{environment['python_version']}`, "
        f"package versions `{json.dumps(environment['package_versions'], sort_keys=True)}`, "
        f"working-tree dirty=`{environment['working_tree_dirty']}` with modified paths "
        f"`{json.dumps(environment['modified_paths'])}`, and uv.lock SHA-256 "
        f"`{environment['uv_lock_sha256']}`.",
    ]
    (out / "README.md").write_text("\n".join(readme) + "\n")
    (out / "run_manifest.json").write_text(
        json.dumps(
            {
                "panel_sha256": _hash(source / PANEL_NAME),
                "pair_ledger_sha256": _hash(source / LEDGER_NAME),
                "benchmark_panel_sha256": _hash(source / "benchmark_pairs.parquet"),
                "benchmark_accepted_csv_sha256": _hash(
                    source / "benchmark_accepted_pairs.csv"
                ),
                "original_inputs_sha256": {
                    name: _hash(path) for name, path in source_inputs
                },
                "public_candidate": args.public,
                "outcome": args.outcome,
                "environment": environment,
                "common_pair_count": len(common),
                "common_triplet_count": len(common_triplets),
                "explicit_exclusions": exclusions,
                "relative_bed_change_threshold": RELATIVE_BED_CHANGE_THRESHOLD,
                "absolute_bed_change_threshold": ABSOLUTE_BED_CHANGE_THRESHOLD,
                "minimum_fit_pairs": MIN_FIT_PAIRS,
                "bed_substitution_counts": bed_substitution_counts,
                "results": outputs,
            },
            indent=2,
        )
        + "\n"
    )
    run_summary = {
        "status": "complete",
        "output_dir": str(out),
        "outcome": args.outcome,
        "common_pairs": len(common),
        "common_triplets": len(common_triplets),
        "verified_bundle_count": sum(record["status"] == "complete" for record in outputs),
        "skipped_fit_count": len(skipped_fits),
        "skipped_fits": [record["label"] for record in skipped_fits],
        "bed_substitution_counts": bed_substitution_counts,
    }
    if args.public:
        run_summary["package_audit"] = write_public_receipt(out)
    (out / "run_summary.json").write_text(json.dumps(run_summary, indent=2) + "\n")
    print(json.dumps(run_summary))


if __name__ == "__main__":
    main()
