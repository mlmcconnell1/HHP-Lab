"""Compare augmented-area and Census MSA county ZORI/PIT rent diagnostics.

Run with ``uv run python scripts/analyze_augmented_msa_rent_pilot.py --json``.
The pilot reads a pinned augmented-MSA recipe-input directory and writes a new,
nonempty output directory. It reuses the observed-site estimator and ZORI rules
from ``analyze_observed_site_rent_longitudinal.py``.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RENT_SCRIPT = ROOT / "scripts/analyze_observed_site_rent_longitudinal.py"
SPEC = importlib.util.spec_from_file_location("observed_site_rent", RENT_SCRIPT)
RENT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RENT)
HELPER = RENT.HELPER
OUTPUT_ROOT = Path.home() / "HHP-Output"
DEFAULT_PACKAGE = OUTPUT_ROOT / "augmented-msa-v1-20261201"
DEFAULT_OUTPUT = DEFAULT_PACKAGE / "rent-pilot-final"
ROSTER_DIR = DEFAULT_PACKAGE / "roster"
CONTROL_SUPPORT = DEFAULT_PACKAGE / "controls-release/augmented_msa_control_support_v1.parquet"
ZORI_PATH = ROOT / "data/curated/zori/zori__county__Z2026.parquet"
ZORI_RAW_PATH = ROOT / "data/raw/zori/zori__county__2026-03-04.csv"
POPULATION_PATH = ROOT / "data/curated/pep/pep_county__v2020.parquet"
BENCHMARK_DIR = OUTPUT_ROOT / "site-zori-unsheltered-longitudinal/20261024/run-02"
SEED = RENT.SEED
BOOTSTRAPS = RENT.BOOTSTRAPS
YEARS = (2016, 2017, 2018, 2019, 2020, 2022, 2023, 2024)
HOLDOUTS = RENT.STUDY_HOLDOUTS
PIT = "pit_unsheltered"
PIT_OBSERVED = "unsheltered_observed"
PANEL_REQUIRED = [
    "area_id",
    "anchor_cbsa",
    "area_name",
    "year",
    PIT,
    "pit_observed_mask",
    "pit_scope_usable",
    "pit_status",
]


def sha256(path: Path | str) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def prepare_output(path: Path) -> None:
    if path.exists() and any(path.iterdir()):
        raise ValueError(f"Output directory is populated: {path}. Choose a fresh --output-dir.")
    path.mkdir(parents=True, exist_ok=True)


def read_augmented_inputs(input_dir: Path, roster_dir: Path = ROSTER_DIR):
    panel_path = input_dir / "augmented_msa_panel_v1.parquet"
    ledger_path = input_dir / "augmented_msa_pit_pair_ledger_v1.parquet"
    roster_path = roster_dir / "augmented_msa_roster_v1.parquet"
    crosswalk_path = roster_dir / "augmented_msa_county_crosswalk_v1.parquet"
    panel = pd.read_parquet(panel_path)
    ledger = pd.read_parquet(ledger_path)
    roster = pd.read_parquet(roster_path)
    crosswalk = pd.read_parquet(crosswalk_path)
    missing = sorted(set(PANEL_REQUIRED) - set(panel.columns))
    if missing:
        raise ValueError(f"Augmented panel lacks required PIT fields {missing}: {panel_path}")
    if panel.duplicated(["area_id", "year"]).any():
        raise ValueError("Duplicate augmented-area/year PIT keys in recipe panel.")
    if ledger.duplicated(["area_id", "first_year", "last_year"]).any():
        raise ValueError("Duplicate augmented PIT pair disposition keys.")
    if roster.area_id.duplicated().any() or crosswalk.duplicated(["area_id", "county_fips"]).any():
        raise ValueError("Duplicate augmented roster or county-crosswalk keys.")
    if set(panel.area_id) != set(roster.area_id):
        raise ValueError("Panel area IDs do not exactly match the pinned augmented roster.")
    unrepresented = sorted(set(roster.area_id) - set(ledger.area_id))
    extra_ledger = sorted(set(ledger.area_id) - set(roster.area_id))
    if extra_ledger:
        raise ValueError("PIT ledger includes area IDs outside the pinned augmented roster.")
    no_members = sorted(
        panel.loc[panel.pit_status.eq("no_selected_memberships"), "area_id"].unique()
    )
    if unrepresented and not set(unrepresented).issubset(no_members):
        raise ValueError(
            "Missing PIT ledger areas are not explicitly marked as no-member in the panel."
        )
    panel.attrs["no_ledger_areas"] = no_members
    return (
        panel,
        ledger,
        roster,
        crosswalk,
        {
            str(path): sha256(path)
            for path in (panel_path, ledger_path, roster_path, crosswalk_path)
        },
    )


def augmented_pit_panel(panel: pd.DataFrame, ledger: pd.DataFrame, roster: pd.DataFrame):
    """Apply observed-count and reviewed consecutive-pair eligibility to the study years."""
    labels = roster[["area_id", "anchor_cbsa", "area_name"]].drop_duplicates()
    source = panel.merge(
        labels, on=["area_id", "anchor_cbsa", "area_name"], how="left", validate="many_to_one"
    )
    source = source.loc[source.year.isin(YEARS)].copy()
    observed = source.pit_observed_mask.fillna(False).astype(bool)
    source[PIT_OBSERVED] = observed & source.pit_scope_usable.fillna(False).astype(bool)
    source = source.rename(
        columns={"area_id": "msa_id", "anchor_cbsa": "anchor_id", "area_name": "msa_name"}
    )
    # A change is eligible only if the ledger resolves the exact endpoints and both
    # source rows are declared observed; held count pairs remain visible in the audit.
    pair_ledger = ledger.loc[
        ledger.first_year.isin(YEARS) & ledger.last_year.isin(YEARS),
        [
            "area_id",
            "first_year",
            "last_year",
            "disposition",
            "pit_disposition",
            "reason",
            "flags",
            "pit_complete",
        ],
    ].copy()
    pair_ledger = pair_ledger.rename(columns={"area_id": "msa_id"})
    return source, pair_ledger


def reconcile_zori(
    monthly: pd.DataFrame,
    population: pd.DataFrame,
    support: pd.DataFrame,
    panel: pd.DataFrame,
    output_dir: Path,
) -> pd.DataFrame:
    """Independently reconcile standardized area ZORI for Denver, Houston and Buffalo."""
    crosswalk = support.loc[
        support.control_support_status.eq("included"),
        [
            "area_id",
            "county_fips",
            "resident_population_fraction",
            "allocation_method",
            "allocation_status",
            "definition_version",
            "boundary_vintage",
            "county_vintage",
            "population_vintage",
        ],
    ].copy()
    # Control-support fractions occasionally exceed one by floating roundoff only.
    if (crosswalk.resident_population_fraction > 1 + 1e-12).any():
        raise ValueError("Control-support resident fractions exceed one beyond float tolerance.")
    crosswalk["resident_population_fraction"] = crosswalk.resident_population_fraction.clip(
        upper=1.0
    )
    from hhplab.sources.augmented_msa_controls import aggregate_zori_to_area

    recomputed = aggregate_zori_to_area(
        monthly,
        population,
        crosswalk,
        years=list(range(2015, 2024)),
        min_coverage=RENT.ZORI_MIN_COVERAGE,
    )
    reference = panel.loc[
        panel.anchor_cbsa.astype(str).isin(["19740", "26420", "15380"])
        & panel.calendar_year.between(2015, 2023),
        [
            "area_id",
            "anchor_cbsa",
            "area_name",
            "year",
            "calendar_year",
            "zori",
            "zori_coverage_ratio",
            "support_county_count",
            "complete_county_count",
            "missing_counties_zori",
            "complete_month_count",
        ],
    ].copy()
    checked = reference.merge(
        recomputed[
            [
                "area_id",
                "year",
                "zori",
                "zori_coverage_ratio",
                "support_county_count",
                "complete_county_count",
                "missing_counties",
                "complete_month_count",
            ]
        ],
        on=["area_id", "year"],
        how="left",
        validate="one_to_one",
        suffixes=("_panel", "_recomputed"),
    )
    panel_values = pd.to_numeric(checked.zori_panel, errors="coerce").astype(float).to_numpy()
    recomputed_values = (
        pd.to_numeric(checked.zori_recomputed, errors="coerce").astype(float).to_numpy()
    )
    checked["zori_difference"] = panel_values - recomputed_values
    checked["zori_match_at_1e-8"] = np.isclose(
        panel_values,
        recomputed_values,
        rtol=0,
        atol=1e-8,
        equal_nan=True,
    )
    checked.to_csv(output_dir / "denver_houston_buffalo_zori_reconciliation.csv", index=False)
    return checked


def build_pairs(
    panel: pd.DataFrame,
    ledger: pd.DataFrame,
    rolled: pd.DataFrame,
    benchmark_panel: pd.DataFrame,
    roster: pd.DataFrame,
):
    """Create four lag-specific samples with exact rent and PIT endpoints."""
    eligible = panel.loc[
        panel[PIT_OBSERVED], ["msa_id", "anchor_id", "msa_name", "year", PIT]
    ].copy()
    outcomes = RENT.analysis_series(eligible, PIT, log1p=True, changes=True)
    outcomes = outcomes.rename(
        columns={
            "year": "outcome_year",
            "value": "pit_value",
            "current_raw": "pit_current_raw",
            "previous_raw": "pit_previous_raw",
            "previous_year": "previous_pit_year",
        }
    )
    outcomes["msa_id"] = outcomes.msa_id.astype(str)
    area_labels = panel[["msa_id", "anchor_id", "msa_name"]].drop_duplicates()
    outcomes = outcomes.merge(area_labels, on="msa_id", how="left", validate="many_to_one")
    count_ledger = ledger.rename(
        columns={
            "area_id": "msa_id",
            "first_year": "previous_pit_year",
            "last_year": "outcome_year",
        }
    )
    outcomes = outcomes.merge(
        count_ledger,
        on=["msa_id", "previous_pit_year", "outcome_year"],
        how="left",
        validate="one_to_one",
    )
    outcomes["pit_pair_eligible"] = outcomes.pit_disposition.eq(
        "accepted"
    ) & outcomes.pit_complete.fillna(False).astype(bool)
    augmented_rents = rolled.rename(columns={"year": "rent_calendar_year", "zori_coc": "rent"})
    augmented_rents["aligned_rent_year"] = augmented_rents.rent_calendar_year + 1
    augmented_rents = augmented_rents.loc[augmented_rents.aligned_rent_year.isin(YEARS)].copy()
    rent_frame = augmented_rents.loc[
        augmented_rents.rent.notna() & augmented_rents.rent.gt(0),
        ["msa_id", "aligned_rent_year", "rent"],
    ].rename(columns={"aligned_rent_year": "year"})
    rent_changes = RENT.analysis_series(rent_frame, "rent", log1p=False, changes=True)
    rent_changes = rent_changes.rename(
        columns={
            "year": "aligned_rent_year",
            "value": "rent_value",
            "current_raw": "rent_current_raw",
            "previous_raw": "rent_previous_raw",
            "previous_year": "previous_aligned_rent_year",
        }
    )
    support = augmented_rents[
        [
            "msa_id",
            "aligned_rent_year",
            "coverage_ratio",
            "county_count",
            "membership_county_count",
            "missing_counties",
            "fixed_support_count",
            "composition_complete",
        ]
    ]
    prior_support = support.rename(
        columns={
            "aligned_rent_year": "previous_aligned_rent_year",
            "coverage_ratio": "previous_coverage_ratio",
            "county_count": "previous_county_count",
            "membership_county_count": "previous_membership_county_count",
            "missing_counties": "previous_missing_counties",
            "fixed_support_count": "previous_fixed_support_count",
            "composition_complete": "previous_composition_complete",
        }
    )
    rent_changes = rent_changes.merge(
        support, on=["msa_id", "aligned_rent_year"], how="left", validate="one_to_one"
    )
    rent_changes = rent_changes.merge(
        prior_support,
        on=["msa_id", "previous_aligned_rent_year"],
        how="left",
        validate="one_to_one",
    )
    rent_changes["rent_support_complete"] = rent_changes.composition_complete.fillna(
        False
    ) & rent_changes.previous_composition_complete.fillna(False)
    aug_parts = []
    for lag in RENT.LAGS:
        rent_lag = rent_changes.copy()
        rent_lag["outcome_year"] = rent_lag.aligned_rent_year + lag
        matched = rent_lag.merge(
            outcomes, on=["msa_id", "outcome_year"], how="inner", validate="one_to_one"
        )
        matched = matched.loc[matched.pit_pair_eligible & matched.rent_support_complete].copy()
        if not (
            matched.pit_disposition.eq("accepted") & matched.pit_complete.fillna(False).astype(bool)
        ).all():
            raise AssertionError("An unresolved PIT pair reached the augmented rent estimator.")
        matched["lag"] = lag
        matched["sample"] = "augmented_all"
        aug_parts.append(matched)
    augmented_pairs = pd.concat(aug_parts, ignore_index=True)
    augmented_pairs["anchor_id"] = augmented_pairs.anchor_id.astype(str)
    augmented_pairs = augmented_pairs.loc[~augmented_pairs.anchor_id.isin(HOLDOUTS)].copy()
    bench = benchmark_panel.copy()
    bench["msa_id"] = bench.msa_id.astype(str)
    bench = bench.loc[bench.year.isin(YEARS) & ~bench.msa_id.isin(HOLDOUTS)].copy()
    bench_outcomes = RENT.observed_outcome_rows(bench, PIT)
    bench_rent = bench.loc[bench.zori_available.fillna(False)].copy()
    bench_rent_changes = RENT.analysis_series(bench_rent, "zori", log1p=False, changes=True)
    bench_pit_changes = RENT.analysis_series(bench_outcomes, PIT, log1p=True, changes=True)
    bench_parts = []
    for lag in RENT.LAGS:
        matched = RENT.paired_series(bench_rent_changes, bench_pit_changes, lag)
        matched["anchor_id"] = matched.msa_id
        matched["lag"] = lag
        matched["sample"] = "benchmark_full"
        bench_parts.append(matched)
    benchmark_pairs = pd.concat(bench_parts, ignore_index=True)
    key_columns = [
        "anchor_id",
        "previous_aligned_rent_year",
        "aligned_rent_year",
        "previous_pit_year",
        "outcome_year",
        "lag",
    ]
    aug_keys = set(augmented_pairs[key_columns].itertuples(index=False, name=None))
    bench_keys = set(benchmark_pairs[key_columns].itertuples(index=False, name=None))
    benchmark_pairs["key_common"] = [
        key in aug_keys
        for key in zip(*(benchmark_pairs[column] for column in key_columns), strict=True)
    ]
    augmented_pairs["key_common"] = [
        key in bench_keys
        for key in zip(*(augmented_pairs[column] for column in key_columns), strict=True)
    ]
    benchmark_common = benchmark_pairs.loc[benchmark_pairs.key_common].copy()
    benchmark_common["sample"] = "benchmark_common"
    augmented_common = augmented_pairs.loc[augmented_pairs.key_common].copy()
    augmented_common["sample"] = "augmented_common"
    common_left = set(benchmark_common[key_columns].itertuples(index=False, name=None))
    common_right = set(augmented_common[key_columns].itertuples(index=False, name=None))
    if common_left != common_right:
        raise AssertionError(
            "Benchmark and augmented common samples have different exact endpoint keys."
        )
    augmented_pairs["sample"] = "augmented_all"
    pairs = pd.concat(
        [benchmark_pairs, benchmark_common, augmented_common, augmented_pairs],
        ignore_index=True,
        sort=False,
    )
    return pairs, outcomes, augmented_pairs


def estimate_samples(pairs: pd.DataFrame, universe: dict[str, tuple[str, ...]], replicates: int):
    rows = []
    for sample in ("benchmark_full", "benchmark_common", "augmented_common", "augmented_all"):
        subset = pairs.loc[pairs["sample"].eq(sample)].copy()
        if subset.empty:
            continue
        for lag in RENT.LAGS:
            frame = subset.loc[subset.lag.eq(lag)].copy()
            if frame.empty:
                continue
            estimate = HELPER.estimator(
                frame,
                "rent_value",
                "pit_value",
                fixed_effects=True,
                rng=np.random.default_rng(SEED + lag + 3),
                universe_sites=universe[sample],
                bootstrap_replicates=replicates,
            )
            estimate.update(
                {
                    "sample": sample,
                    "analysis": "annual_changes_fe",
                    "period": "full",
                    "lag": lag,
                    "primary": lag == 0,
                    "outcome_year_min": int(frame.outcome_year.min()),
                    "outcome_year_max": int(frame.outcome_year.max()),
                }
            )
            rows.append(estimate)
    return pd.DataFrame(rows)


def run(args: argparse.Namespace):
    prepare_output(args.output_dir)
    panel, ledger, roster, crosswalk, inputs = read_augmented_inputs(
        args.input_dir, args.roster_dir
    )
    augmented, pair_ledger = augmented_pit_panel(panel, ledger, roster)
    monthly = pd.read_parquet(ZORI_PATH)
    population = pd.read_parquet(POPULATION_PATH)
    control_support_path = args.control_support
    control_support = pd.read_parquet(control_support_path)
    raw_hash = sha256(ZORI_RAW_PATH)
    if monthly.raw_sha256.drop_duplicates().tolist() != [raw_hash]:
        raise ValueError("Cached county ZORI raw hash does not match the pinned raw CSV.")
    if "zori" not in augmented or "zori_coverage_ratio" not in augmented:
        raise ValueError("Pinned standardized panel must contain ZORI and coverage fields.")
    if "calendar_year" not in augmented:
        raise ValueError("Pinned standardized panel must retain the ZORI calendar year.")
    zori_columns = [
        "msa_id",
        "calendar_year",
        "zori",
        "zori_coverage_ratio",
        "support_county_count",
        "complete_county_count",
        "missing_counties_zori",
        "complete_month_count",
    ]
    rolled = augmented.loc[augmented.calendar_year.between(2015, 2023), zori_columns].copy()
    rolled = rolled.rename(columns={"zori": "zori_coc", "calendar_year": "year"})
    rolled["composition_complete"] = (
        rolled.complete_month_count.eq(12)
        & rolled.complete_county_count.eq(rolled.support_county_count)
        & rolled.missing_counties_zori.fillna("").eq("")
    )
    rolled["coverage_ratio"] = rolled.zori_coverage_ratio
    rolled["county_count"] = rolled.support_county_count
    rolled["membership_county_count"] = rolled.support_county_count
    rolled["missing_counties"] = rolled.missing_counties_zori
    rolled["fixed_support_count"] = rolled.support_county_count
    benchmark_path = args.benchmark_dir / "site_year_panel.parquet"
    benchmark_results_path = args.benchmark_dir / "longitudinal_results.csv"
    benchmark = pd.read_parquet(benchmark_path)
    inputs.update(
        {
            str(path): sha256(path)
            for path in (
                ZORI_PATH,
                ZORI_RAW_PATH,
                POPULATION_PATH,
                control_support_path,
                benchmark_path,
                benchmark_results_path,
                RENT_SCRIPT,
                ROOT / "hhplab/sources/zori/zori_metro.py",
            )
        }
    )
    inputs[str(ROOT / "hhplab/sources/augmented_msa_controls.py")] = sha256(
        ROOT / "hhplab/sources/augmented_msa_controls.py"
    )
    reconciliation = reconcile_zori(monthly, population, control_support, panel, args.output_dir)
    pairs, outcomes, aug = build_pairs(augmented, pair_ledger, rolled, benchmark, roster)
    pairs.to_csv(args.output_dir / "paired_observations.csv", index=False)
    rolled.to_csv(args.output_dir / "standardized_augmented_zori.csv", index=False)
    augmented.to_csv(args.output_dir / "augmented_pit_panel.csv", index=False)
    pair_ledger.to_csv(args.output_dir / "pit_pair_ledger.csv", index=False)
    no_ledger_areas = sorted(
        augmented.loc[augmented.pit_status.eq("no_selected_memberships"), "msa_id"].unique()
    )
    roster.loc[
        roster.area_id.isin(no_ledger_areas), ["area_id", "anchor_cbsa", "area_name"]
    ].assign(count_ledger_status="no_pair_ledger_membership").to_csv(
        args.output_dir / "no_ledger_membership_anchors.csv", index=False
    )
    counts = pairs.groupby(["sample", "lag", "aligned_rent_year"], as_index=False).agg(
        n_pairs=("msa_id", "size"),
        n_sites=("msa_id", "nunique"),
    )
    counts.to_csv(args.output_dir / "coverage_matrix.csv", index=False)
    held = ledger.loc[
        ~ledger.pit_disposition.eq("accepted") | ~ledger.pit_complete.fillna(False)
    ].copy()
    held_summary = held.groupby(["pit_disposition", "reason"], dropna=False, as_index=False).agg(
        held_pairs=("area_id", "size"),
        held_areas=("area_id", "nunique"),
    )
    held.to_csv(args.output_dir / "held_pit_pairs.csv", index=False)
    held_summary.to_csv(args.output_dir / "held_pit_pair_summary.csv", index=False)
    universes = {
        "benchmark_full": tuple(
            sorted(pairs.loc[pairs["sample"].eq("benchmark_full"), "msa_id"].unique())
        ),
        "benchmark_common": tuple(
            sorted(pairs.loc[pairs["sample"].eq("benchmark_common"), "msa_id"].unique())
        ),
        "augmented_common": tuple(
            sorted(pairs.loc[pairs["sample"].eq("augmented_common"), "msa_id"].unique())
        ),
        "augmented_all": tuple(
            sorted(pairs.loc[pairs["sample"].eq("augmented_all"), "msa_id"].unique())
        ),
    }
    estimates = estimate_samples(pairs, universes, args.bootstrap_replicates)
    baseline_results = pd.read_csv(benchmark_results_path)
    baseline_row = baseline_results.loc[
        baseline_results.analysis.eq("annual_changes_fe")
        & baseline_results.period.eq("full")
        & baseline_results.lag.eq(0)
        & baseline_results["sample"].eq("zori_available")
    ].iloc[0]
    replay_results, _ = RENT.run_checks(
        benchmark,
        replicates=BOOTSTRAPS,
        rent_measure="zori",
        available_column="zori_available",
        outcome_measure=PIT,
    )
    replay_row = replay_results.loc[
        replay_results.analysis.eq("annual_changes_fe")
        & replay_results.period.eq("full")
        & replay_results.lag.eq(0)
    ].iloc[0]
    benchmark_primary = estimates["sample"].eq("benchmark_full") & estimates.lag.eq(0)
    for column in [
        "n_pairs",
        "n_sites",
        "bootstrap_universe_sites",
        "bootstrap_draw_sites",
        "n_outcome_years",
        "pearson_r",
        "point_estimate_defined",
        "site_bootstrap_low",
        "site_bootstrap_high",
        "bootstrap_interval_defined",
        "bootstrap_minimum_valid_replicates",
        "bootstrap_replicates_requested",
        "bootstrap_replicates_defined",
        "bootstrap_replicates_degenerate",
        "bootstrap_projection_failures",
        "bootstrap_validation_failures",
        "bootstrap_frequency_matches_duplicated_sample",
        "leave_one_site_out_min",
        "leave_one_site_out_max",
        "leave_one_site_out_defined",
    ]:
        estimates.loc[benchmark_primary, column] = replay_row[column]
    estimates.to_csv(args.output_dir / "primary_estimates.csv", index=False)
    baseline_check = {
        "baseline_run": str(args.benchmark_dir),
        "input_panel_sha256": inputs[str(benchmark_path)],
        "baseline_results_sha256": inputs[str(benchmark_results_path)],
        "reproduced_n_pairs": int(replay_row.n_pairs),
        "pinned_n_pairs": int(baseline_row.n_pairs),
        "reproduced_pearson_r": float(replay_row.pearson_r),
        "pinned_pearson_r": float(baseline_row.pearson_r),
        "reproduced_ci": [
            float(replay_row.site_bootstrap_low),
            float(replay_row.site_bootstrap_high),
        ],
        "pinned_ci": [
            float(baseline_row.site_bootstrap_low),
            float(baseline_row.site_bootstrap_high),
        ],
        "reproduced_matches_pinned": bool(
            replay_row.n_pairs == baseline_row.n_pairs
            and np.isclose(replay_row.pearson_r, baseline_row.pearson_r, atol=1e-12, rtol=0)
            and np.isclose(
                replay_row.site_bootstrap_low, baseline_row.site_bootstrap_low, atol=1e-12, rtol=0
            )
            and np.isclose(
                replay_row.site_bootstrap_high, baseline_row.site_bootstrap_high, atol=1e-12, rtol=0
            )
        ),
    }
    if not baseline_check["reproduced_matches_pinned"]:
        raise AssertionError("Pinned benchmark lag-0 estimate was not reproduced.")
    (args.output_dir / "benchmark_reproduction.json").write_text(
        json.dumps(baseline_check, indent=2, allow_nan=False) + "\n"
    )
    holdouts = roster.loc[
        roster.anchor_cbsa.astype(str).isin(HOLDOUTS), ["area_id", "anchor_cbsa", "area_name"]
    ].copy()
    holdouts["hold_reason"] = holdouts.anchor_cbsa.astype(str).map(HOLDOUTS)
    holdouts.to_csv(args.output_dir / "rent_workflow_holdouts.csv", index=False)
    for path, digest in inputs.items():
        if sha256(path) != digest:
            raise AssertionError(f"Pinned input changed during pilot: {path}")
    manifest = {
        "status": "complete",
        "input_dir": str(args.input_dir),
        "inputs": inputs,
        "roster_areas": int(roster.area_id.nunique()),
        "pit_ledger_areas": int(ledger.area_id.nunique()),
        "no_ledger_membership_areas": no_ledger_areas,
        "pit_panel_rows": len(augmented),
        "zori_years": list(range(2015, 2024)),
        "aligned_pit_years": list(YEARS),
        "rent_rule": "Log changes in mean calendar-year county ZORI aligned to next PIT year",
        "zori_weights": "2020 PEP county population",
        "minimum_coverage": RENT.ZORI_MIN_COVERAGE,
        "fixed_support": (
            "Counties with at least one complete year must all contribute at each endpoint."
        ),
        "primary_estimator": (
            "Lag 0 correlation of delta-log ZORI and delta-log1p unsheltered PIT with area/year FE"
        ),
        "seed": SEED,
        "bootstrap_replicates": args.bootstrap_replicates,
        "held_pair_rows": len(held),
        "held_pair_summary": held_summary.to_dict("records"),
        "holdout_rows": len(holdouts),
        "zori_reconciliation_rows": len(reconciliation),
        "benchmark_reproduction": baseline_check,
        "benchmark_rows": len(benchmark),
        "pair_rows": len(pairs),
        "primary_estimates": estimates.to_dict("records"),
        "script_sha256": sha256(__file__),
        "artifact_sha256": {p.name: sha256(p) for p in args.output_dir.iterdir() if p.is_file()},
        "notes": [
            "The pilot estimates exploratory associations.",
            "Boston, New York, Bridgeport, Salem, York, and Sacramento are rent-study holdouts.",
            "Annual changes require adjacent calendar years and omit comparisons involving 2021.",
            "The area panel supplies ZORI. The reconciliation table traces county support.",
        ],
    }
    manifest_path = args.output_dir / "manifest.json"
    manifest_path.write_text(
        json.dumps(HELPER._json_safe(manifest), indent=2, allow_nan=False) + "\n"
    )
    if args.json:
        print(
            json.dumps(
                {
                    "status": "complete",
                    "manifest": str(manifest_path),
                    "primary_estimates": len(estimates),
                    "pairs": len(pairs),
                },
                indent=2,
            )
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=DEFAULT_PACKAGE / "recipe-inputs-release")
    parser.add_argument("--roster-dir", type=Path, default=ROSTER_DIR)
    parser.add_argument("--control-support", type=Path, default=CONTROL_SUPPORT)
    parser.add_argument("--benchmark-dir", type=Path, default=BENCHMARK_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--bootstrap-replicates", type=int, default=BOOTSTRAPS)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--non-interactive", action="store_true")
    args = parser.parse_args()
    if args.bootstrap_replicates < 199:
        parser.error("Use at least 199 bootstrap replicates; reviewed default is 1999.")
    run(args)


if __name__ == "__main__":
    main()
