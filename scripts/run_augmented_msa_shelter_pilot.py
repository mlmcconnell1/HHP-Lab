"""Reproduce the augmented-MSA shelter-capacity pilot after recipe inputs exist."""

from __future__ import annotations

import argparse
import json
import shlex
import shutil
from hashlib import sha256
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from hhplab.recipe.loader import load_recipe
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle
from hhplab.sources.augmented_msa_counts import FIRST_YEAR_COUNT_EXCLUSIONS
from hhplab.sources.augmented_msa_flags import FLAG_LEVEL_ORDER, max_flag_level
from hhplab.storage.provenance import ProvenanceBlock, write_parquet_with_provenance

OUTPUT_ROOT = Path.home() / "HHP-Output"
PACKAGE = OUTPUT_ROOT / "augmented-msa-v1-20261201"
INPUTS = PACKAGE / "recipe-inputs-release"
BENCHMARK = OUTPUT_ROOT / "shelter-capacity-subst-fd-trial-20261130"
EXCLUDED = {"31700": "Manchester-Nashua", "14860": "Bridgeport"}
NEW_ANCHORS = {"15380": "Buffalo", "19740": "Denver", "26420": "Houston"}
ACCEPTED = "accepted"
CONTROLS = ["d_population", "d_unemployment"]
PANEL_NAME = "augmented_msa_panel_v1.parquet"
LEDGER_NAME = "augmented_msa_pair_ledger_v1.parquet"
HUGE_BED_CHANGE = 1000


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


def build_augmented_pairs(panel_path: Path, ledger_path: Path) -> pd.DataFrame:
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
        columns={c: "first_" + c for c in panel.columns if c not in {"area_id", "anchor_cbsa"}}
    )
    last = panel.rename(columns={c: "last_" + c for c in panel.columns if c not in {"area_id"}})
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
    pairs["d_beds"] = pairs["last_shelter_beds"] - pairs["first_shelter_beds"]
    if {"first_all_columns_shelter_beds", "last_all_columns_shelter_beds"} <= set(pairs):
        pairs["d_all_columns_beds"] = (
            pairs["last_all_columns_shelter_beds"] - pairs["first_all_columns_shelter_beds"]
        )
    if {"sensitivity_first_shelter_beds", "sensitivity_last_shelter_beds"} <= set(pairs):
        pairs["d_sensitivity_beds"] = (
            pairs["sensitivity_last_shelter_beds"] - pairs["sensitivity_first_shelter_beds"]
        )
    pairs["d_population"] = pairs["last_population"] - pairs["first_population"]
    matched_pair = pairs["last_year"].eq(2025)
    pairs["first_unemployment_rate"] = np.where(
        matched_pair,
        pairs["first_unemployment_rate_matched_2024_25"],
        pairs["first_unemployment_rate_annual_m13"],
    )
    pairs["last_unemployment_rate"] = np.where(
        matched_pair,
        pairs["last_unemployment_rate_matched_2024_25"],
        pairs["last_unemployment_rate_annual_m13"],
    )
    pairs["unemployment_period"] = np.where(matched_pair, "matched_2024_25", "annual_M13")
    pairs["d_unemployment"] = pairs["last_unemployment_rate"] - pairs["first_unemployment_rate"]
    pairs["complete_counts"] = pairs[["d_unsheltered", "d_beds"]].notna().all(axis=1)
    pairs["complete_controls"] = pairs[CONTROLS].notna().all(axis=1)
    pairs["exclusion_reason"] = pairs["msa_id"].map(EXCLUDED).fillna("")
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


def _runner(
    frame: pd.DataFrame,
    *,
    label: str,
    out: Path,
    geo: str,
    geometry: dict,
    lagged: bool = False,
    adjust_current_beds: bool = False,
) -> dict:
    panel = frame.copy()
    panel["geo_id"] = panel[geo].astype(str)
    panel["d_beds_per_100"] = panel["d_beds"] / 100
    lagged_beds = (
        panel["lag_d_beds"] if "lag_d_beds" in panel else pd.Series(np.nan, index=panel.index)
    )
    panel["lag_d_beds_per_100"] = lagged_beds / 100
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
                                "d_unsheltered",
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
                "outcome": "d_unsheltered",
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
        private=True,
    )
    if result["statuses"]["execution_status"] != "complete":
        raise RuntimeError(f"Results V2 run {label} failed: {result}")
    verification = verify_bundle(Path(result["bundle_path"])).to_dict()
    if verification.get("integrity") != "pass" or verification.get("reproducibility") != "pass":
        raise RuntimeError(f"Bundle verification failed for {label}: {verification}")
    return {"label": label, "bundle": result["bundle_path"], "verification": verification}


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
    args = parser.parse_args()
    out = args.output_dir.resolve()
    if out.exists() and any(out.iterdir()):
        raise FileExistsError(f"Output directory must be empty: {out}")
    out.mkdir(parents=True, exist_ok=True)
    panel_path, ledger_path = args.input_dir / PANEL_NAME, args.input_dir / LEDGER_NAME
    augmented = build_augmented_pairs(panel_path, ledger_path)
    benchmark_path = args.benchmark_panel
    benchmark = pd.read_parquet(benchmark_path)
    benchmark["msa_id"] = benchmark["msa_id"].astype(str)
    benchmark["exclusion_reason"] = benchmark.msa_id.map(EXCLUDED).fillna("")
    benchmark["eligible"] = benchmark.exclusion_reason.eq("")
    benchmark["analysis_flags"] = benchmark.apply(
        lambda r: _flags(
            r.get("count_method_change"),
            r.get("pit_classification_note"),
            r.get("bed_count_sensitivity"),
        ),
        axis=1,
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
    aug_triplets, bench_triplets = (
        build_triplets(augmented, "area_id"),
        build_triplets(benchmark, "msa_id"),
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
        data.to_csv(out / f"{name}.csv", index=False)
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
            "augmented-no-huge-bed-change",
            augmented.loc[augmented.eligible & augmented.d_beds.abs().le(HUGE_BED_CHANGE)],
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
            "benchmark-no-huge-bed-change",
            benchmark.loc[benchmark.eligible & benchmark.d_beds.abs().le(HUGE_BED_CHANGE)],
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
            "augmented-no-new-areas",
            augmented.loc[
                augmented.eligible & ~augmented.anchor_cbsa.astype(str).isin(NEW_ANCHORS)
            ],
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
            "augmented-lag-no-huge-bed-change",
            aug_triplets.loc[
                aug_triplets.d_beds.abs().le(HUGE_BED_CHANGE)
                & aug_triplets.d_beds_prior.abs().le(HUGE_BED_CHANGE)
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
            "benchmark-lag-no-huge-bed-change",
            bench_triplets.loc[
                bench_triplets.d_beds.abs().le(HUGE_BED_CHANGE)
                & bench_triplets.d_beds_prior.abs().le(HUGE_BED_CHANGE)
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
            "augmented-lag-no-new-areas",
            aug_triplets.loc[~aug_triplets.anchor_cbsa.astype(str).isin(NEW_ANCHORS)],
            "area_id",
            geometry_aug,
            True,
        ),
    ):
        outputs.append(
            _runner(data, label=label, out=out, geo=geo, geometry=geometry, lagged=lagged)
        )
    outputs.append(
        _runner(
            aug_triplets,
            label="augmented-lag-adjust-current-beds",
            out=out,
            geo="area_id",
            geometry=geometry_aug,
            lagged=True,
            adjust_current_beds=True,
        )
    )
    for exposure, label in (
        ("d_all_columns_beds", "augmented-all-columns"),
        ("d_sensitivity_beds", "augmented-matched-category-sensitivity"),
    ):
        if exposure not in augmented:
            continue
        robust_pairs = augmented.loc[augmented.eligible & augmented[exposure].notna()].copy()
        robust_pairs["d_beds"] = robust_pairs[exposure]
        outputs.append(
            _runner(
                robust_pairs,
                label=label,
                out=out,
                geo="area_id",
                geometry=geometry_aug,
            )
        )
        lag_exposure = f"lag_{exposure}"
        if lag_exposure not in aug_triplets:
            continue
        robust_triplets = aug_triplets.loc[
            aug_triplets[exposure].notna() & aug_triplets[lag_exposure].notna()
        ].copy()
        robust_triplets["d_beds"] = robust_triplets[exposure]
        robust_triplets["lag_d_beds"] = robust_triplets[lag_exposure]
        outputs.append(
            _runner(
                robust_triplets,
                label=f"{label}-lag",
                out=out,
                geo="area_id",
                geometry=geometry_aug,
                lagged=True,
            )
        )
    benchmark["disposition"] = np.where(
        benchmark.exclusion_reason.eq(""), "accepted", "excluded_by_shelter_design"
    )
    benchmark["hold_or_missing_reason"] = benchmark.exclusion_reason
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
    for record in outputs:
        bundle = Path(record["bundle"])
        coefficient = pd.read_csv(bundle / "tables/coefficients.csv")
        fit = pd.read_csv(bundle / "tables/fit.csv")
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
            }
        )
    pd.DataFrame(estimates).to_csv(out / "coefficient_comparison.csv", index=False)
    source = out / "source"
    source.mkdir()
    for name, path in (
        (PANEL_NAME, args.input_dir / PANEL_NAME),
        (LEDGER_NAME, args.input_dir / LEDGER_NAME),
        ("benchmark_pairs.parquet", benchmark_path),
        ("benchmark_accepted_pairs.csv", args.benchmark_accepted),
    ):
        shutil.copyfile(path, source / name)
    rendered_rows = []
    for row in estimates:
        rendered_rows.append(
            f"| {row['sample']} | {row['n']} | {row['n_clusters']} | {row['estimate']:.2f} | "
            f"[{row['ci_lo']:.2f}, {row['ci_hi']:.2f}] |"
        )
    new_pairs = augmented.loc[
        augmented.eligible & augmented.anchor_cbsa.astype(str).isin(NEW_ANCHORS)
    ]
    new_pair_text = ", ".join(
        f"{NEW_ANCHORS[str(row.anchor_cbsa)]} {int(row.first_year)}–{int(row.last_year)}"
        for row in new_pairs.sort_values(["anchor_cbsa", "first_year"]).itertuples()
    )
    without_controls = augmented.loc[
        augmented.disposition.eq(ACCEPTED) & ~augmented.complete_controls
    ]
    n_benchmark = int(benchmark.eligible.sum())
    new_triplet_count = int(aug_triplets.msa_id.isin(NEW_ANCHORS).sum())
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
    readme = [
        "# Augmented MSA shelter-capacity pilot",
        "",
        "The `subst_fd` model estimates the association between the change in unsheltered PIT "
        "counts and the change in year-round shelter beds, per 100 beds. It adjusts for changes "
        "in population and unemployment, includes outcome-year fixed effects, and clusters "
        "standard errors by geography. The lag model uses the previous pair’s bed change "
        "with the current pair’s outcome and controls. Lag rows require two eligible "
        "adjacent pairs.",
        "",
        "The 2024–25 pair uses January–September and November–December in both years. "
        "Earlier pairs use the full annual unemployment averages. Manchester–Nashua (31700) "
        "and Bridgeport (14860) remain outside the shelter study sample.",
        "",
        "## Estimates",
        "",
        "Coefficients show the change in the unsheltered count per 100 additional beds. "
        "Intervals are 95% clustered Wald intervals. `N` is the sample size and `Areas` is the "
        "number of geography clusters.",
        "",
        "| Sample | N | Areas | Estimate | 95% CI |",
        "| --- | ---: | ---: | ---: | ---: |",
        *rendered_rows,
        "",
        "The [full comparison](coefficient_comparison.csv) includes standard errors, p-values, "
        "and cluster counts. All Results V2 bundles passed integrity and replay checks.",
        "",
        "## Coverage and composition",
        "",
        f"The augmented ledger has {int(augmented.disposition.eq('accepted').sum())} accepted, "
        f"{int(augmented.disposition.eq('held').sum())} held, and "
        f"{int(augmented.disposition.eq('unavailable').sum())} unavailable pairs. "
        f"{len(without_controls)} accepted pairs have incomplete controls. "
        f"The benchmark has {n_benchmark} eligible pairs, including {len(common)} eligible "
        f"in both samples. {north_port_note}".rstrip(),
        "",
        f"The new areas contribute {len(new_pairs)} pairs and {new_triplet_count} lag triplets. "
        f"The eligible pairs are {new_pair_text}. The model comparisons include fits "
        "that omit Denver and fits that omit all three new areas.",
        "",
        "The [coverage matrix](cohort_year_coverage.csv) summarizes pair counts. "
        "The [augmented pair ledger](pair_coverage_reasons.csv) and "
        "[benchmark ledger](benchmark_pair_coverage_reasons.csv) record the reason for each hold "
        "or exclusion. The pair and triplet tables carry the associated flags.",
        "",
        "## Sensitivity and reproduction",
        "",
        "Unflagged fits retain the historical definition: they omit any pair with a flag. "
        "No-caution fits omit pairs or triplets whose strongest flag is caution or material; "
        "no-material fits omit only pairs or triplets whose strongest flag is material. "
        "The large-change fits omit observations when a bed change exceeds "
        f"{HUGE_BED_CHANGE:,} beds in absolute value.",
        "",
        "Run this command from the repository root to rebuild from the bundled inputs.",
        "",
        "```bash",
        ".venv/bin/python scripts/run_augmented_msa_shelter_pilot.py \\",
        f"  --input-dir {shlex.quote(str(source))} \\",
        f"  --benchmark-panel {shlex.quote(str(source / 'benchmark_pairs.parquet'))} \\",
        f"  --benchmark-accepted {shlex.quote(str(source / 'benchmark_accepted_pairs.csv'))} \\",
        f"  --output-dir {shlex.quote(str(out) + '-replay')}",
        "```",
        "",
        "The [run manifest](run_manifest.json) records the SHA-256 fingerprints and the "
        "verification outcome for each fit.",
    ]
    (out / "README.md").write_text("\n".join(readme) + "\n")
    (out / "run_manifest.json").write_text(
        json.dumps(
            {
                "panel_sha256": _hash(panel_path),
                "pair_ledger_sha256": _hash(ledger_path),
                "benchmark_panel_sha256": _hash(benchmark_path),
                "common_pair_count": len(common),
                "common_triplet_count": len(common_triplets),
                "explicit_exclusions": EXCLUDED,
                "sensitivity_threshold_abs_beds": HUGE_BED_CHANGE,
                "results": outputs,
            },
            indent=2,
        )
        + "\n"
    )
    print(
        json.dumps(
            {
                "status": "complete",
                "output_dir": str(out),
                "common_pairs": len(common),
                "common_triplets": len(common_triplets),
            }
        )
    )


if __name__ == "__main__":
    main()
