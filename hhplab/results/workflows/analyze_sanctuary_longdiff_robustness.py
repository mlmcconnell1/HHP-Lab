"""Track state-clustered and leave-California-out sanctuary long-difference checks."""

from __future__ import annotations

import glob
import json
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
import statsmodels.api as sm

from hhplab.results.workflows._paths import DATA_ROOT, OUTPUTS_ROOT, write_result_parquet
from hhplab.results.workflows.build_household_size_composition_panel import load_pooled_base_panel

MSA_PANEL_INPUT = (
    OUTPUTS_ROOT
    / "msa_rank51_150_longitudinal_2015_2025_source_top150"
    / "panel__msa__Y2015-2025@Mcensusmsa2023.parquet"
)
HIC_ROLLUP_GLOB = str(
    OUTPUTS_ROOT / "overdose_lag/hic_by_category/panel__msa-rollup-hic__*.parquet"
)
SANCTUARY_INPUT = (
    DATA_ROOT / "curated/sanctuary/sanctuary_msa_panel__D20250805xMcensus_msa_2023.parquet"
)
OUT = OUTPUTS_ROOT / "sanctuary_longdiff_robustness"
RESULTS_PARQUET = OUT / "sanctuary_longdiff_robustness_regressions.parquet"
SUMMARY_JSON = OUT / "sanctuary_longdiff_robustness_summary.json"


@dataclass(frozen=True)
class OutcomeSpec:
    name: str
    column: str
    source: str


OUTCOMES = (
    OutcomeSpec("unsheltered_growth", "d_log_unshelt_rate_15_25", "homelessness"),
    OutcomeSpec("sheltered_growth", "d_log_shelt_rate_15_25", "homelessness"),
    OutcomeSpec("beds_growth", "d_log_beds_15_25", "beds"),
)
SPECIFICATIONS = ("hc1", "state_clustered", "exclude_california_hc1")
LONGDIFF_YEARS = (2015, 2025)


def _safe_log(values: pd.Series) -> pd.Series:
    numeric = pd.to_numeric(values, errors="coerce").astype("float64")
    return pd.Series(np.log(numeric.where(numeric > 0)), index=values.index)


def build_longdiff_inputs() -> tuple[pd.DataFrame, pd.DataFrame, list[str]]:
    """Build the two report long-difference inputs from reproducible artifacts."""
    base = load_pooled_base_panel()
    base = base.loc[
        base["cohort"].eq("top50") & base["year"].isin(LONGDIFF_YEARS)
    ].copy()
    sanctuary = load_required(
        SANCTUARY_INPUT,
        "Run `uv run hhplab generate sanctuary-msa-panel --json` first.",
    )[["msa_id", "doj_sanctuary_msa"]].rename(columns={"doj_sanctuary_msa": "sanctuary"})
    sanctuary["msa_id"] = sanctuary["msa_id"].astype("string").str.zfill(5)

    base["log_shelt_rate"] = _safe_log(base["pit_sheltered"] / base["population"] * 1000)
    wide = base.pivot(index=["msa_id", "msa_name"], columns="year")
    homelessness = pd.DataFrame(
        {
            "d_log_unshelt_rate_15_25": wide["log_unshelt_rate"][2025]
            - wide["log_unshelt_rate"][2015],
            "d_log_shelt_rate_15_25": wide["log_shelt_rate"][2025]
            - wide["log_shelt_rate"][2015],
        }
    ).reset_index().merge(sanctuary, on="msa_id", how="left", validate="one_to_one")

    hic_files = sorted(glob.glob(HIC_ROLLUP_GLOB))
    if not hic_files:
        raise FileNotFoundError(
            f"No HIC MSA rollups matched {HIC_ROLLUP_GLOB}. Build the 2015 and 2025 "
            "`hhplab aggregate coc-measure` artifacts first."
        )
    hic = pd.concat([pd.read_parquet(path) for path in hic_files], ignore_index=True)
    hic = hic.loc[hic["year"].isin(LONGDIFF_YEARS), ["msa_id", "year", "hic_total_beds"]]
    hic["msa_id"] = hic["msa_id"].astype("string").str.zfill(5)
    if hic.duplicated(["msa_id", "year"]).any():
        raise ValueError(
            "Overlapping HIC rollups for the same MSA and year. "
            "Use a fresh output root with one rollup per year."
        )
    bed_levels = base[["msa_id", "msa_name", "year", "population"]].merge(
        hic, on=["msa_id", "year"], how="left", validate="one_to_one"
    )
    bed_levels["log_beds_rate"] = _safe_log(
        bed_levels["hic_total_beds"] / bed_levels["population"] * 1000
    )
    bed_wide = bed_levels.pivot(index=["msa_id", "msa_name"], columns="year")
    beds = pd.DataFrame(
        {"d_log_beds_15_25": bed_wide["log_beds_rate"][2025] - bed_wide["log_beds_rate"][2015]}
    ).reset_index().merge(sanctuary, on="msa_id", how="left", validate="one_to_one")
    return homelessness, beds, [*hic_files, str(SANCTUARY_INPUT), str(MSA_PANEL_INPUT)]


def primary_state(msa_name: str) -> str:
    return msa_name.rsplit(",", 1)[-1].strip().split("-")[0]


def add_primary_state(frame: pd.DataFrame, msa_panel: pd.DataFrame) -> pd.DataFrame:
    required = {"msa_id", "msa_name"}
    missing = sorted(required - set(msa_panel.columns))
    if missing:
        raise ValueError(f"MSA reference panel is missing columns {missing}.")
    names = msa_panel[["msa_id", "msa_name"]].drop_duplicates()
    if names["msa_id"].duplicated().any():
        raise ValueError("MSA reference panel maps an msa_id to multiple names.")
    names["primary_state"] = names["msa_name"].map(primary_state)
    merged = frame.merge(
        names[["msa_id", "primary_state"]], on="msa_id", how="left", validate="many_to_one"
    )
    if merged["primary_state"].isna().any():
        missing_ids = sorted(merged.loc[merged["primary_state"].isna(), "msa_id"].unique())
        raise ValueError(f"MSA state mapping is missing msa_id values {missing_ids}.")
    return merged


def fit_outcome(frame: pd.DataFrame, outcome: OutcomeSpec) -> pd.DataFrame:
    required = [outcome.column, "sanctuary", "primary_state"]
    missing = sorted(set(required) - set(frame.columns))
    if missing:
        raise ValueError(f"Outcome '{outcome.name}' requires columns {missing}.")
    base = frame.dropna(subset=required).copy()
    rows: list[dict[str, object]] = []
    for specification in SPECIFICATIONS:
        sample = (
            base.loc[base["primary_state"] != "CA"].copy()
            if specification == "exclude_california_hc1"
            else base
        )
        design = sm.add_constant(sample[["sanctuary"]].astype("float64"), has_constant="add")
        kwargs = (
            {"cov_type": "cluster", "cov_kwds": {"groups": sample["primary_state"]}}
            if specification == "state_clustered"
            else {"cov_type": "HC1"}
        )
        result = sm.OLS(sample[outcome.column].astype("float64"), design).fit(**kwargs)
        rows.append(
            {
                "outcome": outcome.name,
                "outcome_column": outcome.column,
                "specification": specification,
                "estimate": float(result.params["sanctuary"]),
                "std_error": float(result.bse["sanctuary"]),
                "t_stat": float(result.tvalues["sanctuary"]),
                "p_value": float(result.pvalues["sanctuary"]),
                "nobs": int(result.nobs),
                "state_count": int(sample["primary_state"].nunique()),
                "sanctuary_msa_count": int(sample["sanctuary"].sum()),
                "std_error_type": "clustered:primary_state"
                if specification == "state_clustered"
                else "HC1",
                "california_excluded": specification == "exclude_california_hc1",
            }
        )
    return pd.DataFrame(rows)


def load_required(path: Path, remediation: str) -> pd.DataFrame:
    if not path.exists():
        raise FileNotFoundError(
            f"Required sanctuary robustness input not found: {path}. {remediation}"
        )
    return pd.read_parquet(path)


def run() -> dict[str, object]:
    homelessness, beds, source_artifacts = build_longdiff_inputs()
    msa_panel = load_required(
        MSA_PANEL_INPUT,
        "Run `uv run hhplab build recipe --recipe "
        "recipes/msa-rank51-150-longitudinal-2015-2025.yaml --json` first.",
    )
    frames = {
        "homelessness": add_primary_state(homelessness, msa_panel),
        "beds": add_primary_state(beds, msa_panel),
    }
    results = pd.concat(
        [fit_outcome(frames[outcome.source], outcome) for outcome in OUTCOMES],
        ignore_index=True,
    )
    OUT.mkdir(parents=True, exist_ok=True)
    write_result_parquet(
        results,
        RESULTS_PARQUET,
        index=False,
        extra={
            "source_artifacts": source_artifacts
        },
    )
    summary = {
        "regression_rows": int(len(results)),
        "results": json.loads(results.to_json(orient="records")),
    }
    SUMMARY_JSON.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return {
        "summary": summary,
        "outputs": {"regressions_parquet": str(RESULTS_PARQUET), "summary_json": str(SUMMARY_JSON)},
    }


def main() -> None:
    print(json.dumps(run(), indent=2))


if __name__ == "__main__":
    main()
