"""Opt-in checks for the extended 2010-2025 historical composition window.

Set ``HHPLAB_HISTORICAL_WINDOW_DIR`` to the retained sensitivity output and
``HHPLAB_HISTORICAL_VINTAGE_DIR`` to its candidate vintage evidence directory
to compare the seven composition channels and BPS lead sample. The check is
opt-in because both evidence trees are private local artifacts.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pandas as pd
import pytest

from hhplab.results.workflows.build_employment_labor_force_composition_panel import (
    FD_EMPLOYMENT_COLUMNS,
)
from hhplab.results.workflows.build_supply_iv_panel import SANCTUARY_PANEL

WINDOW_DIR_ENV = "HHPLAB_HISTORICAL_WINDOW_DIR"
VINTAGE_DIR_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
COMPOSITION_DIR = "composition_rent_population"
CHANNELS = (
    "renter_household_share",
    "household_size",
    "recent_mover_income",
    "local_income",
    "employment_labor_force",
    "income_inequality",
    "housing_cost_burden",
)
CHANNEL_RAW_FIELDS = {
    "renter_household_share": (
        "acs_total_population",
        "total_households",
        "owner_households",
        "renter_households",
        "renter_households_per_acs_person",
        "renter_households_per_panel_person",
        "renter_household_share",
        "owner_household_share",
        "renter_to_owner_household_ratio",
        "total_households_per_panel_person",
    ),
    "household_size": (
        "average_household_size_total",
        "average_household_size_owner_occupied",
        "average_household_size_renter_occupied",
    ),
    "recent_mover_income": (
        "median_income_mobility_total",
        "median_income_same_house_1_year_ago",
        "median_income_moved_within_county",
        "median_income_moved_diff_county_same_state",
        "median_income_moved_diff_state",
        "median_income_moved_from_abroad",
        "moved_within_county_income_ratio_total",
        "moved_diff_county_same_state_income_ratio_total",
        "moved_diff_state_income_ratio_total",
        "moved_from_abroad_income_ratio_total",
        "moved_within_county_income_ratio_same_house",
        "moved_diff_county_same_state_income_ratio_same_house",
        "moved_diff_state_income_ratio_same_house",
        "moved_from_abroad_income_ratio_same_house",
    ),
    "local_income": (
        "median_household_income_by_tenure_total",
        "median_household_income_renter_occupied",
    ),
    "employment_labor_force": (
        "labor_force_participation_rate",
        "employment_to_population_16_plus",
        "unemployment_rate_acs1",
        "log_civilian_labor_force_per_panel_person",
        "log_employed_count_per_panel_person",
    ),
    "income_inequality": ("gini_index",),
    "housing_cost_burden": (
        "acs5_rent_burden_30_plus",
        "acs5_rent_burden_40_plus",
        "acs5_rent_burden_50_plus",
        "acs5_owner_cost_burden_30_plus",
        "acs5_owner_cost_burden_50_plus",
        "acs5_rent_to_income",
        "acs1_rent_burden_40_plus",
        "acs1_rent_burden_50_plus",
        "acs1_rent_to_income",
    ),
}
LEVELS_NAME = "{channel}_composition_levels.parquet"
FD_NAME = "{channel}_composition_fd.parquet"
KEYS = ["msa_id", "year"]
OLD_YEAR_MIN = 2015
OLD_YEAR_MAX = 2025
EARLY_YEAR_MIN = 2010
EARLY_YEAR_MAX = 2014
EXCLUDED_YEAR = 2021
EXPECTED_OLD_LEVEL_ROWS = 1500
EXPECTED_NEW_LEVEL_ROWS = 1750
EXPECTED_OLD_FD_ROWS = 1200
EXPECTED_NEW_FD_ROWS = 1450
EXPECTED_EARLY_ROWS = 250
EXPECTED_EARLY_MSA_COUNT = 50
MAIN_SCREENS = {
    "employment_labor_force": (FD_EMPLOYMENT_COLUMNS, 1078),
    "household_size": (["d_average_household_size_renter_occupied"], 1078),
    "housing_cost_burden": (["d_acs5_rent_burden_30_plus"], 1090),
    "income_inequality": (["d_gini_index"], 1090),
    "local_income": (["d_log_median_household_income_by_tenure_total"], 1078),
    "recent_mover_income": (["d_moved_diff_state_income_ratio_total"], 1078),
    "renter_household_share": (["d_renter_household_share"], 1090),
}
EXPECTED_BPS_LEAD_TARGETS = {
    "rent_fd_bps_leads_rent_year_fe": (0.004506, 0.494142, 0.004030, 0.549132),
    "rent_fd_bps_leads_rent_state_year_fe": (0.012806, 0.115489, 0.012382, 0.126703),
    "rent_fd_bps_leads_rent_region_year_fe": (0.002397, 0.742941, 0.002749, 0.708053),
}


def _required_evidence_dirs() -> tuple[Path, Path]:
    window = os.environ.get(WINDOW_DIR_ENV)
    vintage = os.environ.get(VINTAGE_DIR_ENV)
    if not window or not vintage:
        pytest.skip(
            f"set {WINDOW_DIR_ENV} and {VINTAGE_DIR_ENV} to run the private comparison"
        )
    return Path(window).expanduser().resolve(), Path(vintage).expanduser().resolve()


def _read_channel_levels(directory: Path, channel: str) -> pd.DataFrame:
    path = directory / COMPOSITION_DIR / LEVELS_NAME.format(channel=channel)
    assert path.is_file(), f"Missing channel levels: {path}"
    return pd.read_parquet(path)


def test_candidate_panel_membership_and_vintages() -> None:
    """Reconcile the candidate files independently of their construction script."""
    configured = os.environ.get(VINTAGE_DIR_ENV)
    if not configured:
        pytest.skip(f"set {VINTAGE_DIR_ENV} to inspect candidate membership")
    root = Path(configured)
    source = root / "msa_rank51_150_longitudinal_2015_2025_source_top150"
    base = pd.read_parquet(source / "panel__msa__Y2015-2025@Mcensusmsa2023.parquet")
    top = pd.read_parquet(root / "top50_msa_longitudinal_2010_2025.parquet")
    recent = pd.read_parquet(root / "top50_msa_longitudinal_2015_2025.parquet")
    other = pd.read_parquet(
        root / "msa_rank51_150_replication"
        / "panel__msa_rank51_150__Y2015-2025@Mcensusmsa2023.parquet"
    )
    rank = base.loc[base.year.eq(2020)].sort_values("population", ascending=False)
    assert rank.msa_id.nunique() == len(rank) == 150
    assert rank.population.iloc[49] > rank.population.iloc[50]
    top_ids, other_ids = set(rank.msa_id.iloc[:50]), set(rank.msa_id.iloc[50:])
    contract_path, = root.glob("top50_msa_nonpr_coc_pit_contract_rent_2010_2020/*.parquet")
    contract = pd.read_parquet(contract_path)
    assert set(contract.msa_id.astype(str)) == top_ids
    pd.testing.assert_frame_equal(
        top.loc[top.year.ge(2015)].reset_index(drop=True), recent.reset_index(drop=True)
    )
    assert top.loc[top.year.lt(2015), "zori"].isna().all()
    assert recent.zori.notna().all()
    assert other.zori.isna().sum() == 130
    assert other.groupby("msa_id").zori.count().eq(10).sum() == 87
    coverage = other.coverage_ratio.ge(.8)
    assert coverage.sum() == 580
    assert coverage.groupby(other.msa_id).all().sum() == 56
    assert hashlib.sha256(SANCTUARY_PANEL.read_bytes()).hexdigest() == (
        "30a061352ed14162f564dfe1e7870a107284fc4a2f2959953a1919b3394496ed"
    )
    labels = pd.read_parquet(SANCTUARY_PANEL).set_index("msa_id").doj_sanctuary_msa
    labels.index = labels.index.astype(str)
    for panel, ids, start, positive in ((top, top_ids, 2010, 21), (other, other_ids, 2015, 27)):
        years = set(range(start, 2026)) - {2021}
        assert not panel.duplicated(KEYS).any()
        assert set(map(tuple, panel[KEYS].values)) == {
            (msa, year) for msa in ids for year in years
        }
        assert panel.sanctuary.eq(panel.msa_id.map(labels)).all()
        assert panel.loc[panel.sanctuary.eq(1), "msa_id"].nunique() == positive


@pytest.mark.parametrize("year", sorted(set(range(2010, 2026)) - {2021}))
def test_candidate_hic_vintage(year: int) -> None:
    configured = os.environ.get(VINTAGE_DIR_ENV)
    if not configured:
        pytest.skip(f"set {VINTAGE_DIR_ENV} to inspect candidate HIC vintages")
    folder = Path(configured) / "overdose_lag/hic_by_category"
    artifact, = folder.glob(f"panel__msa-rollup-hic__Y{year}-{year}__*.parquet")
    boundary = 2018 if year < 2015 else 2020 if year <= 2020 else 2024
    assert artifact.name.endswith(f"@B{boundary}xMcensusmsa2023xC2023.parquet")
    keys = pd.read_parquet(artifact, columns=KEYS)
    assert set(keys.year) == {year} and keys.msa_id.is_unique


@pytest.mark.parametrize("channel", CHANNELS)
def test_extended_window_preserves_vintage_overlap_and_adds_top50_early_rows(
    channel: str,
) -> None:
    window_dir, vintage_dir = _required_evidence_dirs()
    current = _read_channel_levels(window_dir, channel).set_index(KEYS).sort_index()
    retained = _read_channel_levels(vintage_dir, channel).set_index(KEYS).sort_index()

    assert len(retained) == EXPECTED_OLD_LEVEL_ROWS
    assert len(current) == EXPECTED_NEW_LEVEL_ROWS
    assert retained.index.is_unique and current.index.is_unique
    assert set(retained.index.get_level_values("year")) == set(
        range(OLD_YEAR_MIN, OLD_YEAR_MAX + 1)
    ) - {EXCLUDED_YEAR}
    assert set(current.index.get_level_values("year")) == (
        set(range(EARLY_YEAR_MIN, OLD_YEAR_MAX + 1)) - {EXCLUDED_YEAR}
    )

    retained_keys = set(retained.index)
    current_keys = set(current.index)
    assert retained_keys <= current_keys
    added_keys = current_keys - retained_keys
    assert len(added_keys) == EXPECTED_EARLY_ROWS
    assert {year for _, year in added_keys} == set(range(EARLY_YEAR_MIN, EARLY_YEAR_MAX + 1))
    assert len({msa_id for msa_id, _ in added_keys}) == EXPECTED_EARLY_MSA_COUNT

    top50_path = vintage_dir / "top50_msa_longitudinal_2010_2025.parquet"
    assert top50_path.is_file(), f"Missing candidate top-50 input: {top50_path}"
    top50 = pd.read_parquet(top50_path, columns=KEYS)
    expected_added = set(
        map(
            tuple,
            top50.loc[top50["year"].between(EARLY_YEAR_MIN, EARLY_YEAR_MAX), KEYS]
            .drop_duplicates()
            .to_numpy(),
        )
    )
    assert added_keys == expected_added

    for field in CHANNEL_RAW_FIELDS[channel]:
        assert field in current.columns and field in retained.columns, field
        pd.testing.assert_series_equal(
            retained.loc[:, field], current.loc[retained.index, field], check_names=False
        )


@pytest.mark.parametrize("channel", CHANNELS)
def test_extended_window_fd_tables_have_expected_year_membership(channel: str) -> None:
    window_dir, vintage_dir = _required_evidence_dirs()
    columns, count = MAIN_SCREENS[channel]
    memberships = []
    for directory, expected_rows, year_min in (
        (vintage_dir, EXPECTED_OLD_FD_ROWS, OLD_YEAR_MIN + 1),
        (window_dir, EXPECTED_NEW_FD_ROWS, EARLY_YEAR_MIN + 1),
    ):
        path = directory / COMPOSITION_DIR / FD_NAME.format(channel=channel)
        assert path.is_file(), f"Missing channel differences: {path}"
        frame = pd.read_parquet(path)
        assert len(frame) == expected_rows
        assert frame[KEYS].duplicated().sum() == 0
        assert EXCLUDED_YEAR not in set(frame["year"])
        assert frame["year"].min() == year_min
        assert frame["year"].max() == OLD_YEAR_MAX
        levels = _read_channel_levels(directory, channel).sort_values(KEYS)
        adjacent = levels.groupby("msa_id").year.diff().eq(1)
        assert set(map(tuple, frame[KEYS].values)) == set(
            map(tuple, levels.loc[adjacent, KEYS].values)
        )
        complete = frame.dropna(subset=["d_log_zori", "d_log_unshelt_rate", "d_log_pop", *columns])
        assert len(complete) == count
        memberships.append(set(map(tuple, complete[KEYS].values)))
    assert memberships[0] == memberships[1]


def test_bps_lead_membership_is_reconstructed_from_complete_adjacent_differences() -> None:
    window_dir, vintage_dir = _required_evidence_dirs()
    folder = Path("bps_valuation_rent_channel")
    relative_levels = folder / "bps_valuation_rent_channel_levels.parquet"
    levels_path = window_dir / relative_levels
    retained_levels_path = vintage_dir / relative_levels
    regressions_path = window_dir / folder / "bps_valuation_rent_channel_regressions.parquet"
    assert levels_path.is_file(), f"Missing BPS levels: {levels_path}"
    assert retained_levels_path.is_file(), f"Missing retained BPS levels: {retained_levels_path}"
    assert regressions_path.is_file(), f"Missing BPS regressions: {regressions_path}"
    levels = pd.read_parquet(levels_path)
    retained_levels = pd.read_parquet(retained_levels_path)
    regressions = pd.read_parquet(regressions_path)

    fd = levels.loc[levels["year_gap"].eq(1)].copy()
    expected = fd.dropna(
        subset=[
            "d_log_zori",
            "d_log_pop",
            "d_log_bps_valuation_lag1",
            "lag1_year_gap",
        ]
    )
    expected = expected.loc[expected["lag1_year_gap"].eq(1)]
    assert len(expected) == 660
    assert expected["msa_id"].nunique() == 131
    assert expected[KEYS].duplicated().sum() == 0

    retained_fd = retained_levels.loc[retained_levels["year_gap"].eq(1)]
    retained_lead = retained_fd.dropna(
        subset=[
            "d_log_zori",
            "d_log_pop",
            "d_log_bps_valuation_lag1",
            "lag1_year_gap",
        ]
    )
    retained_lead = retained_lead.loc[retained_lead["lag1_year_gap"].eq(1)]
    current_lead_keys = set(map(tuple, expected[KEYS].to_numpy()))
    retained_lead_keys = set(map(tuple, retained_lead[KEYS].to_numpy()))
    assert len(retained_lead_keys) == 613
    assert retained_lead_keys <= current_lead_keys
    added_lead_keys = current_lead_keys - retained_lead_keys
    assert len(added_lead_keys) == 47
    assert {year for _, year in added_lead_keys} == {2016}
    top50_path = vintage_dir / "top50_msa_longitudinal_2010_2025.parquet"
    top50_2016 = pd.read_parquet(top50_path, columns=KEYS)
    top50_2016_ids = set(
        top50_2016.loc[top50_2016["year"].eq(2016), "msa_id"].astype(str)
    )
    assert {msa_id for msa_id, _ in added_lead_keys} <= top50_2016_ids

    lead_models = regressions.loc[regressions["direction"].eq("lead")]
    assert len(lead_models) == 3
    assert set(lead_models["nobs"]) == {len(expected)}
    assert set(lead_models["clusters"]) == {expected["msa_id"].nunique()}
    retained_regressions_path = (
        vintage_dir
        / "bps_valuation_rent_channel"
        / "bps_valuation_rent_channel_regressions.parquet"
    )
    assert retained_regressions_path.is_file(), (
        f"Missing retained BPS regression targets: {retained_regressions_path}"
    )
    retained_regressions = pd.read_parquet(retained_regressions_path)
    retained_lead_models = retained_regressions.loc[
        retained_regressions["direction"].eq("lead")
    ].set_index("model")
    current_lead_models = lead_models.set_index("model")
    assert set(current_lead_models.index) == set(EXPECTED_BPS_LEAD_TARGETS)
    for model, (current_slope, current_p, retained_slope, retained_p) in (
        EXPECTED_BPS_LEAD_TARGETS.items()
    ):
        assert current_lead_models.loc[model, "estimate"] == pytest.approx(
            current_slope, abs=5e-7
        )
        assert current_lead_models.loc[model, "p_value"] == pytest.approx(
            current_p, abs=5e-7
        )
        assert retained_lead_models.loc[model, "estimate"] == pytest.approx(
            retained_slope, abs=5e-7
        )
        assert retained_lead_models.loc[model, "p_value"] == pytest.approx(
            retained_p, abs=5e-7
        )
