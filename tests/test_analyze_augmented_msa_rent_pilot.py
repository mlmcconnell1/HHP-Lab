"""Focused invariants for the augmented-area ZORI/PIT comparison pilot."""

import importlib.util
from pathlib import Path

import pandas as pd

SCRIPT_PATH = Path(__file__).resolve().parents[1] / "scripts/analyze_augmented_msa_rent_pilot.py"
SPEC = importlib.util.spec_from_file_location("augmented_msa_rent_pilot", SCRIPT_PATH)
PILOT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PILOT)

YEARS = [2016, 2017, 2018]
ACCEPTED_PIT_PAIRS = [(2016, 2017)]


def test_build_pairs_excludes_held_pit_disposition_and_exactly_matches_common_keys():
    augmented_panel = pd.DataFrame(
        {
            "msa_id": ["augmented-10000"] * len(YEARS),
            "anchor_id": ["10000"] * len(YEARS),
            "msa_name": ["Pilot area"] * len(YEARS),
            "year": YEARS,
            "pit_unsheltered": [10, 12, 16],
            "unsheltered_observed": [True] * len(YEARS),
        }
    )
    pit_ledger = pd.DataFrame(
        {
            "msa_id": ["augmented-10000"] * 2,
            "first_year": [2016, 2017],
            "last_year": [2017, 2018],
            "pit_disposition": ["accepted", "held"],
            "pit_complete": [True, True],
            "disposition": ["accepted", "held"],
            "reason": ["reviewed", "unresolved scope"],
            "flags": ["", "scope_hold"],
        }
    )
    augmented_zori = pd.DataFrame(
        {
            "msa_id": ["augmented-10000"] * 3,
            "year": [2015, 2016, 2017],
            "zori_coc": [1000.0, 1100.0, 1210.0],
            "coverage_ratio": [1.0] * 3,
            "county_count": [2] * 3,
            "membership_county_count": [2] * 3,
            "missing_counties": [""] * 3,
            "fixed_support_count": [2] * 3,
            "composition_complete": [True] * 3,
        }
    )
    benchmark_panel = pd.DataFrame(
        {
            "msa_id": ["10000"] * len(YEARS),
            "year": YEARS,
            "pit_unsheltered": [10, 12, 16],
            "unsheltered_observed": [True] * len(YEARS),
            "zori": [1000.0, 1100.0, 1210.0],
            "zori_available": [True] * len(YEARS),
        }
    )

    pairs, _, augmented_pairs = PILOT.build_pairs(
        augmented_panel,
        pit_ledger,
        augmented_zori,
        benchmark_panel,
        pd.DataFrame(),
    )

    modeled = augmented_pairs.loc[augmented_pairs.lag.eq(0)]
    assert list(zip(
        modeled.previous_pit_year, modeled.outcome_year, strict=True
    )) == ACCEPTED_PIT_PAIRS
    assert modeled.pit_disposition.eq("accepted").all()
    assert modeled.pit_complete.fillna(False).all()
    benchmark_common = pairs.loc[
        pairs["sample"].eq("benchmark_common"),
        [
            "anchor_id",
            "previous_aligned_rent_year",
            "aligned_rent_year",
            "previous_pit_year",
            "outcome_year",
            "lag",
        ],
    ]
    augmented_common = pairs.loc[
        pairs["sample"].eq("augmented_common"),
        [
            "anchor_id",
            "previous_aligned_rent_year",
            "aligned_rent_year",
            "previous_pit_year",
            "outcome_year",
            "lag",
        ],
    ]
    pd.testing.assert_frame_equal(
        benchmark_common.sort_values(benchmark_common.columns.tolist()).reset_index(drop=True),
        augmented_common.sort_values(augmented_common.columns.tolist()).reset_index(drop=True),
    )


def test_input_reader_allows_no_member_anchors_and_reports_them(tmp_path):
    panel_rows = []
    for area_id, anchor, status, observed in [
        ("augmented-10000", "10000", "observed", True),
        ("augmented-20000", "20000", "no_selected_memberships", None),
    ]:
        panel_rows.append(
            {
                "area_id": area_id,
                "anchor_cbsa": anchor,
                "area_name": area_id,
                "year": 2016,
                "pit_unsheltered": 10 if observed else None,
                "pit_observed_mask": observed,
                "pit_scope_usable": observed,
                "pit_status": status,
            }
        )
    panel = pd.DataFrame(panel_rows)
    ledger = pd.DataFrame(
        {
            "area_id": ["augmented-10000"],
            "anchor_cbsa": ["10000"],
            "first_year": [2016],
            "last_year": [2017],
        }
    )
    roster = pd.DataFrame(
        {
            "area_id": ["augmented-10000", "augmented-20000"],
            "anchor_cbsa": ["10000", "20000"],
            "area_name": ["augmented-10000", "augmented-20000"],
        }
    )
    crosswalk = pd.DataFrame(
        {
            "area_id": ["augmented-10000"],
            "county_fips": ["01001"],
        }
    )
    input_dir = tmp_path / "inputs"
    roster_dir = tmp_path / "roster"
    input_dir.mkdir()
    roster_dir.mkdir()
    panel.to_parquet(input_dir / "augmented_msa_panel_v1.parquet")
    ledger.to_parquet(input_dir / "augmented_msa_pit_pair_ledger_v1.parquet")
    roster.to_parquet(roster_dir / "augmented_msa_roster_v1.parquet")
    crosswalk.to_parquet(roster_dir / "augmented_msa_county_crosswalk_v1.parquet")

    loaded_panel, loaded_ledger, _, _, _ = PILOT.read_augmented_inputs(input_dir, roster_dir)

    assert loaded_ledger.area_id.nunique() == 1
    assert loaded_panel.attrs["no_ledger_areas"] == ["augmented-20000"]
