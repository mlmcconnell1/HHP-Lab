"""Tests for expanded hidden-cause covariate sources."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest
from typer.testing import CliRunner

from hhplab.artifacts.curated.policy import validate_curated_layout
from hhplab.cli.main import app
from hhplab.covariates.aggregate import (
    EMERGENCY_SHELTER_ACTIVATION_C,
    aggregate_county_covariate_to_msa,
    aggregate_covariate_source,
    aggregate_irs_soi_migration_to_msa,
    derive_prism_temperature_basis,
)
from hhplab.covariates.catalog import COVARIATE_SOURCE_SPECS
from hhplab.covariates.frame_adapters import registered_covariate_frame_adapters
from hhplab.covariates.ingest import ingest_covariate_source
from hhplab.geographies.coc.ct_planning_regions import CtPlanningRegionCrosswalk
from hhplab.sources.bls.qcew.contract import (
    QCEW_DERIVED_MEASURE_COLUMNS,
    QCEW_FIRST_YEAR,
    QCEW_MEASURE_COLUMNS,
    QCEW_SOURCE_ID,
)
from hhplab.sources.cdc.overdose_contract import (
    CDC_OVERDOSE_FIRST_YEAR,
    CDC_OVERDOSE_MEASURE_COLUMNS,
    CDC_OVERDOSE_SOURCE_ID,
)
from hhplab.sources.census.bps.census_bps_contract import (
    CENSUS_BPS_CLASS_UNIT_COLUMNS,
    CENSUS_BPS_CLASS_VALUE_COLUMNS,
    CENSUS_BPS_SOURCE_ID,
)
from hhplab.sources.irs.irs_soi_contract import (
    IRS_SOI_COUNTY_MEASURE_COLUMNS,
    IRS_SOI_MSA_MEASURE_COLUMNS,
    IRS_SOI_PAIR_MEASURE_COLUMNS,
    IRS_SOI_SOURCE_ID,
)
from hhplab.sources.mpi.mpi_contract import (
    MPI_COUNTY_HEADERS,
    MPI_COUNTY_SHEET,
    MPI_CURATED_COUNTY_COLUMNS,
    MPI_ESTIMATE_YEAR,
    MPI_GEOGRAPHY_RULES,
    MPI_MEASURE_COLUMNS,
    MPI_RAW_COUNTY_COLUMNS,
    MPI_RAW_STATE_COLUMNS,
    MPI_REQUIRED_SHEETS,
    MPI_SOURCE_ID,
    MPI_STATE_HEADERS,
    MPI_STATE_SHEET,
    MPI_WORKBOOK_GLOB,
    validate_mpi_workbook_contract,
)
from hhplab.sources.saiz.saiz_contract import (
    SAIZ_ESTIMATE_YEAR,
    SAIZ_MEASURE_COLUMNS,
    SAIZ_REQUIRED_RAW_COLUMNS,
    SAIZ_SOURCE_ID,
    validate_saiz_source_contract,
)
from hhplab.sources.vera.incarceration_contract import (
    VERA_JAIL_MEASURE_COLUMNS,
    VERA_JAIL_RELIABLE_FIRST_YEAR,
    VERA_JAIL_RELIABLE_LAST_YEAR,
    VERA_JAIL_SOURCE_ID,
    VERA_PRISON_LAST_YEAR,
    VERA_PRISON_MEASURE_COLUMNS,
    VERA_PRISON_RELIABLE_FIRST_YEAR,
    VERA_PRISON_SOURCE_ID,
)
from hhplab.storage.provenance import (
    ProvenanceBlock,
    read_provenance,
    write_parquet_with_provenance,
)

runner = CliRunner()

EXPECTED_COVARIATE_SOURCES = {
    "ca_cde_homeless_enrollment": ("county", "homeless_student_enrollment"),
    "eviction_lab": ("county", "eviction_filings"),
    "eviction_lab_national": ("county", "eviction_filings"),
    "census_bps": ("county", "permitted_units"),
    QCEW_SOURCE_ID: ("county", "annual_avg_emplvl"),
    "hud_fmr": ("county", "fmr_2br"),
    "hud_psh": ("county", "subsidized_households"),
    "hud_spm": ("coc", "spm_first_time_homeless"),
    "kff_medicaid_expansion": ("state", "medicaid_expansion_adopted"),
    "prism_tmin_january": ("county", "tmin_c"),
    CDC_OVERDOSE_SOURCE_ID: ("county", "overdose_deaths_12mo"),
    VERA_JAIL_SOURCE_ID: ("county", "total_jail_pop"),
    VERA_PRISON_SOURCE_ID: ("county", "total_prison_pop"),
    MPI_SOURCE_ID: ("county", "unauthorized_immigrant_population"),
    IRS_SOI_SOURCE_ID: ("county", "inflow_returns"),
    SAIZ_SOURCE_ID: ("msa", "saiz_elasticity"),
}

EXPECTED_SOURCE_FRAME_ADAPTERS = (
    "eviction_lab_national",
    "prism_tmin_january",
)


def test_source_specific_frame_adapters_are_explicit() -> None:
    assert registered_covariate_frame_adapters() == EXPECTED_SOURCE_FRAME_ADAPTERS

MPI_XLSX_ROW_TRUTH_TABLE = {
    "us_total": {
        "row": [None, "United States", 13_738_000, 1.0],
        "expected": "skipped:us_total",
    },
    "resolved_county": {
        "row": ["California", "Los Angeles County, California", 1_101_000, 0.080176],
        "expected": "written:06037",
    },
    "multi_county": {
        "row": ["Florida", "Miami-Dade-Monroe Counties, Florida", 356_000, 0.025903],
        "expected": "skipped:multi_county_row",
    },
    "hyphenated_county": {
        "row": ["Florida", "Miami-Dade County, Florida", 135_000, 0.009827],
        "expected": "written:12086",
    },
    "unmapped_county": {
        "row": ["Atlantis", "Poseidon County, Atlantis", 5_000, 0.0001],
        "expected": "error:no_resolved_county_fips",
    },
}

IRS_SOI_ROW_TRUTH_TABLE = {
    "inflow_flow": {
        "row": {
            "y2_statefips": "06",
            "y2_countyfips": "037",
            "y1_statefips": "12",
            "y1_countyfips": "086",
            "y1_state": "FL",
            "y1_countyname": "Miami-Dade County",
            "n1": "11",
            "n2": "22",
            "agi": "330",
        },
        "expected": "pair:12086->06037 and inflow:06037",
    },
    "outflow_flow": {
        "row": {
            "y2_statefips": "12",
            "y2_countyfips": "086",
            "y1_statefips": "06",
            "y1_countyfips": "037",
            "y1_state": "CA",
            "y1_countyname": "Los Angeles County",
            "n1": "7",
            "n2": "14",
            "agi": "210",
        },
        "expected": "pair:06037->12086 and outflow:06037",
    },
    "state_total": {
        "row": {
            "y2_statefips": "06",
            "y2_countyfips": "000",
            "y1_statefips": "12",
            "y1_countyfips": "086",
            "y1_state": "FL",
            "y1_countyname": "Miami-Dade County",
            "n1": "99",
            "n2": "198",
            "agi": "999",
        },
        "expected": "skipped:state_total_row",
    },
    "summary_total": {
        "row": {
            "y2_statefips": "06",
            "y2_countyfips": "037",
            "y1_statefips": "97",
            "y1_countyfips": "000",
            "y1_state": "US",
            "y1_countyname": "Total Migration - US",
            "n1": "200",
            "n2": "400",
            "agi": "5000",
        },
        "expected": "skipped:summary_pseudo_state_row not other-flow",
    },
    "other_flow": {
        "row": {
            "y2_statefips": "06",
            "y2_countyfips": "037",
            "y1_statefips": "57",
            "y1_countyfips": "000",
            "y1_state": "Other",
            "y1_countyname": "Other flows",
            "n1": "3",
            "n2": "6",
            "agi": "90",
        },
        "expected": "skipped:summary_pseudo_state_row and other_flows_inflow:06037",
    },
    "same_county": {
        "row": {
            "y2_statefips": "06",
            "y2_countyfips": "037",
            "y1_statefips": "06",
            "y1_countyfips": "037",
            "y1_state": "CA",
            "y1_countyname": "Los Angeles County",
            "n1": "50",
            "n2": "100",
            "agi": "1000",
        },
        "expected": "skipped:same_county_non_migrant",
    },
}

IRS_SOI_MSA_TRUTH_TABLE = {
    "outside_to_msa_11111": "03001->01001 contributes 10 inflow returns to MSA 11111",
    "msa_11111_to_outside": "01001->03001 contributes 4 outflow returns from MSA 11111",
    "intra_msa_11111": "01001->01003 contributes 2 intra_msa returns only",
    "msa_11111_to_22222": (
        "01003->02001 contributes 5 outflow returns from MSA 11111 and 5 inflow "
        "returns to MSA 22222"
    ),
    "msa_22222_to_11111": (
        "02001->01003 contributes 7 outflow returns from MSA 22222 and 7 inflow "
        "returns to MSA 11111"
    ),
    "suppressed_unallocated": (
        "County marginal other-flow buckets are summed to suppressed_unallocated "
        "MSA columns and reduce coverage_ratio"
    ),
}

QCEW_HIGH_LEVEL_ROW_TRUTH_TABLE = {
    "county_total_covered_all_industries": {
        "row": {
            "Area Code": "01001",
            "St": "01",
            "Cnty": "001",
            "Own": "0",
            "NAICS": "10",
            "Year": 2022,
            "Qtr": "A",
            "Area Type": "County",
            "Annual Average Establishment Count": 10,
            "Annual Average Employment": 100,
            "Annual Total Wages": 5_200_000,
        },
        "expected": "written:01001",
    },
    "private_row": {
        "row": {
            "Area Code": "01001",
            "St": "01",
            "Cnty": "001",
            "Own": "5",
            "NAICS": "10",
            "Year": 2022,
            "Qtr": "A",
            "Area Type": "County",
            "Annual Average Establishment Count": 99,
            "Annual Average Employment": 999,
            "Annual Total Wages": 99_900_000,
        },
        "expected": "skipped:own_code_not_total_covered",
    },
    "other_industry_row": {
        "row": {
            "Area Code": "01001",
            "St": "01",
            "Cnty": "001",
            "Own": "0",
            "NAICS": "31-33",
            "Year": 2022,
            "Qtr": "A",
            "Area Type": "County",
            "Annual Average Establishment Count": 25,
            "Annual Average Employment": 250,
            "Annual Total Wages": 12_000_000,
        },
        "expected": "skipped:industry_not_all_industries",
    },
    "state_total_row": {
        "row": {
            "Area Code": "01000",
            "St": "01",
            "Cnty": "000",
            "Own": "0",
            "NAICS": "10",
            "Year": 2022,
            "Qtr": "A",
            "Area Type": "State",
            "Annual Average Establishment Count": 111,
            "Annual Average Employment": 11_100,
            "Annual Total Wages": 577_200_000,
        },
        "expected": "skipped:not_county_row",
    },
}

CT_BPS_BACKFILL_MSA_IDS = ("14860", "25540", "35300", "47930")
CT_BPS_BACKFILL_YEARS = tuple(range(2010, 2015))
CT_BPS_BACKFILL_MSA_MEMBERSHIP = (
    ("14860", "09120"),
    ("14860", "09190"),
    ("25540", "09110"),
    ("25540", "09130"),
    ("35300", "09170"),
    ("47930", "09140"),
)
CT_BPS_LEGACY_TO_PLANNING_ALLOCATIONS = (
    ("09001", "09120", 1.0),
    ("09005", "09190", 1.0),
    ("09003", "09110", 1.0),
    ("09007", "09130", 1.0),
    ("09009", "09170", 0.5),
    ("09009", "09140", 0.5),
)
CT_BPS_LEGACY_SOURCE_COUNTIES = tuple(
    dict.fromkeys(
        legacy_county
        for legacy_county, _, _ in CT_BPS_LEGACY_TO_PLANNING_ALLOCATIONS
    )
)
CT_BPS_BACKFILL_EXPECTED_ALLOCATION_TRUTH_TABLE = {
    "14860": ((1, 1.0), (2, 1.0)),
    "25540": ((3, 1.0), (4, 1.0)),
    "35300": ((5, 0.5),),
    "47930": ((5, 0.5),),
}

BRANCH_ROUNDTRIP_CASES = [
    pytest.param(
        "census_bps",
        {
            "county_fips": ["01001"],
            "year": [2020],
            "permitted_units": [100],
            "permitted_buildings": [8],
            "permit_value_thousands": [12_500],
            **{column: [0] for column in CENSUS_BPS_CLASS_UNIT_COLUMNS},
            **{column: [0] for column in CENSUS_BPS_CLASS_VALUE_COLUMNS},
        },
        "county",
        ["01001"],
        id="census-bps-county",
    ),
    pytest.param(
        "hud_psh",
        {
            "county_fips": ["01001"],
            "year": [2023],
            "subsidized_households": [500],
            "housing_choice_vouchers": [200],
        },
        "county",
        ["01001"],
        id="hud-psh-county",
    ),
    pytest.param(
        "hud_spm",
        {
            "coc_number": ["CA-600"],
            "year": [2023],
            "spm_first_time_homeless": [120],
            "spm_returns_to_homelessness": [25],
            "spm_successful_exits": [80],
        },
        "coc",
        ["CA-600"],
        id="hud-spm-coc",
    ),
    pytest.param(
        "kff_medicaid_expansion",
        {
            "state": ["Alabama", "CA"],
            "year": [2020, 2021],
            "medicaid_expansion_adopted": [0, 1],
        },
        "state",
        ["AL", "CA"],
        id="kff-state",
    ),
]


def _write_mpi_contract_workbook(
    tmp_path: Path,
    *,
    state_headers: tuple[str, ...] = MPI_STATE_HEADERS,
    county_headers: tuple[str, ...] = MPI_COUNTY_HEADERS,
    county_rows: list[list[object]] | None = None,
) -> Path:
    from openpyxl import Workbook

    workbook = Workbook()
    state_sheet = workbook.active
    state_sheet.title = MPI_STATE_SHEET
    county_sheet = workbook.create_sheet(MPI_COUNTY_SHEET)

    state_sheet.append([])
    state_sheet.append(["National and State Estimates of the Unauthorized Immigrant Population"])
    state_sheet.append(list(state_headers))
    state_sheet.append(["United States", 13_738_000, 1.0])

    county_sheet.append([])
    county_sheet.append(["National and County Estimates of the Unauthorized Immigrant Population"])
    county_sheet.append(list(county_headers))
    for row in county_rows or [[None, "United States", 13_738_000, 1.0]]:
        county_sheet.append(row)

    workbook_path = tmp_path / (
        "MPI-2023_Unauthorized_Profiles-State-County-Topline_Estimates-FINAL.xlsx"
    )
    workbook.save(workbook_path)
    return workbook_path


def _write_hud_psh_workbook(
    tmp_path: Path,
    *,
    year: int,
    workbook_name: str,
    include_quarter: bool,
    county_rows: list[list[object]] | None = None,
) -> Path:
    from openpyxl import Workbook

    base_headers = ["gsl", "program_label", "code", "total_units"]
    headers = ["Quarter", *base_headers] if include_quarter else base_headers
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "County_Extract31DEC2023" if include_quarter else "stcnty"
    sheet.append(headers)
    for row in county_rows or []:
        if include_quarter:
            sheet.append([f"{year}-12-31", *row])
        else:
            sheet.append(row)
    workbook_path = tmp_path / workbook_name
    workbook.save(workbook_path)
    return workbook_path


def _write_irs_soi_fixture_dir(tmp_path: Path) -> Path:
    raw_dir = tmp_path / "irs_soi"
    raw_dir.mkdir()
    inflow_rows = [
        IRS_SOI_ROW_TRUTH_TABLE["inflow_flow"]["row"],
        IRS_SOI_ROW_TRUTH_TABLE["state_total"]["row"],
        IRS_SOI_ROW_TRUTH_TABLE["summary_total"]["row"],
        IRS_SOI_ROW_TRUTH_TABLE["other_flow"]["row"],
        IRS_SOI_ROW_TRUTH_TABLE["same_county"]["row"],
    ]
    outflow_rows = [
        IRS_SOI_ROW_TRUTH_TABLE["inflow_flow"]["row"],
        IRS_SOI_ROW_TRUTH_TABLE["outflow_flow"]["row"],
        {
            **IRS_SOI_ROW_TRUTH_TABLE["other_flow"]["row"],
            "y2_statefips": "58",
            "y2_countyfips": "000",
            "y1_statefips": "06",
            "y1_countyfips": "037",
            "n1": "4",
            "n2": "8",
            "agi": "120",
        },
        IRS_SOI_ROW_TRUTH_TABLE["same_county"]["row"],
    ]
    pd.DataFrame(inflow_rows).to_csv(raw_dir / "countyinflow2122.csv", index=False)
    pd.DataFrame(outflow_rows).to_csv(raw_dir / "countyoutflow2122.csv", index=False)
    return raw_dir


def _write_irs_soi_msa_fixture(tmp_path: Path) -> tuple[Path, Path, Path]:
    curated = tmp_path / "covariate__irs_soi_migration__Y2022-2022.parquet"
    pairs = tmp_path / "covariate_pairs__irs_soi_migration__Y2022-2022.parquet"
    data_root = tmp_path / "data"
    msa_dir = data_root / "curated" / "msa"
    msa_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "msa_id": ["11111", "11111", "22222"],
            "county_fips": ["01001", "01003", "02001"],
        }
    ).to_parquet(msa_dir / "msa_county_membership__test_msa_v1.parquet")
    pd.DataFrame(
        {
            "geo_type": ["county", "county", "county", "county"],
            "geo_id": ["01001", "01003", "02001", "03001"],
            "county_fips": ["01001", "01003", "02001", "03001"],
            "year": [2022, 2022, 2022, 2022],
            "inflow_returns": [17, 9, 8, 0],
            "inflow_exemptions": [34, 18, 16, 0],
            "inflow_agi_thousands": [170, 90, 80, 0],
            "outflow_returns": [6, 12, 7, 13],
            "outflow_exemptions": [12, 24, 14, 26],
            "outflow_agi_thousands": [60, 120, 70, 130],
            "other_flows_inflow_returns": [1, 0, 4, 99],
            "other_flows_inflow_exemptions": [2, 0, 8, 198],
            "other_flows_inflow_agi_thousands": [10, 0, 40, 990],
            "other_flows_outflow_returns": [2, 0, 0, 88],
            "other_flows_outflow_exemptions": [4, 0, 0, 176],
            "other_flows_outflow_agi_thousands": [20, 0, 0, 880],
        }
    ).to_parquet(curated)
    pd.DataFrame(
        {
            "year": [2022, 2022, 2022, 2022, 2022, 2022],
            "origin_county_fips": ["03001", "01001", "01001", "01003", "02001", "03001"],
            "destination_county_fips": [
                "01001",
                "03001",
                "01003",
                "02001",
                "01003",
                "02001",
            ],
            "migration_returns": [10, 4, 2, 5, 7, 3],
            "migration_exemptions": [20, 8, 4, 10, 14, 6],
            "migration_agi_thousands": [100, 40, 20, 50, 70, 30],
        }
    ).to_parquet(pairs)
    return curated, pairs, data_root


def _write_qcew_fixture_dir(tmp_path: Path) -> Path:
    raw_dir = tmp_path / "qcew"
    raw_dir.mkdir()
    pd.DataFrame(
        [
            QCEW_HIGH_LEVEL_ROW_TRUTH_TABLE["county_total_covered_all_industries"]["row"],
            QCEW_HIGH_LEVEL_ROW_TRUTH_TABLE["private_row"]["row"],
            QCEW_HIGH_LEVEL_ROW_TRUTH_TABLE["other_industry_row"]["row"],
            QCEW_HIGH_LEVEL_ROW_TRUTH_TABLE["state_total_row"]["row"],
        ]
    ).to_csv(raw_dir / "qcew_2022.csv", index=False)
    pd.DataFrame(
        [
            {
                **QCEW_HIGH_LEVEL_ROW_TRUTH_TABLE["county_total_covered_all_industries"]["row"],
                "Year": 2023,
                "Annual Average Establishment Count": 12,
                "Annual Average Employment": 120,
                "Annual Total Wages": 6_240_000,
            }
        ]
    ).to_csv(raw_dir / "qcew_2023.csv", index=False)
    return raw_dir


def test_covariate_catalog_declares_hidden_cause_sources() -> None:
    """The expanded source catalog should cover all bead-requested families."""
    assert set(COVARIATE_SOURCE_SPECS) == set(EXPECTED_COVARIATE_SOURCES)
    for source_id, (native_geo, measure) in EXPECTED_COVARIATE_SOURCES.items():
        spec = COVARIATE_SOURCE_SPECS[source_id]
        assert spec.native_geo == native_geo
        assert measure in spec.measure_columns
        assert spec.source_page.startswith("https://")
        assert spec.recommended_align


def test_cdc_overdose_catalog_entry_documents_provisional_county_coverage() -> None:
    spec = COVARIATE_SOURCE_SPECS[CDC_OVERDOSE_SOURCE_ID]

    assert spec.provider == "cdc"
    assert spec.product == "vsrr_provisional_county_overdose"
    assert spec.topic == "substance_use"
    assert spec.native_geo == "county"
    assert spec.first_year == CDC_OVERDOSE_FIRST_YEAR
    assert spec.last_year is None
    assert spec.measure_columns == CDC_OVERDOSE_MEASURE_COLUMNS
    assert spec.measure_aggregations == {"overdose_deaths_12mo": "extensive_sum"}
    assert spec.recommended_align == "point_in_time_jan_trailing_12_months"
    assert "provisional" in spec.notes.lower()
    assert "January rows" in spec.notes


def test_qcew_catalog_entry_declares_county_annual_totals_contract() -> None:
    spec = COVARIATE_SOURCE_SPECS[QCEW_SOURCE_ID]

    assert spec.provider == "bls"
    assert spec.product == "quarterly_census_of_employment_and_wages"
    assert spec.topic == "labor_market"
    assert spec.native_geo == "county"
    assert spec.first_year == QCEW_FIRST_YEAR
    assert spec.last_year is None
    assert spec.measure_columns == QCEW_MEASURE_COLUMNS
    assert spec.measure_aggregations == {
        "annual_avg_emplvl": "extensive_sum",
        "total_annual_wages": "extensive_sum",
        "annual_avg_estabs": "extensive_sum",
    }
    assert spec.recommended_align == "calendar_year"
    assert "Own=0" in spec.notes
    assert "NAICS=10" in spec.notes


def test_vera_catalog_entries_document_distinct_jail_and_prison_windows() -> None:
    jail = COVARIATE_SOURCE_SPECS[VERA_JAIL_SOURCE_ID]
    prison = COVARIATE_SOURCE_SPECS[VERA_PRISON_SOURCE_ID]

    assert jail.provider == "vera"
    assert jail.product == "incarceration_trends_jail"
    assert jail.first_year == VERA_JAIL_RELIABLE_FIRST_YEAR
    assert jail.last_year == VERA_JAIL_RELIABLE_LAST_YEAR
    assert jail.measure_columns == VERA_JAIL_MEASURE_COLUMNS
    assert "1999-2023" in jail.notes
    assert "Connecticut" in jail.notes

    assert prison.provider == "vera"
    assert prison.product == "incarceration_trends_prison"
    assert prison.first_year == VERA_PRISON_RELIABLE_FIRST_YEAR
    assert prison.last_year == VERA_PRISON_LAST_YEAR
    assert prison.measure_columns == VERA_PRISON_MEASURE_COLUMNS
    assert "1984-2019" in prison.notes
    assert "pre-1984" in prison.notes


def test_saiz_static_msa_covariate_ingests_and_aggregates(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    monkeypatch.setattr(
        "hhplab.covariates.ingest.read_msa_definitions",
        lambda _definition_version: pd.DataFrame(
            {
                "msa_id": ["12060", "99999"],
                "msa_name": ["Atlanta-Sandy Springs-Roswell, GA", "No Match, ZZ"],
            }
        ),
    )
    raw = tmp_path / "saiz.dta"
    pd.DataFrame(
        {
            "msanecma": [520.0],
            "population": [4_112_000],
            "msaname": ["Atlanta, GA (MSA)"],
            "WRLURI": [0.0349],
            "FLAT_SHARE_50_15": [99.0],
            "S_LAND_50": [100.0],
            "lu11": [0.01],
            "lu91": [0.02],
            "lu92": [0.03],
            "unaval": [0.0408],
            "elasticity": [2.55],
        }
    ).to_stata(raw, write_index=False)

    contract = validate_saiz_source_contract(raw)
    assert contract.required_raw_columns == SAIZ_REQUIRED_RAW_COLUMNS

    read_stata_calls: list[Path] = []
    original_read_stata = pd.read_stata

    def read_stata_spy(path, *args, **kwargs):
        read_stata_calls.append(Path(path))
        return original_read_stata(path, *args, **kwargs)

    monkeypatch.setattr(pd, "read_stata", read_stata_spy)

    curated = ingest_covariate_source(
        SAIZ_SOURCE_ID,
        raw,
        output_dir=tmp_path,
        force=True,
    )
    assert read_stata_calls == [raw]

    panel = aggregate_covariate_source(
        SAIZ_SOURCE_ID,
        output_dir=tmp_path,
        target_geo="msa",
        force=True,
    )

    assert curated.name == "covariate__saiz_supply_elasticity__Y2010-2010.parquet"
    assert panel.name == "covariate_panel__saiz_supply_elasticity__Y2010-2010.parquet"
    result = pd.read_parquet(panel).set_index("msa_id")
    assert result.index.tolist() == ["12060"]
    assert set(SAIZ_MEASURE_COLUMNS) <= set(result.columns)
    assert result.loc["12060", "saiz_elasticity"] == pytest.approx(2.55)
    assert result.loc["12060", "saiz_inverse_elasticity"] == pytest.approx(1 / 2.55)
    provenance = read_provenance(curated)
    assert provenance is not None
    assert provenance.extra["matched_msa_count"] == 1
    assert provenance.extra["unmatched_msa_count"] == 1

    research_years = list(range(2015, 2026))
    research_panel = aggregate_covariate_source(
        SAIZ_SOURCE_ID,
        curated_path=curated,
        output_dir=tmp_path,
        years=research_years,
        target_geo="msa",
        force=True,
    )
    assert research_panel.name == "covariate_panel__saiz_supply_elasticity__Y2015-2025.parquet"

    research = pd.read_parquet(research_panel).set_index(["msa_id", "year"])
    expected_index = pd.MultiIndex.from_product(
        [["12060"], research_years],
        names=["msa_id", "year"],
    )
    assert list(research.index) == list(expected_index)
    assert research["saiz_elasticity"].tolist() == pytest.approx([2.55] * 11)
    assert research["source_estimate_year"].tolist() == [SAIZ_ESTIMATE_YEAR] * 11
    assert research["static_year_policy"].tolist() == ["carry_forward"] * 11
    research_provenance = read_provenance(research_panel)
    assert research_provenance is not None
    assert research_provenance.extra["static_year_policy"] == {
        "policy": "carry_forward_static_estimate_to_requested_years",
        "source_year": SAIZ_ESTIMATE_YEAR,
        "target_years": research_years,
    }

    # The catalog path exists, but the requested carry-forward range is new.
    args = [
        "aggregate", "covariate", "--source", SAIZ_SOURCE_ID, "--target-geo", "msa",
        "--curated-path", str(curated), "--output-dir", str(tmp_path),
        "--years", "2017-2019", "--json",
    ]
    first = runner.invoke(app, args)
    assert first.exit_code == 0, first.output
    built = json.loads(first.output)
    assert built["rebuilt"] and not built["skipped_existing_output"]
    contiguous = Path(built["output_path"])
    sparse = aggregate_covariate_source(
        SAIZ_SOURCE_ID, curated_path=curated, output_dir=tmp_path, target_geo="msa",
        years=[2017, 2019],
    )
    assert sparse != contiguous
    assert pd.read_parquet(sparse).year.tolist() == [2017, 2019]
    assert pd.read_parquet(contiguous).year.tolist() == [2017, 2018, 2019]
    cached = json.loads(runner.invoke(app, args).output)
    assert cached["skipped_existing_output"] and not cached["rebuilt"]
    assert cached["output_path"] == built["output_path"]
    # Legacy outputs have no validated request identity, even with the same filename.
    legacy_dir = tmp_path / "legacy"
    legacy_dir.mkdir()
    legacy = legacy_dir / contiguous.name
    pd.DataFrame({"legacy": [1]}).to_parquet(legacy)
    saved = legacy.read_bytes()
    rebuilt = aggregate_covariate_source(
        SAIZ_SOURCE_ID, curated_path=curated, output_dir=legacy_dir, target_geo="msa",
        years=[2017, 2018, 2019], force=True,
    )
    assert rebuilt != legacy
    assert legacy.read_bytes() == saved


def test_saiz_ingest_rejects_wrong_extension_before_stata_read(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw = tmp_path / "saiz.csv"
    raw.write_text("msaname,elasticity\nAtlanta,2.55\n")

    def read_stata_should_not_run(*args, **kwargs):
        raise AssertionError("Saiz extension validation should run before read_stata")

    monkeypatch.setattr(pd, "read_stata", read_stata_should_not_run)

    with pytest.raises(
        ValueError,
        match=r"Unsupported Saiz source type '\.csv'",
    ):
        ingest_covariate_source(
            SAIZ_SOURCE_ID,
            raw,
            output_dir=tmp_path,
            force=True,
        )


def test_mpi_contract_declares_workbook_schema_and_geography_rules() -> None:
    """MPI ingest has a written contract before parser implementation."""
    assert MPI_WORKBOOK_GLOB.endswith("*.xlsx")
    assert MPI_REQUIRED_SHEETS == (MPI_STATE_SHEET, MPI_COUNTY_SHEET)
    assert MPI_MEASURE_COLUMNS == (
        "unauthorized_immigrant_population",
        "unauthorized_immigrant_share_of_us_total",
    )
    assert "county_fips" in MPI_CURATED_COUNTY_COLUMNS
    assert "exclusion_reason" in MPI_RAW_COUNTY_COLUMNS
    assert "is_us_total" in MPI_RAW_STATE_COLUMNS
    assert any("MSAs" in rule for rule in MPI_GEOGRAPHY_RULES)
    assert any("independent city" in rule for rule in MPI_GEOGRAPHY_RULES)
    assert any("Alaska municipality" in rule for rule in MPI_GEOGRAPHY_RULES)
    spec = COVARIATE_SOURCE_SPECS[MPI_SOURCE_ID]
    assert spec.first_year == MPI_ESTIMATE_YEAR
    assert spec.last_year == MPI_ESTIMATE_YEAR
    assert set(MPI_MEASURE_COLUMNS) <= set(spec.measure_columns)


def test_irs_soi_catalog_declares_county_migration_contract() -> None:
    spec = COVARIATE_SOURCE_SPECS[IRS_SOI_SOURCE_ID]

    assert spec.first_year == 2011
    assert spec.last_year is None
    assert spec.native_geo == "county"
    assert spec.measure_columns == IRS_SOI_COUNTY_MEASURE_COLUMNS
    assert set(spec.measure_aggregations) == set(IRS_SOI_COUNTY_MEASURE_COLUMNS)
    assert set(spec.measure_aggregations.values()) == {"extensive_sum"}


def test_qcew_ingest_filters_official_county_rows_and_derives_year_token(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw_dir = _write_qcew_fixture_dir(tmp_path)

    curated = ingest_covariate_source(
        QCEW_SOURCE_ID,
        raw_dir,
        output_dir=tmp_path,
        force=True,
    )

    assert curated.name == "covariate__qcew__Y2022-2023.parquet"
    county = pd.read_parquet(curated).set_index(["county_fips", "year"])
    assert set(QCEW_MEASURE_COLUMNS) <= set(county.columns)
    assert set(QCEW_DERIVED_MEASURE_COLUMNS) <= set(county.columns)
    assert list(county.index) == [("01001", 2022), ("01001", 2023)]
    assert county.loc[("01001", 2022), "annual_avg_emplvl"] == pytest.approx(100.0)
    assert county.loc[("01001", 2022), "total_annual_wages"] == pytest.approx(5_200_000.0)
    assert county.loc[("01001", 2022), "annual_avg_estabs"] == pytest.approx(10.0)
    assert county.loc[("01001", 2022), "annual_avg_weekly_wage"] == pytest.approx(1_000.0)
    assert county.loc[("01001", 2022), "avg_annual_pay"] == pytest.approx(52_000.0)
    provenance = read_provenance(curated)
    assert provenance is not None
    assert provenance.extra["years_present"] == [2022, 2023]
    assert provenance.extra["year_range_token_policy"] == "derived_from_staged_file_years"
    assert provenance.extra["source_layout_policy"] == "bls_qcew_county_high_level_annual"
    assert provenance.extra["filters"] == {
        "own_code": "0",
        "industry_code": "10",
        "qtr": "A",
        "county_selector": {"agglvl_code": "70", "or_area_type": "county"},
    }
    assert provenance.extra["raw_files"] == ["qcew_2022.csv", "qcew_2023.csv"]


def test_irs_soi_ingest_writes_county_and_pair_artifacts_with_provenance(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw_dir = _write_irs_soi_fixture_dir(tmp_path)

    curated = ingest_covariate_source(
        IRS_SOI_SOURCE_ID,
        raw_dir,
        output_dir=tmp_path,
        force=True,
    )

    assert curated.name == "covariate__irs_soi_migration__Y2022-2022.parquet"
    county = pd.read_parquet(curated)
    la = county.set_index("county_fips").loc["06037"]
    assert la["year"] == 2022
    assert la["inflow_returns"] == 11
    assert la["inflow_exemptions"] == 22
    assert la["inflow_agi_thousands"] == 330
    assert la["outflow_returns"] == 7
    assert la["outflow_exemptions"] == 14
    assert la["outflow_agi_thousands"] == 210
    assert la["other_flows_inflow_returns"] == 3
    assert la["other_flows_outflow_returns"] == 4

    provenance = read_provenance(curated)
    assert provenance is not None
    assert provenance.extra["source_id"] == IRS_SOI_SOURCE_ID
    assert provenance.extra["year_convention"].startswith("later filing year")
    assert provenance.extra["skipped_reasons"] == {
        "summary_pseudo_state_row": 3,
        "same_county_non_migrant": 2,
        "state_total_row": 1,
    }
    assert "summary_rows" not in provenance.extra
    assert len(provenance.extra["summary_rows_preview"]) == 6
    assert provenance.extra["summary_row_counts"] == [
        {
            "year": 2022,
            "perspective": "inflow",
            "exclusion_reason": "same_county_non_migrant",
            "row_count": 1,
        },
        {
            "year": 2022,
            "perspective": "inflow",
            "exclusion_reason": "state_total_row",
            "row_count": 1,
        },
        {
            "year": 2022,
            "perspective": "inflow",
            "exclusion_reason": "summary_pseudo_state_row",
            "row_count": 2,
        },
        {
            "year": 2022,
            "perspective": "outflow",
            "exclusion_reason": "same_county_non_migrant",
            "row_count": 1,
        },
        {
            "year": 2022,
            "perspective": "outflow",
            "exclusion_reason": "summary_pseudo_state_row",
            "row_count": 1,
        },
    ]
    pair_path = Path(provenance.extra["pair_output_path"])
    assert pair_path.name == "covariate_pairs__irs_soi_migration__Y2022-2022.parquet"
    pairs = pd.read_parquet(pair_path)
    assert set(IRS_SOI_PAIR_MEASURE_COLUMNS) <= set(pairs.columns)
    assert pairs[
        ["year", "origin_county_fips", "destination_county_fips", "migration_returns"]
    ].to_dict(orient="records") == [
        {
            "year": 2022,
            "origin_county_fips": "06037",
            "destination_county_fips": "12086",
            "migration_returns": 7,
        },
        {
            "year": 2022,
            "origin_county_fips": "12086",
            "destination_county_fips": "06037",
            "migration_returns": 11,
        },
    ]
    pair_provenance = read_provenance(pair_path)
    assert pair_provenance is not None
    assert pair_provenance.extra["dataset_type"] == "expanded_covariate_pair"
    assert pair_provenance.extra["county_output_path"] == str(curated)
    assert pair_provenance.extra["years_present"] == [2022]
    assert pair_provenance.extra["year_range_token_policy"] == "derived_from_staged_file_years"
    assert pair_provenance.extra["pair_reconciliation_mismatch_count"] == 0


def test_irs_soi_ingest_reports_pair_reconciliation_mismatches(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """Duplicate pair rows with differing perspective values are preserved in provenance."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw_dir = tmp_path / "irs_soi"
    raw_dir.mkdir()
    inflow_row = IRS_SOI_ROW_TRUTH_TABLE["inflow_flow"]["row"]
    outflow_row = {
        **IRS_SOI_ROW_TRUTH_TABLE["inflow_flow"]["row"],
        "n1": "12",
        "n2": "24",
        "agi": "360",
    }
    pd.DataFrame([inflow_row]).to_csv(raw_dir / "countyinflow2122.csv", index=False)
    pd.DataFrame([outflow_row]).to_csv(raw_dir / "countyoutflow2122.csv", index=False)

    curated = ingest_covariate_source(
        IRS_SOI_SOURCE_ID,
        raw_dir,
        output_dir=tmp_path,
        force=True,
    )

    provenance = read_provenance(curated)
    assert provenance is not None
    assert provenance.extra["pair_reconciliation_mismatch_count"] == 1
    assert provenance.extra["pair_reconciliation_mismatches_preview"] == [
        {
            "year": 2022,
            "origin_county_fips": "12086",
            "destination_county_fips": "06037",
            "mismatch_fields": ["returns", "exemptions", "agi_thousands"],
            "preferred_perspective": "inflow",
            "inflow_returns": 11,
            "outflow_returns": 12,
            "inflow_exemptions": 22,
            "outflow_exemptions": 24,
            "inflow_agi_thousands": 330,
            "outflow_agi_thousands": 360,
        }
    ]
    pairs = pd.read_parquet(Path(provenance.extra["pair_output_path"]))
    assert pairs.loc[0, "migration_returns"] == 11


def test_irs_soi_ingest_sums_duplicate_pair_rows_within_perspective(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw_dir = tmp_path / "irs_soi"
    raw_dir.mkdir()
    duplicate_inflow_row = {
        **IRS_SOI_ROW_TRUTH_TABLE["inflow_flow"]["row"],
        "n1": "5",
        "n2": "10",
        "agi": "50",
    }
    pd.DataFrame(
        [IRS_SOI_ROW_TRUTH_TABLE["inflow_flow"]["row"], duplicate_inflow_row]
    ).to_csv(raw_dir / "countyinflow2122.csv", index=False)
    pd.DataFrame([IRS_SOI_ROW_TRUTH_TABLE["outflow_flow"]["row"]]).to_csv(
        raw_dir / "countyoutflow2122.csv",
        index=False,
    )

    curated = ingest_covariate_source(
        IRS_SOI_SOURCE_ID,
        raw_dir,
        output_dir=tmp_path,
        force=True,
    )

    county = pd.read_parquet(curated).set_index("county_fips")
    assert county.loc["06037", "inflow_returns"] == 16
    assert county.loc["06037", "inflow_exemptions"] == 32
    assert county.loc["06037", "inflow_agi_thousands"] == 380

    provenance = read_provenance(curated)
    assert provenance is not None
    pairs = pd.read_parquet(Path(provenance.extra["pair_output_path"]))
    inflow_pair = pairs.set_index(
        ["origin_county_fips", "destination_county_fips"]
    ).loc[("12086", "06037")]
    assert inflow_pair["migration_returns"] == 16
    assert inflow_pair["migration_exemptions"] == 32
    assert inflow_pair["migration_agi_thousands"] == 380


def test_irs_soi_ingest_rejects_missing_or_renamed_columns(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw_dir = tmp_path / "irs_soi"
    raw_dir.mkdir()
    pd.DataFrame(
        [
            {
                "y2_statefips": "06",
                "y2_countyfips": "037",
                "y1_statefips": "12",
                "y1_countyfips": "086",
                "n1": "1",
                "n2": "2",
            }
        ]
    ).to_csv(raw_dir / "countyinflow2122.csv", index=False)
    pd.DataFrame([IRS_SOI_ROW_TRUTH_TABLE["outflow_flow"]["row"]]).to_csv(
        raw_dir / "countyoutflow2122.csv",
        index=False,
    )

    with pytest.raises(ValueError, match="missing required columns"):
        ingest_covariate_source(
            IRS_SOI_SOURCE_ID,
            raw_dir,
            output_dir=tmp_path,
            force=True,
        )


def test_mpi_workbook_contract_accepts_expected_layout(tmp_path: Path) -> None:
    """Workbook validation checks the stable MPI sheet and header contract."""
    workbook_path = _write_mpi_contract_workbook(tmp_path)

    contract = validate_mpi_workbook_contract(workbook_path)

    assert contract.source_id == MPI_SOURCE_ID
    assert contract.required_sheets == MPI_REQUIRED_SHEETS
    assert contract.curated_county_columns == MPI_CURATED_COUNTY_COLUMNS


def test_mpi_workbook_contract_rejects_unsupported_layout(tmp_path: Path) -> None:
    """Workbook drift should fail with an actionable contract update message."""
    workbook_path = _write_mpi_contract_workbook(
        tmp_path,
        county_headers=("State", "County", "Unexpected Estimate", "Share"),
    )

    with pytest.raises(ValueError, match="Update the MPI source contract"):
        validate_mpi_workbook_contract(workbook_path)


def test_mpi_xlsx_ingest_writes_resolved_counties_with_provenance(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """MPI XLSX ingest writes canonical county rows and records skipped rows."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    workbook_path = _write_mpi_contract_workbook(
        tmp_path,
        county_rows=[
            MPI_XLSX_ROW_TRUTH_TABLE["us_total"]["row"],
            MPI_XLSX_ROW_TRUTH_TABLE["resolved_county"]["row"],
            MPI_XLSX_ROW_TRUTH_TABLE["hyphenated_county"]["row"],
            MPI_XLSX_ROW_TRUTH_TABLE["multi_county"]["row"],
        ],
    )
    county_reference = tmp_path / "pep_county_reference.csv"
    pd.DataFrame(
        {
            "STNAME": ["California", "Florida"],
            "CTYNAME": ["Los Angeles County", "Miami-Dade County"],
            "STATE": [6, 12],
            "COUNTY": [37, 86],
        }
    ).to_csv(county_reference, index=False)

    curated = ingest_covariate_source(
        MPI_SOURCE_ID,
        workbook_path,
        output_dir=tmp_path,
        county_reference_path=county_reference,
        force=True,
    )

    result = pd.read_parquet(curated)
    assert curated.name == "covariate__mpi_unauthorized_immigrants__Y2023-2023.parquet"
    assert result["county_fips"].tolist() == ["06037", "12086"]
    assert result["geo_id"].tolist() == ["06037", "12086"]
    assert result["state_fips"].tolist() == ["06", "12"]
    assert result["unauthorized_immigrant_population"].tolist() == [1_101_000, 135_000]
    assert result["source_sheet"].tolist() == [MPI_COUNTY_SHEET, MPI_COUNTY_SHEET]
    provenance = read_provenance(curated)
    assert provenance is not None
    assert provenance.extra["source_id"] == MPI_SOURCE_ID
    assert provenance.extra["rows_written"] == 2
    assert provenance.extra["skipped_rows"] == 2
    assert provenance.extra["skipped_reasons"] == {"us_total": 1, "multi_county_row": 1}


def test_mpi_xlsx_ingest_rejects_unmapped_counties(tmp_path: Path, monkeypatch) -> None:
    """Unmapped source county labels fail before writing empty curated artifacts."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    workbook_path = _write_mpi_contract_workbook(
        tmp_path,
        county_rows=[MPI_XLSX_ROW_TRUTH_TABLE["unmapped_county"]["row"]],
    )
    county_reference = tmp_path / "pep_county_reference.csv"
    pd.DataFrame(
        {
            "STNAME": ["California"],
            "CTYNAME": ["Los Angeles County"],
            "STATE": [6],
            "COUNTY": [37],
        }
    ).to_csv(county_reference, index=False)

    with pytest.raises(ValueError, match="no county rows with resolved county_fips"):
        ingest_covariate_source(
            MPI_SOURCE_ID,
            workbook_path,
            output_dir=tmp_path,
            county_reference_path=county_reference,
            force=True,
        )


def test_mpi_default_county_reference_uses_configured_raw_root(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """Default MPI county references should not depend on the process CWD."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    asset_root = tmp_path / "assets"
    pep_raw = asset_root / "raw" / "pep"
    pep_raw.mkdir(parents=True)
    pd.DataFrame(
        {
            "STNAME": ["California"],
            "CTYNAME": ["Los Angeles County"],
            "STATE": [6],
            "COUNTY": [37],
        }
    ).to_csv(pep_raw / "pep_county__v2020__fixture.csv", index=False)
    workbook_path = _write_mpi_contract_workbook(
        tmp_path,
        county_rows=[MPI_XLSX_ROW_TRUTH_TABLE["resolved_county"]["row"]],
    )
    cwd = tmp_path / "elsewhere"
    cwd.mkdir()
    monkeypatch.setenv("HHPLAB_ASSET_STORE_ROOT", str(asset_root))
    monkeypatch.chdir(cwd)

    curated = ingest_covariate_source(
        MPI_SOURCE_ID,
        workbook_path,
        output_dir=tmp_path,
        force=True,
    )

    result = pd.read_parquet(curated)
    assert result["county_fips"].tolist() == ["06037"]
    provenance = read_provenance(curated)
    assert provenance is not None
    assert provenance.extra["county_reference_path"] == [
        str(pep_raw / "pep_county__v2020__fixture.csv")
    ]


def test_cli_ingests_mpi_xlsx_with_json_warnings(tmp_path: Path, monkeypatch) -> None:
    """CLI reports MPI output path, measures, and skipped workbook rows as JSON."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    workbook_path = _write_mpi_contract_workbook(
        tmp_path,
        county_rows=[
            MPI_XLSX_ROW_TRUTH_TABLE["us_total"]["row"],
            MPI_XLSX_ROW_TRUTH_TABLE["resolved_county"]["row"],
        ],
    )
    county_reference = tmp_path / "pep_county_reference.csv"
    pd.DataFrame(
        {
            "STNAME": ["California"],
            "CTYNAME": ["Los Angeles County"],
            "STATE": [6],
            "COUNTY": [37],
        }
    ).to_csv(county_reference, index=False)

    result = runner.invoke(
        app,
        [
            "ingest",
            "covariate",
            "--source",
            MPI_SOURCE_ID,
            "--raw-path",
            str(workbook_path),
            "--county-reference-path",
            str(county_reference),
            "--output-dir",
            str(tmp_path),
            "--force",
            "--json",
        ],
    )

    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["status"] == "ok"
    assert payload["source_id"] == MPI_SOURCE_ID
    assert payload["row_count"] == 1
    assert payload["measure_columns"] == list(MPI_MEASURE_COLUMNS)
    assert payload["skipped_rows"] == 1
    assert payload["warnings"] == {"us_total": 1}


def test_hud_psh_xlsx_ingest_reads_official_workbook_layout(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """HUD PSH ingest should accept the official county workbook layout directly."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    workbook_path = _write_hud_psh_workbook(
        tmp_path,
        year=2023,
        workbook_name="COUNTY_2023_2020census.xlsx",
        include_quarter=True,
        county_rows=[
            ["County", "Summary of All HUD Programs", 1001, 248],
            ["County", "Housing Choice Vouchers", 1001, 90],
            ["County", "Public Housing", 1001, 106],
            ["County", "Summary of All HUD Programs", 72003, 425],
            ["County", "Housing Choice Vouchers", 72003, 124],
        ],
    )

    curated = ingest_covariate_source("hud_psh", workbook_path, output_dir=tmp_path, force=True)

    result = pd.read_parquet(curated).sort_values(["county_fips", "year"]).reset_index(drop=True)
    assert curated.name == "covariate__hud_psh__Y2000-ongoing.parquet"
    assert result["county_fips"].tolist() == ["01001", "72003"]
    assert result["geo_id"].tolist() == ["01001", "72003"]
    assert result["state_fips"].tolist() == ["01", "72"]
    assert result["year"].tolist() == [2023, 2023]
    assert result["subsidized_households"].tolist() == pytest.approx([248.0, 425.0])
    assert result["housing_choice_vouchers"].tolist() == pytest.approx([90.0, 124.0])
    provenance = read_provenance(curated)
    assert provenance is not None
    assert provenance.extra["years_present"] == [2023]
    assert provenance.extra["raw_files"] == ["COUNTY_2023_2020census.xlsx"]
    assert provenance.extra["source_layout_policy"] == "official_hud_psh_county_workbook"


def test_hud_psh_directory_ingest_combines_multiple_workbooks(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """HUD PSH directory ingest should combine multiple annual county workbooks."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw_dir = tmp_path / "hud_psh"
    raw_dir.mkdir()
    _write_hud_psh_workbook(
        raw_dir,
        year=2010,
        workbook_name="COUNTY_2010.xlsx",
        include_quarter=False,
        county_rows=[
            ["County", "Summary of All HUD Programs", 1001, 200],
            ["County", "Housing Choice Vouchers", 1001, 80],
        ],
    )
    _write_hud_psh_workbook(
        raw_dir,
        year=2023,
        workbook_name="COUNTY_2023_2020census.xlsx",
        include_quarter=True,
        county_rows=[
            ["County", "Summary of All HUD Programs", 1001, 248],
            ["County", "Housing Choice Vouchers", 1001, 90],
        ],
    )

    curated = ingest_covariate_source("hud_psh", raw_dir, output_dir=tmp_path, force=True)

    result = pd.read_parquet(curated).sort_values(["county_fips", "year"]).reset_index(drop=True)
    assert result["year"].tolist() == [2010, 2023]
    assert result["subsidized_households"].tolist() == pytest.approx([200.0, 248.0])
    assert result["housing_choice_vouchers"].tolist() == pytest.approx([80.0, 90.0])
    provenance = read_provenance(curated)
    assert provenance is not None
    assert provenance.extra["years_present"] == [2010, 2023]
    assert provenance.extra["raw_files"] == ["COUNTY_2010.xlsx", "COUNTY_2023_2020census.xlsx"]


def test_cli_ingests_hud_psh_xlsx_with_json_payload(tmp_path: Path, monkeypatch) -> None:
    """CLI should report canonical HUD PSH workbook ingest results as JSON."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    workbook_path = _write_hud_psh_workbook(
        tmp_path,
        year=2022,
        workbook_name="COUNTY_2022_2020census.xlsx",
        include_quarter=True,
        county_rows=[
            ["County", "Summary of All HUD Programs", 1001, 248],
            ["County", "Housing Choice Vouchers", 1001, 90],
        ],
    )

    result = runner.invoke(
        app,
        [
            "ingest",
            "covariate",
            "--source",
            "hud_psh",
            "--raw-path",
            str(workbook_path),
            "--output-dir",
            str(tmp_path),
            "--force",
            "--json",
        ],
    )

    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["status"] == "ok"
    assert payload["source_id"] == "hud_psh"
    assert payload["row_count"] == 1
    assert payload["measure_columns"] == ["subsidized_households", "housing_choice_vouchers"]
    assert payload["skipped_rows"] == 0
    assert payload["warnings"] == {}


def test_cli_ingests_irs_soi_directory_with_json_pair_path(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw_dir = _write_irs_soi_fixture_dir(tmp_path)

    result = runner.invoke(
        app,
        [
            "ingest",
            "covariate",
            "--source",
            IRS_SOI_SOURCE_ID,
            "--raw-path",
            str(raw_dir),
            "--output-dir",
            str(tmp_path),
            "--force",
            "--json",
        ],
    )

    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["status"] == "ok"
    assert payload["source_id"] == IRS_SOI_SOURCE_ID
    assert payload["row_count"] == 2
    assert payload["pair_rows"] == 2
    assert payload["pair_output_path"].endswith(
        "covariate_pairs__irs_soi_migration__Y2022-2022.parquet"
    )
    assert payload["warnings"] == {
        "summary_pseudo_state_row": 3,
        "same_county_non_migrant": 2,
        "state_total_row": 1,
    }


@pytest.mark.parametrize(
    "source_id,raw_data,target_geo,expected_geo_ids",
    BRANCH_ROUNDTRIP_CASES,
)
def test_covariate_ingest_and_native_aggregate_branches(
    source_id: str,
    raw_data: dict[str, list],
    target_geo: str,
    expected_geo_ids: list[str],
    tmp_path: Path,
    monkeypatch,
) -> None:
    """All expanded covariate geography branches should normalize and aggregate natively."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw = tmp_path / f"{source_id}.csv"
    pd.DataFrame(raw_data).to_csv(raw, index=False)

    curated = ingest_covariate_source(source_id, raw, output_dir=tmp_path, force=True)
    curated_df = pd.read_parquet(curated)
    assert curated_df["geo_type"].unique().tolist() == [target_geo]
    assert curated_df["geo_id"].tolist() == expected_geo_ids
    if source_id == "kff_medicaid_expansion":
        assert curated_df["state"].tolist() == ["AL", "CA"]
        assert curated_df["state_fips"].tolist() == ["01", "06"]

    panel = aggregate_covariate_source(
        source_id,
        curated_path=curated,
        output_dir=tmp_path,
        target_geo=target_geo,
        force=True,
    )
    panel_df = pd.read_parquet(panel)
    assert panel_df["geo_id"].tolist() == expected_geo_ids


def test_state_covariate_rejects_unknown_state(tmp_path: Path, monkeypatch) -> None:
    """Unrecognized state labels should fail before incompatible geo_ids are written."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw = tmp_path / "kff.csv"
    pd.DataFrame(
        {
            "state": ["Atlantis"],
            "year": [2020],
            "medicaid_expansion_adopted": [0],
        }
    ).to_csv(raw, index=False)

    with pytest.raises(ValueError, match="unrecognized state value 'Atlantis'"):
        ingest_covariate_source(
            "kff_medicaid_expansion",
            raw,
            output_dir=tmp_path,
            force=True,
        )


def test_ingest_and_aggregate_county_covariate_roundtrip(tmp_path: Path, monkeypatch) -> None:
    """Staged provider CSVs become curated and panel-ready Parquet."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw = tmp_path / "evictions.csv"
    pd.DataFrame(
        {
            "fips": ["1001", "01003"],
            "year": [2020, 2021],
            "eviction_filings": [120, 140],
            "eviction_rate": [2.5, 2.7],
        }
    ).to_csv(raw, index=False)

    curated = ingest_covariate_source(
        "eviction_lab",
        raw,
        output_dir=tmp_path,
        force=True,
    )
    curated_df = pd.read_parquet(curated)

    assert curated.name == "covariate__eviction_lab__Y2000-ongoing.parquet"
    assert curated_df["geo_type"].tolist() == ["county", "county"]
    assert curated_df["county_fips"].tolist() == ["01001", "01003"]
    assert curated_df["eviction_filings"].tolist() == [120, 140]
    provenance = read_provenance(curated)
    assert provenance is not None
    assert provenance.extra["dataset_type"] == "expanded_covariate"
    assert provenance.extra["source_id"] == "eviction_lab"

    with pytest.raises(ValueError, match="cannot be emitted as coc panel-ready data"):
        aggregate_covariate_source(
            "eviction_lab",
            curated_path=curated,
            output_dir=tmp_path,
            years=[2021],
            force=True,
        )

    panel = aggregate_covariate_source(
        "eviction_lab",
        curated_path=curated,
        output_dir=tmp_path,
        years=[2021],
        target_geo="county",
        force=True,
    )
    panel_df = pd.read_parquet(panel)
    assert panel.name.startswith("covariate_panel__eviction_lab__Y2000-ongoing@Gcounty_R")
    assert panel_df["geo_id"].tolist() == ["01003"]
    assert panel_df["year"].tolist() == [2021]
    panel_provenance = read_provenance(panel)
    assert panel_provenance is not None
    assert panel_provenance.extra["dataset_type"] == "expanded_covariate_panel"
    assert panel_provenance.extra["target_geo"] == "county"


def test_ingest_eviction_lab_national_public_estimate_schema(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """The official Eviction Lab county-estimate file should ingest without a pre-clean step."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw = tmp_path / "county_eviction_estimates_2000_2018.csv"
    pd.DataFrame(
        {
            "state": ["Alabama", "Alabama"],
            "county": ["Autauga County", "Baldwin County"],
            "FIPS_state": ["01", "01"],
            "FIPS_county": ["01001", "01003"],
            "year": [2000, 2000],
            "renting_hh": [3074, 5000],
            "filings_estimate": [109, 300],
            "filings_ci_95_lower": [109, 280],
            "filings_ci_95_upper": [109, 320],
            "ind_filings_court_issued": [1, 1],
            "ind_filings_court_issued_LT": [0, 0],
            "hh_threat_estimate": [106, 250],
            "hh_threat_95_lower": [106, 240],
            "hh_threat_95_upper": [106, 260],
            "ind_hht_observed": [1, 1],
        }
    ).to_csv(raw, index=False)

    curated = ingest_covariate_source(
        "eviction_lab_national",
        raw,
        output_dir=tmp_path,
        force=True,
    )
    curated_df = pd.read_parquet(curated)

    assert curated_df["county_fips"].tolist() == ["01001", "01003"]
    assert curated_df["eviction_filings"].tolist() == [109, 300]
    assert curated_df["eviction_rate"].tolist() == pytest.approx(
        [109 / 3074 * 100, 300 / 5000 * 100]
    )


def test_covariate_outputs_pass_curated_layout_policy(tmp_path: Path, monkeypatch) -> None:
    """Covariate artifacts should use canonical names in a registered curated subdir."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw = tmp_path / "fmr.csv"
    pd.DataFrame(
        {
            "county_fips": ["01001"],
            "year": [2024],
            "fmr_0br": [750],
            "fmr_1br": [850],
            "fmr_2br": [1000],
            "fmr_3br": [1250],
            "fmr_4br": [1500],
        }
    ).to_csv(raw, index=False)
    curated_root = tmp_path / "curated"
    covariate_dir = curated_root / "covariates"

    curated = ingest_covariate_source(
        "hud_fmr",
        raw,
        output_dir=covariate_dir,
        force=True,
    )
    panel = aggregate_covariate_source(
        "hud_fmr",
        curated_path=curated,
        output_dir=covariate_dir,
        years=[2024],
        target_geo="county",
        force=True,
    )

    assert curated.name == "covariate__hud_fmr__Y2000-ongoing.parquet"
    assert panel.name.startswith("covariate_panel__hud_fmr__Y2000-ongoing@Gcounty_R")
    assert validate_curated_layout(curated_root) == []


def test_prism_tmin_basis_columns_sum_to_temperature() -> None:
    """PRISM tmin basis columns should be policy-threshold pieces of tmin_c."""
    df = pd.DataFrame({"tmin_c": [-3.0, 2.0, 7.0]})

    result = derive_prism_temperature_basis(df)

    assert result["tmin_below_freezing"].tolist() == [-3.0, 0.0, 0.0]
    assert result["tmin_code_blue_band"].tolist() == [0.0, 2.0, EMERGENCY_SHELTER_ACTIVATION_C]
    assert result["tmin_above_code_blue"].tolist() == pytest.approx([0.0, 0.0, 2.6])
    total = (
        result["tmin_below_freezing"]
        + result["tmin_code_blue_band"]
        + result["tmin_above_code_blue"]
    )
    assert total.tolist() == pytest.approx(result["tmin_c"].tolist())


def test_prism_county_covariate_aggregates_to_msa_with_population_weights(
    tmp_path: Path,
) -> None:
    """County-native PRISM tmin rolls up to MSA-year rows with PEP population weights."""
    curated = tmp_path / "prism_county_monthly__tmin__Y2024M01@C2023.parquet"
    pd.DataFrame(
        {
            "geo_type": ["county", "county", "county"],
            "geo_id": ["01001", "01003", "02001"],
            "county_fips": ["01001", "01003", "02001"],
            "year": [2024, 2024, 2024],
            "month": [1, 1, 1],
            "tmin_c": [0.0, 10.0, -2.0],
        }
    ).to_parquet(curated)
    population = tmp_path / "pep_county__v2024.parquet"
    pd.DataFrame(
        {
            "county_fips": ["01001", "01003", "02001"],
            "year": [2024, 2024, 2024],
            "population": [100.0, 300.0, 500.0],
        }
    ).to_parquet(population)
    data_root = tmp_path / "data"
    msa_dir = data_root / "curated" / "msa"
    msa_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "msa_id": ["11111", "11111", "22222"],
            "cbsa_code": ["11111", "11111", "22222"],
            "county_fips": ["01001", "01003", "02001"],
            "definition_version": ["test_msa_v1", "test_msa_v1", "test_msa_v1"],
        }
    ).to_parquet(msa_dir / "msa_county_membership__test_msa_v1.parquet")

    panel = aggregate_covariate_source(
        "prism_tmin_january",
        curated_path=curated,
        output_dir=tmp_path,
        years=[2024],
        target_geo="msa",
        msa_definition_version="test_msa_v1",
        county_population_path=population,
        data_root=data_root,
        force=True,
    )

    result = pd.read_parquet(panel)
    by_msa = result.set_index("msa_id")
    assert by_msa.loc["11111", "tmin_c"] == pytest.approx(7.5)
    assert by_msa.loc["22222", "tmin_c"] == pytest.approx(-2.0)
    assert by_msa.loc["11111", "tmin_code_blue_band"] == pytest.approx(3.3)
    assert by_msa.loc["11111", "population_weight_denominator"] == pytest.approx(400.0)
    provenance = read_provenance(panel)
    assert provenance is not None
    assert provenance.geo_type == "msa"
    assert provenance.extra["target_geo"] == "msa"
    assert provenance.extra["msa_definition_version"] == "test_msa_v1"

    original = panel.read_bytes()
    args = dict(curated_path=curated, output_dir=tmp_path, years=[2024])
    metro = dict(
        **args, target_geo="msa", msa_definition_version="test_msa_v1",
        county_population_path=population, data_root=data_root,
    )
    source = "prism_tmin_january"
    county = aggregate_covariate_source(source, target_geo="county", **args)
    assert county != panel
    assert set(pd.read_parquet(county).geo_type) == {"county"}
    assert aggregate_covariate_source(source, **metro) == panel
    assert aggregate_covariate_source(source, target_geo="county", **args) == county
    filtered = aggregate_covariate_source(source, **metro, drop_below_min_coverage=True)
    assert filtered != panel
    with pytest.raises(ValueError, match="coverage"):
        aggregate_covariate_source(source, **metro, output_path=panel, min_coverage_ratio=.5)
    assert panel.read_bytes() == original
    updated = tmp_path / "different_county_input.parquet"
    pd.read_parquet(curated).assign(tmin_c=9.0).to_parquet(updated)
    other = aggregate_covariate_source(source, **{**metro, "curated_path": updated})
    assert other != panel
    assert pd.read_parquet(other).tmin_c.tolist() == [9.0, 9.0]


def test_irs_soi_pair_flows_aggregate_to_msa_without_internal_churn(
    tmp_path: Path,
) -> None:
    """IRS SOI MSA aggregation follows the documented pair-flow truth table."""
    assert "intra_msa_11111" in IRS_SOI_MSA_TRUTH_TABLE
    curated, _pairs, data_root = _write_irs_soi_msa_fixture(tmp_path)

    panel = aggregate_covariate_source(
        IRS_SOI_SOURCE_ID,
        curated_path=curated,
        output_dir=tmp_path,
        years=[2022],
        target_geo="msa",
        msa_definition_version="test_msa_v1",
        data_root=data_root,
        min_coverage_ratio=0.8,
        force=True,
    )

    assert panel.name == "covariate_panel__irs_soi_migration__Y2022-2022.parquet"
    result = pd.read_parquet(panel).set_index("msa_id")
    assert set(IRS_SOI_MSA_MEASURE_COLUMNS) <= set(result.columns)
    assert result.loc["11111", "inflow_returns"] == pytest.approx(17.0)
    assert result.loc["11111", "outflow_returns"] == pytest.approx(9.0)
    assert result.loc["11111", "net_returns"] == pytest.approx(8.0)
    assert result.loc["11111", "intra_msa_returns"] == pytest.approx(2.0)
    assert result.loc["11111", "suppressed_unallocated_inflow_returns"] == pytest.approx(1.0)
    assert result.loc["11111", "suppressed_unallocated_outflow_returns"] == pytest.approx(2.0)
    assert result.loc["11111", "coverage_ratio"] == pytest.approx(26.0 / 29.0)
    assert result.loc["22222", "inflow_returns"] == pytest.approx(8.0)
    assert result.loc["22222", "outflow_returns"] == pytest.approx(7.0)
    assert result.loc["22222", "net_returns"] == pytest.approx(1.0)
    assert result.loc["22222", "suppressed_unallocated_inflow_returns"] == pytest.approx(4.0)
    assert result.loc["22222", "coverage_ratio"] == pytest.approx(15.0 / 19.0)

    provenance = read_provenance(panel)
    assert provenance is not None
    assert provenance.extra["measure_columns"] == list(IRS_SOI_MSA_MEASURE_COLUMNS)
    assert provenance.extra["coverage_policy"]["below_threshold_count"] == 1
    assert provenance.extra["coverage_diagnostics"]["per_year_non_null_counts"]["2022"][
        "inflow_returns"
    ] == 2


def test_irs_soi_msa_aggregation_discovers_data_driven_year_token(
    tmp_path: Path,
) -> None:
    """IRS MSA aggregation should not fall back to the catalog Y2011-ongoing token."""
    _curated, _pairs, data_root = _write_irs_soi_msa_fixture(tmp_path)

    panel = aggregate_covariate_source(
        IRS_SOI_SOURCE_ID,
        output_dir=tmp_path,
        years=[2022],
        target_geo="msa",
        msa_definition_version="test_msa_v1",
        data_root=data_root,
        force=True,
    )

    assert panel.name == "covariate_panel__irs_soi_migration__Y2022-2022.parquet"
    result = pd.read_parquet(panel)
    assert sorted(result["msa_id"].unique()) == ["11111", "22222"]


def test_covariate_aggregation_requires_curated_path_when_year_tokens_are_ambiguous(
    tmp_path: Path,
) -> None:
    """Multi-candidate discovery should fail instead of silently picking stale data."""
    _curated, _pairs, data_root = _write_irs_soi_msa_fixture(tmp_path)
    pd.DataFrame({"x": [1]}).to_parquet(
        tmp_path / "covariate__irs_soi_migration__Y2021-2021.parquet"
    )

    with pytest.raises(ValueError, match="Pass --curated-path"):
        aggregate_covariate_source(
            IRS_SOI_SOURCE_ID,
            output_dir=tmp_path,
            years=[2022],
            target_geo="msa",
            msa_definition_version="test_msa_v1",
            data_root=data_root,
            force=True,
        )


def test_irs_soi_msa_zero_external_flow_has_missing_coverage_ratio(tmp_path: Path) -> None:
    """Zero denominator means coverage is unknown, not perfectly observed."""
    county_marginals = pd.DataFrame(
        {
            "county_fips": ["01001"],
            "year": [2022],
            "other_flows_inflow_returns": [0.0],
            "other_flows_inflow_exemptions": [0.0],
            "other_flows_inflow_agi_thousands": [0.0],
            "other_flows_outflow_returns": [0.0],
            "other_flows_outflow_exemptions": [0.0],
            "other_flows_outflow_agi_thousands": [0.0],
        }
    )
    pairs = pd.DataFrame(
        columns=[
            "year",
            "origin_county_fips",
            "destination_county_fips",
            "migration_returns",
            "migration_exemptions",
            "migration_agi_thousands",
        ]
    )
    pair_path = tmp_path / "covariate_pairs__irs_soi_migration__Y2022-2022.parquet"
    pairs.to_parquet(pair_path)
    membership = pd.DataFrame({"msa_id": ["11111"], "county_fips": ["01001"]})

    result = aggregate_irs_soi_migration_to_msa(
        county_marginals=county_marginals,
        pair_path=pair_path,
        msa_definition_version="test_msa_v1",
        msa_county_membership=membership,
    )

    assert len(result) == 1
    assert pd.isna(result.loc[0, "coverage_ratio"])
    assert result.loc[0, "suppressed_unallocated_returns"] == pytest.approx(0.0)


def test_irs_soi_msa_aggregation_aligns_legacy_ct_counties_to_planning_regions(
    tmp_path: Path,
) -> None:
    """Legacy CT IRS counties are area-allocated to planning-region MSA membership."""
    pair_path = tmp_path / "ct_pairs.parquet"
    pd.DataFrame(
        {
            "year": [2021, 2021, 2022],
            "origin_county_fips": ["01001", "09003", "01001"],
            "destination_county_fips": ["09001", "09001", "09110"],
            "migration_returns": [100.0, 40.0, 12.0],
            "migration_exemptions": [200.0, 80.0, 24.0],
            "migration_agi_thousands": [1000.0, 400.0, 120.0],
        }
    ).to_parquet(pair_path)
    county_marginals = pd.DataFrame(
        {
            "county_fips": ["09001", "09110"],
            "year": [2021, 2022],
            "other_flows_inflow_returns": [8.0, 2.0],
            "other_flows_inflow_exemptions": [16.0, 4.0],
            "other_flows_inflow_agi_thousands": [80.0, 20.0],
            "other_flows_outflow_returns": [0.0, 0.0],
            "other_flows_outflow_exemptions": [0.0, 0.0],
            "other_flows_outflow_agi_thousands": [0.0, 0.0],
        }
    )
    membership = pd.DataFrame(
        {
            "msa_id": ["25540", "25540"],
            "county_fips": ["09110", "09120"],
        }
    )
    ct_crosswalk = CtPlanningRegionCrosswalk(
        mapping=pd.DataFrame(
            {
                "legacy_county_fips": ["09001", "09001", "09003"],
                "planning_region_fips": ["09110", "09120", "09120"],
                "legacy_share": [0.75, 0.25, 1.0],
                "planning_share": [1.0, 0.5, 0.5],
            }
        ),
        legacy_vintage=2020,
        planning_vintage=2023,
    )

    result = aggregate_irs_soi_migration_to_msa(
        county_marginals=county_marginals,
        pair_path=pair_path,
        msa_definition_version="test_msa_v1",
        msa_county_membership=membership,
        ct_county_crosswalk=ct_crosswalk,
    ).set_index(["msa_id", "year"])

    ct_2021 = result.loc[("25540", 2021)]
    assert ct_2021["inflow_returns"] == pytest.approx(100.0)
    assert ct_2021["intra_msa_returns"] == pytest.approx(40.0)
    assert ct_2021["suppressed_unallocated_inflow_returns"] == pytest.approx(8.0)
    assert ct_2021["coverage_ratio"] == pytest.approx(100.0 / 108.0)
    assert ct_2021["unmatched_source_county_count"] == 0

    ct_2022 = result.loc[("25540", 2022)]
    assert ct_2022["inflow_returns"] == pytest.approx(12.0)
    assert ct_2022["suppressed_unallocated_inflow_returns"] == pytest.approx(2.0)
    assert ct_2022["coverage_ratio"] == pytest.approx(12.0 / 14.0)


def test_cli_aggregates_irs_soi_to_msa_with_json_coverage_warning(
    tmp_path: Path,
) -> None:
    curated, _pairs, data_root = _write_irs_soi_msa_fixture(tmp_path)

    result = runner.invoke(
        app,
        [
            "aggregate",
            "covariate",
            "--source",
            IRS_SOI_SOURCE_ID,
            "--curated-path",
            str(curated),
            "--output-dir",
            str(tmp_path),
            "--target-geo",
            "msa",
            "--msa-definition-version",
            "test_msa_v1",
            "--data-root",
            str(data_root),
            "--min-coverage-ratio",
            "0.8",
            "--force",
            "--json",
        ],
    )

    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["status"] == "ok"
    assert payload["source_id"] == IRS_SOI_SOURCE_ID
    assert payload["target_geo"] == "msa"
    assert payload["row_count"] == 2
    assert payload["coverage_policy"]["below_threshold_count"] == 1
    assert payload["coverage_diagnostics"]["per_year_non_null_counts"]["2022"][
        "net_returns"
    ] == 2
    assert payload["warnings"][0]["code"] == "covariate_msa_partial_coverage"


def test_mpi_static_county_covariate_aggregates_to_msa_with_coverage_diagnostics(
    tmp_path: Path,
) -> None:
    """MPI county estimates can be carried to panel years and rolled up to MSA."""
    curated = tmp_path / "covariate__mpi_unauthorized_immigrants__Y2023-2023.parquet"
    pd.DataFrame(
        {
            "geo_type": ["county", "county"],
            "geo_id": ["01001", "01003"],
            "county_fips": ["01001", "01003"],
            "year": [2023, 2023],
            "unauthorized_immigrant_population": [1_000, 300],
            "unauthorized_immigrant_share_of_us_total": [0.01, 0.003],
        }
    ).to_parquet(curated)
    population = tmp_path / "pep_county__v2024.parquet"
    pd.DataFrame(
        {
            "county_fips": ["01001", "01003", "01005"],
            "year": [2024, 2024, 2024],
            "population": [100.0, 300.0, 600.0],
        }
    ).to_parquet(population)
    data_root = tmp_path / "data"
    msa_dir = data_root / "curated" / "msa"
    msa_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "msa_id": ["11111", "11111", "11111"],
            "county_fips": ["01001", "01003", "01005"],
        }
    ).to_parquet(msa_dir / "msa_county_membership__test_msa_v1.parquet")

    panel = aggregate_covariate_source(
        MPI_SOURCE_ID,
        curated_path=curated,
        output_dir=tmp_path,
        years=[2024],
        target_geo="msa",
        msa_definition_version="test_msa_v1",
        county_population_path=population,
        data_root=data_root,
        force=True,
    )

    result = pd.read_parquet(panel)
    assert result["year"].tolist() == [2024]
    assert result[list(MPI_MEASURE_COLUMNS)].isna().all().all()
    assert not result["mpi_coverage_complete"].any()
    assert result["mpi_covered_county_fips"].tolist() == ["01001,01003"]
    assert result["source_estimate_year"].tolist() == [2023]
    assert result["coverage_ratio"].tolist() == pytest.approx([2 / 3])
    assert result["population_weight_denominator"].tolist() == pytest.approx([400.0])
    assert result["county_count"].tolist() == [2]
    assert result["membership_county_count"].tolist() == [3]
    provenance = read_provenance(panel)
    assert provenance is not None
    assert provenance.extra["measure_aggregations"] == {
        "unauthorized_immigrant_population": "extensive_sum",
        "unauthorized_immigrant_share_of_us_total": "extensive_sum",
    }
    assert provenance.extra["static_year_policy"] == {
        "policy": "carry_forward_static_estimate_to_requested_years",
        "source_year": 2023,
        "target_years": [2024],
    }
    assert provenance.extra["coverage_diagnostics"]["partial_target_count"] == 1
    assert provenance.extra["mpi_msa_source_geography"]["definition"].startswith("OMB Bulletin")
    with pytest.raises(ValueError, match="verified county coverage"):
        aggregate_covariate_source(
            MPI_SOURCE_ID, curated_path=curated, output_path=panel, target_geo="msa",
            years=[2024], msa_definition_version="different_vintage",
        )

    filtered_panel = aggregate_covariate_source(
        MPI_SOURCE_ID,
        curated_path=curated,
        output_dir=tmp_path,
        years=[2024],
        target_geo="msa",
        msa_definition_version="test_msa_v1",
        county_population_path=population,
        data_root=data_root,
        min_coverage_ratio=0.75,
        drop_below_min_coverage=True,
        force=True,
    )
    assert pd.read_parquet(filtered_panel).empty
    filtered_provenance = read_provenance(filtered_panel)
    assert filtered_provenance is not None
    assert filtered_provenance.extra["coverage_policy"]["dropped_row_count"] == 1


def test_mpi_same_msa_multi_county_rows_are_allocated_to_msa(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """Recoverable MPI multi-county rows can contribute to MSA aggregation."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    workbook_path = _write_mpi_contract_workbook(
        tmp_path,
        county_rows=[
            ["California", "Los Angeles County, California", 1_101_000, 0.080176],
            ["Colorado", "El Paso-Teller Counties, Colorado", 20_000, 0.001456],
        ],
    )
    county_reference = tmp_path / "pep_county_reference.csv"
    pd.DataFrame(
        {
            "STNAME": ["California", "Colorado", "Colorado"],
            "CTYNAME": ["Los Angeles County", "El Paso County", "Teller County"],
            "STATE": [6, 8, 8],
            "COUNTY": [37, 41, 119],
        }
    ).to_csv(county_reference, index=False)
    curated = ingest_covariate_source(
        MPI_SOURCE_ID,
        workbook_path,
        output_dir=tmp_path,
        county_reference_path=county_reference,
        force=True,
    )
    ingest_provenance = read_provenance(curated)
    assert ingest_provenance is not None
    assert ingest_provenance.extra["skipped_reasons"] == {"multi_county_row": 1}
    assert ingest_provenance.extra["multi_county_rows"][0]["member_county_fips"] == [
        "08041",
        "08119",
    ]

    population = tmp_path / "pep_county__v2024.parquet"
    pd.DataFrame(
        {
            "county_fips": ["06037", "08041", "08119"],
            "year": [2024, 2024, 2024],
            "population": [9_700_000.0, 750_000.0, 25_000.0],
        }
    ).to_parquet(population)
    data_root = tmp_path / "data"
    msa_dir = data_root / "curated" / "msa"
    msa_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "msa_id": ["31080", "17820", "17820"],
            "county_fips": ["06037", "08041", "08119"],
        }
    ).to_parquet(msa_dir / "msa_county_membership__test_msa_v1.parquet")

    panel = aggregate_covariate_source(
        MPI_SOURCE_ID,
        curated_path=curated,
        output_dir=tmp_path,
        years=[2024],
        target_geo="msa",
        msa_definition_version="test_msa_v1",
        county_population_path=population,
        data_root=data_root,
        force=True,
    )

    result = pd.read_parquet(panel).set_index("msa_id")
    assert set(result.index) == {"17820", "31080"}
    assert result.loc["17820", "unauthorized_immigrant_population"] == pytest.approx(20_000)
    assert result.loc["17820", "unauthorized_immigrant_share_of_us_total"] == pytest.approx(
        0.001456
    )
    assert result.loc["17820", "county_count"] == 2
    assert result.loc["17820", "coverage_ratio"] == pytest.approx(1.0)
    assert result.loc["17820", "mpi_multi_county_source_row_count"] == 1


def test_mpi_multi_county_rows_count_distinct_covered_msa_counties() -> None:
    """MPI multi-county diagnostics count distinct member counties, not source-row width."""
    county = pd.DataFrame(
        {
            "county_fips": ["01001"],
            "year": [2024],
            "unauthorized_immigrant_population": [1_000],
        }
    )
    membership = pd.DataFrame(
        {
            "msa_id": ["11111", "11111"],
            "county_fips": ["01001", "01003"],
        }
    )
    population = pd.DataFrame(
        {
            "county_fips": ["01001", "01003"],
            "year": [2024, 2024],
            "population": [100.0, 300.0],
        }
    )

    result = aggregate_county_covariate_to_msa(
        county,
        measure_columns=["unauthorized_immigrant_population"],
        measure_aggregations={"unauthorized_immigrant_population": "extensive_sum"},
        msa_definition_version="test_msa_v1",
        msa_county_membership=membership,
        county_population=population,
        mpi_multi_county_rows=[
            {
                "year": 2024,
                "member_county_fips": ["01003", "01003"],
                "unauthorized_immigrant_population": 500,
            }
        ],
    )

    row = result.set_index("msa_id").loc["11111"]
    assert row["unauthorized_immigrant_population"] == pytest.approx(1_500)
    assert row["population_weight_denominator"] == pytest.approx(400.0)
    assert row["county_count"] == 2
    assert row["membership_county_count"] == 2
    assert row["coverage_ratio"] == pytest.approx(1.0)
    assert row["mpi_multi_county_source_row_count"] == 1
    assert row["unauthorized_immigrant_population_source_count"] == 2
    assert "_covered_county_fips" not in result.columns


def test_county_covariate_msa_rollup_allocates_legacy_ct_to_planning_regions() -> None:
    """Generic county covariates bridge legacy CT counties to planning-region MSAs."""
    county = pd.DataFrame(
        {
            "county_fips": ["09001", "09003"],
            "year": [2020, 2020],
            "permitted_units": [100.0, 50.0],
        }
    )
    membership = pd.DataFrame(
        {
            "msa_id": ["14860", "14860"],
            "county_fips": ["09110", "09120"],
        }
    )
    population = pd.DataFrame(
        {
            "county_fips": ["09001", "09003"],
            "year": [2020, 2020],
            "population": [1_000.0, 500.0],
        }
    )
    ct_crosswalk = CtPlanningRegionCrosswalk(
        mapping=pd.DataFrame(
            {
                "legacy_county_fips": ["09001", "09001", "09003"],
                "planning_region_fips": ["09110", "09120", "09120"],
                "legacy_share": [0.75, 0.25, 1.0],
                "planning_share": [1.0, 0.5, 0.5],
            }
        ),
        legacy_vintage=2020,
        planning_vintage=2023,
    )

    result = aggregate_county_covariate_to_msa(
        county,
        measure_columns=["permitted_units"],
        measure_aggregations={"permitted_units": "extensive_sum"},
        msa_definition_version="test_msa_v1",
        msa_county_membership=membership,
        county_population=population,
        ct_county_crosswalk=ct_crosswalk,
    )

    row = result.set_index("msa_id").loc["14860"]
    assert row["permitted_units"] == pytest.approx(150.0)
    assert row["population_weight_denominator"] == pytest.approx(1_500.0)
    assert row["county_count"] == 2
    assert row["membership_county_count"] == 2
    assert row["coverage_ratio"] == pytest.approx(1.0)
    assert row["unmatched_source_county_count"] == 0


def test_census_bps_msa_aggregation_backfills_named_ct_msas_2010_2014(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """BPS MSA aggregation covers the four CT planning-region MSAs across 2010-2014."""
    curated_rows = []
    population_rows = []
    for county_index, county_fips in enumerate(CT_BPS_LEGACY_SOURCE_COUNTIES, start=1):
        for year in CT_BPS_BACKFILL_YEARS:
            permitted_units = (year - 2000) * 100 + county_index
            curated_rows.append(
                {
                    "geo_type": "county",
                    "geo_id": county_fips,
                    "county_fips": county_fips,
                    "year": year,
                    "permitted_units": permitted_units,
                    "permitted_buildings": permitted_units // 10,
                    "permit_value_thousands": permitted_units * 100,
                    **{
                        column: permitted_units if index == 0 else 0
                        for index, column in enumerate(CENSUS_BPS_CLASS_UNIT_COLUMNS)
                    },
                    **{
                        column: permitted_units * 100 if index == 0 else 0
                        for index, column in enumerate(CENSUS_BPS_CLASS_VALUE_COLUMNS)
                    },
                }
            )
            population_rows.append(
                {
                    "county_fips": county_fips,
                    "year": year,
                    "population": 10_000.0 + county_index * 100 + year,
                }
            )
    curated = tmp_path / "covariate__census_bps__Y2010-2014.parquet"
    write_parquet_with_provenance(
        pd.DataFrame(curated_rows),
        curated,
        ProvenanceBlock(
            geo_type="county",
            extra={"source_id": CENSUS_BPS_SOURCE_ID},
        ),
    )
    membership = pd.DataFrame(
        CT_BPS_BACKFILL_MSA_MEMBERSHIP,
        columns=["msa_id", "county_fips"],
    )
    ct_crosswalk = CtPlanningRegionCrosswalk(
        mapping=pd.DataFrame(
            CT_BPS_LEGACY_TO_PLANNING_ALLOCATIONS,
            columns=["legacy_county_fips", "planning_region_fips", "legacy_share"],
        ).assign(planning_share=1.0),
        legacy_vintage=2020,
        planning_vintage=2023,
    )
    monkeypatch.setattr(
        "hhplab.covariates.aggregate.read_msa_county_membership",
        lambda _definition_version, _data_root=None: membership,
    )
    monkeypatch.setattr(
        "hhplab.covariates.aggregate.load_pep_county",
        lambda _county_population_path=None: pd.DataFrame(population_rows),
    )
    monkeypatch.setattr(
        "hhplab.covariates.aggregate.build_ct_county_planning_region_crosswalk",
        lambda *_, **__: ct_crosswalk,
    )

    panel = aggregate_covariate_source(
        CENSUS_BPS_SOURCE_ID,
        curated_path=curated,
        output_path=tmp_path / "bps_msa.parquet",
        years=list(CT_BPS_BACKFILL_YEARS),
        target_geo="msa",
        force=True,
    )

    result = pd.read_parquet(panel).set_index(["msa_id", "year"]).sort_index()
    expected_index = pd.MultiIndex.from_product(
        [CT_BPS_BACKFILL_MSA_IDS, CT_BPS_BACKFILL_YEARS],
        names=["msa_id", "year"],
    )
    assert expected_index.difference(result.index).empty
    ct_rows = result.loc[expected_index]
    expected_units = []
    expected_buildings = []
    for msa_id, year in expected_index:
        source_shares = CT_BPS_BACKFILL_EXPECTED_ALLOCATION_TRUTH_TABLE[msa_id]
        source_units = [
            ((year - 2000) * 100 + county_index, share)
            for county_index, share in source_shares
        ]
        expected_units.append(sum(units * share for units, share in source_units))
        expected_buildings.append(
            sum((units // 10) * share for units, share in source_units)
        )
    assert ct_rows["permitted_units"].tolist() == pytest.approx(expected_units)
    assert ct_rows["permitted_buildings"].tolist() == pytest.approx(
        expected_buildings
    )
    assert ct_rows["coverage_ratio"].tolist() == pytest.approx(
        [1.0] * len(expected_index)
    )


def test_county_covariate_msa_rollup_pop_weights_intensive_ct_planning_regions() -> None:
    """Intensive CT covariates use allocated population when legacy counties merge."""
    county = pd.DataFrame(
        {
            "county_fips": ["09001", "09003"],
            "year": [2020, 2020],
            "fmr_2br": [1_200.0, 1_500.0],
        }
    )
    membership = pd.DataFrame(
        {
            "msa_id": ["14860"],
            "county_fips": ["09120"],
        }
    )
    population = pd.DataFrame(
        {
            "county_fips": ["09001", "09003"],
            "year": [2020, 2020],
            "population": [1_000.0, 500.0],
        }
    )
    ct_crosswalk = CtPlanningRegionCrosswalk(
        mapping=pd.DataFrame(
            {
                "legacy_county_fips": ["09001", "09001", "09003"],
                "planning_region_fips": ["09110", "09120", "09120"],
                "legacy_share": [0.25, 0.75, 1.0],
                "planning_share": [1.0, 0.5, 0.5],
            }
        ),
        legacy_vintage=2020,
        planning_vintage=2023,
    )

    result = aggregate_county_covariate_to_msa(
        county,
        measure_columns=["fmr_2br"],
        measure_aggregations={"fmr_2br": "intensive_pop_weighted_mean"},
        msa_definition_version="test_msa_v1",
        msa_county_membership=membership,
        county_population=population,
        ct_county_crosswalk=ct_crosswalk,
    )

    row = result.set_index("msa_id").loc["14860"]
    expected_09120_population = 1_000.0 * 0.75 + 500.0
    expected_fmr = ((1_200.0 * 1_000.0 * 0.75) + (1_500.0 * 500.0)) / (
        expected_09120_population
    )
    assert row["fmr_2br"] == pytest.approx(expected_fmr)
    assert row["fmr_2br"] != pytest.approx(1_350.0)
    assert row["population_weight_denominator"] == pytest.approx(expected_09120_population)
    assert row["county_count"] == 1
    assert row["membership_county_count"] == 1
    assert row["coverage_ratio"] == pytest.approx(1.0)


def test_county_covariate_msa_rollup_rejects_missing_ct_intensive_population() -> None:
    """CT intensive covariates require source-county population for every input row."""
    county = pd.DataFrame(
        {
            "county_fips": ["09001", "09003"],
            "year": [2020, 2020],
            "fmr_2br": [1_200.0, 1_500.0],
        }
    )
    membership = pd.DataFrame(
        {
            "msa_id": ["14860"],
            "county_fips": ["09120"],
        }
    )
    population = pd.DataFrame(
        {
            "county_fips": ["09001", "09003"],
            "year": [2020, 2020],
            "population": [pd.NA, 500.0],
        }
    )
    ct_crosswalk = CtPlanningRegionCrosswalk(
        mapping=pd.DataFrame(
            {
                "legacy_county_fips": ["09001", "09001", "09003"],
                "planning_region_fips": ["09110", "09120", "09120"],
                "legacy_share": [0.25, 0.75, 1.0],
                "planning_share": [1.0, 0.5, 0.5],
            }
        ),
        legacy_vintage=2020,
        planning_vintage=2023,
    )

    with pytest.raises(ValueError, match="CT legacy county-years.*09001"):
        aggregate_county_covariate_to_msa(
            county,
            measure_columns=["fmr_2br"],
            measure_aggregations={"fmr_2br": "intensive_pop_weighted_mean"},
            msa_definition_version="test_msa_v1",
            msa_county_membership=membership,
            county_population=population,
            ct_county_crosswalk=ct_crosswalk,
        )


def test_county_covariate_msa_rollup_non_ct_population_gap_uses_general_error() -> None:
    """Non-CT population gaps should not be reported as CT expansion failures."""
    county = pd.DataFrame(
        {
            "county_fips": ["09001", "06037"],
            "year": [2020, 2020],
            "fmr_2br": [1_200.0, 1_800.0],
        }
    )
    membership = pd.DataFrame(
        {
            "msa_id": ["14860", "31080"],
            "county_fips": ["09120", "06037"],
        }
    )
    population = pd.DataFrame(
        {
            "county_fips": ["09001", "06037"],
            "year": [2020, 2020],
            "population": [1_000.0, pd.NA],
        }
    )
    ct_crosswalk = CtPlanningRegionCrosswalk(
        mapping=pd.DataFrame(
            {
                "legacy_county_fips": ["09001"],
                "planning_region_fips": ["09120"],
                "legacy_share": [1.0],
                "planning_share": [1.0],
            }
        ),
        legacy_vintage=2020,
        planning_vintage=2023,
    )

    with pytest.raises(ValueError) as exc_info:
        aggregate_county_covariate_to_msa(
            county,
            measure_columns=["fmr_2br"],
            measure_aggregations={"fmr_2br": "intensive_pop_weighted_mean"},
            msa_definition_version="test_msa_v1",
            msa_county_membership=membership,
            county_population=population,
            ct_county_crosswalk=ct_crosswalk,
        )

    message = str(exc_info.value)
    assert "County population weights are missing for covariate county-years" in message
    assert "06037" in message
    assert "CT legacy county-years" not in message


def test_county_covariate_msa_rollup_allows_missing_population_for_extensive_sum() -> None:
    """Pure extensive-sum county covariates should not fail on missing PR population rows."""
    county = pd.DataFrame(
        {
            "county_fips": ["72003", "72005"],
            "year": [2023, 2023],
            "subsidized_households": [425.0, 575.0],
            "housing_choice_vouchers": [124.0, 176.0],
        }
    )
    membership = pd.DataFrame(
        {
            "msa_id": ["10380", "10380"],
            "county_fips": ["72003", "72005"],
        }
    )
    population = pd.DataFrame(columns=["county_fips", "year", "population"])

    result = aggregate_county_covariate_to_msa(
        county,
        measure_columns=["subsidized_households", "housing_choice_vouchers"],
        measure_aggregations={
            "subsidized_households": "extensive_sum",
            "housing_choice_vouchers": "extensive_sum",
        },
        msa_definition_version="test_msa_v1",
        msa_county_membership=membership,
        county_population=population,
    )

    row = result.set_index("msa_id").loc["10380"]
    assert row["subsidized_households"] == pytest.approx(1_000.0)
    assert row["housing_choice_vouchers"] == pytest.approx(300.0)
    assert row["population_weight_denominator"] == pytest.approx(0.0)
    assert row["county_count"] == 2
    assert row["membership_county_count"] == 2
    assert row["coverage_ratio"] == pytest.approx(1.0)


@pytest.mark.parametrize(("msa", "name", "label", "members", "independent", "covered"), [
    ("12700", "Barnstable Town, MA", "Barnstable Town MSA,++ Massachusetts",
     ["25001"], [], 1),
    ("49340", "Worcester, MA", "Worcester MSA,++ Massachusetts-Connecticut",
     ["25027"], [], 1),
    ("14460", "Boston-Cambridge-Newton, MA-NH",
     "Boston-Cambridge-Newton MSA,++ Massachusetts-New Hampshire",
     ["25009", "25017", "25021", "25023", "25025", "33015", "33017"], [], 5),
    ("39300", "Providence-Warwick, RI-MA",
     "Providence-Warwick MSA,++ Rhode Island-Massachusetts",
     ["25005", "44001", "44003", "44005", "44007", "44009"], ["44007"], 2),
    ("49340", "Worcester, MA", "Worcester MSA,++ Massachusetts-Connecticut",
     ["25027"], ["25027"], 1),
], ids=["barnstable", "worcester", "boston-partial", "providence-partial", "overlap"])
def test_mpi_massachusetts_footprints(msa, name, label, members, independent, covered):
    measure = "unauthorized_immigrant_population"
    county = pd.DataFrame({"county_fips": ["06037", *independent], "year": 2024, measure: 100})
    membership = pd.DataFrame({"msa_id": msa, "county_fips": members})
    result = aggregate_county_covariate_to_msa(
        county, measure_columns=[measure], measure_aggregations={measure: "extensive_sum"},
        msa_definition_version="test", msa_county_membership=membership,
        msa_definitions=pd.DataFrame({"msa_id": [msa], "msa_name": [name]}),
        county_population=membership.assign(year=2024, population=500),
        mpi_msa_rows=[{"county_label": label, "year": 2024, measure: 900}],
    ).set_index("msa_id").loc[msa]
    assert result["coverage_ratio"] == pytest.approx(covered / len(members))
    assert result["population_weight_denominator"] == covered * 500
    if covered == len(members):
        assert result[measure] == (100 if independent else 900)
        assert result[f"{measure}_source_count"] == 1
    else:
        assert pd.isna(result[measure])


@pytest.mark.parametrize(("label", "group"), [
    ("Suburban Denver Counties,+ Colorado", ["08014"]),
    ("Group outside metro", ["08014", "08123"]),
    ("Group overlaps county", ["08031", "08014"]),
])
def test_mpi_incompatible_county_group_cannot_complete_metro(label, group):
    measure = "unauthorized_immigrant_population"
    membership = pd.DataFrame({"msa_id": "19740", "county_fips": ["08031", "08014"]})
    result = aggregate_county_covariate_to_msa(
        pd.DataFrame({"county_fips": ["08031"], "year": [2024], measure: [100]}),
        measure_columns=[measure], measure_aggregations={measure: "extensive_sum"},
        msa_definition_version="test", msa_county_membership=membership,
        county_population=membership.assign(year=2024, population=500),
        mpi_multi_county_rows=[{
            "county_label": label, "year": 2024, "member_county_fips": group, measure: 900,
        }],
    ).iloc[0]
    assert result["coverage_ratio"] == 0.5
    assert result["mpi_multi_county_source_row_count"] == 0
    assert pd.isna(result[measure])


def test_mpi_native_msa_rows_fill_missing_msa_covariate_rows() -> None:
    """Boston's MA observation and two independent NH counties complete the target."""
    county = pd.DataFrame(
        {
            "county_fips": ["06037", "33015", "33017"],
            "year": [2024] * 3,
            "unauthorized_immigrant_population": [1_101_000, 100, 200],
        }
    )
    membership = pd.DataFrame(
        {
            "msa_id": ["31080"] + ["14460"] * 7,
            "county_fips": ["06037", "25009", "25017", "25021", "25023", "25025", "33015", "33017"],
        }
    )
    definitions = pd.DataFrame(
        {
            "msa_id": ["31080", "14460"],
            "msa_name": [
                "Los Angeles-Long Beach-Anaheim, CA",
                "Boston-Cambridge-Newton, MA-NH",
            ],
        }
    )
    population = pd.DataFrame(
        {
            "county_fips": membership["county_fips"],
            "year": [2024] * len(membership),
            "population": [9_700_000.0] + [500_000.0] * 7,
        }
    )

    result = aggregate_county_covariate_to_msa(
        county,
        measure_columns=["unauthorized_immigrant_population"],
        measure_aggregations={"unauthorized_immigrant_population": "extensive_sum"},
        msa_definition_version="test_msa_v1",
        msa_county_membership=membership,
        msa_definitions=definitions,
        county_population=population,
        mpi_msa_rows=[
            {
                "year": 2024,
                "county_label": "Boston-Cambridge-Newton MSA,++ Massachusetts-New Hampshire",
                "unauthorized_immigrant_population": 301_000,
                "source_estimate_year": 2023,
                "static_year_policy": "carry_forward",
            }
        ],
    )

    by_msa = result.set_index("msa_id")
    assert set(by_msa.index) == {"14460", "31080"}
    assert by_msa.loc["14460", "unauthorized_immigrant_population"] == 301_000 + 100 + 200
    assert by_msa.loc["14460", "county_count"] == 7
    assert by_msa.loc["14460", "membership_county_count"] == 7
    assert by_msa.loc["14460", "coverage_ratio"] == pytest.approx(1.0)
    assert by_msa.loc["14460", "population_weight_denominator"] == 7 * 500_000
    assert by_msa.loc["14460", "mpi_msa_source_row_count"] == 1
    assert by_msa.loc["14460", "unauthorized_immigrant_population_source_count"] == 3
    assert by_msa.loc["14460", "source_estimate_year"] == 2023
    assert by_msa.loc["14460", "static_year_policy"] == "carry_forward"


def test_mpi_native_msa_rows_use_state_qualifier_for_duplicate_names() -> None:
    """MPI state-qualified native MSA labels should disambiguate duplicate MSA names."""
    county = pd.DataFrame(
        {
            "county_fips": ["06037"],
            "year": [2024],
            "unauthorized_immigrant_population": [1_101_000],
        }
    )
    membership = pd.DataFrame(
        {
            "msa_id": ["31080", "44140", "44100"],
            "county_fips": ["06037", "25013", "17167"],
        }
    )
    definitions = pd.DataFrame(
        {
            "msa_id": ["31080", "44140", "44100"],
            "msa_name": [
                "Los Angeles-Long Beach-Anaheim, CA",
                "Springfield, MA",
                "Springfield, IL",
            ],
        }
    )
    population = pd.DataFrame(
        {
            "county_fips": ["06037", "25013", "17167"],
            "year": [2024, 2024, 2024],
            "population": [9_700_000.0, 465_000.0, 190_000.0],
        }
    )

    result = aggregate_county_covariate_to_msa(
        county,
        measure_columns=["unauthorized_immigrant_population"],
        measure_aggregations={"unauthorized_immigrant_population": "extensive_sum"},
        msa_definition_version="test_msa_v1",
        msa_county_membership=membership,
        msa_definitions=definitions,
        county_population=population,
        mpi_msa_rows=[
            {
                "year": 2024,
                "county_label": "Springfield MSA,++ Massachusetts",
                "unauthorized_immigrant_population": 11_000,
            }
        ],
    )

    by_msa = result.set_index("msa_id")
    assert set(by_msa.index) == {"31080", "44140"}
    assert "44100" not in by_msa.index
    assert pd.isna(by_msa.loc["44140", "unauthorized_immigrant_population"])
    assert by_msa.loc["44140", "mpi_native_status"] == "outside_target"
    assert by_msa.loc["44140", "mpi_native_county_fips"] == "25013,25015"
    assert by_msa.loc["44140", "coverage_ratio"] == 0
    assert by_msa.loc["44140", "mpi_msa_source_row_count"] == 0


def test_mpi_msa_aggregate_rejects_stale_preview_only_msa_provenance(
    tmp_path: Path,
) -> None:
    """Stale MPI artifacts must not recover native MSA rows from capped previews."""
    curated = tmp_path / "covariate__mpi_unauthorized_immigrants__Y2023-2023.parquet"
    write_parquet_with_provenance(
        pd.DataFrame(
            {
                "geo_type": ["county"],
                "geo_id": ["06037"],
                "county_fips": ["06037"],
                "year": [MPI_ESTIMATE_YEAR],
                **{column: [1.0] for column in MPI_MEASURE_COLUMNS},
            }
        ),
        curated,
        ProvenanceBlock(
            geo_type="county",
            extra={
                "dataset_type": "expanded_covariate",
                "source_id": MPI_SOURCE_ID,
                "native_geo": "county",
                "measure_columns": list(MPI_MEASURE_COLUMNS),
                "skipped_reasons": {"msa_row": 5},
                "skipped_preview": [
                    {
                        "county_label": (
                            "Boston-Cambridge-Newton MSA,++ Massachusetts-New Hampshire"
                        ),
                        "exclusion_reason": "msa_row",
                    }
                ],
            },
        ),
    )

    with pytest.raises(ValueError, match="Re-ingest the MPI covariate"):
        aggregate_covariate_source(
            MPI_SOURCE_ID,
            curated_path=curated,
            output_path=tmp_path / "mpi_msa.parquet",
            target_geo="msa",
            force=True,
        )


def test_mpi_county_covariate_rejects_unsupported_coc_target(tmp_path: Path) -> None:
    """MPI county-native estimates require explicit crosswalk support for CoC output."""
    curated = tmp_path / "covariate__mpi_unauthorized_immigrants__Y2023-2023.parquet"
    pd.DataFrame(
        {
            "geo_type": ["county"],
            "geo_id": ["01001"],
            "county_fips": ["01001"],
            "year": [2023],
            "unauthorized_immigrant_population": [1_000],
            "unauthorized_immigrant_share_of_us_total": [0.01],
        }
    ).to_parquet(curated)

    with pytest.raises(ValueError, match="cannot be emitted as coc panel-ready data"):
        aggregate_covariate_source(
            MPI_SOURCE_ID,
            curated_path=curated,
            output_dir=tmp_path,
            target_geo="coc",
            force=True,
        )


def test_cli_lists_covariate_sources_as_json() -> None:
    """Agents can discover expanded covariate support without scraping text."""
    result = runner.invoke(app, ["list", "covariates", "--json"])

    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["status"] == "ok"
    assert payload["source_count"] == len(EXPECTED_COVARIATE_SOURCES)
    source_ids = {source["source_id"] for source in payload["sources"]}
    assert source_ids == set(EXPECTED_COVARIATE_SOURCES)


def test_cli_ingest_and_aggregate_covariate(tmp_path: Path, monkeypatch) -> None:
    """CLI commands expose ingest and aggregate with structured output."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw = tmp_path / "fmr.csv"
    pd.DataFrame(
        {
            "county_fips": ["01001"],
            "year": [2024],
            "fmr_0br": [750],
            "fmr_1br": [850],
            "fmr_2br": [1000],
            "fmr_3br": [1250],
            "fmr_4br": [1500],
        }
    ).to_csv(raw, index=False)

    ingest_result = runner.invoke(
        app,
        [
            "ingest",
            "covariate",
            "--source",
            "hud_fmr",
            "--raw-path",
            str(raw),
            "--output-dir",
            str(tmp_path),
            "--force",
            "--json",
        ],
    )
    assert ingest_result.exit_code == 0
    ingest_payload = json.loads(ingest_result.output)
    assert ingest_payload["status"] == "ok"
    assert ingest_payload["source_id"] == "hud_fmr"

    aggregate_result = runner.invoke(
        app,
        [
            "aggregate",
            "covariate",
            "--source",
            "hud_fmr",
            "--curated-path",
            ingest_payload["output_path"],
            "--output-dir",
            str(tmp_path),
            "--years",
            "2024",
            "--target-geo",
            "county",
            "--force",
            "--json",
        ],
    )
    assert aggregate_result.exit_code == 0
    aggregate_payload = json.loads(aggregate_result.output)
    assert aggregate_payload["status"] == "ok"
    assert aggregate_payload["target_geo"] == "county"
    assert aggregate_payload["rebuilt"] is True
    assert aggregate_payload["skipped_existing_output"] is False
    assert aggregate_payload["row_count"] == 1

    cached_result = runner.invoke(
        app,
        [
            "aggregate",
            "covariate",
            "--source",
            "hud_fmr",
            "--curated-path",
            ingest_payload["output_path"],
            "--output-dir",
            str(tmp_path),
            "--years",
            "2024",
            "--target-geo",
            "county",
            "--json",
        ],
    )
    assert cached_result.exit_code == 0
    cached_payload = json.loads(cached_result.output)
    assert cached_payload["status"] == "ok"
    assert cached_payload["rebuilt"] is False
    assert cached_payload["skipped_existing_output"] is True
    assert cached_payload["output_path"] == aggregate_payload["output_path"]
    assert cached_payload["row_count"] == 1


def test_cli_aggregate_county_covariate_rejects_default_coc_target(
    tmp_path: Path, monkeypatch
) -> None:
    """County-native sources must not silently masquerade as CoC panel data."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw = tmp_path / "fmr.csv"
    pd.DataFrame(
        {
            "county_fips": ["01001"],
            "year": [2024],
            "fmr_0br": [750],
            "fmr_1br": [850],
            "fmr_2br": [1000],
            "fmr_3br": [1250],
            "fmr_4br": [1500],
        }
    ).to_csv(raw, index=False)
    curated = ingest_covariate_source(
        "hud_fmr",
        raw,
        output_dir=tmp_path,
        force=True,
    )

    result = runner.invoke(
        app,
        [
            "aggregate",
            "covariate",
            "--source",
            "hud_fmr",
            "--curated-path",
            str(curated),
            "--output-dir",
            str(tmp_path),
            "--years",
            "2024",
            "--json",
        ],
    )

    assert result.exit_code == 2
    payload = json.loads(result.output)
    assert payload["status"] == "error"
    assert "native to county geography" in payload["message"]
    assert "--target-geo county" in payload["message"]


def test_cli_aggregate_prism_covariate_to_msa(tmp_path: Path) -> None:
    """CLI exposes population-weighted MSA output for county-native PRISM covariates."""
    curated = tmp_path / "prism.parquet"
    pd.DataFrame(
        {
            "geo_type": ["county", "county"],
            "geo_id": ["01001", "01003"],
            "county_fips": ["01001", "01003"],
            "year": [2024, 2024],
            "tmin_c": [1.0, 5.0],
        }
    ).to_parquet(curated)
    population = tmp_path / "pep.parquet"
    pd.DataFrame(
        {
            "county_fips": ["01001", "01003", "01005"],
            "year": [2024, 2024, 2024],
            "population": [25.0, 75.0, 50.0],
        }
    ).to_parquet(population)
    data_root = tmp_path / "data"
    msa_dir = data_root / "curated" / "msa"
    msa_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "msa_id": ["11111", "11111", "11111"],
            "county_fips": ["01001", "01003", "01005"],
        }
    ).to_parquet(msa_dir / "msa_county_membership__test_msa_v1.parquet")

    result = runner.invoke(
        app,
        [
            "aggregate",
            "covariate",
            "--source",
            "prism_tmin_january",
            "--curated-path",
            str(curated),
            "--output-dir",
            str(tmp_path),
            "--years",
            "2024",
            "--target-geo",
            "msa",
            "--msa-definition-version",
            "test_msa_v1",
            "--county-population-path",
            str(population),
            "--data-root",
            str(data_root),
            "--force",
            "--json",
        ],
    )

    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["status"] == "ok"
    assert payload["target_geo"] == "msa"
    assert payload["msa_definition_version"] == "test_msa_v1"
    assert payload["coverage_policy"]["below_threshold_count"] == 1
    assert payload["coverage_diagnostics"]["partial_target_count"] == 1
    assert payload["warnings"][0]["code"] == "covariate_msa_partial_coverage"
    panel = pd.read_parquet(payload["output_path"])
    assert panel.loc[0, "tmin_c"] == pytest.approx(4.0)
    assert panel.loc[0, "coverage_ratio"] == pytest.approx(2 / 3)


def test_qcew_county_covariate_aggregates_to_msa_with_post_sum_wage_metrics(
    tmp_path: Path,
) -> None:
    curated = tmp_path / "covariate__qcew__Y2024-2024.parquet"
    pd.DataFrame(
        {
            "geo_type": ["county", "county"],
            "geo_id": ["01001", "01003"],
            "county_fips": ["01001", "01003"],
            "year": [2024, 2024],
            "annual_avg_emplvl": [100.0, 50.0],
            "total_annual_wages": [5_200_000.0, 1_300_000.0],
            "annual_avg_estabs": [10.0, 5.0],
        }
    ).to_parquet(curated)
    population = tmp_path / "pep.parquet"
    pd.DataFrame(
        {
            "county_fips": ["01001", "01003", "01005"],
            "year": [2024, 2024, 2024],
            "population": [1_000.0, 100.0, 500.0],
        }
    ).to_parquet(population)
    data_root = tmp_path / "data"
    msa_dir = data_root / "curated" / "msa"
    msa_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "msa_id": ["11111", "11111", "11111"],
            "county_fips": ["01001", "01003", "01005"],
        }
    ).to_parquet(msa_dir / "msa_county_membership__test_msa_v1.parquet")

    panel = aggregate_covariate_source(
        QCEW_SOURCE_ID,
        curated_path=curated,
        output_dir=tmp_path,
        years=[2024],
        target_geo="msa",
        msa_definition_version="test_msa_v1",
        county_population_path=population,
        data_root=data_root,
        force=True,
    )

    result = pd.read_parquet(panel).set_index("msa_id")
    assert result.loc["11111", "annual_avg_emplvl"] == pytest.approx(150.0)
    assert result.loc["11111", "total_annual_wages"] == pytest.approx(6_500_000.0)
    assert result.loc["11111", "annual_avg_estabs"] == pytest.approx(15.0)
    assert result.loc["11111", "annual_avg_weekly_wage"] == pytest.approx(
        6_500_000.0 / (52.0 * 150.0)
    )
    assert result.loc["11111", "avg_annual_pay"] == pytest.approx(6_500_000.0 / 150.0)
    assert result.loc["11111", "coverage_ratio"] == pytest.approx(2 / 3)
    provenance = read_provenance(panel)
    assert provenance is not None
    assert provenance.extra["measure_columns"] == list(QCEW_MEASURE_COLUMNS)
    assert provenance.extra["derived_measure_columns"] == list(QCEW_DERIVED_MEASURE_COLUMNS)


def test_cli_ingests_national_eviction_lab_and_aggregates_to_msa(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """National county-year eviction inputs can feed MSA mechanism tests."""
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw = tmp_path / "eviction_lab_national.csv"
    pd.DataFrame(
        {
            "state": ["Alabama", "Alabama"],
            "county": ["Autauga County", "Baldwin County"],
            "FIPS_state": ["01", "01"],
            "FIPS_county": ["01001", "01003"],
            "year": [2018, 2018],
            "renting_hh": [5000, 5000],
            "filings_estimate": [100, 300],
            "filings_ci_95_lower": [90, 280],
            "filings_ci_95_upper": [110, 320],
            "ind_filings_court_issued": [1, 1],
            "ind_filings_court_issued_LT": [0, 0],
            "hh_threat_estimate": [95, 260],
            "hh_threat_95_lower": [85, 240],
            "hh_threat_95_upper": [105, 280],
            "ind_hht_observed": [1, 1],
        }
    ).to_csv(raw, index=False)
    population = tmp_path / "pep.parquet"
    pd.DataFrame(
        {
            "county_fips": ["01001", "01003"],
            "year": [2018, 2018],
            "population": [25.0, 75.0],
        }
    ).to_parquet(population)
    data_root = tmp_path / "data"
    msa_dir = data_root / "curated" / "msa"
    msa_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "msa_id": ["11111", "11111"],
            "county_fips": ["01001", "01003"],
        }
    ).to_parquet(msa_dir / "msa_county_membership__test_msa_v1.parquet")

    ingest_result = runner.invoke(
        app,
        [
            "ingest",
            "covariate",
            "--source",
            "eviction_lab_national",
            "--raw-path",
            str(raw),
            "--output-dir",
            str(tmp_path),
            "--force",
            "--json",
        ],
    )
    assert ingest_result.exit_code == 0
    ingest_payload = json.loads(ingest_result.output)
    assert Path(ingest_payload["output_path"]).name == (
        "covariate__eviction_lab_national__Y2000-2018.parquet"
    )

    aggregate_result = runner.invoke(
        app,
        [
            "aggregate",
            "covariate",
            "--source",
            "eviction_lab_national",
            "--curated-path",
            ingest_payload["output_path"],
            "--output-dir",
            str(tmp_path),
            "--years",
            "2018",
            "--target-geo",
            "msa",
            "--msa-definition-version",
            "test_msa_v1",
            "--county-population-path",
            str(population),
            "--data-root",
            str(data_root),
            "--force",
            "--json",
        ],
    )

    assert aggregate_result.exit_code == 0
    aggregate_payload = json.loads(aggregate_result.output)
    assert aggregate_payload["status"] == "ok"
    assert aggregate_payload["source_id"] == "eviction_lab_national"
    assert aggregate_payload["target_geo"] == "msa"
    panel = pd.read_parquet(aggregate_payload["output_path"])
    assert panel.loc[0, "msa_id"] == "11111"
    assert panel.loc[0, "eviction_filings"] == pytest.approx(400.0)
    assert panel.loc[0, "eviction_rate"] == pytest.approx(5.0)
    assert panel.loc[0, "coverage_ratio"] == pytest.approx(1.0)
