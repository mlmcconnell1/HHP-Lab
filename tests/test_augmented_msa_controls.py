"""Unit coverage for county-native augmented-MSA control aggregation."""

import pandas as pd
import pytest

from hhplab.sources.augmented_msa_controls import (
    DOCUMENTED_FOOTPRINT_COLUMNS,
    DOCUMENTED_MUNICIPALITY_SCOPE,
    aggregate_documented_laus,
    aggregate_documented_population,
    aggregate_laus_county,
    aggregate_pep_population,
    build_county_laus_series_id,
    load_census_intercensal_2009_population,
    load_documented_reporting_footprints,
    load_ers_laus_annual_counts,
    merge_laus_supplements,
)

DOCUMENTED_MUNICIPALITIES = pd.DataFrame([
    {
        "area_id": "augmented-31700", "municipality_geoid": geoid,
        "municipality_name": values[0], "coc_id": values[1],
        "laus_area_code": values[2], "evidence": "dated source page 1",
        "decided_on": "2026-12-10",
    }
    for geoid, values in DOCUMENTED_MUNICIPALITY_SCOPE.items()
])

AREA_COUNTY = pd.DataFrame(
    {
        "area_id": ["A1", "A1", "A2"],
        "county_fips": ["01001", "01003", "01001"],
        "resident_population_fraction": [0.25, 1.0, 0.75],
        "population_2020": [1000, 2000, 1000],
        "source_ref": ["county-scope review"] * 3,
        "definition_version": ["augmented_msa_v1"] * 3,
        "boundary_vintage": ["2024"] * 3,
    }
)


def test_pep_uses_january_lag_and_resident_population_fraction():
    pep = pd.DataFrame(
        {
            "county_fips": ["01001", "01003", "01001", "01003"],
            "year": [2020, 2020, 2021, 2021],
            "population": [100, 200, 140, 240],
            "vintage": ["2024"] * 4,
        }
    )

    result = aggregate_pep_population(pep, AREA_COUNTY, target_years=[2021])
    a1 = result.loc[result["area_id"] == "A1"].iloc[0]
    a2 = result.loc[result["area_id"] == "A2"].iloc[0]

    # Six-month lag: midpoint of July 2020 and July 2021, then area allocation.
    assert a1["population"] == pytest.approx(0.25 * 120 + 220)
    assert a2["population"] == pytest.approx(0.75 * 120)
    assert a1["reference_date"] == pd.Timestamp("2021-01-01")
    assert a1["definition_version"] == "augmented_msa_v1"
    assert a1["allocation_is_estimate"]


def test_laus_allocates_counts_then_computes_rate():
    laus = pd.DataFrame(
        {
            "county_fips": ["01001", "01003"],
            "year": [2024, 2024], "period": ["M13", "M13"],
            "unemployed": [10, 20], "labor_force": [200, 400],
            "source_ref": ["BLS"] * 2,
        }
    )

    result = aggregate_laus_county(laus, AREA_COUNTY)
    a1 = result.loc[result["area_id"] == "A1"].iloc[0]
    assert a1["unemployed"] == pytest.approx(22.5)
    assert a1["labor_force"] == pytest.approx(450)
    assert a1["unemployment_rate"] == pytest.approx(5.0)
    assert a1["coverage_ratio"] == pytest.approx(1.0)
    assert a1["source_ref"] == "BLS"


def test_laus_matched_2024_2025_requires_all_11_months_and_excludes_october():
    months = [f"M{month:02d}" for month in range(1, 13)]
    laus = pd.DataFrame(
        {
            "county_fips": ["01001"] * 2 * len(months),
            "year": [2024] * len(months) + [2025] * len(months),
            "period": months * 2,
            "unemployed": [10] * 9 + [999, 20, 30] + [20] * 9 + [999, 40, 60],
            "labor_force": [100] * 9 + [1000, 200, 300] + [200] * 9 + [1000, 400, 600],
        }
    )
    laus = pd.concat([
        laus,
        pd.DataFrame({
            "county_fips": ["01001"], "year": [2024], "period": ["M13"],
            "unemployed": [11], "labor_force": [210],
        }),
    ], ignore_index=True)
    result = aggregate_laus_county(laus, AREA_COUNTY, min_coverage=0.1)
    a1 = result.loc[(result["area_id"] == "A1") & (result["period"] == "matched_2024_25")]
    assert a1["year"].tolist() == [2024, 2025]
    assert a1["unemployed"].tolist() == pytest.approx([
        0.25 * ((9 * 10 + 20 + 30) / 11),
        0.25 * ((9 * 20 + 40 + 60) / 11),
    ])
    assert a1["matched_month_count"].tolist() == [11, 11]
    assert a1["coverage_ratio"].tolist() == pytest.approx([1 / 9, 1 / 9])
    assert a1["period_treatment"].eq("matched_months_january_september_november_december").all()
    assert ((result["year"] == 2024) & (result["period"] == "annual_M13")).any()
    assert not ((result["year"] == 2025) & (result["period"] == "annual_M13")).any()


def test_laus_matched_2023_2025_is_an_independent_eleven_month_pair():
    months = [f"M{month:02d}" for month in (*range(1, 10), 11, 12)]
    laus = pd.DataFrame({
        "county_fips": [county for county in ("01001", "01003") for _ in range(2 * len(months))],
        "year": [year for _county in ("01001", "01003") for year in (2023, 2025)
                 for _month in months],
        "period": months * 4,
        "unemployed": [10] * 11 + [20] * 11 + [30] * 11 + [40] * 11,
        "labor_force": [100] * 11 + [200] * 11 + [300] * 11 + [400] * 11,
        "source_ref": ["BLS monthly snapshot"] * 44,
        "source_vintage": ["API-v2"] * 44,
        "raw_sha256": ["abc123"] * 44,
    })

    result = aggregate_laus_county(laus, AREA_COUNTY)
    a1 = result.loc[result["area_id"].eq("A1") & result["period"].eq("matched_2023_25")]

    assert a1["year"].tolist() == [2023, 2025]
    assert a1["unemployed"].tolist() == pytest.approx([32.5, 45.0])
    assert a1["labor_force"].tolist() == pytest.approx([325, 450])
    assert a1["unemployment_rate"].tolist() == pytest.approx([10.0, 10.0])
    assert a1["matched_month_count"].tolist() == [11, 11]
    assert a1["period_treatment"].eq(
        "matched_months_january_september_november_december"
    ).all()
    assert a1["source_ref"].eq("BLS monthly snapshot").all()
    assert a1["source_vintage"].eq("API-v2").all()
    assert a1["source_digests"].eq("abc123").all()


def test_laus_matched_2023_2025_withholds_rate_when_supported_county_is_incomplete():
    months = [f"M{month:02d}" for month in (*range(1, 10), 11, 12)]
    rows = []
    for county, multiplier in (("01001", 1), ("01003", 2)):
        for year in (2023, 2024, 2025):
            for month in months:
                if county == "01003" and year == 2023 and month == "M02":
                    unemployed, labor_force = pd.NA, pd.NA
                else:
                    unemployed, labor_force = 10 * multiplier, 100 * multiplier
                rows.append({
                    "county_fips": county, "year": year, "period": month,
                    "unemployed": unemployed, "labor_force": labor_force,
                })

    result = aggregate_laus_county(pd.DataFrame(rows), AREA_COUNTY, min_coverage=0.1)
    a1_2023 = result.loc[
        result["area_id"].eq("A1")
        & result["year"].eq(2023)
        & result["period"].eq("matched_2023_25")
    ].iloc[0]
    a1_2025 = result.loc[
        result["area_id"].eq("A1")
        & result["year"].eq(2025)
        & result["period"].eq("matched_2023_25")
    ].iloc[0]
    a2_2023 = result.loc[
        result["area_id"].eq("A2")
        & result["year"].eq(2023)
        & result["period"].eq("matched_2023_25")
    ].iloc[0]

    assert pd.isna(a1_2023["unemployment_rate"])
    assert pd.isna(a1_2025["unemployment_rate"])
    assert a1_2023["missing_counties"] == "01003"
    assert a1_2023["coverage_ratio"] == pytest.approx(250 / 2250)
    assert a2_2023["unemployment_rate"] == pytest.approx(10.0)


def test_laus_duplicate_county_year_period_is_rejected():
    duplicate = pd.DataFrame({
        "county_fips": ["01001", "01001"], "year": [2024, 2024],
        "period": ["M13", "M13"], "unemployed": [10, 11],
        "labor_force": [200, 210],
    })
    with pytest.raises(ValueError, match="duplicate county/year/period"):
        aggregate_laus_county(duplicate, AREA_COUNTY)


@pytest.mark.parametrize(
    ("county_fips", "measure", "expected"),
    [
        ("08031", "unemployed", "LAUCN080310000000004"),
        ("01001", "labor_force", "LAUCN010010000000006"),
    ],
    ids=["denver-unemployed", "autauga-labor-force"],
)
def test_county_series_id(county_fips, measure, expected):
    assert build_county_laus_series_id(county_fips, measure) == expected


def test_pep_missing_county_withholds_area_total():
    pep = pd.DataFrame({
        "county_fips": ["01001", "01001", "01003"],
        "year": [2020, 2021, 2021],
        "population": [100, 120, 240],
    })
    result = aggregate_pep_population(pep, AREA_COUNTY, target_years=[2021])
    a1 = result.loc[result["area_id"] == "A1"].iloc[0]
    assert pd.isna(a1["population"])
    assert a1["coverage_ratio"] == pytest.approx(250 / 2250)
    assert a1["missing_counties"] == "01003"


def test_pep_estimate_year_vintage_selection_is_explicit():
    pep = pd.DataFrame({
        "county_fips": ["01001", "01001", "01001", "01001"],
        "year": [2020, 2020, 2021, 2021],
        "population": [100, 999, 120, 999],
        "vintage": ["2024", "2025", "2024", "2025"],
    })
    result = aggregate_pep_population(
        pep, AREA_COUNTY.iloc[[0]], target_years=[2021],
        vintage_by_estimate_year={2020: "2024", 2021: "2024"},
    )
    a1 = result.loc[result["area_id"] == "A1"].iloc[0]
    assert a1["population"] == pytest.approx(0.25 * 110)
    assert a1["source_vintage"] == "2024"


def test_official_source_cache_readers_normalize_county_inputs(tmp_path):
    ers_path = tmp_path / "ers.csv"
    pd.DataFrame({
        "FIPS_Code": ["1001", "1001", "0"],
        "Attribute": ["Civilian_labor_force_2023", "Unemployed_2023", "Unemployed_2023"],
        "Value": [200, 10, 999],
    }).to_csv(ers_path, index=False)
    ers = load_ers_laus_annual_counts(ers_path)
    assert len(ers) == 1
    assert ers.iloc[0]["county_fips"] == "01001"
    assert ers.iloc[0]["labor_force"] == 200
    assert ers.iloc[0]["unemployed"] == 10
    assert ers.iloc[0]["period"] == "M13"

    census_path = tmp_path / "census.csv"
    pd.DataFrame({
        "STATE": ["01", "01", "01"], "COUNTY": ["001", "003", "000"],
        "POPESTIMATE2009": [1000, 2000, 3000],
    }).to_csv(census_path, index=False)
    census = load_census_intercensal_2009_population(census_path)
    assert census["county_fips"].tolist() == ["01001", "01003"]
    assert census["reference_date"].eq(pd.Timestamp("2009-07-01")).all()


def test_laus_supplements_append_disjoint_county_periods(tmp_path):
    recent = pd.DataFrame({
        "county_fips": ["01001"], "year": [2024], "period": ["M13"],
        "unemployed": [10], "labor_force": [200],
    })
    supplement_paths = []
    for county_fips in ("48439", "48497"):
        path = tmp_path / f"laus-{county_fips}.parquet"
        pd.DataFrame({
            "county_fips": [county_fips], "year": [2024], "period": ["M13"],
            "unemployed": [10], "labor_force": [200],
        }).to_parquet(path)
        supplement_paths.append(path)

    merged = merge_laus_supplements(recent, supplement_paths)
    assert merged[["county_fips", "year", "period"]].values.tolist() == [
        ["01001", 2024, "M13"], ["48439", 2024, "M13"], ["48497", 2024, "M13"],
    ]

    with pytest.raises(ValueError, match="absent from the API capture"):
        merge_laus_supplements(recent, [supplement_paths[0], supplement_paths[0]])


def test_zori_uses_calendar_means_fixed_weights_and_next_pit_year():
    from hhplab.sources.augmented_msa_controls import aggregate_zori_to_area

    dates = pd.date_range("2019-01-01", "2020-12-01", freq="MS")
    zori = pd.DataFrame({
        "county_fips": [county for county in ("01001", "01003") for _ in dates],
        "date": list(dates) * 2,
        "zori": [100.0] * len(dates) + [200.0] * len(dates),
    })
    population = pd.DataFrame(
        {"county_fips": ["01001", "01003"], "year": [2020, 2020], "population": [1000, 2000]}
    )

    result = aggregate_zori_to_area(zori, population, AREA_COUNTY, years=[2019, 2020])
    a1 = result.loc[result["area_id"] == "A1"].sort_values("calendar_year")
    assert a1["year"].tolist() == [2020, 2021]
    assert a1["zori"].tolist() == pytest.approx([(250 * 100 + 2000 * 200) / 2250] * 2)
    assert a1["zori_coverage_ratio"].tolist() == pytest.approx([1.0, 1.0])


def test_zori_support_is_fixed_and_every_supported_county_must_be_complete():
    from hhplab.sources.augmented_msa_controls import aggregate_zori_to_area

    dates = pd.date_range("2019-01-01", "2020-12-01", freq="MS")
    zori = pd.DataFrame({
        "county_fips": [county for county in ("01001", "01003") for _ in dates],
        "date": list(dates) * 2,
        "zori": [100.0] * len(dates) + [200.0] * len(dates),
    })
    zori = zori.loc[
        ~((zori["county_fips"] == "01003") & (zori["date"] == pd.Timestamp("2020-12-01")))
    ]
    population = pd.DataFrame(
        {"county_fips": ["01001", "01003"], "year": [2020, 2020], "population": [1000, 2000]}
    )

    result = aggregate_zori_to_area(
        zori, population, AREA_COUNTY, years=[2019, 2020], min_coverage=0.1
    )
    a1 = result.loc[(result["area_id"] == "A1") & (result["calendar_year"] == 2020)].iloc[0]
    assert pd.isna(a1["zori"])
    assert a1["zori_coverage_ratio"] == pytest.approx(250 / 2250)
    assert a1["missing_counties"] == "01003"


def test_zori_aggregation_is_exactly_reproducible_when_input_rows_are_reordered():
    from pandas.testing import assert_frame_equal

    from hhplab.sources.augmented_msa_controls import aggregate_zori_to_area

    dates = pd.date_range("2019-01-01", "2020-12-01", freq="MS")
    county_values = {
        "01001": [100.0 + month / 10 for month in range(len(dates))],
        "01003": [200.0 + month / 7 for month in range(len(dates))],
        "01005": [300.0 + month / 13 for month in range(len(dates))],
    }
    zori = pd.DataFrame(
        [
            {"county_fips": county, "date": date, "zori": value}
            for county, values in county_values.items()
            for date, value in zip(dates, values, strict=True)
        ]
    )
    population = pd.DataFrame({
        "county_fips": ["01001", "01003", "01005"],
        "year": [2020, 2020, 2020],
        "population": [1701, 1003, 3007],
    })
    crosswalk = pd.DataFrame({
        "area_id": ["A1", "A1", "A1"],
        "county_fips": ["01001", "01003", "01005"],
        "resident_population_fraction": [0.1, 0.2, 0.7],
    })

    original = aggregate_zori_to_area(zori, population, crosswalk, years=[2019, 2020])
    reordered = aggregate_zori_to_area(
        zori.sample(frac=1, random_state=91).reset_index(drop=True),
        population.sample(frac=1, random_state=37).reset_index(drop=True),
        crosswalk.sample(frac=1, random_state=53).reset_index(drop=True),
        years=[2020, 2019],
    )

    assert_frame_equal(original, reordered, check_exact=True)


def test_documented_footprint_loader_enforces_release_roster(tmp_path):
    path = tmp_path / "footprints.csv"
    DOCUMENTED_MUNICIPALITIES.to_csv(path, index=False)

    loaded = load_documented_reporting_footprints(path)

    assert tuple(loaded.columns) == DOCUMENTED_FOOTPRINT_COLUMNS
    assert len(loaded) == 11
    assert loaded.groupby("coc_id").size().to_dict() == {"NH-501": 1, "NH-502": 10}


@pytest.mark.parametrize(
    ("row_count", "message"),
    [(10, "exactly 11 municipality rows")],
    ids=["missing-town"],
)
def test_documented_footprint_loader_rejects_wrong_roster_size(tmp_path, row_count, message):
    path = tmp_path / "footprints.csv"
    DOCUMENTED_MUNICIPALITIES.iloc[:row_count].to_csv(path, index=False)

    with pytest.raises(ValueError, match=message):
        load_documented_reporting_footprints(path)


def test_documented_population_sums_the_eleven_units_and_keeps_vintage():
    estimates = pd.DataFrame({
        "area_id": DOCUMENTED_MUNICIPALITIES["area_id"],
        "year": [2021] * 11,
        "municipality_geoid": DOCUMENTED_MUNICIPALITIES["municipality_geoid"],
        "municipality_name": DOCUMENTED_MUNICIPALITIES["municipality_name"],
        "population": list(range(100, 111)),
        "source_vintage": ["SUB-EST2025"] * 11,
        "reference_date": [pd.Timestamp("2020-07-01")] * 11,
        "data_source": ["census_pep_subcounty"] * 11,
    })

    result = aggregate_documented_population(estimates).iloc[0]

    assert result["population"] == sum(range(100, 111))
    assert result["source_vintage"] == "SUB-EST2025"
    assert result["reference_date"] == pd.Timestamp("2020-07-01")
    assert result["control_support_basis"] == "documented_municipal_footprint"


@pytest.mark.parametrize(
    ("period_treatment", "expected_period", "expected_rate"),
    [
        ("published_annual_average", "annual_M13", 10.0),
        ("matched_months_january_september_november_december", "matched_2024_25", 10.0),
    ],
    ids=["annual-m13", "matched-11-month"],
)
def test_documented_laus_sums_counts_before_rate(
    period_treatment, expected_period, expected_rate
):
    counts = pd.DataFrame({
        "area_id": ["augmented-31700"] * 11,
        "year": [2024] * 11,
        "municipality_geoid": DOCUMENTED_MUNICIPALITIES["municipality_geoid"],
        "unemployed": [10] * 11,
        "labor_force": [100] * 11,
        "period_treatment": [period_treatment] * 11,
        "month_count": [pd.NA if expected_period == "annual_M13" else 11] * 11,
    })

    result = aggregate_documented_laus(counts).iloc[0]

    assert result["source_ref"] == "https://download.bls.gov/pub/time.series/la/la.data.36.NewHampshire"
    assert result["period"] == expected_period
    assert result["unemployed"] == 110
    assert result["labor_force"] == 1100
    assert result["unemployment_rate"] == pytest.approx(expected_rate)
    assert result["municipality_count"] == 11
