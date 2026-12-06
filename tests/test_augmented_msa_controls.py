"""Unit coverage for county-native augmented-MSA control aggregation."""

import pandas as pd
import pytest

from hhplab.sources.augmented_msa_controls import (
    aggregate_laus_county,
    aggregate_pep_population,
    build_county_laus_series_id,
    load_census_intercensal_2009_population,
    load_ers_laus_annual_counts,
    merge_laus_supplements,
)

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
