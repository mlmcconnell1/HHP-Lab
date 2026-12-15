"""Tests for versioned augmented MSA candidate and roster builders."""

from __future__ import annotations

import shlex

import pandas as pd
import pytest
from geopandas import GeoDataFrame
from shapely.geometry import box

from hhplab.geographies.msa.augmented import (
    AUGMENTED_ROSTER_VERSION,
    _augmented_msa_reproduction_command,
    build_augmented_area_county_crosswalk,
    build_augmented_msa_candidates,
    build_augmented_msa_memberships,
    build_augmented_msa_roster,
    summarize_augmented_msa_coverage,
)


def test_reproduction_command_preserves_documented_reporting_inputs(tmp_path, monkeypatch):
    from hhplab.geographies.msa import augmented

    input_dir = tmp_path / "owner's curated data"
    footprints_path = input_dir / "documented footprints.csv"
    pep_path = input_dir / "county subdivision estimates.csv"
    calls = []
    monkeypatch.setattr(
        augmented,
        "materialize_augmented_msa_artifacts",
        lambda *args, **kwargs: calls.append((args, kwargs)),
    )

    command = _augmented_msa_reproduction_command(
        tmp_path / "owner's artifacts",
        input_dir,
        documented_footprints_path=footprints_path,
        documented_pep_path=pep_path,
    )
    command_args = shlex.split(command)
    assert command_args[:4] == ["uv", "run", "python", "-c"]
    exec(command_args[4], {})

    assert calls == [(
        (str(tmp_path / "owner's artifacts-replay"),),
        {
            "data_dir": str(input_dir),
            "documented_footprints_path": str(footprints_path),
            "documented_pep_path": str(pep_path),
        },
    )]


def _crosswalk_rows() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "coc_id": ["CO-500", "NY-500", "TX-500", "GA-500", "MA-500"],
            "cbsa_code": ["19740", "15380", "26420", "12060", "14460"],
            "coc_population_containment_share": [0.83, 0.995, 0.79, 0.84, 0.75],
            "intersection_population": [830, 995, 790, 840, 750],
            "coc_population_denominator": [1000, 1000, 1000, 1000, 1000],
            "partial_coc_population_coverage": [False] * 5,
            "allocation_method": ["block_population"] * 5,
            "boundary_vintage": ["2024"] * 5,
            "county_vintage": ["2020"] * 5,
            "definition_version": ["census_msa_2023"] * 5,
            "decennial_vintage": ["2020"] * 5,
        }
    )


@pytest.mark.parametrize(
    ("coc_id", "coc_type", "expected_status"),
    [
        ("CO-500", "local", "selected"),
        ("NY-500", "balance_of_state", "selected"),
        ("TX-500", "local", "below_threshold"),
        ("GA-500", "", "review_required"),
    ],
    ids=["local-80-percent", "bos-99-percent", "below-local-threshold", "missing-coc-class"],
)
def test_candidate_thresholds_and_missing_classification(
    coc_id: str, coc_type: str, expected_status: str
):
    candidates = build_augmented_msa_candidates(
        _crosswalk_rows(),
        {"CO-500": "local", "NY-500": "balance_of_state", "TX-500": "local", "GA-500": coc_type},
    )

    status = candidates.loc[candidates["coc_id"].eq(coc_id), "candidate_status"].item()

    assert status == expected_status


def test_equally_qualifying_anchors_are_held_as_ambiguous():
    crosswalk = pd.concat(
        [
            _crosswalk_rows().iloc[[0]],
            pd.DataFrame(
                {
                    "coc_id": ["CO-500"],
                    "cbsa_code": ["19780"],
                    "coc_population_containment_share": [0.84],
                }
            ),
        ],
        ignore_index=True,
    )

    candidates = build_augmented_msa_candidates(crosswalk, {"CO-500": "local"})

    assert candidates["candidate_status"].tolist() == ["ambiguous_anchor", "ambiguous_anchor"]
    assert candidates["area_id"].tolist() == ["augmented-19740", "augmented-19780"]
    assert candidates["containment_threshold"].eq(0.8).all()


def test_roster_keeps_large_and_99_percent_benchmark_anchors():
    definitions = pd.DataFrame(
        {
            "cbsa_code": ["19740", "15380", "26420"],
            "cbsa_title": ["Denver", "Buffalo", "Houston"],
            "area_type": ["Metropolitan Statistical Area"] * 3,
        }
    )
    population = pd.DataFrame(
        {
            "cbsa_code": ["19740", "15380", "26420"],
            "population_2020": [2_900_000, 900_000, 7_000_000],
        }
    )
    candidates = build_augmented_msa_candidates(
        _crosswalk_rows(),
        {
            "CO-500": "local",
            "NY-500": "local",
            "TX-500": "local",
            "GA-500": "local",
            "MA-500": "local",
        },
    )

    roster = build_augmented_msa_roster(
        definitions,
        population,
        candidates,
        benchmark_99_cbsa_codes={"15380"},
    )

    assert roster["anchor_cbsa"].tolist() == ["15380", "19740", "26420"]
    assert roster["area_id"].tolist() == ["augmented-15380", "augmented-19740", "augmented-26420"]
    assert roster["roster_version"].eq(AUGMENTED_ROSTER_VERSION).all()


def test_memberships_are_whole_coc_and_scoped_to_roster():
    candidates = build_augmented_msa_candidates(
        _crosswalk_rows(),
        {
            "CO-500": "local",
            "NY-500": "local",
            "TX-500": "local",
            "GA-500": "local",
            "MA-500": "local",
        },
    )
    roster = pd.DataFrame(
        {
            "area_id": ["augmented-19740"],
            "anchor_cbsa": ["19740"],
        }
    )

    memberships = build_augmented_msa_memberships(candidates, roster)

    assert memberships[["area_id", "coc_id"]].to_dict("records") == [
        {"area_id": "augmented-19740", "coc_id": "CO-500"}
    ]
    assert memberships["coc_type"].eq("local").all()
    assert memberships["containment_threshold"].eq(0.8).all()


@pytest.mark.parametrize(
    ("area_id", "coc_id", "county_fips", "role"),
    [
        (
            "augmented-34940",
            "FL-606",
            ["12021"],
            "naples_administrative_footprint",
        ),
        (
            "augmented-35840",
            "FL-500",
            ["12081", "12115"],
            "north_port_administrative_footprint",
        ),
    ],
    ids=["naples-collier", "north-port-manatee-sarasota"],
)
@pytest.mark.parametrize("matching_coc", [True, False], ids=["assigned", "wrong-coc"])
def test_florida_county_controls_retain_pre_override_weights_and_sources(
    area_id: str, coc_id: str, county_fips: list[str], role: str, matching_coc: bool
):
    # The target overlaps all listed counties. A neighboring area intersects
    # the last county with less than 0.1% of its resident population.
    population, included, sliver = 10_000, 6_000, 5
    count = len(county_fips)
    counties = GeoDataFrame(
        {"GEOID": county_fips},
        geometry=[box(i, 0, i + 1, 1) for i in range(count)],
        crs="EPSG:5070",
    )
    areas = GeoDataFrame(
        {"area_id": [area_id, "neighbor"]},
        geometry=[box(0, 0, count, 0.6), box(count - 0.5, 0.9, count, 1)],
        crs=counties.crs,
    )
    block_totals = pd.DataFrame({
        "area_id": [area_id] * count + ["neighbor"],
        "county_fips": [*county_fips, county_fips[-1]],
        "population_in_area": [included] * count + [sliver],
    })
    result = build_augmented_area_county_crosswalk(
        areas,
        counties,
        pd.DataFrame({"county_fips": county_fips, "population_2020": population}),
        block_derived_area_county_population=block_totals,
        memberships=pd.DataFrame({
            "area_id": [area_id], "coc_id": [coc_id if matching_coc else "FL-999"]
        }),
    )
    target = result.loc[result.area_id.eq(area_id)].set_index("county_fips")
    neighbor = result.loc[result.area_id.eq("neighbor")].iloc[0]
    assert target.index.tolist() == county_fips
    assert target.pre_override_resident_population_fraction.eq(included / population).all()
    assert target.pre_override_resident_population_in_area.eq(included).all()
    assert neighbor.pre_override_resident_population_fraction == sliver / population
    assert neighbor.pre_override_resident_population_in_area == sliver
    if not matching_coc:
        assert target.resident_population_fraction.eq(included / population).all()
        assert neighbor.resident_population_fraction == sliver / population
        assert result.allocation_status.eq("block_population").all()
        return
    assert target.resident_population_fraction.eq(1.0).all()
    assert target.resident_population_in_area.eq(population).all()
    assert target.geography_role.eq(role).all()
    assert target.allocation_status.eq("confirmed_administrative_geography").all()
    assert target.source_ref.str.contains("CoC-Con-Plan-Jurisdiction").all()
    assert target.source_ref.str.contains("64946.pdf#page=26", regex=False).all()
    assert neighbor.resident_population_fraction == 0
    assert neighbor.allocation_status == "excluded_admin_overlap_rounding_sliver"


@pytest.mark.parametrize(
    ("documented_population", "expected_population", "expected_share", "expected_basis"),
    [
        (None, None, None, "mapped_geometry"),
        (740.0, 740.0, 0.74, "documented_municipal_footprint"),
    ],
    ids=["mapped-only", "documented-reporting-footprint"],
)
def test_coverage_keeps_mapped_and_documented_scope_distinct(
    documented_population, expected_population, expected_share, expected_basis
):
    roster = pd.DataFrame({
        "area_id": ["augmented-31700", "augmented-99999"],
        "anchor_cbsa": ["31700", "99999"],
        "anchor_population_2020": [1000.0, 2000.0],
        "area_name": ["Manchester-Nashua", "Other"],
    })
    memberships = pd.DataFrame({
        "area_id": ["augmented-31700", "augmented-99999"],
        "coc_id": ["NH-501", "XX-501"],
        "intersection_population": [1000.0, 1800.0],
        "coc_population_denominator": [1000.0, 2000.0],
        "containment_share": [1.0, 0.9],
    })
    candidates = pd.DataFrame(columns=["area_id", "coc_id", "candidate_status"])
    documented = (
        pd.DataFrame({
            "area_id": ["augmented-31700"],
            "documented_reporting_population": [documented_population],
        })
        if documented_population is not None else None
    )

    coverage = summarize_augmented_msa_coverage(roster, memberships, candidates, documented)

    first = coverage.loc[coverage["area_id"].eq("augmented-31700")].iloc[0]
    second = coverage.loc[coverage["area_id"].eq("augmented-99999")].iloc[0]
    assert first["mapped_anchor_population"] == 1000.0
    assert first["mapped_anchor_population_share"] == 1.0
    if expected_population is None:
        assert pd.isna(first["documented_reporting_population"])
        assert pd.isna(first["documented_reporting_population_share"])
    else:
        assert first["documented_reporting_population"] == expected_population
        assert first["documented_reporting_population_share"] == expected_share
    assert first["reporting_scope_basis"] == expected_basis
    assert pd.isna(second["documented_reporting_population"])
    assert pd.isna(second["documented_reporting_population_share"])
    assert second["reporting_scope_basis"] == "mapped_geometry"
