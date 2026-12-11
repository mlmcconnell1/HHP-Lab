"""Tests for versioned augmented MSA candidate and roster builders."""

from __future__ import annotations

import pandas as pd
import pytest

from hhplab.geographies.msa.augmented import (
    AUGMENTED_ROSTER_VERSION,
    build_augmented_msa_candidates,
    build_augmented_msa_memberships,
    build_augmented_msa_roster,
    summarize_augmented_msa_coverage,
)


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
