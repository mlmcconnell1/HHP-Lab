"""Tests for versioned augmented MSA candidate and roster builders."""

from __future__ import annotations

import pandas as pd
import pytest

from hhplab.geographies.msa.augmented import (
    AUGMENTED_ROSTER_VERSION,
    build_augmented_msa_candidates,
    build_augmented_msa_memberships,
    build_augmented_msa_roster,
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
