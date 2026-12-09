"""Sheltered screen rules on one accepted pair, plus curation overrides.

Truth table (first/last sheltered count, first/last year-round beds):
    case                sheltered    beds         disposition  added flag
    clean               100 -> 110   100 -> 105   accepted     -
    excess-occupancy    100 -> 130   100 -> 105   accepted     sheltered_exceeds_year_round_beds
    small-repeat        40  -> 40    50  -> 50    accepted     -
    repeated            200 -> 200   250 -> 250   held         sheltered_count_repeated
    jump                1000 -> 1500 1500 -> 1500 held         sheltered_change_review_required
    jump-with-beds      1000 -> 1500 1000 -> 1500 accepted     -
"""

from __future__ import annotations

import json

import pandas as pd
import pytest

from hhplab.sources.augmented_msa_flags import max_flag_level
from hhplab.sources.augmented_msa_sheltered import (
    EXCESS_FLAG,
    JUMP_FLAG,
    REPEATED_FLAG,
    apply_sheltered_screen,
    read_sheltered_curation,
)

AREA = "augmented-00001"
YEARS = (2016, 2017)
SCREEN_CASES = {
    "clean": ((100, 110), (100, 105), "accepted", ""),
    "excess-occupancy": ((100, 130), (100, 105), "accepted", EXCESS_FLAG),
    "small-repeat": ((40, 40), (50, 50), "accepted", ""),
    "repeated": ((200, 200), (250, 250), "held", REPEATED_FLAG),
    "jump": ((1000, 1500), (1500, 1500), "held", JUMP_FLAG),
    "jump-with-beds": ((1000, 1500), (1000, 1500), "accepted", ""),
}


def _frames(sheltered, beds, disposition="accepted"):
    ledger = pd.DataFrame(
        {
            "area_id": [AREA],
            "first_year": [YEARS[0]],
            "last_year": [YEARS[1]],
            "sheltered_disposition": [disposition],
            "sheltered_flags": [""],
            "sheltered_reason": ["Screens pass."],
        }
    )
    endpoints = pd.DataFrame(
        {
            "area_id": [AREA, AREA],
            "year": list(YEARS),
            "sheltered_count": list(sheltered),
            "shelter_beds": list(beds),
        }
    )
    return ledger, endpoints


@pytest.mark.parametrize(
    ("sheltered", "beds", "disposition", "flag"),
    list(SCREEN_CASES.values()),
    ids=list(SCREEN_CASES),
)
def test_sheltered_screen_rules(sheltered, beds, disposition, flag):
    ledger, endpoints = _frames(sheltered, beds)

    row = apply_sheltered_screen(ledger, endpoints).iloc[0]

    assert row["sheltered_disposition"] == disposition
    assert row["sheltered_flags"] == flag


def test_held_pairs_are_not_screened():
    ledger, endpoints = _frames((200, 200), (250, 250), disposition="held")

    row = apply_sheltered_screen(ledger, endpoints).iloc[0]

    assert row["sheltered_disposition"] == "held"
    assert row["sheltered_flags"] == ""


def _curation(disposition, flags, tmp_path):
    path = tmp_path / "sheltered.json"
    path.write_text(
        json.dumps(
            {
                "pairs": [
                    {
                        "area_id": AREA,
                        "first_year": YEARS[0],
                        "last_year": YEARS[1],
                        "sheltered_disposition": disposition,
                        "flags": flags,
                        "reason": "Reviewed.",
                        "evidence": "https://example.org/report",
                    }
                ]
            }
        )
    )
    return read_sheltered_curation(path)


def test_curation_accepts_jump_and_replaces_review_flag(tmp_path):
    ledger, endpoints = _frames(*SCREEN_CASES["jump"][:2])
    curation = _curation("accepted", "sheltered_non_year_round_capacity", tmp_path)

    row = apply_sheltered_screen(ledger, endpoints, curation).iloc[0]

    assert row["sheltered_disposition"] == "accepted"
    assert row["sheltered_flags"] == "sheltered_non_year_round_capacity"
    assert "https://example.org/report" in row["sheltered_reason"]
    assert max_flag_level(row["sheltered_flags"]) == "caution"


def test_curation_cannot_accept_incomplete_counts(tmp_path):
    ledger, endpoints = _frames((None, 110), (100, 105))
    curation = _curation("accepted", "", tmp_path)

    with pytest.raises(ValueError, match="incomplete"):
        apply_sheltered_screen(ledger, endpoints, curation)


def test_curation_requires_reason_and_evidence(tmp_path):
    path = tmp_path / "sheltered.json"
    path.write_text(
        json.dumps(
            {
                "pairs": [
                    {
                        "area_id": AREA,
                        "first_year": YEARS[0],
                        "last_year": YEARS[1],
                        "sheltered_disposition": "held",
                        "flags": "",
                        "reason": "",
                        "evidence": "",
                    }
                ]
            }
        )
    )

    with pytest.raises(ValueError, match="reason and evidence"):
        read_sheltered_curation(path)


@pytest.mark.parametrize(
    ("flag", "level"),
    [
        (EXCESS_FLAG, "caution"),
        ("sheltered_non_year_round_capacity", "caution"),
        (REPEATED_FLAG, "material"),
        (JUMP_FLAG, "material"),
    ],
)
def test_sheltered_flag_levels(flag, level):
    assert max_flag_level(flag) == level
