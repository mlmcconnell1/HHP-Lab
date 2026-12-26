"""Regression checks for active annual count curation attribution."""

from __future__ import annotations

import json
from pathlib import Path

CURATION_PATH = Path("recipes/site-inputs/augmented-msa/count-curation.json")
CURATION_PAIRS = {
    (2023, 2024),
    (2024, 2025),
}


def test_austin_pit_citation_update_preserves_dispositions() -> None:
    curation = json.loads(CURATION_PATH.read_text(encoding="utf-8"))

    assert curation["curation_version"] == "augmented_msa_counts_v2"
    austin_entries = [
        entry
        for entry in curation["pairs"]
        if entry.get("area_id") == "augmented-12420"
        and (entry.get("first_year"), entry.get("last_year")) in CURATION_PAIRS
    ]
    assert len(austin_entries) == 2
    for entry in austin_entries:
        assert entry["disposition"] == "held"
        assert entry["pit_disposition"] == "held"
        assert "November 6, 2024 Public Health Committee" in entry["reason"]
        assert "PDF p. 5, 10:55" in entry["reason"]
        assert "document.cfm?id=440540#page=5" in entry["evidence"]
