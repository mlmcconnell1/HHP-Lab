"""Contract tests for the augmented MSA flag vocabulary."""

import json
from pathlib import Path

import pytest

from hhplab.sources.augmented_msa_flags import (
    CAUTION_FLAGS,
    FLAG_DESCRIPTIONS,
    FLAG_LEVEL_ORDER,
    FLAG_LEVELS,
    INFO_FLAGS,
    MATERIAL_FLAGS,
    flag_level,
    max_flag_level,
)

CURATION_PATH = Path(__file__).parents[1] / "recipes/site-inputs/augmented-msa/count-curation.json"
ALLOWED_LEVELS = {"info", "caution", "material"}


def _curated_flags() -> set[str]:
    curation = json.loads(CURATION_PATH.read_text())
    flags: set[str] = set()
    for section in ("pairs", "endpoints"):
        for record in curation.get(section, []):
            for key in ("flag", "flags"):
                value = record.get(key)
                if value:
                    flags.update(part.strip() for part in str(value).split("|") if part.strip())
    return flags


def test_every_curated_flag_has_a_level() -> None:
    assert FLAG_LEVELS
    assert set(FLAG_LEVELS.values()) <= ALLOWED_LEVELS
    assert all(flag_level(flag) in ALLOWED_LEVELS for flag in _curated_flags())


def test_accepted_curated_pairs_have_no_material_flags() -> None:
    curation = json.loads(CURATION_PATH.read_text())
    findings = []
    for pair in curation.get("pairs", []):
        if pair.get("disposition") != "accepted":
            continue
        pair_flags = str(pair.get("flags", "")).split("|")
        material = [flag for flag in pair_flags if flag and flag_level(flag) == "material"]
        if material:
            findings.append(
                f"{pair.get('area_id')} {pair.get('first_year')}-{pair.get('last_year')}: "
                f"{','.join(material)}"
            )
    assert not findings, (
        "Accepted curated pairs cannot carry material flags; either reclassify the flag "
        "or hold the pair. Found: " + "; ".join(findings)
    )


def test_flag_level_sets_are_disjoint() -> None:
    assert not INFO_FLAGS & CAUTION_FLAGS
    assert not INFO_FLAGS & MATERIAL_FLAGS
    assert not CAUTION_FLAGS & MATERIAL_FLAGS
    assert set(FLAG_LEVELS) == INFO_FLAGS | CAUTION_FLAGS | MATERIAL_FLAGS


@pytest.mark.parametrize(
    "flag",
    [
        "hic_new_reporting_project_below_threshold",
        "documented_reporting_footprint_exception",
    ],
)
def test_release_review_flags_are_cautions_with_descriptions(flag: str) -> None:
    assert flag in CAUTION_FLAGS
    assert flag_level(flag) == "caution"
    assert FLAG_DESCRIPTIONS[flag].strip()


@pytest.mark.parametrize(
    ("flag", "expected"),
    [
        ("unsheltered_count_carried_forward:IL-511:2010", "material"),
        ("unsheltered_count_not_observed:MA-504:2011", "material"),
        ("no_pit_count:PA-512:2010", "material"),
        ("pandemic_2022_endpoint", "caution"),
    ],
    ids=["carried-forward", "unobserved", "no-pit", "pandemic"],
)
def test_flag_prefixes_and_systematic_flag(flag: str, expected: str) -> None:
    assert flag_level(flag) == expected


@pytest.mark.parametrize(
    ("flag", "expected"),
    [
        ("repeated_value_verified", "info"),
        ("repeated_value_unresolved", "caution"),
        ("merger_predecessor_hic_sum", "info"),
        ("pre_2021_coc_coverage_gap", "material"),
        ("pit_count_date_outside_january", "caution"),
        ("boundary_residual_over_1pct", "material"),
        ("local_method_evidence_incomplete", "material"),
    ],
    ids=[
        "repeat-verified",
        "repeat-unresolved",
        "predecessor-sum",
        "coverage-gap",
        "pit-date",
        "boundary-residual",
        "method-evidence",
    ],
)
def test_wave_four_flags_have_requested_levels(flag: str, expected: str) -> None:
    assert flag_level(flag) == expected


@pytest.mark.parametrize(
    ("flags", "expected"),
    [
        ("", "none"),
        ("county_based_membership_scope_verified", "info"),
        ("county_based_membership_scope_verified|hic_column_move_below_threshold", "caution"),
        ("hic_column_move_below_threshold|boundary_residual_material", "material"),
    ],
    ids=["none", "info", "caution", "material"],
)
def test_max_flag_level(flags: str, expected: str) -> None:
    assert max_flag_level(flags) == expected
    assert FLAG_LEVEL_ORDER[expected] >= 0


def test_unknown_flag_error_names_vocabulary_file() -> None:
    with pytest.raises(ValueError, match="add it to FLAG_LEVELS.*augmented_msa_flags.py"):
        flag_level("not_a_registered_augmented_flag")
