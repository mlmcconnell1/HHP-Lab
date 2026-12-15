"""Tests for California CDE homeless enrollment file ingestion.

Fixture truth table: TA county totals have 100 cumulatively enrolled students,
10 homeless students, and dwelling cells (4, 2, 1, 2, 1), which sum to 10.
HUYY has 7 homeless students and HUYN has 3. One HUYN hotel cell is suppressed
and must remain null with its suppression flag set.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest
from typer.testing import CliRunner

from hhplab.cli import app
from hhplab.covariates.aggregate import aggregate_covariate_source
from hhplab.covariates.catalog import covariate_source_spec
from hhplab.covariates.ingest import ingest_covariate_source
from hhplab.sources.cde.homeless_enrollment_contract import CA_CDE_HSE_SOURCE_ID
from hhplab.storage.provenance import read_provenance

CDE_HSE_TEST_COUNTIES = 58
CDE_HSE_TEST_CATEGORIES = ("TA", "HUYY", "HUYN")
CDE_HSE_YEARS = ("2022-23", "2023-24")
CDE_HSE_COUNTS = {
    "TA": (100, 10, 4, 2, 1, 2, 1),
    "HUYY": (60, 7, 3, 1, 1, 1, 1),
    "HUYN": (40, 3, 1, 1, 1, 1, 0),
}
CDE_HSE_RAW_MEASURES = (
    "Cumulative Enrollment",
    "Homeless Student Enrollment",
    "Temporarily Doubled Up",
    "Temporary Shelters",
    "Hotels/Motels",
    "Temporarily Unsheltered",
    "Missing/Unknown",
)


def _write_cde_hse_file(path: Path, *, year: str = "2022-23") -> Path:
    rows = []
    for county_code in range(1, CDE_HSE_TEST_COUNTIES + 1):
        for category in CDE_HSE_TEST_CATEGORIES:
            counts = list(CDE_HSE_COUNTS[category])
            if category == "HUYN":
                counts[4] = "*"
            rows.append({
                "Academic Year": year,
                "Aggregate Level": "C",
                "County Code": str(county_code),
                "Charter School": "All",
                "DASS": "All",
                "Reporting Category": category,
                **dict(zip(CDE_HSE_RAW_MEASURES, counts, strict=True)),
            })
    pd.DataFrame(rows).to_csv(path, sep="\t", index=False)
    return path


def test_cde_hse_ingest_keeps_category_vintage_and_suppression(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw = _write_cde_hse_file(tmp_path / "hse2223.txt")

    destination = ingest_covariate_source(
        CA_CDE_HSE_SOURCE_ID,
        raw,
        output_dir=tmp_path / "curated",
    )
    frame = pd.read_parquet(destination)

    assert len(frame) == CDE_HSE_TEST_COUNTIES * len(CDE_HSE_TEST_CATEGORIES)
    ta = frame.loc[(frame.geo_id == "06001") & (frame.reporting_category == "TA")].iloc[0]
    assert ta.year == 2023
    assert ta.academic_year == "2022-23"
    assert ta.cumulative_enrollment == 100
    assert ta.homeless_student_enrollment == 10
    assert ta.dwelling_counts_complete
    assert ta.temporarily_doubled_up + ta.temporary_shelters + ta.hotels_motels \
        + ta.temporarily_unsheltered + ta.missing_unknown == ta.homeless_student_enrollment

    youth = frame.loc[(frame.geo_id == "06001") & (frame.reporting_category == "HUYN")].iloc[0]
    assert pd.isna(youth.hotels_motels)
    assert youth.hotels_motels_suppressed
    assert not youth.dwelling_counts_complete

    spec = covariate_source_spec(CA_CDE_HSE_SOURCE_ID)
    assert spec.recommended_align == "academic_year_ending"
    provenance = read_provenance(destination)
    assert provenance is not None
    assert provenance.extra["source_id"] == CA_CDE_HSE_SOURCE_ID
    assert provenance.extra["academic_years"] == ["2022-23"]
    assert provenance.extra["suppression_marker"] == "*"
    assert provenance.extra["suppressed_cells"]["hotels_motels"] == CDE_HSE_TEST_COUNTIES


def test_cde_hse_ingest_rejects_nonreconciling_unsuppressed_county_total(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw = _write_cde_hse_file(tmp_path / "hse2223.txt")
    rows = pd.read_csv(raw, sep="\t", dtype=str)
    rows.loc[0, "Temporarily Doubled Up"] = "3"
    rows.to_csv(raw, sep="\t", index=False)

    with pytest.raises(ValueError, match="do not reconcile"):
        ingest_covariate_source(
            CA_CDE_HSE_SOURCE_ID,
            raw,
            output_dir=tmp_path / "curated",
        )


@pytest.mark.parametrize(
    ("county_code", "bad_value", "message"),
    [
        ("1.5", None, "invalid county codes"),
        ("1", "", "blank or unknown"),
        ("1", "-1", "negative or fractional"),
        ("1", "1.5", "negative or fractional"),
    ],
    ids=["fractional-county", "blank-count", "negative-count", "fractional-count"],
)
def test_cde_hse_ingest_rejects_malformed_source_values(
    tmp_path: Path,
    monkeypatch,
    county_code: str,
    bad_value: str | None,
    message: str,
) -> None:
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw = _write_cde_hse_file(tmp_path / "hse2223.txt")
    rows = pd.read_csv(raw, sep="\t", dtype=str)
    if bad_value is None:
        rows.loc[0, "County Code"] = county_code
    else:
        rows.loc[0, "Temporarily Doubled Up"] = bad_value
    rows.to_csv(raw, sep="\t", index=False)

    with pytest.raises(ValueError, match=message):
        ingest_covariate_source(
            CA_CDE_HSE_SOURCE_ID,
            raw,
            output_dir=tmp_path / "curated",
        )


def test_cde_hse_cli_ingests_consecutive_vintages_and_preserves_categories(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr("hhplab.covariates.ingest.register_source", lambda **_: None)
    raw_dir = tmp_path / "cde"
    raw_dir.mkdir()
    _write_cde_hse_file(raw_dir / "hse2223.txt", year=CDE_HSE_YEARS[0])
    _write_cde_hse_file(raw_dir / "hse2324.txt", year=CDE_HSE_YEARS[1])
    (raw_dir / "notes.txt").write_text("Unrelated to the source inventory")

    result = CliRunner().invoke(
        app,
        [
            "ingest", "covariate", "--source", CA_CDE_HSE_SOURCE_ID,
            "--raw-path", str(raw_dir), "--output-dir", str(tmp_path / "curated"),
            "--force", "--json",
        ],
    )

    assert result.exit_code == 0, result.output
    curated_path = (
        tmp_path
        / "curated"
        / "covariate__ca_cde_homeless_enrollment__Y2023-2024.parquet"
    )
    frame = pd.read_parquet(curated_path)
    assert set(frame.year) == {2023, 2024}
    assert set(frame.academic_year) == set(CDE_HSE_YEARS)
    assert set(frame.reporting_category) == set(CDE_HSE_TEST_CATEGORIES)
    assert set(frame.geo_type) == {"county"}
    assert set(frame.state_fips) == {"06"}
    sources = read_provenance(curated_path).extra["raw_files"]
    assert [source["name"] for source in sources] == ["hse2223.txt", "hse2324.txt"]
    panel = aggregate_covariate_source(
        CA_CDE_HSE_SOURCE_ID,
        curated_path=curated_path,
        target_geo="county",
        output_dir=tmp_path / "panels",
    )
    native = pd.read_parquet(panel)
    keys = ["geo_id", "year", "reporting_category"]
    assert not native.duplicated(keys).any()
    pd.testing.assert_frame_equal(
        native.set_index(keys).sort_index(),
        frame[native.columns].set_index(keys).sort_index(),
    )


@pytest.mark.parametrize("label", [None, "2022-24", "2018-19"])
def test_reject_invalid_academic_year(tmp_path, label):
    raw = _write_cde_hse_file(tmp_path / "hse2223.txt")
    rows = pd.read_csv(raw, sep="\t", dtype=str)
    rows.loc[0 if label is None else slice(None), "Academic Year"] = label
    rows.to_csv(raw, sep="\t", index=False)
    with pytest.raises(ValueError, match="academic year"):
        ingest_covariate_source(CA_CDE_HSE_SOURCE_ID, raw, output_dir=tmp_path)


def test_cde_hse_msa_aggregation_rejects_overlapping_categories(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="overlapping reporting categories"):
        aggregate_covariate_source(
            CA_CDE_HSE_SOURCE_ID,
            curated_path=tmp_path / "not-read.parquet",
            target_geo="msa",
        )
