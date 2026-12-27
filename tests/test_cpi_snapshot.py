"""An unchanged CPI release is reusable. Changed pins, bytes or output cannot alias it."""

import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest
from typer.testing import CliRunner

from hhplab.artifacts.curated.policy import validate_curated_layout
from hhplab.cli.main import app
from hhplab.sources.bls.cpi.snapshot import PIN_SCHEMA, ingest_cpi_bulk
from hhplab.storage.provenance import (
    ProvenanceBlock,
    read_provenance,
    write_parquet_with_provenance,
)

NATIONAL = "CUUR0000SA0"
LOCAL = "CUUSS11ASEHA"
YEAR = 2023
NATIONAL_VALUE = 304.702
DATA = "cu.data.0.Current"
FIXTURES = {
    DATA: (
        "series_id  \tyear\tperiod\t value\tfootnote_codes\n"
        f"{NATIONAL}  \t{YEAR}\tM13\t {NATIONAL_VALUE}\t\n"
        f"{LOCAL}  \t{YEAR}\tS03\t 424.390\t\n"
    ),
    "cu.series": (
        "series_id\tarea_code\titem_code\tseasonal\tperiodicity_code\tbase_code\t"
        "base_period\tseries_title\tfootnote_codes\tbegin_year\tbegin_period\tend_year\tend_period\n"
        f"{NATIONAL}\t0000\tSA0\tU\tR\tS\t1982-84=100\tAll items in U.S. city average"
        "\t\t1913\tM01\t2026\tM11\n"
        f"{LOCAL}\tS11A\tSEHA\tU\tS\tS\t1982-84=100\tRent of primary residence in Boston"
        "\t\t1984\tS01\t2026\tS01\n"
    ),
    "cu.item": "item_code\titem_name\nSA0\tAll items\nSEHA\tRent of primary residence\n",
    "cu.txt": "M13, Q05, and S03 indicate annual averages\n",
}


@pytest.fixture
def request_args(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    for name, content in FIXTURES.items():
        (raw / name).write_text(content)
    pins = tmp_path / "pins.json"
    pins.write_text(json.dumps({
        "schema": PIN_SCHEMA, "vintage": "fixture", "download_date": "2026-12-26",
        "files": {name: hashlib.sha256(s.encode()).hexdigest() for name, s in FIXTURES.items()},
    }))
    return dict(
        input_dir=raw, pins=pins, series_ids=(NATIONAL, LOCAL), start_year=YEAR, end_year=YEAR,
        output_dir=tmp_path / "curated" / "cpi",
    )


def test_offline_cli_and_cache_reuse(request_args):
    args = request_args
    result = CliRunner().invoke(app, [
        "ingest", "cpi-bulk", "--input-dir", str(args["input_dir"]), "--pins", str(args["pins"]),
        "--start-year", str(YEAR), "--end-year", str(YEAR), "--series", LOCAL,
        "--series", NATIONAL, "--output-dir", str(args["output_dir"]), "--json",
    ])
    assert result.exit_code == 0, result.output
    first = json.loads(result.output)
    assert not first["cache_hit"]
    assert first["counts"] == {"observed": 2}
    artifact = Path(first["output_path"])
    assert read_provenance(artifact).extra["release"] == json.loads(args["pins"].read_text())
    assert validate_curated_layout(artifact.parent.parent) == []
    assert ingest_cpi_bulk(**args) == {**first, "cache_hit": True}
    other = ingest_cpi_bulk(**{**args, "series_ids": (LOCAL,)})
    assert other["output_path"] != first["output_path"]


@pytest.mark.parametrize("filename", sorted(FIXTURES))
def test_cache_requires_all_pinned_inputs(request_args, filename):
    ingest_cpi_bulk(**request_args)
    with (request_args["input_dir"] / filename).open("a") as stream:
        stream.write("drift")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        ingest_cpi_bulk(**request_args)


def test_stale_cache_with_original_provenance_is_rejected(request_args):
    original = Path(ingest_cpi_bulk(**request_args)["output_path"])
    frame = pd.read_parquet(original)
    frame.loc[0, "value"] += 1
    other = original.parent / "stale"
    write_parquet_with_provenance(frame, other / original.name, read_provenance(original))
    with pytest.raises(ValueError, match="cache mismatch"):
        ingest_cpi_bulk(**{**request_args, "output_dir": other})


@pytest.mark.parametrize("cached", [False, True], ids=["first-read", "cache-hit"])
def test_national_reference_is_checked_by_year_on_every_run(request_args, tmp_path, cached):
    if cached:
        ingest_cpi_bulk(**request_args)
    national = pd.DataFrame({
        "year": [YEAR], "series_id": [NATIONAL], "period": ["M13"], "cpi_u": [NATIONAL_VALUE],
    })
    wrong = tmp_path / "different-release.parquet"
    write_parquet_with_provenance(
        national.assign(cpi_u=NATIONAL_VALUE + 1), wrong, ProvenanceBlock(),
    )
    with pytest.raises(ValueError, match=f"national M13 values.*{YEAR}"):
        ingest_cpi_bulk(**request_args, national_reference=wrong)
    reference = tmp_path / "national.parquet"
    write_parquet_with_provenance(national, reference, ProvenanceBlock())
    result = ingest_cpi_bulk(**request_args, national_reference=reference)
    assert result["cache_hit"] is cached
    assert result["national_check"] == {
        "sha256": hashlib.sha256(reference.read_bytes()).hexdigest(), "matched_years": [YEAR],
    }


@pytest.mark.parametrize("field", ["schema", "vintage", "files", "download_date"])
def test_rejects_incomplete_manifest(request_args, tmp_path, field):
    pins = json.loads(request_args["pins"].read_text())
    incomplete = tmp_path / "incomplete.json"
    incomplete.write_text(json.dumps({k: v for k, v in pins.items() if k != field}))
    with pytest.raises(ValueError, match=PIN_SCHEMA):
        ingest_cpi_bulk(**{**request_args, "pins": incomplete})


def test_vintage_is_part_of_cache_identity(request_args, tmp_path):
    first = ingest_cpi_bulk(**request_args)
    pins = json.loads(request_args["pins"].read_text())
    later = tmp_path / "new-release.json"
    later.write_text(json.dumps({**pins, "vintage": "later-release"}))
    second = ingest_cpi_bulk(**{**request_args, "pins": later})
    assert not second["cache_hit"]
    assert second["output_path"] != first["output_path"]
    assert read_provenance(first["output_path"]).extra["release"] == pins


def test_unverified_guide_cannot_supply_annual_periods(request_args, tmp_path):
    raw = tmp_path / "incompatible"
    raw.mkdir()
    inputs = {**FIXTURES, "cu.txt": "M13 and S03 are not defined here."}
    for name, content in inputs.items():
        (raw / name).write_text(content)
    pins = json.loads(request_args["pins"].read_text())
    pins["files"]["cu.txt"] = hashlib.sha256(inputs["cu.txt"].encode()).hexdigest()
    other = tmp_path / "other.json"
    other.write_text(json.dumps(pins))
    with pytest.raises(ValueError, match="annual averages definitions"):
        ingest_cpi_bulk(**{**request_args, "pins": other, "input_dir": raw})
