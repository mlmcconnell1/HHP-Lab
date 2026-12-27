"""An unchanged CPI release is reusable. Changed pins, bytes or output cannot alias it."""

import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest
import yaml
from typer.testing import CliRunner

from hhplab.artifacts.curated.policy import validate_curated_layout
from hhplab.cli.main import app
from hhplab.recipe.loader import load_recipe
from hhplab.recipe.preflight.checks import _check_cpi_snapshots
from hhplab.recipe.preflight.models import FindingKind
from hhplab.results.runner import run_results
from hhplab.results.source_records import build_public_source_credits
from hhplab.results.verify import verify_bundle
from hhplab.sources.bls.cpi.geography import area_versions
from hhplab.sources.bls.cpi.snapshot import PIN_SCHEMA, ingest_cpi_bulk, load_cpi_snapshot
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
EXAMPLE = Path(__file__).parents[1] / "recipes/metro-cpi-rent-results.yaml"
METROS = ("14460", "35620", "37980", "16980", "19820")
INDEX_YEARS = range(2020, 2024)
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


def test_registered_metros_and_example_preflight(request_args, tmp_path):
    args = request_args
    result = CliRunner().invoke(app, [
        "ingest", "cpi-bulk", "--input-dir", str(args["input_dir"]), "--pins", str(args["pins"]),
        "--start-year", str(YEAR), "--end-year", str(YEAR), "--all-metros",
        "--output-dir", str(args["output_dir"]), "--json",
    ])
    assert result.exit_code == 0, result.output
    report = json.loads(result.output)
    path = Path(report["output_path"])
    annual = load_cpi_snapshot(path, report["output_sha256"])
    assert set(annual.series_id) == {v.series_id for v in area_versions()} | {NATIONAL}
    recipe = load_recipe(EXAMPLE)
    spec = recipe.targets[0].panel_policy.cpi_changes
    spec.path = path.relative_to(tmp_path).as_posix()
    spec.sha256 = report["output_sha256"]
    warning, = _check_cpi_snapshots(recipe, tmp_path)
    assert warning.kind == FindingKind.UNCOVERED_YEARS and not warning.is_blocking
    assert warning.years == [2020, 2021, 2022]
    spec.sha256 = "0" * 64
    error, = _check_cpi_snapshots(recipe, tmp_path)
    assert error.is_blocking and "SHA-256 mismatch" in error.message


@pytest.mark.parametrize("mixed", [False, True], ids=["acs-only", "restricted-zori"])
def test_example_build_and_offline_replay(tmp_path, monkeypatch, mixed):
    from hhplab.sources.bls.cpi.geography import legacy_prices_mapping

    raw = tmp_path / "raw"
    raw.mkdir()
    areas = legacy_prices_mapping()
    series = [NATIONAL, *(f"CUUS{areas[m]}SEHA" for m in METROS)]
    header, national, local = FIXTURES["cu.series"].splitlines()
    catalog = [header, national, *(local.replace("S11A", areas[m]) for m in METROS)]
    data = [FIXTURES[DATA].splitlines()[0]]
    for index, key in enumerate(series):
        period = "M13" if key == NATIONAL else "S03"
        for step, year in enumerate(INDEX_YEARS):
            level = 100 + step * (index + 1)
            data.append(f"{key}\t{year}\t{period}\t{level}\t")
    files = {**FIXTURES, "cu.series": "\n".join(catalog) + "\n", DATA: "\n".join(data) + "\n"}
    for name, content in files.items():
        (raw / name).write_text(content)
    pins = tmp_path / "pins.json"
    pins.write_text(json.dumps({
        "schema": PIN_SCHEMA, "vintage": "test", "download_date": "2026-12-26",
        "files": {name: hashlib.sha256(s.encode()).hexdigest() for name, s in files.items()},
    }))
    curated = tmp_path / "data/curated"
    snapshot = ingest_cpi_bulk(
        input_dir=raw, pins=pins, series_ids=tuple(series),
        start_year=min(INDEX_YEARS), end_year=max(INDEX_YEARS), output_dir=curated / "cpi",
    )
    metro = pd.DataFrame({"metro_id": METROS, "metro_name": METROS})
    write_parquet_with_provenance(
        metro, curated / "metro/metro_universe__census_msa_2023.parquet", ProvenanceBlock(),
    )
    for year in INDEX_YEARS[1:]:
        labor = metro.assign(
            acs1_vintage=str(year), cbsa_code=METROS, definition_version="census_msa_2023",
            unemployment_rate_acs1=[(i + year % 10) / 100 for i in range(len(METROS))],
        )
        write_parquet_with_provenance(
            labor, curated / f"acs/acs1_metro__A{year}@Dcensusmsa2023.parquet", ProvenanceBlock(),
        )
    source = yaml.safe_load(EXAMPLE.read_text())
    source["targets"][0]["panel_policy"]["cpi_changes"].update(
        path=str(Path(snapshot["output_path"]).relative_to(tmp_path)),
        sha256=snapshot["output_sha256"],
    )
    if mixed:
        # Synthetic ZORI rates join by metro and PIT year, then use national inflation.
        rents = pd.concat([
            metro.assign(year=year + 1, nominal=[(i + 1) / 100 for i in range(len(METROS))])
            for year in INDEX_YEARS[1:]
        ], ignore_index=True)
        write_parquet_with_provenance(rents, curated / "rates.parquet", ProvenanceBlock())
        geometry = source["targets"][0]["geometry"]
        source["datasets"]["rents"] = {
            "provider": "zillow", "product": "zori", "version": 1,
            "native_geometry": geometry, "path": "data/curated/rates.parquet",
            "year_column": "year", "geo_column": "metro_id", "years": source["universe"],
        }
        steps = source["pipelines"][0]["steps"]
        steps.insert(1, {"resample": {
            "dataset": "rents", "to_geometry": geometry, "method": "identity",
            "measures": {"nominal": {"aggregation": "mean"}},
        }})
        steps[-1]["join"]["datasets"].append("rents")
        policy = source["targets"][0]["panel_policy"]
        policy["cpi_changes"]["nominal_column"] = "nominal"
        policy["output_columns"].extend(["nominal", "cpi_real_change"])
        source["analyses"][1]["outcome"] = "cpi_real_change"
        source["analyses"][1]["sample"]["require"].append("cpi_real_change")
    monkeypatch.chdir(tmp_path)
    result = run_results(
        load_recipe(source), original_recipe_bytes=yaml.safe_dump(source).encode(),
        project_root=tmp_path, outputs_root=tmp_path / "out", private=True,
    )
    bundle = Path(result["bundle_path"])
    panel = pd.read_parquet(bundle / "panels/prices.parquet")
    assert panel.cpi_real_rent_change.count() == len(METROS) * (len(INDEX_YEARS) - 1)
    assert panel.set_index(["metro_id", "year"]).loc[
        (METROS[0], min(INDEX_YEARS) + 2), "cpi_real_rent_change"
    ] == pytest.approx(1.02 / 1.01 - 1)
    monkeypatch.chdir(bundle)
    assert verify_bundle(bundle).reproducibility == "pass"
    permissions = json.loads((bundle / "permissions.json").read_text())
    artifacts = {a["path"]: a for a in permissions["artifacts"]}
    expected_sources = {"bls/cpi_u_local_rent", "bls/cpi_u_all_items", "census/acs1"}
    if mixed:
        expected_sources.add("zillow/zori")
    paths = [
        "samples/association@base.parquet", "results/regression_estimates.parquet",
        "report/index.html", "figures/slopes.svg", "panels/prices.parquet",
    ]
    assert "tables/coefficients.csv" in artifacts["report/index.html"]["companions"]
    assert {frozenset(artifacts[p]["sources"]) for p in paths} == {frozenset(expected_sources)}
    # Each annual descriptive cell contains just five metros. The full model
    # pools fifteen observations and its non-identifying slope can be shown.
    restricted = {
        "samples/association@base.parquet", "panels/prices.parquet", "report/index.html",
    } if mixed else set()
    assert {p for p in paths if artifacts[p]["strict_disposition"] == "withheld"} == restricted
    release = read_provenance(bundle / "panels/prices.parquet").extra["cpi_changes"]["release"]
    assert release == json.loads(pins.read_text())
    credits = build_public_source_credits(
        expected_sources, terms_by_source=permissions["sources"],
        artifacts_by_source=dict.fromkeys(expected_sources, paths),
        attribution_by_source={
            key: {"vintage": release["vintage"]}
            for key in expected_sources if key.startswith("bls/")
        },
    )
    assert {s["source_id"] for s in credits["sources"]} == expected_sources
    assert {s["license_status"] for s in credits["sources"]} == (
        {"allowed", "restricted"} if mixed else {"allowed"}
    )


@pytest.mark.parametrize("series", [NATIONAL, LOCAL])
def test_recipe_requires_both_products(request_args, series):
    report = ingest_cpi_bulk(**{**request_args, "series_ids": (series,)})
    with pytest.raises(ValueError, match="Include both"):
        load_cpi_snapshot(Path(report["output_path"]), report["output_sha256"])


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
    stale = other / original.name
    with pytest.raises(ValueError, match="Invalid CPI snapshot"):
        load_cpi_snapshot(stale, hashlib.sha256(stale.read_bytes()).hexdigest())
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
