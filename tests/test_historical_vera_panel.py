"""Opt-in prepared-panel Results parity for the retained Vera/HIC/PIT panel."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from pathlib import Path

import pandas as pd
import pytest
import yaml

from hhplab.results.lineage import RESEARCH_IDS
from hhplab.results.workflows import build_vera_hic_pit_panel as builder
from hhplab.results.workflows._paths import write_result_parquet
from tests.test_historical_prepared_cli import _cli

VINTAGE_ENV = "HHPLAB_HISTORICAL_VINTAGE_DIR"
OUTPUT_ENV = "HHPLAB_HISTORICAL_VERA_PANEL_OUTPUTS"
GEOMETRY = {"type": "msa", "source": "census_msa_2023"}
PANEL_YEARS = [2015, 2016, 2017, 2018, 2019, 2020, 2022, 2023]
HIC_SOURCE = "hud/hic"
MSA_SOURCE = "census/msa_2023"
VERA_SOURCE = next(
    source_id
    for source_id in RESEARCH_IDS
    if source_id == "vera/incarceration_trends_jail"
)
BASE_SOURCES = [
    "hhplab/top50_msa_longitudinal",
    "hhplab/msa_rank51_150_replication",
]
DEFINITIONS = Path("data/curated/msa/msa_definitions__census_msa_2023.parquet")
MEMBERSHIP = Path("data/curated/msa/msa_county_membership__census_msa_2023.parquet")
PINNED_INPUT_SHA256 = {
    "top50": "4b8539c529f2374ec9da5f13807a2f9eec70cd56726e38412882321d3b0b991e",
    "rank51_150": "2655717aad26a258e20be9ead3642621c39536e5751d94cd5dd597c343a51bd3",
    "vera": "c2301696cdf6357d49bdbb6c0ec3f7ba7016e4ff61c6a90629ea547a1d090272",
    "msa_membership": "08d4614b045460d72840de9319e4f224ebff72795307d075f403e31e47f03578",
}
PINNED_HIC_SHA256 = (
    "44e7e36f9df22234691e16cf641851f0612e239b48644ccbccb51c3840de26fd",
    "de682fdc3df916b684e83135b96101190a9592b896e9d58d88c1bc399a56c3ee",
    "c33bcf83d9a062179231b97f7df83d2644c5ec601497a53b39dc1f680f347e1f",
    "e2645b81adc5fc9fde43de0bae7ddbd626498e91078aedb363839d60a5b9a6d6",
    "9b16964528e46b38a742228925ca20d4c841d86a1fea4efd79ce78eda638406e",
    "5353a7eb5a3142746177bba0a9a1dbdadc67f2a1bd1aaadcc879fa4056aefeff",
    "d77306b2377d964a7f439511fb666ccd3c136522cacd070372623ca7ff5a78d6",
    "78c62875c03d82c5ef7f5abc830fee878211f523582a39a94d61538b7bf64505",
)


def _parent_record(
    source: Path, project: Path, relative_path: str, source_id: str
) -> dict[str, str]:
    target = project / relative_path
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
    return {
        "path": relative_path,
        "sha256": hashlib.sha256(target.read_bytes()).hexdigest(),
        "source_id": source_id,
    }


def _recipe(metadata: dict, prepared_path: str) -> dict:
    title = "Retained Vera HIC PIT panel parity"
    analysis_columns = ["log_jail_rate", "log_total_rate"]
    return {
        "version": 2,
        "id": "historical-vera-panel",
        "title": title,
        "authors": ["HHP-Lab test"],
        "universe": {"years": PANEL_YEARS},
        "targets": [{"id": "msa", "geometry": GEOMETRY, "outputs": ["panel"]}],
        "datasets": {
            "base": {
                "provider": "hhplab",
                "product": "prepared_panel",
                "version": 1,
                "native_geometry": GEOMETRY,
                "geo_column": "msa_id",
                "year_column": "year",
                "path": prepared_path,
                "years": {"years": PANEL_YEARS},
                "params": metadata,
            }
        },
        "pipelines": [
            {
                "id": "build",
                "target": "msa",
                "steps": [
                    {
                        "resample": {
                            "dataset": "base",
                            "to_geometry": GEOMETRY,
                            "method": "identity",
                            "measures": list(metadata["source_lineage"]),
                        }
                    },
                    {"join": {"datasets": ["base"], "join_on": ["geo_id", "year"]}},
                ],
            }
        ],
        "panels": {
            "panel": {
                "ref": {"pipeline": "build", "output": "panel"},
                "geo_key": "geo_id",
                "time_key": "year",
            }
        },
        "analyses": [
            {
                "id": "jail_hic",
                "method": "correlation",
                "input": "panels.panel",
                "sample": {"require": analysis_columns},
                "columns": analysis_columns,
                "kind": "pearson",
            }
        ],
        "variants": [],
        "findings": [],
        "results": {
            "bundle_dir": "results/{id}/{run_id}",
            "include_panels": ["panel"],
            "report": {"title": title},
        },
    }


def _source_lineage(frame: pd.DataFrame) -> dict[str, list[str]]:
    hic_measures = set(builder.HIC_BED_COLUMNS)
    hic_measures.add("coc_population_coverage_ratio")
    hic_measures.update(
        column.replace("hic_", "").replace("_year_round_beds", "") + "_per_1000"
        for column in builder.HIC_BED_COLUMNS
    )
    vera_measures = {"total_jail_pop", "vera_county_count", "vera_county_expected"}
    base_plus_hic = [*BASE_SOURCES, HIC_SOURCE]
    base_plus_vera = [*BASE_SOURCES, MSA_SOURCE, VERA_SOURCE]
    lineage: dict[str, list[str]] = {}
    for column in frame.columns:
        if column in {"msa_id", "year"}:
            continue
        if column in hic_measures:
            lineage[column] = base_plus_hic
        elif column in vera_measures:
            lineage[column] = [MSA_SOURCE, VERA_SOURCE]
        elif column in {"jail_per_1000", "log_jail_rate"}:
            lineage[column] = base_plus_vera
        else:
            lineage[column] = list(BASE_SOURCES)
    return lineage


def test_private_vera_panel_prepared_results_roundtrip(monkeypatch: pytest.MonkeyPatch) -> None:
    vintage_value = os.environ.get(VINTAGE_ENV)
    output_value = os.environ.get(OUTPUT_ENV)
    if not vintage_value or not output_value:
        pytest.skip(f"set {VINTAGE_ENV} and fresh {OUTPUT_ENV}")

    vintage = Path(vintage_value).resolve()
    outputs = Path(output_value).resolve()
    outputs.mkdir(mode=0o700, parents=True, exist_ok=False)
    top50 = vintage / "top50_msa_longitudinal_2010_2025.parquet"
    rank51_150 = (
        vintage
        / "msa_rank51_150_replication"
        / "panel__msa_rank51_150__Y2015-2025@Mcensusmsa2023.parquet"
    )
    retained = vintage / "vera_hic_pit" / "vera_hic_pit_levels.parquet"
    hic_dir = vintage / "overdose_lag" / "hic_by_category"
    hic_paths = [
        path
        for path in sorted(hic_dir.glob("panel__msa-rollup-hic__*.parquet"))
        if any(f"__Y{year}-{year}__" in path.name for year in PANEL_YEARS)
    ]
    assert top50.is_file() and rank51_150.is_file() and retained.is_file()
    assert len(hic_paths) == len(PANEL_YEARS)
    assert [
        int(path.name.split("__Y", 1)[1].split("-", 1)[0]) for path in hic_paths
    ] == PANEL_YEARS
    assert tuple(hashlib.sha256(path.read_bytes()).hexdigest() for path in hic_paths) == (
        PINNED_HIC_SHA256
    )

    vera_path = Path(builder.VERA_COUNTY).resolve()
    membership_path = Path(MEMBERSHIP).resolve()
    definitions_path = Path(DEFINITIONS).resolve()
    assert vera_path.is_file() and membership_path.is_file() and definitions_path.is_file()
    assert hashlib.sha256(top50.read_bytes()).hexdigest() == PINNED_INPUT_SHA256["top50"]
    assert (
        hashlib.sha256(rank51_150.read_bytes()).hexdigest()
        == PINNED_INPUT_SHA256["rank51_150"]
    )
    assert hashlib.sha256(vera_path.read_bytes()).hexdigest() == PINNED_INPUT_SHA256["vera"]
    assert (
        hashlib.sha256(membership_path.read_bytes()).hexdigest()
        == PINNED_INPUT_SHA256["msa_membership"]
    )

    build_root = outputs / "rebuild"
    monkeypatch.setattr(builder, "TOP50_PANEL", top50)
    monkeypatch.setattr(builder, "RANK51_150_PANEL", rank51_150)
    monkeypatch.setattr(builder, "HIC_BY_CATEGORY_DIR", hic_dir)
    monkeypatch.setattr(builder, "VERA_COUNTY", vera_path)
    monkeypatch.setattr(builder, "OUT", build_root / "vera_hic_pit")
    monkeypatch.setattr(
        builder,
        "read_msa_county_membership",
        lambda definition_version: pd.read_parquet(membership_path),
    )
    build_summary = builder.run()
    rebuilt = Path(build_summary["outputs"]["levels_parquet"])
    assert build_summary["rows"] == 1200

    actual = pd.read_parquet(rebuilt).sort_values(["msa_id", "year"]).reset_index(drop=True)
    expected = pd.read_parquet(retained).sort_values(["msa_id", "year"]).reset_index(drop=True)
    assert actual.columns.tolist() == expected.columns.tolist()
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)

    project = outputs / "project"
    project.mkdir(mode=0o700, exist_ok=False)
    (project / DEFINITIONS).parent.mkdir(parents=True)
    shutil.copyfile(definitions_path, project / DEFINITIONS)
    parents = [
        _parent_record(top50, project, "inputs/parents/top50.parquet", BASE_SOURCES[0]),
        _parent_record(
            rank51_150, project, "inputs/parents/rank51_150.parquet", BASE_SOURCES[1]
        ),
    ]
    for year, path in zip(PANEL_YEARS, hic_paths, strict=True):
        parents.append(
            _parent_record(path, project, f"inputs/parents/hic-{year}.parquet", HIC_SOURCE)
        )
    parents.extend(
        [
            _parent_record(vera_path, project, "inputs/parents/vera-county.parquet", VERA_SOURCE),
            _parent_record(
                membership_path, project, "inputs/parents/msa-membership.parquet", MSA_SOURCE
            ),
        ]
    )
    prepared = project / "inputs/vera_hic_pit_levels.parquet"
    prepared.parent.mkdir(parents=True, exist_ok=True)
    metadata = {
        "preparation": "vera-hic-pit-panel-identity/v1",
        "parents": parents,
        "source_lineage": _source_lineage(actual),
    }
    write_result_parquet(actual, prepared, extra={"prepared_panel": {
        key: value for key, value in metadata.items() if key != "sha256"
    }})
    metadata["sha256"] = hashlib.sha256(prepared.read_bytes()).hexdigest()

    recipe_path = project / "recipe.yaml"
    recipe_path.write_text(
        yaml.safe_dump(_recipe(metadata, "inputs/vera_hic_pit_levels.parquet"), sort_keys=False),
        encoding="utf-8",
    )
    monkeypatch.chdir(project)
    monkeypatch.setenv("HHPLAB_OUTPUT_ROOT", str(outputs / "results-output"))
    _cli("check", "--recipe", str(recipe_path))
    _cli("lock", "--recipe", str(recipe_path))
    run = _cli("run", "--private", "--recipe", str(recipe_path))
    assert run["statuses"]["execution_status"] == "complete", run
    assert run["lock_status"]["status"] == "matched"
    bundle = Path(run["bundle_path"])
    verification = _cli("verify", str(bundle))
    assert verification["integrity"] == verification["reproducibility"] == "pass"

    bundled_panel = pd.read_parquet(bundle / "panels/panel.parquet")
    bundled_panel = bundled_panel.sort_values(["msa_id", "year"]).reset_index(drop=True)
    expected = expected.sort_values(["msa_id", "year"]).reset_index(drop=True)
    assert bundled_panel["geo_id"].astype(str).tolist() == bundled_panel[
        "msa_id"
    ].astype(str).tolist()
    assert bundled_panel["msa_id"].astype(str).tolist() == expected["msa_id"].astype(str).tolist()
    for column in expected.columns:
        observed = bundled_panel[column]
        reference = expected[column]
        assert observed.isna().tolist() == reference.isna().tolist(), column
        if observed.dtype == reference.dtype:
            pd.testing.assert_series_equal(observed, reference, check_exact=True)
        elif pd.api.types.is_integer_dtype(reference.dtype) and pd.api.types.is_float_dtype(
            observed.dtype
        ):
            assert observed.notna().all(), column
            assert observed.eq(observed.round()).all(), column
            pd.testing.assert_series_equal(
                observed.astype(reference.dtype), reference, check_exact=True
            )
        elif pd.api.types.is_float_dtype(reference.dtype) and pd.api.types.is_integer_dtype(
            observed.dtype
        ):
            pd.testing.assert_series_equal(
                observed.astype(reference.dtype), reference, check_exact=True
            )
        else:
            pytest.fail(
                f"unexpected dtype change for {column}: {reference.dtype} -> {observed.dtype}"
            )
    permissions = json.loads((bundle / "permissions.json").read_text(encoding="utf-8"))
    expected_sources = set(BASE_SOURCES) | {HIC_SOURCE, MSA_SOURCE, VERA_SOURCE}
    assert expected_sources <= set(permissions["sources"])
    assert VERA_SOURCE in RESEARCH_IDS
    for source_id in (HIC_SOURCE, MSA_SOURCE, VERA_SOURCE):
        assert permissions["sources"][source_id]["evidence"]
    assert permissions["sources"][VERA_SOURCE]["row_level"] == "restricted"
    assert permissions["sources"][VERA_SOURCE]["aggregate"] == "unknown"

    measures = json.loads((bundle / "measures.json").read_text(encoding="utf-8"))[
        "panels"
    ]["measures"]
    by_column = {item["column"]: item["source_lineage"] for item in measures}
    assert set(by_column) >= set(actual.columns)
    assert set(by_column["log_jail_rate"]) >= {VERA_SOURCE, MSA_SOURCE, *BASE_SOURCES}
    assert set(by_column["hic_total_beds"]) >= {HIC_SOURCE, *BASE_SOURCES}
    assert set(by_column["pit_total"]) == set(BASE_SOURCES)
