"""Offline publication acceptance with synthetic values and frozen permission evidence."""

from __future__ import annotations

import csv
import hashlib
import json
import shutil
import xml.etree.ElementTree as et
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from urllib.parse import parse_qsl

import pandas as pd
import pytest
import yaml
from typer.testing import CliRunner

from hhplab.cli.main import app
from hhplab.recipe.loader import load_recipe
from hhplab.recipe.results_plan import plan_results
from hhplab.results import publish as publisher
from hhplab.results.bundle import BundleArtifact, read_bundle, write_bundle
from hhplab.results.lineage import ArtifactLineage, resolve_permission_sources
from hhplab.results.package_audit import _audit_source_credits, audit_package
from hhplab.results.runner import run_results
from hhplab.results.verify import VerificationReport
from hhplab.schema.publication import BackingNote
from hhplab.schema.redistribution import (
    UNKNOWN_TERMS,
    ArtifactScope,
    PermissionArtifact,
    PermissionRecord,
    PermissionSource,
    PermissionTermsOrigin,
    RedistributionEvidence,
    RedistributionStatus,
    SourceRedistribution,
    artifact_disposition,
)
from hhplab.schema.results import LEGACY_BUNDLE_FORMAT_VERSION, ResultError, canonical_bytes
from hhplab.storage.run_ledger import RunLedger

SOURCE_YEARS = (2020, 2021, 2022)
SYNTHETIC_SLOPES = {
    "supports_claim": 1.0,
    "no_meaningful_effect": 0.0,
    "inconclusive": 0.5,
}
RECIPE_CONFIGURATION = {
    "version": 2,
    "id": "publication-test",
    "title": "Synthetic publication",
    "authors": ["HHP-Lab"],
    "universe": {"range": "2020-2022"},
    "targets": [{"id": "target", "geometry": {"type": "coc", "vintage": 2024}}],
    "datasets": {
        "source": {
            "provider": "hud",
            "product": "pit",
            "version": 1,
            "native_geometry": {"type": "coc", "vintage": 2024},
        }
    },
    "pipelines": [
        {"id": "build", "target": "target", "steps": [{"kind": "join", "datasets": ["source"]}]}
    ],
    "panels": {
        "panel": {
            "ref": {"pipeline": "build", "output": "panel"},
            "geo_key": "geo_id",
            "time_key": "year",
        }
    },
    "parameters": {"width": 0.15},
    "analyses": [
        {
            "id": "fit",
            "method": "regression",
            "input": "panels.panel",
            "sample": {},
            "outcome": "y",
            "predictors": ["x"],
            "inference": {"method": "hc1"},
        }
    ],
    "findings": [
        {
            "id": "effect",
            "claim": "A change in x is associated with a similar change in y.",
            "criteria_source": {"estimate": {"analysis": "fit", "term": "x"}},
            "reference_values": [0.0, 0.5, 1.0],
            "bands": [
                {
                    "label": "similar",
                    "public_verdict": "supports_claim",
                    "equivalent_to": {"value": 1.0, "margin": {"param": "width"}},
                },
                {
                    "label": "near_zero",
                    "public_verdict": "no_meaningful_effect",
                    "equivalent_to": {"value": 0.0, "margin": {"param": "width"}},
                },
            ],
        }
    ],
    "results": {
        "bundle_dir": "results/{id}/{run_id}",
        "include_panels": ["panel"],
        "report": {"title": "Synthetic publication"},
    },
}


def _run_bundle(
    root, verdict, *, configuration=None, expected_execution="complete", alternate_year=False,
    extra_panels=None, input_product=None,
    **options,
) -> Path:
    slope = SYNTHETIC_SLOPES[verdict]
    records = []
    for year in SOURCE_YEARS:
        alternate = alternate_year and year == SOURCE_YEARS[-1]
        for site in range(12):
            x = (site - 5.5) * (0.2 if alternate else 1)
            noise = ((site + year) % 7 - 3) / (100 if alternate_year else 13)
            records.append({
                "geo_id": f"s-{site:02}",
                "year": year,
                "x": x,
                "y": (0 if alternate else slope) * x + noise,
            })
    panel = pd.DataFrame(records)
    panel.attrs["measures"] = {"x": {"unit": "beds"}, "y": {"unit": "people"}}
    if input_product:
        panel.attrs["results_source_lineage_by_column"] = {
            column: [input_product if column == "x" else "hud/pit"] for column in panel
        }
    configuration = configuration or RECIPE_CONFIGURATION
    original = yaml.safe_dump(configuration).encode()
    recipe = load_recipe(configuration)
    result = run_results(
        recipe,
        outputs_root=root,
        original_recipe_bytes=original,
        panel_frames={"panel": panel, **(extra_panels or {})},
        **options,
    )
    assert result["statuses"]["execution_status"] == expected_execution
    return Path(result["bundle_path"])


def _source(root, bundle_path, *, slug="study", narrative=None, **updates) -> Path:
    contents = read_bundle(bundle_path)
    manifest = contents.manifest
    path = root / "publications" / slug / "publication.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    metadata = {
        "publication_format_version": 1,
        "slug": slug,
        "title": "Synthetic study",
        "question": "Is there an association?",
        "status": "active",
        "tags": ["synthetic"],
        "geographies": "Synthetic sites",
        "bundle": {
            "recipe_id": manifest.recipe_id,
            "run_id": manifest.run_id,
            "manifest_sha256": contents.manifest_sha256,
            "public_url": f"https://example.org/bundles/{manifest.run_id}",
        },
        "findings": ["effect"],
        "primary_finding": "effect",
        "headline_text": "The observed association stayed within the declared study scope.",
        "figures": [],
        **updates,
    }
    path.write_text(yaml.safe_dump(metadata), encoding="utf-8")
    path.with_name("narrative.md").write_text(
        narrative or "The estimate was {{ estimate : fit.x | round:3 }}.",
        encoding="utf-8",
    )
    return path


FOREST_SOURCE = hashlib.sha256(b"synthetic comparison source").hexdigest()
FOREST_HEADER = "model,scope,method,n,sites,beta,lo,hi,source_sha256\n"
# Frozen comparison for the balanced 12-site fixture with year effects.
FOREST_VALUES = ("0.990944952483414200", "0.9785212974608494", "1.0250882464421918")
FOREST_RECORD = f"linear,full,WCR,36,12,{','.join(FOREST_VALUES)},{FOREST_SOURCE}\n"


@pytest.fixture(scope="module")
def forest_bundle(tmp_path_factory):
    analysis, = RECIPE_CONFIGURATION["analyses"]
    clustered = analysis | {
        "inference": {"method": "clustered", "cluster_by": "geo_id"},
        "fixed_effects": ["year"],
    }
    return _run_bundle(
        tmp_path_factory.mktemp("clustered"), "supports_claim",
        configuration=RECIPE_CONFIGURATION | {"analyses": [clustered]},
    )


def _forest_source(root, bundle, records=FOREST_RECORD, *, publication_slug="study", **changes):
    raw = (FOREST_HEADER + records).encode()
    forest = {
        "id": "comparison", "title": "Estimated changes", "units": "People per bed",
        "caption": "Intervals from resampling.", "alt_text": "The interval includes one.",
        "ticks": [-2, 0, 2], "directions": ["Decrease", "Increase"], "reference": 0,
        "investigation": "intervals@1", "comparisons_file": "input.csv",
        "comparisons_sha256": hashlib.sha256(raw).hexdigest(), "sample_source": "fit@base",
        "term": "x", "method": "WCR-C", "level": 0.95, "seed": 33, "draws": 399,
        "predictor_scale": 2, "estimate_column": "beta", "lower_column": "lo",
        "upper_column": "hi", "observations_column": "n", "clusters_column": "sites",
        "rows": [{
            "label": "All sites", "sample": "full", "model": "linear", "scope": "full",
            "selection": "all", "observations": 36, "clusters": 12,
            "source_sha256": FOREST_SOURCE,
        }],
        **changes,
    }
    figure = {"kind": "forest_plot", "finding": "effect", "forest": forest}
    path = _source(root, bundle, slug=publication_slug, figures=[figure])
    path.with_name("input.csv").write_bytes(raw)
    return path


def test_publication_forest_preserves_verified_comparison(tmp_path, forest_bundle):
    records = FOREST_RECORD.replace("WCR", "CR1") + FOREST_RECORD
    source = _forest_source(tmp_path, forest_bundle, records)
    dest = tmp_path / "site"
    publisher.publish(source, dest, bundle=forest_bundle, strict=True)
    package = dest / "study"
    with (package / "data/comparison.csv").open() as stream:
        row, = csv.DictReader(stream)
    assert (row["estimate"], row["lower"], row["upper"]) == FOREST_VALUES
    assert row["run_id"] == read_bundle(forest_bundle).manifest.run_id
    assert row["source_sha256"] == FOREST_SOURCE
    assert row["inference"] == "WCR-C"
    svg = et.parse(package / "figures/comparison.svg")
    metadata = json.loads(svg.find("{*}metadata").text)
    plotted, = metadata["rows"]
    assert {k: str(v) for k, v in plotted.items()} == row
    provenance = json.loads((package / "provenance.json").read_bytes())
    assert provenance["source_files"]["publications/study/input.csv"] == row["comparisons_sha256"]
    filters = [item["row_filter"] for item in provenance["artifacts"]
               if "/comparison." in item["path"]]
    assert len(filters) == 2
    assert all(item["finding_id"] == "effect" for item in filters)
    assert all(item["row_keys"] == [plotted] for item in filters)
    assert all(item["evidence"] == metadata["evidence"] for item in filters)
    permissions = {item["path"] for item in provenance["permission_decisions"]}
    assert {"panels/panel.parquet", "samples/fit@base.parquet",
            "results/regression_estimates.parquet"} <= permissions


def test_forest_package_audit_binds_reviewed_input_replay_and_paired_assets(
    tmp_path, forest_bundle,
):
    source = _forest_source(tmp_path, forest_bundle)
    package = tmp_path / "release"
    shutil.copytree(forest_bundle, package / "expanded/bundle")
    publisher.publish(source, package / "findings", bundle=forest_bundle)
    second_source = _forest_source(
        tmp_path / "second", forest_bundle, publication_slug="study-two",
        id="comparison-two",
    )
    publisher.publish(second_source, package / "findings", bundle=forest_bundle)
    # Synthetic x/y are intentionally not registry measures. Pin the fixture's
    # two columns to a reviewed PIT measure so the package table audit can pass.
    column_map = _forest_column_map(package, tmp_path / "reviewed-columns.json")

    report = audit_package(
        package, column_map=column_map, forest_sources=[source, second_source],
    )

    assert report.status == "pass", (report.errors, [
        (item["path"], item["status"], item.get("errors")) for item in report.files
    ])
    csv_path = "findings/study/data/comparison.csv"
    audited = next(item for item in report.files if item["path"] == csv_path)
    assert audited["scope"] == "aggregate"
    assert audited["unmapped_columns"] == []
    use = audited["artifact_use"]
    assert use["use"] == "model_outputs"
    assert use["source_table"] == "results/regression_estimates.parquet"
    assert use["sha256"] == hashlib.sha256((package / csv_path).read_bytes()).hexdigest()
    assert use["assumed_sources"] == []
    # Both assets must identify the same cited finding in discovery.
    provenance = json.loads((package / "findings/study/provenance.json").read_bytes())
    forest_assets = [item for item in provenance["artifacts"] if "comparison." in item["path"]]
    assert {item["path"] for item in forest_assets} == {
        "data/comparison.csv", "figures/comparison.svg",
    }
    assert all(item["row_filter"]["finding_id"] == "effect" for item in forest_assets)
    assert all(item["row_filter"]["row_keys"] for item in forest_assets)
    duplicate = audit_package(package, column_map=column_map, forest_sources=[source, source])
    assert duplicate.status == "fail"
    assert any("one external reviewed publication.yaml" in error for error in duplicate.errors)
    cli = CliRunner().invoke(app, [
        "results", "audit-package", str(package),
        "--column-map", str(column_map),
        "--forest-source", str(source), "--forest-source", str(second_source), "--json",
    ])
    assert cli.exit_code == 0, cli.output
    assert json.loads(cli.output)["status"] == "pass"


@pytest.mark.parametrize("fault", [
    "no-evidence", "changed-evidence", "forged-csv-updated-digest", "svg",
    "missing-filter", "mismatched-filter", "missing-permission", "mismatched-permission",
    "withheld-permission", "forged-input-permission", "incorrect-replay", "missing-csv",
])
def test_forest_package_audit_fails_closed_on_unbound_evidence(tmp_path, forest_bundle, fault):
    source = _forest_source(tmp_path, forest_bundle)
    package = tmp_path / "release"
    shutil.copytree(forest_bundle, package / "expanded/bundle")
    publisher.publish(source, package / "findings", bundle=forest_bundle)
    finding = package / "findings/study"
    provenance_path = finding / "provenance.json"
    provenance = json.loads(provenance_path.read_bytes())
    csv_relative = "data/comparison.csv"
    svg_relative = "figures/comparison.svg"
    csv_path = finding / csv_relative

    if fault == "changed-evidence":
        with source.with_name("input.csv").open("ab") as stream:
            stream.write(b"# changed after review\n")
    elif fault == "forged-csv-updated-digest":
        csv_path.write_bytes(csv_path.read_bytes().replace(b"0.990944", b"0.890944"))
        provenance["asset_sha256"][csv_relative] = hashlib.sha256(csv_path.read_bytes()).hexdigest()
        provenance_path.write_text(json.dumps(provenance), encoding="utf-8")
    elif fault == "svg":
        svg_path = finding / svg_relative
        svg_path.write_bytes(svg_path.read_bytes().replace(b"All sites", b"Other site"))
        provenance["asset_sha256"][svg_relative] = hashlib.sha256(svg_path.read_bytes()).hexdigest()
        provenance_path.write_text(json.dumps(provenance), encoding="utf-8")
    elif fault in {"missing-filter", "mismatched-filter", "withheld-permission"}:
        artifacts = [item for item in provenance["artifacts"] if "comparison." in item["path"]]
        assert len(artifacts) == 2
        if fault == "missing-filter":
            artifacts[0]["row_filter"].pop("finding_id")
        elif fault == "mismatched-filter":
            artifacts[1]["row_filter"]["finding_id"] = "other"
        else:
            artifacts[0]["strict_disposition"] = "withheld"
        provenance_path.write_text(json.dumps(provenance), encoding="utf-8")
    elif fault in {"missing-permission", "mismatched-permission"}:
        decisions = provenance["permission_decisions"]
        matching = [
            item for item in decisions
            if item.get("path") == "results/regression_estimates.parquet"
        ]
        assert len(matching) == 1
        if fault == "missing-permission":
            decisions.remove(matching[0])
        else:
            matching[0]["assumed_sources"] = ["forged/source"]
        provenance_path.write_text(json.dumps(provenance), encoding="utf-8")
    elif fault == "forged-input-permission":
        decisions = provenance["permission_decisions"]
        matching = [item for item in decisions if item.get("path") == "panels/panel.parquet"]
        assert len(matching) == 1
        matching[0]["assumed_sources"] = ["forged/source"]
        provenance_path.write_text(json.dumps(provenance), encoding="utf-8")
    elif fault == "incorrect-replay":
        metadata = yaml.safe_load(source.read_text(encoding="utf-8"))
        metadata["figures"][0]["forest"]["seed"] = 34
        source.write_text(yaml.safe_dump(metadata), encoding="utf-8")
    elif fault == "missing-csv":
        csv_path.rename(csv_path.with_suffix(".csv.missing"))

    column_map = _forest_column_map(package, tmp_path / "reviewed-columns.json")
    report = audit_package(
        package, column_map=column_map,
        forest_sources=[] if fault == "no-evidence" else [source],
    )

    assert report.status == "fail"
    expected_error = {
        "no-evidence": "forest artifacts require a reviewed",
        "changed-evidence": "Check the comparison CSV",
        "forged-csv-updated-digest": "differs from the verified forest asset",
        "svg": "differs from the verified forest asset",
        "missing-filter": "forest replay mismatch in artifacts",
        "mismatched-filter": "forest replay mismatch in artifacts",
        "missing-permission": "regression_estimates.parquet",
        "mismatched-permission": "regression_estimates.parquet",
        "withheld-permission": "forest replay mismatch in artifacts",
        "forged-input-permission": "forest input permission differs",
        "incorrect-replay": "Check comparison values",
        "missing-csv": "differs from the verified forest asset",
    }[fault]
    assert any(expected_error in error for error in report.errors), report.errors


@pytest.mark.parametrize(("records", "changes", "error"), [
    pytest.param("", {}, "invalid_selector", id="missing"),
    pytest.param(FOREST_RECORD * 2, {}, "invalid_selector", id="ambiguous"),
    pytest.param(FOREST_RECORD.replace("WCR", "CR1"), {}, "invalid_selector", id="method"),
    pytest.param(FOREST_RECORD, {"seed": 34}, "figure_failed", id="seed"),
    pytest.param(FOREST_RECORD, {"comparisons_sha256": "0"*64}, "invalid_comparisons", id="pin"),
    pytest.param(FOREST_RECORD, {"term": "y"}, "invalid_forest_input", id="uncited"),
    pytest.param(FOREST_RECORD.replace(FOREST_SOURCE, "1"*64), {}, "comparison_mismatch",
                 id="source"),
    pytest.param(FOREST_RECORD.replace(FOREST_VALUES[2], "1.1"), {}, "figure_failed",
                 id="altered"),
])
def test_forest_rejects_bad_evidence(tmp_path, forest_bundle, records, changes, error):
    source = _forest_source(tmp_path, forest_bundle, records, **changes)
    with pytest.raises(publisher.PublicationError) as exc:
        publisher.publish(source, tmp_path / "site", bundle=forest_bundle, dry_run=True)
    assert exc.value.code == error


def test_forest_requires_complete_replay_and_connected_set(tmp_path, forest_bundle, monkeypatch):
    source = _forest_source(tmp_path, forest_bundle)
    dest = tmp_path / "site"
    with pytest.raises(publisher.PublicationError, match="full public replay"):
        publisher.publish(source, dest, bundle=forest_bundle, skip_reproduce=True, dry_run=True)
    monkeypatch.setattr(
        "hhplab.analysis.resampling.replay_wcr_intervals",
        lambda **kwargs: (1., [(0., 1.), (1.1, 1.2)]),
    )
    with pytest.raises(publisher.PublicationError, match="without gaps"):
        publisher.publish(source, dest, bundle=forest_bundle, dry_run=True)


@pytest.mark.parametrize("denied", ["panels/panel.parquet", "samples/fit@base.parquet"])
def test_forest_respects_row_level_permission(tmp_path, forest_bundle, monkeypatch, denied):
    source = _forest_source(tmp_path, forest_bundle)
    check = publisher._permission_decision

    def withhold(contents, path, **options):
        if path == denied and options.get("allow_row_level"):
            raise publisher.PublicationError("permission_denied", "Withheld replay input.")
        return check(contents, path, **options)

    monkeypatch.setattr(publisher, "_permission_decision", withhold)
    with pytest.raises(publisher.PublicationError, match="Withheld replay input"):
        publisher.publish(source, tmp_path / "site", bundle=forest_bundle, dry_run=True)


def _page(directory):
    return yaml.safe_load((directory / "index.md").read_text().split("---\n", 2)[1])


def _renderer_metadata(directory):
    body = (directory / "index.md").read_text().split("---\n", 2)[2].lstrip("\n")
    prefix = "<!-- hhplab:renderer-metadata:v1 "
    comment = body.split("\n", 1)[0]
    assert comment.startswith(prefix) and comment.endswith(" -->")
    return json.loads(comment[len(prefix):-4]), body


def _snapshot(directory):
    return {
        path.relative_to(directory).as_posix(): path.read_bytes()
        for path in directory.rglob("*")
        if path.is_file()
    }


def _write_manifest(bundle, manifest):
    manifest_bytes = canonical_bytes(manifest)
    (bundle / "manifest.json").write_bytes(manifest_bytes)
    (bundle / "manifest.sha256").write_text(
        f"{hashlib.sha256(manifest_bytes).hexdigest()}  manifest.json\n"
    )


def _forest_column_map(package, path):
    audited = audit_package(package)
    path.write_text(json.dumps({
        "audited_tables_sha256": audited.audited_tables_sha256,
        "rules": [{
            "paths": ["expanded/bundle/panels/panel.parquet"],
            "columns": ["x", "y"],
            "inputs": ["pit_unsheltered"],
        }],
    }), encoding="utf-8")
    return path


RESTRICTED_PRODUCT = "mpi_unauthorized_immigrants"


@pytest.fixture(scope="module")
def research_package(tmp_path_factory):
    root = tmp_path_factory.mktemp("research")
    bundle = _run_bundle(root, "supports_claim", input_product=RESTRICTED_PRODUCT)
    package = root / "package"
    shutil.copytree(bundle, package / "expanded" / "bundle")
    publisher.publish(
        _source(root, bundle), package / "findings", bundle=bundle, skip_reproduce=True,
    )
    return package


@pytest.mark.parametrize("name", ["research-coefficients.csv", "research-fit.csv"])
def test_audit_binds_published_statistics_without_exposing_restricted_rows(research_package, name):
    package = research_package
    assert not (package / "expanded/bundle/panels/panel.parquet").exists()
    report = audit_package(package)
    assert report.status == "pass", report.errors
    relative = f"findings/study/data/{name}"
    row = next(item for item in report.files if item["path"] == relative)
    assert row["artifact_use"]["assumed_sources"] == [RESTRICTED_PRODUCT]
    expected_sha = hashlib.sha256((package / relative).read_bytes()).hexdigest()
    assert row["artifact_use"]["sha256"] == expected_sha
    assert row["columns_by_source"] == {}
    assert row["permission_assumptions"] == []


@pytest.mark.parametrize("fault", ["duplicate-row", "duplicate-decision", "missing-artifact",
                                   "wrong-parent", "withheld", "missing-provenance"])
def test_model_audit_rejects_changed_publication(tmp_path, research_package, fault):
    package = shutil.copytree(research_package, tmp_path / "package")
    finding = package / "findings/study"
    path = finding / "provenance.json"
    provenance = json.loads(path.read_bytes())
    csv_name = "data/research-coefficients.csv"
    artifact = next(item for item in provenance["artifacts"] if item["path"] == csv_name)
    decisions = provenance["permission_decisions"]
    parent = next(item for item in decisions if item["path"] == artifact["source_table"])
    if fault == "duplicate-row":
        csv_path = finding / csv_name
        header, first, second = csv_path.read_bytes().splitlines(keepends=True)
        assert first != second
        csv_path.write_bytes(header + first + first)
        provenance["asset_sha256"][csv_name] = hashlib.sha256(csv_path.read_bytes()).hexdigest()
    elif fault == "duplicate-decision":
        decisions.append(parent)
    elif fault == "missing-artifact":
        provenance["artifacts"].remove(artifact)
    elif fault == "wrong-parent":
        parent["parents"] = ["findings.json"]
    elif fault == "withheld":
        artifact["strict_disposition"] = "withheld"
    elif fault == "missing-provenance":
        provenance = {}
    path.write_text(json.dumps(provenance))
    report = audit_package(package)
    assert report.status == "fail"
    assert any("provenance.json" in error for error in report.errors)


def test_membership_permission_only_applies_to_reviewed_sample_counts(tmp_path):
    contents = read_bundle(_run_bundle(tmp_path, "supports_claim"))
    sample = "samples/fit@base.parquet"
    decision = publisher._permission_decision(contents, sample, membership_count=True)
    assert set(decision["sources"]) == {"hud/pit"}
    with pytest.raises(publisher.PublicationError, match="strict permission"):
        publisher._permission_decision(contents, sample)
    with pytest.raises(publisher.PublicationError, match="strict permission"):
        publisher._permission_decision(contents, "recipe/original.yaml", membership_count=True)


@pytest.mark.parametrize(("product", "kind"), [
    ("mpi_unauthorized_immigrants", "required"),
    ("vera/incarceration_trends_jail", "courtesy"),
    ("vera_prison_incarceration", "courtesy"),
])
def test_research_product_publishes_statistics_and_preserves_row_limits(tmp_path, product, kind):
    bundle = _run_bundle(tmp_path, "supports_claim", input_product=product)
    assert not (bundle / "panels/panel.parquet").exists()
    source = _source(tmp_path, bundle)
    dest = tmp_path / "export"
    publisher.publish(source, dest, bundle=bundle, skip_reproduce=True)
    finding = dest / "study"
    decisions = json.loads((finding / "provenance.json").read_text())["permission_decisions"]
    assert any(
        use["source_id"] == product and use["use"] == "model_outputs"
        and use["action"] == "allow" and use["assumed"]
        for item in decisions for use in item.get("source_uses", [])
    )
    credit, = [c for c in decisions[0]["source_credits"]["sources"] if c["source_id"] == product]
    assert credit["credit_type"] == kind
    assert credit["redistribution"] == {"row_level": "restricted", "aggregate": "unknown"}
    assert credit["source_url"] != credit["license_url"]
    body = (finding / "index.md").read_text()
    assert credit["credit"] in body and credit["use_notice"] in body
    assert not _audit_source_credits(finding, [])[2]
    next(item for item in decisions if product in item["sources"]).pop("source_uses")
    (finding / "provenance.json").write_text(json.dumps({"permission_decisions": decisions}))
    assert any("missing public use" in error for error in _audit_source_credits(finding, [])[2])


@pytest.mark.parametrize("product", ["zori", "zillow/zori"])
def test_zori_publishes_cited_model_only(tmp_path, product):
    bundle = _run_bundle(tmp_path, "supports_claim", input_product=product)
    assert not (bundle / "panels/panel.parquet").exists()
    assert not (bundle / "samples/fit@base.parquet").exists()
    assert (bundle / "tables/coefficients.csv").is_file()
    credit = "ZORI Data Provided by Zillow Group"
    assert credit in (bundle / "README.md").read_text()
    assert credit in (bundle / "report/index.html").read_text()
    dest = tmp_path / "export"
    publisher.publish(_source(tmp_path, bundle), dest, bundle=bundle, skip_reproduce=True)
    finding = dest / "study"
    decisions = json.loads((finding / "provenance.json").read_text())["permission_decisions"]
    uses = [u for d in decisions for u in d.get("source_uses", []) if u["source_id"] == product]
    assert uses and all(u["action"] == "allow" and not u["assumed"] for u in uses)
    entry, = [c for c in decisions[0]["source_credits"]["sources"] if c["source_id"] == product]
    assert entry["credit"] == credit and entry["credit_type"] == "required"
    assert entry["redistribution"] == {"row_level": "restricted", "aggregate": "allowed"}
    assert credit in (finding / "index.md").read_text()
    assert not _audit_source_credits(finding, [])[2]


@pytest.mark.parametrize("verdict", SYNTHETIC_SLOPES)
def test_public_verdicts_run_through_the_same_cli_and_package(tmp_path, verdict):
    bundle = _run_bundle(tmp_path, verdict)
    source = _source(tmp_path, bundle)
    dest = tmp_path / "published"
    cli = CliRunner()
    command_args = [
        "--publication", str(source), "--bundle", str(bundle), "--dest", str(dest), "--json"
    ]
    checked = cli.invoke(app, ["results", "publish-check", *command_args])
    dry = cli.invoke(app, ["results", "publish", *command_args, "--dry-run"])
    assert checked.exit_code == dry.exit_code == 0, (checked.output, dry.output)
    assert checked.output == dry.output
    assert not dest.exists()
    published = cli.invoke(app, ["results", "publish", *command_args])
    assert published.exit_code == 0, published.output
    metadata = _page(dest / "study")
    assert metadata["headline_verdict"] == verdict
    assert metadata["headline_text"] == (
        "The observed association stayed within the declared study scope."
    )
    assert "verdict_text" not in metadata
    assert metadata["reproducibility"] == "pass"
    assert metadata["lock_status"] == {"status": "unlocked"}
    assert metadata["findings"][0]["base_verdict"] == verdict
    if verdict == "inconclusive":
        assert metadata["findings"][0]["compatible_with"] == [SYNTHETIC_SLOPES[verdict]]
        assert "declared reference values" in (dest / "study/index.md").read_text()
        cues, _ = _renderer_metadata(dest / "study")
        assert cues["findings"][0]["compatible_with_state"] == "some_compatible"
    contents = read_bundle(bundle)
    provenance = json.loads((dest / "study/provenance.json").read_bytes())
    estimate = next(
        row["estimate"] for row in contents.result_tables["regression_estimates"]
        if row["base_term"] == "x"
    )
    assert provenance["bundle"]["manifest_sha256"] == contents.manifest_sha256
    assert provenance["placeholders"][0]["raw_value"] == estimate
    assert set(json.loads(published.output)["paths"]) == set(_snapshot(dest))


def _effect_result_reference(contents):
    result_row = next(
        row for row in contents.result_tables["regression_estimates"]
        if row.get("base_term") == "x" and row.get("variant") == "base"
    )
    return {
        "recipe_id": contents.manifest.recipe_id,
        "run_id": contents.manifest.run_id,
        "manifest_sha256": contents.manifest_sha256,
        "finding": "effect",
        "variant": "base",
        "table": "regression_estimates",
        "row_selector": {
            key: result_row[key] for key in ("analysis", "variant", "base_term")
        },
        "data_sha256": hashlib.sha256(canonical_bytes(result_row)).hexdigest(),
    }


def test_backing_note_and_permitted_assets_are_pinned_in_reusable_package(tmp_path):
    first_finding = RECIPE_CONFIGURATION["findings"][0]
    bundle = _run_bundle(
        tmp_path,
        "supports_claim",
        configuration={
            **RECIPE_CONFIGURATION,
            "findings": [first_finding, {**first_finding, "id": "effect2"}],
        },
    )
    contents = read_bundle(bundle)
    result_reference = _effect_result_reference(contents)
    evidence_bytes = b"case,value\nplacebo,0.2\n"
    inventory = {item["path"]: item["sha256"] for item in contents.manifest.files}
    replay_paths = (
        "panels/panel.parquet", "samples/fit@base.parquet", "results/regression_estimates.parquet",
    )
    interval_record = {
        "id": "shelter-intervals", "revision": 1,
        "method": "Restricted wild cluster bootstrap inversion",
        "software": {"python": "3.12.3", "numpy": "2.4.0"},
        "replay_inputs": [{"reference": path, "sha256": inventory[path]} for path in replay_paths],
        "results": [result_reference],
        "evidence": [{
            "path": "evidence.csv", "sha256": hashlib.sha256(evidence_bytes).hexdigest(),
            "permission": "public",
        }],
    }
    placebo_record = {
        **interval_record, "id": "shelter-placebo", "revision": 3,
        "method": "Placebo simulation",
    }
    source = _source(
        tmp_path,
        bundle,
        findings=["effect", "effect2"],
        backing_notes=[
            {
                "finding": "effect", "path": "notes.md", "revision": 2,
                "investigations": ["shelter-intervals@1", "shelter-placebo@3"],
                "assets": [{
                    "path": "evidence.csv",
                    "sha256": hashlib.sha256(evidence_bytes).hexdigest(),
                    "permission": "public",
                }],
                "investigation_records": [interval_record, placebo_record],
            },
            {
                "finding": "effect2", "path": "notes2.md", "revision": 1,
                "investigations": ["shelter-intervals@1"],
                "assets": [{
                    "path": "evidence.csv",
                    "sha256": hashlib.sha256(evidence_bytes).hexdigest(),
                    "permission": "public",
                }],
                "investigation_records": [interval_record],
            },
        ],
    )
    source.with_name("notes.md").write_text(
        "---\nschema: hhp-backing-notes/v1\nfinding: effect\nrevision: 2\n"
        "investigations:\n  - shelter-intervals@1\n  - shelter-placebo@3\n---\n\n"
        "# Evidence\n\nSee the [attached table](assets/evidence.csv) and cited result rows.\n",
        encoding="utf-8",
    )
    source.with_name("evidence.csv").write_bytes(evidence_bytes)
    source.with_name("notes2.md").write_text(
        "---\nschema: hhp-backing-notes/v1\nfinding: effect2\nrevision: 1\n"
        "investigations:\n  - shelter-intervals@1\n---\n\n"
        "# Shared investigation\n\nSee [the pinned table](assets/evidence.csv).\n",
        encoding="utf-8",
    )
    dest = tmp_path / "published"

    publisher.publish(source, dest, bundle=bundle, skip_reproduce=True)

    package = dest / "study"
    note = package / "backing-notes/effect/r2.md"
    evidence = package / "backing-notes/effect/assets/evidence.csv"
    provenance = json.loads((package / "provenance.json").read_bytes())
    record = next(item for item in provenance["backing_notes"] if item["finding"] == "effect")
    shared = next(item for item in provenance["backing_notes"] if item["finding"] == "effect2")
    assert record["investigations"] == ["shelter-intervals@1", "shelter-placebo@3"]
    assert shared["investigations"] == ["shelter-intervals@1"]
    assert record["sha256"] == hashlib.sha256(note.read_bytes()).hexdigest()
    assert provenance["asset_sha256"]["backing-notes/effect/assets/evidence.csv"] == hashlib.sha256(
        evidence.read_bytes()
    ).hexdigest()
    assert publisher.publish_index(dest)["status"] == "ok"
    evidence.write_text("tampered\n", encoding="utf-8")
    with pytest.raises(publisher.PublicationError, match="committed publication"):
        publisher.publish_index(dest)


def _multiple_backing_note_fixture(tmp_path):
    first_finding = RECIPE_CONFIGURATION["findings"][0]
    configuration = {
        **RECIPE_CONFIGURATION,
        "findings": [first_finding, {**first_finding, "id": "effect2"}],
    }
    bundle = _run_bundle(tmp_path, "supports_claim", configuration=configuration)
    contents = read_bundle(bundle)
    preliminary = {
        "id": "scout", "revision": 1, "kind": "preliminary",
        "method": "A short description of the preliminary review.",
    }
    asset_bytes = b"case,value\nsynthetic,1\n"
    asset_digest = hashlib.sha256(asset_bytes).hexdigest()
    inventory = {item["path"]: item["sha256"] for item in contents.manifest.files}
    material = {
        "id": "shelter-intervals", "revision": 1,
        "method": "Synthetic interval and evidence review.",
        "software": {"python": "3.12.3"},
        "replay_inputs": [{
            "reference": "results/regression_estimates.parquet",
            "sha256": inventory["results/regression_estimates.parquet"],
        }],
        "results": [],
        "evidence": [{
            "path": "assets/evidence.csv", "sha256": asset_digest, "permission": "public",
        }],
    }
    def declaration(finding, note_id, investigation):
        return {
            "finding": finding, "note_id": note_id, "revision": 1,
            "path": f"notes/{note_id}.md",
            "investigations": [f'{investigation["id"]}@{investigation["revision"]}'],
            "assets": investigation.get("evidence", []),
            "investigation_records": [investigation],
        }

    backing_notes = [
        declaration("effect", "effect-scout", preliminary),
        declaration("effect", "effect-detail", material),
        declaration("effect", "effect-analysis", material | {"id": "sensitivity"}),
        declaration("effect2", "effect2-detail", material),
    ]
    source = _source(
        tmp_path, bundle, findings=["effect", "effect2"], backing_notes=backing_notes,
    )
    source.parent.joinpath("notes").mkdir()
    for spec in backing_notes:
        note_id, revision, path = spec["note_id"], spec["revision"], spec["path"]
        investigation_ref, assets = spec["investigations"][0], spec["assets"]
        attachment = "\nSee [the pinned evidence](assets/evidence.csv)." if assets else ""
        note_path = source.parent / path
        note_path.write_text(
            "---\n"
            "schema: hhp-backing-notes/v1\n"
            f"finding: {note_id}\nrevision: {revision}\n"
            f"investigations:\n  - {investigation_ref}\n---\n\n"
            f"# {note_id}\n\nA concise synthetic research note.{attachment}\n",
            encoding="utf-8",
        )
    source.parent.joinpath("assets").mkdir()
    (source.parent / "assets/evidence.csv").write_bytes(asset_bytes)

    dest = tmp_path / "published"
    return bundle, source, backing_notes, dest


def test_multiple_backing_notes_render_and_publish_with_shared_material_investigation(tmp_path):
    bundle, source, note_specs, dest = _multiple_backing_note_fixture(tmp_path)
    preview = publisher.publish(source, dest, bundle=bundle, strict=True, dry_run=True)
    assert preview["dry_run"] is True
    assert not (dest / "study").exists()
    published = publisher.publish(source, dest, bundle=bundle, strict=True)
    assert published["dry_run"] is False

    package = dest / "study"
    provenance = json.loads((package / "provenance.json").read_bytes())
    records = provenance["backing_notes"]
    assert [(item["finding"], item["note_id"], item["revision"]) for item in records] == [
        (spec["finding"], spec["note_id"], spec["revision"]) for spec in note_specs
    ]
    assert [item["investigations"] for item in records] == [
        spec["investigations"] for spec in note_specs
    ]
    assert [item["investigation_records"] for item in records] == [
        spec["investigation_records"] for spec in note_specs
    ]
    assert [item["path"] for item in records] == [
        f'backing-notes/{spec["note_id"]}/r{spec["revision"]}.md' for spec in note_specs
    ]
    assert [item["sha256"] for item in records] == [
        hashlib.sha256((source.parent / spec["path"]).read_bytes()).hexdigest()
        for spec in note_specs
    ]
    assert all("A concise synthetic research note." in (package / item["path"]).read_text()
               for item in records)
    expected_asset_paths = [
        f'backing-notes/{spec["note_id"]}/assets/evidence.csv'
        for spec in note_specs if spec["assets"]
    ]
    assert [path for item in records for path in item["assets"]] == expected_asset_paths
    source_digest = hashlib.sha256((source.parent / "assets/evidence.csv").read_bytes()).hexdigest()
    assert all(provenance["asset_sha256"][path] == source_digest for path in expected_asset_paths)
    assert all(f"study/{path}" in published["paths"] for item in records for path in [
        item["path"], item["path"].removesuffix(".md") + ".json", *item["assets"]
    ])
    assert publisher.publish_index(dest)["status"] == "ok"


def test_backing_note_credits_follow_result_and_replay_inputs_without_changing_permissions(
    tmp_path, monkeypatch,
):
    bundle, source, note_specs, dest = _multiple_backing_note_fixture(tmp_path)
    contents = read_bundle(bundle)
    inventory = {item["path"]: item["sha256"] for item in contents.manifest.files}
    panel = "panels/panel.parquet"
    sample = "samples/fit@base.parquet"
    result_record = note_specs[1]["investigation_records"][0] | {
        "results": [_effect_result_reference(contents)],
        "replay_inputs": [{"reference": panel, "sha256": inventory[panel]}],
    }
    replay_record = note_specs[2]["investigation_records"][0] | {
        "replay_inputs": [
            {"reference": path, "sha256": inventory[path]} for path in (panel, sample)
        ],
        "results": [],
    }
    specs = [
        note_specs[0],
        note_specs[1] | {"investigation_records": [result_record]},
        note_specs[2] | {"investigation_records": [replay_record]},
        note_specs[3] | {"investigation_records": [result_record]},
    ]
    metadata = yaml.safe_load(source.read_text(encoding="utf-8"))
    metadata["backing_notes"] = specs
    source.write_text(yaml.safe_dump(metadata), encoding="utf-8")
    original_permission_decision = publisher._permission_decision
    permission_snapshots = {}
    # The fixture shares HUD across all inputs. Give the sample, estimate and
    # uncited fit table distinct contributors to expose over- and under-crediting.
    added_sources_by_path = {
        sample: "vera/incarceration_trends_jail",
        "results/regression_estimates.parquet": "mpi_unauthorized_immigrants",
        "results/regression_fit.parquet": "vera_prison_incarceration",
    }

    def distinct_source_decision(*args, **kwargs):
        decision = original_permission_decision(*args, **kwargs)
        source_id = added_sources_by_path.get(decision["path"])
        if source_id is not None:
            permission_source = resolve_permission_sources([source_id])[source_id]
            decision["sources"][source_id] = permission_source.to_dict()
        permission_snapshots[decision["path"]] = deepcopy(decision)
        return decision

    monkeypatch.setattr(publisher, "_permission_decision", distinct_source_decision)
    publisher.publish(source, dest, bundle=bundle, strict=True)

    package = dest / "study"
    provenance = json.loads((package / "provenance.json").read_bytes())
    credits = provenance["permission_decisions"][0]["source_credits"]["sources"]
    by_source = {item["source_id"]: item for item in credits}
    result_note = "backing-notes/effect-detail/r1.md"
    replay_note = "backing-notes/effect-analysis/r1.md"
    shared_note = "backing-notes/effect2-detail/r1.md"
    result_asset = "backing-notes/effect-detail/assets/evidence.csv"
    replay_asset = "backing-notes/effect-analysis/assets/evidence.csv"
    shared_asset = "backing-notes/effect2-detail/assets/evidence.csv"

    assert by_source["mpi_unauthorized_immigrants"]["credit_type"] == "required"
    assert by_source["vera/incarceration_trends_jail"]["credit_type"] == "courtesy"
    result_paths = [result_note, result_asset, shared_note, shared_asset]
    replay_paths = [replay_note, replay_asset]
    # Exact lists also exclude the preliminary note and any duplicate references.
    assert {
        credit["source_id"]: sorted(
            item["path"] for item in credit["artifacts"]
            if item["path"].startswith("backing-notes/")
        )
        for credit in credits
    } == {
        "hud/pit": sorted(result_paths + replay_paths),
        "mpi_unauthorized_immigrants": sorted(result_paths),
        "vera/incarceration_trends_jail": sorted(replay_paths),
        "vera_prison_incarceration": [],
    }
    assert [note["investigation_records"] for note in provenance["backing_notes"]] == [
        spec["investigation_records"] for spec in specs
    ]

    decisions_without_credits = {
        decision["path"]: {key: value for key, value in decision.items()
                           if key != "source_credits"}
        for decision in provenance["permission_decisions"]
    }
    expected_paths = {
        "findings.json", "results/regression_estimates.parquet", "results/regression_fit.parquet",
        panel, sample,
    }
    assert set(decisions_without_credits) == expected_paths
    assert decisions_without_credits == permission_snapshots
    assert all(decision["strict_disposition"] == "included"
               for decision in decisions_without_credits.values())
    assert publisher.publish_index(dest)["status"] == "ok"


@pytest.mark.parametrize(
    "rejection",
    ["empty-preliminary", "cross-note-attachment", "unknown-finding", "conflicting-revision",
     "conflicting-pin", "missing-permission", "duplicate-note-id"],
)
def test_backing_note_package_rejects_rehashed_invalid_packages(tmp_path, rejection):
    bundle, source, note_specs, dest = _multiple_backing_note_fixture(tmp_path)

    if rejection == "empty-preliminary":
        preliminary_path = source.parent / note_specs[0]["path"]
        preliminary_path.write_text(
            "---\nschema: hhp-backing-notes/v1\nfinding: effect-scout\nrevision: 1\n"
            "investigations:\n  - scout@1\n---\n\n   \n", encoding="utf-8",
        )
        with pytest.raises(publisher.PublicationError, match="backing note"):
            publisher.publish(source, tmp_path / "empty-preliminary", bundle=bundle,
                              strict=True, dry_run=True)
        return

    publisher.publish(source, dest, bundle=bundle, strict=True)
    package = dest / "study"
    provenance_path = package / "provenance.json"
    provenance = json.loads(provenance_path.read_bytes())
    changed_note = provenance["backing_notes"][-1]
    if rejection == "cross-note-attachment":
        changed_note["assets"] = provenance["backing_notes"][1]["assets"]
    elif rejection == "unknown-finding":
        changed_note["finding"] = "uncited"
    elif rejection == "conflicting-revision":
        changed_note["investigations"] = ["shelter-intervals@2"]
        changed_note["investigation_records"][0]["revision"] = 2
    elif rejection == "conflicting-pin":
        changed_note["investigation_records"][0]["method"] = "Changed method"
    elif rejection == "missing-permission":
        provenance["permission_decisions"] = [
            item for item in provenance["permission_decisions"]
            if item["path"] != "results/regression_estimates.parquet"
        ]
    elif rejection == "duplicate-note-id":
        provenance["backing_notes"].append(changed_note)
    metadata_path = package / (changed_note["path"].removesuffix(".md") + ".json")
    metadata_path.write_bytes(canonical_bytes(changed_note))
    provenance["asset_sha256"][metadata_path.relative_to(package).as_posix()] = hashlib.sha256(
        metadata_path.read_bytes()
    ).hexdigest()
    provenance_path.write_bytes(canonical_bytes(provenance))
    with pytest.raises(publisher.PublicationError, match="committed publication"):
        publisher.publish_index(dest)


def test_backing_note_contract_rejects_missing_records_private_inputs_and_unsafe_paths():
    record = {
        "id": "shelter-intervals", "revision": 1, "method": "bootstrap",
        "software": {"python": "3.12.3"},
        "replay_inputs": [{"reference": "panel.parquet", "sha256": "a" * 64}],
        "evidence": [{"path": "evidence.csv", "sha256": "b" * 64, "permission": "public"}],
    }
    valid = {
        "finding": "bundle-finding", "note_id": "shelter-beds-same-year",
        "path": "notes/shelter.md", "revision": 1,
        "investigations": ["shelter-intervals@1"], "investigation_records": [record],
    }
    assert BackingNote.model_validate(valid).note_id == "shelter-beds-same-year"
    with pytest.raises(ValueError, match="normalized relative path"):
        BackingNote.model_validate({**valid, "path": "../private.md"})
    with pytest.raises(ValueError, match="normalized and relative"):
        BackingNote.model_validate({
            **valid,
            "investigation_records": [{
                **record,
                "replay_inputs": [{
                    "reference": "/private/panel.parquet", "sha256": "a" * 64,
                }],
            }],
        })
    with pytest.raises(ValueError, match="requires exactly one pinned record"):
        BackingNote.model_validate({**valid, "investigation_records": []})


def _backing_note_result_fixture(tmp_path, *, configuration=None):
    configuration = configuration or RECIPE_CONFIGURATION
    bundle = _run_bundle(
        tmp_path, "supports_claim", configuration=configuration,
    )
    findings = [item["id"] for item in configuration["findings"]]
    source, _, _ = publisher._read_source(_source(tmp_path, bundle, findings=findings))
    data = publisher.prepare_publication_bundle(source, bundle, skip_reproduce=True)
    row = next(
        row for row in data.contents.result_tables["regression_estimates"]
        if row["analysis"] == "fit" and row.get("base_term") == "x" and row.get("variant") == "base"
    )
    reference = {
        "recipe_id": data.contents.manifest.recipe_id,
        "run_id": data.contents.manifest.run_id,
        "manifest_sha256": data.contents.manifest_sha256,
        "finding": "effect",
        "variant": "base",
        "table": "regression_estimates",
        "row_selector": {
            key: row[key] for key in ("analysis", "variant", "base_term")
        },
        "data_sha256": hashlib.sha256(canonical_bytes(row)).hexdigest(),
    }
    return data, row, reference


def test_backing_note_result_must_belong_to_the_declared_finding(tmp_path):
    first_analysis = RECIPE_CONFIGURATION["analyses"][0]
    first_finding = RECIPE_CONFIGURATION["findings"][0]
    configuration = {
        **RECIPE_CONFIGURATION,
        "analyses": [first_analysis, {**first_analysis, "id": "fit_other"}],
        "findings": [
            first_finding,
            {
                **first_finding,
                "id": "effect2",
                "criteria_source": {"estimate": {"analysis": "fit_other", "term": "x"}},
            },
        ],
    }
    data, _row, reference = _backing_note_result_fixture(
        tmp_path, configuration=configuration,
    )
    record = {
        "id": "shelter-intervals", "revision": 1, "method": "bootstrap",
        "software": {"python": "3.12.3"},
        "replay_inputs": [{
            "reference": "results/regression_estimates.parquet",
            "sha256": next(
                item["sha256"] for item in data.contents.manifest.files
                if item["path"] == "results/regression_estimates.parquet"
            ),
        }],
        "results": [{**reference, "finding": "effect2"}],
    }

    with pytest.raises(publisher.PublicationError, match="selector is missing"):
        publisher._verify_backing_note_results(
            data, [{"investigation_records": [record]}]
        )


def test_backing_note_replay_input_requires_strict_public_permission(tmp_path):
    data, _row, reference = _backing_note_result_fixture(tmp_path)
    original = next(
        item for item in data.contents.manifest.files
        if item["path"] == "recipe/original.yaml"
    )
    record = {
        "id": "shelter-intervals", "revision": 1, "method": "bootstrap",
        "software": {"python": "3.12.3"},
        "replay_inputs": [{"reference": original["path"], "sha256": original["sha256"]}],
        "results": [reference],
    }

    with pytest.raises(publisher.PublicationError, match="strict permission"):
        publisher._verify_backing_note_results(
            data, [{"investigation_records": [record]}]
        )


def _row_level_replay_contents(contents, *, row_level, aggregate="allowed"):
    from dataclasses import replace

    terms = SourceRedistribution(RedistributionStatus(row_level), RedistributionStatus(aggregate))
    source = PermissionSource(
        row_level=terms.row_level,
        aggregate=terms.aggregate,
        terms_origin=PermissionTermsOrigin.CATALOG,
        evidence=(RedistributionEvidence(
            "https://example.org/terms", "2026-11-20", "synthetic replay permission"
        ),),
    )
    disposition = artifact_disposition(terms, scope=ArtifactScope.ROW_LEVEL)
    artifact = PermissionArtifact(
        path="samples/fit@base.parquet",
        scope=ArtifactScope.ROW_LEVEL,
        sources=("hud/pit",),
        combined_terms=terms,
        strict_disposition=disposition,
        written_disposition=disposition,
    )
    record = PermissionRecord(sources={"hud/pit": source}, artifacts=(artifact,))
    return replace(contents, permissions=record)


def test_row_level_replay_requires_strict_inclusion_and_both_permission_terms(tmp_path):
    contents = read_bundle(_run_bundle(tmp_path, "supports_claim"))
    allowed = _row_level_replay_contents(contents, row_level="allowed")

    decision = publisher._permission_decision(
        allowed, "samples/fit@base.parquet", allow_row_level=True,
    )

    assert decision["strict_disposition"] == "included"
    assert decision["sources"]["hud/pit"]["row_level"] == "allowed"


@pytest.mark.parametrize(
    ("row_level", "aggregate"),
    [
        pytest.param("restricted", "allowed", id="row-level-denied"),
        pytest.param("unknown", "allowed", id="row-level-unknown"),
        pytest.param("allowed", "unknown", id="aggregate-gate-preserved"),
    ],
)
def test_row_level_replay_rejects_missing_or_denied_scope_terms(
    tmp_path, row_level, aggregate,
):
    contents = read_bundle(_run_bundle(tmp_path, "supports_claim"))
    reviewed = _row_level_replay_contents(
        contents, row_level=row_level, aggregate=aggregate,
    )

    with pytest.raises(publisher.PublicationError):
        publisher._permission_decision(
            reviewed, "samples/fit@base.parquet", allow_row_level=True,
        )


def test_backing_note_result_rejects_stale_row_digest(tmp_path):
    data, _row, reference = _backing_note_result_fixture(tmp_path)
    result_reference = {**reference, "data_sha256": "f" * 64}
    result_path = next(
        item["path"] for item in data.contents.manifest.files
        if item["path"] == "results/regression_estimates.parquet"
    )
    digest = next(
        item["sha256"] for item in data.contents.manifest.files
        if item["path"] == result_path
    )
    record = {
        "id": "shelter-intervals", "revision": 1, "method": "bootstrap",
        "software": {"python": "3.12.3"},
        "replay_inputs": [{"reference": result_path, "sha256": digest}],
        "results": [result_reference],
    }

    with pytest.raises(publisher.PublicationError, match="stale"):
        publisher._verify_backing_note_results(
            data, [{"investigation_records": [record]}]
        )


def test_renderer_cues_bind_the_primary_finding_and_generated_sections(tmp_path):
    first_finding = RECIPE_CONFIGURATION["findings"][0]
    configuration = {
        **RECIPE_CONFIGURATION,
        "findings": [
            {**first_finding, "id": "effect_a"},
            {**first_finding, "id": "effect_b", "claim": "The second declared claim."},
            {**first_finding, "id": "effect_c", "claim": "The uncited claim."},
        ],
    }
    bundle = _run_bundle(tmp_path, "supports_claim", configuration=configuration)
    narrative = (
        "Opening narrative.\n\n## How sure are we?\n\nAuthored duplicate heading."
        "\n\n## For researchers\n\nAnother authored duplicate heading."
    )
    source = _source(
        tmp_path,
        bundle,
        narrative=narrative,
        findings=["effect_a", "effect_b"],
        primary_finding="effect_b",
    )
    dest = tmp_path / "published"
    publisher.publish(source, dest, bundle=bundle, skip_reproduce=True)

    cues, body = _renderer_metadata(dest / "study")
    assert cues == {
        "primary_finding": "effect_b",
        "findings": [
            {"id": "effect_a", "compatible_with_state": "not_applicable"},
            {"id": "effect_b", "compatible_with_state": "not_applicable"},
        ],
    }
    marker_positions = [
        body.index("<!-- hhplab:renderer-section:v1:how_sure:start -->"),
        body.index("<!-- hhplab:renderer-section:v1:how_sure:end -->"),
        body.index("<!-- hhplab:renderer-section:v1:research_details:start -->"),
        body.index("<!-- hhplab:renderer-section:v1:research_details:end -->"),
    ]
    assert marker_positions == sorted(marker_positions)
    assert body.count("## How sure are we?") == 2
    assert body.count("## For researchers") == 2
    assert body.index("Authored duplicate heading") < marker_positions[0]
    assert body.index("## For researchers", marker_positions[2]) < marker_positions[3]
    assert "effect_c" not in {finding["id"] for finding in cues["findings"]}


@pytest.mark.parametrize(
    ("reference_values", "expected_state", "expected_sentence"),
    [
        ([], "no_references_declared", "No reference values were declared."),
        (
            [100.0],
            "none_compatible",
            "The interval contains none of the declared reference values.",
        ),
    ],
    ids=["no-references", "references-none-compatible"],
)
def test_renderer_cues_distinguish_empty_inconclusive_reference_states(
    tmp_path, reference_values, expected_state, expected_sentence
):
    finding = {
        **RECIPE_CONFIGURATION["findings"][0],
        "reference_values": reference_values,
    }
    configuration = {**RECIPE_CONFIGURATION, "findings": [finding]}
    bundle = _run_bundle(tmp_path, "inconclusive", configuration=configuration)
    source = _source(tmp_path, bundle)
    dest = tmp_path / "published"
    publisher.publish(source, dest, bundle=bundle, skip_reproduce=True)

    cues, body = _renderer_metadata(dest / "study")
    assert cues["findings"][0]["compatible_with_state"] == expected_state
    assert expected_sentence in body


def test_publication_rejects_renderer_marker_injection(tmp_path):
    bundle = _run_bundle(tmp_path, "supports_claim")
    source = _source(
        tmp_path,
        bundle,
        narrative="Opening.\n\n<!-- hhplab:renderer-section:v1:research_details:end -->",
    )
    with pytest.raises(publisher.PublicationError, match="reserved publisher renderer marker"):
        publisher.publish(source, tmp_path / "published", bundle=bundle, skip_reproduce=True)


def test_publication_rejects_renderer_marker_in_variant_description(tmp_path):
    bundle = _run_bundle(
        tmp_path,
        "supports_claim",
        configuration=_variant_configuration({"inference": {"method": "classical"}}),
    )
    source = _source(
        tmp_path,
        bundle,
        variant_descriptions={
            "alternative": "Alternate fit. <!-- hhplab:renderer-section:v1:fake -->"
        },
    )
    with pytest.raises(publisher.PublicationError, match="reserved publisher renderer marker"):
        publisher.publish(source, tmp_path / "published", bundle=bundle, skip_reproduce=True)


def test_unknown_aggregate_is_published_with_a_recorded_assumption(tmp_path, monkeypatch):
    def unknown(source_ids):
        return {
            source: PermissionSource(
                UNKNOWN_TERMS.row_level, UNKNOWN_TERMS.aggregate,
                PermissionTermsOrigin.DEFAULT_UNKNOWN,
            )
            for source in source_ids
        }

    monkeypatch.setattr("hhplab.results.runner.resolve_permission_sources", unknown)
    bundle = _run_bundle(tmp_path, "supports_claim", allow_unknown_aggregates=True)
    source = _source(tmp_path, bundle)
    dest = tmp_path / "published"
    publisher.publish(source, dest, bundle=bundle, skip_reproduce=True)
    assert dest.exists()
    provenance = json.loads((dest / "study" / "provenance.json").read_bytes())
    assumptions = {
        source_id
        for decision in provenance["permission_decisions"]
        for source_id in decision.get("assumed_sources", [])
    }
    assert assumptions
    credits = next(
        decision["source_credits"]
        for decision in provenance["permission_decisions"]
        if "source_credits" in decision
    )
    assert any(source.get("permission_assumption") for source in credits["sources"])


@pytest.mark.parametrize(
    ("case", "code"),
    [
        ("changed_permissions", "integrity_failed"),
        ("wrong_digest", "bundle_identity_mismatch"),
        ("private", "private_bundle"),
        ("missing_band_verdict", "missing_public_verdict"),
        ("unknown_figure", "invalid_source"),
    ],
)
def test_invalid_publication_preconditions_leave_destination_untouched(tmp_path, case, code):
    configuration = None
    if case == "missing_band_verdict":
        finding = RECIPE_CONFIGURATION["findings"][0]
        bands = [dict(band) for band in finding["bands"]]
        bands[0].pop("public_verdict")
        configuration = {**RECIPE_CONFIGURATION, "findings": [{**finding, "bands": bands}]}
    bundle = _run_bundle(
        tmp_path, "supports_claim", configuration=configuration, private=case == "private"
    )
    source = _source(tmp_path, bundle)
    if case == "changed_permissions":
        path = bundle / "permissions.json"
        permission_record = json.loads(path.read_bytes())
        permission_record["sources"]["hud/pit"]["aggregate"] = "unknown"
        path.write_bytes(canonical_bytes(permission_record))
    elif case in {"wrong_digest", "unknown_figure"}:
        publication = yaml.safe_load(source.read_text())
        if case == "wrong_digest":
            publication["bundle"]["manifest_sha256"] = "a" * 64
        else:
            publication["figures"] = [{"kind": "binned_scatter", "finding": "effect"}]
        source.write_text(yaml.safe_dump(publication))

    dest = tmp_path / "published"
    with pytest.raises(publisher.PublicationError) as caught:
        publisher.publish(source, dest, bundle=bundle, skip_reproduce=True)
    assert caught.value.code == code
    assert not dest.exists()


def test_private_pair_publishes_only_the_verified_public_counterpart(tmp_path):
    private_bundle = _run_bundle(tmp_path / "private", "supports_claim", private=True)
    public_bundle = _run_bundle(tmp_path / "public", "supports_claim")
    source = _source(tmp_path, public_bundle)
    private_contents = read_bundle(private_bundle)
    public_contents = read_bundle(public_bundle)
    assert private_contents.manifest.input_identities == public_contents.manifest.input_identities
    dest = tmp_path / "published"

    result = publisher.publish(
        source,
        dest,
        bundle=private_bundle,
        public_bundle=public_bundle,
        skip_reproduce=True,
    )

    assert result["status"] == "ok"
    package = dest / "study"
    page_text = (package / "index.md").read_text()
    provenance = json.loads((package / "provenance.json").read_bytes())
    private_identity = private_contents.manifest.run_id
    private_digest = private_contents.manifest_sha256
    public_identity = public_contents.manifest.run_id
    public_digest = public_contents.manifest_sha256
    assert public_identity in page_text
    assert public_digest in page_text
    assert private_identity not in page_text
    assert private_digest not in page_text
    assert provenance["bundle"]["run_id"] == public_identity
    assert provenance["bundle"]["manifest_sha256"] == public_digest
    assert str(private_bundle).encode() not in (package / "provenance.json").read_bytes()


def test_private_pair_rejects_input_identity_mismatch_without_private_details(tmp_path):
    private_bundle = _run_bundle(tmp_path / "private", "supports_claim", private=True)
    public_bundle = _run_bundle(
        tmp_path / "public",
        "supports_claim",
        alternate_year=True,
    )
    source = _source(tmp_path, public_bundle)
    dest = tmp_path / "published"

    with pytest.raises(publisher.PublicationError) as caught:
        publisher.publish(
            source,
            dest,
            bundle=private_bundle,
            public_bundle=public_bundle,
            skip_reproduce=True,
        )

    assert caught.value.code == "public_counterpart_mismatch"
    assert "private" not in str(caught.value).lower()
    assert str(private_bundle) not in str(caught.value)
    assert not dest.exists()


def test_private_pair_rejects_equal_input_identity_with_different_result_rows(
    tmp_path,
    monkeypatch,
):
    from dataclasses import replace

    private_bundle = _run_bundle(tmp_path / "private", "supports_claim", private=True)
    public_bundle = _run_bundle(tmp_path / "public", "supports_claim")
    source = _source(tmp_path, public_bundle)
    private_contents = read_bundle(private_bundle)
    public_contents = read_bundle(public_bundle)
    assert private_contents.manifest.input_identities == public_contents.manifest.input_identities
    changed_tables = {
        name: [dict(row) for row in rows] for name, rows in private_contents.result_tables.items()
    }
    changed = changed_tables["regression_estimates"][0]
    changed["estimate"] = float(changed["estimate"]) + 0.25
    altered_private = replace(private_contents, result_tables=changed_tables)
    read_original = publisher.read_bundle

    def read_with_adversarial_result(path, *, verify=True):
        if Path(path) == private_bundle:
            return altered_private
        return read_original(path, verify=verify)

    monkeypatch.setattr(publisher, "read_bundle", read_with_adversarial_result)
    dest = tmp_path / "published"

    with pytest.raises(publisher.PublicationError) as caught:
        publisher.publish(
            source,
            dest,
            bundle=private_bundle,
            public_bundle=public_bundle,
            skip_reproduce=True,
        )

    assert caught.value.code == "public_counterpart_mismatch"
    assert not dest.exists()


def test_private_pair_rejects_caveat_mismatch_without_exposing_private_text(
    tmp_path,
    monkeypatch,
):
    from dataclasses import replace

    private_bundle = _run_bundle(tmp_path / "private", "supports_claim", private=True)
    public_bundle = _run_bundle(tmp_path / "public", "supports_claim")
    source = _source(tmp_path, public_bundle)
    private_contents = read_bundle(private_bundle)
    public_contents = read_bundle(public_bundle)
    assert private_contents.manifest.input_identities == public_contents.manifest.input_identities
    private_annotations = {
        **private_contents.annotations,
        "distribution_status": "withheld",
        "public_notes": [{"id": "private-note", "text": "sensitive caveat text"}],
    }
    altered_private = replace(private_contents, annotations=private_annotations)
    read_original = publisher.read_bundle

    def read_with_private_caveat(path, *, verify=True):
        if Path(path) == private_bundle:
            return altered_private
        return read_original(path, verify=verify)

    monkeypatch.setattr(publisher, "read_bundle", read_with_private_caveat)
    dest = tmp_path / "published"

    with pytest.raises(publisher.PublicationError) as caught:
        publisher.publish(
            source,
            dest,
            bundle=private_bundle,
            public_bundle=public_bundle,
            skip_reproduce=True,
        )

    assert caught.value.code == "public_counterpart_mismatch"
    assert "sensitive caveat text" not in str(caught.value)
    assert not dest.exists()


@pytest.mark.parametrize(
    "bundle_is_private", [False, True], ids=["public-computation", "private-counterpart"]
)
def test_private_pair_rejects_nonprivate_computation_or_private_counterpart(
    tmp_path,
    bundle_is_private,
):
    computation_bundle = _run_bundle(
        tmp_path / "computation",
        "supports_claim",
        private=bundle_is_private,
    )
    if bundle_is_private:
        public_counterpart = _run_bundle(
            tmp_path / "counterpart",
            "supports_claim",
            private=True,
        )
    else:
        public_counterpart = _run_bundle(
            tmp_path / "counterpart",
            "supports_claim",
        )
    source = _source(tmp_path, public_counterpart)
    dest = tmp_path / "published"

    with pytest.raises(publisher.PublicationError) as caught:
        publisher.publish(
            source,
            dest,
            bundle=computation_bundle,
            public_bundle=public_counterpart,
            skip_reproduce=True,
            allow_reproducibility_failure=True,
        )

    assert caught.value.code == "public_counterpart_mismatch"
    assert str(computation_bundle) not in str(caught.value)
    assert str(public_counterpart) not in str(caught.value)
    assert not dest.exists()


@pytest.mark.parametrize("reproducibility", ["fail", "partial", "not_run"])
def test_private_pair_requires_full_reproduction_even_with_skip_and_allow_flags(
    tmp_path,
    monkeypatch,
    reproducibility,
):
    private_bundle = _run_bundle(tmp_path / "private", "supports_claim", private=True)
    public_bundle = _run_bundle(tmp_path / "public", "supports_claim")
    source = _source(tmp_path, public_bundle)
    sensitive = "/private/replay/secret-detail"
    report = VerificationReport(
        "pass",
        reproducibility,
        partial_reasons=(sensitive,),
        errors=(sensitive,),
    )
    monkeypatch.setattr(publisher, "verify_bundle", lambda _: report)
    dest = tmp_path / "published"

    with pytest.raises(publisher.PublicationError) as caught:
        publisher.publish(
            source,
            dest,
            bundle=private_bundle,
            public_bundle=public_bundle,
            skip_reproduce=True,
            allow_reproducibility_failure=True,
        )

    assert caught.value.code == "public_counterpart_mismatch"
    assert sensitive not in str(caught.value)
    assert str(private_bundle) not in str(caught.value)
    assert not dest.exists()


def test_private_pair_rejects_sample_membership_mismatch(tmp_path, monkeypatch):
    private_bundle = _run_bundle(tmp_path / "private", "supports_claim", private=True)
    public_bundle = _run_bundle(tmp_path / "public", "supports_claim")
    source = _source(tmp_path, public_bundle)
    original_loader = publisher.BundleContents.load_artifact_frames

    def load_altered_private_samples(contents, category):
        frames = original_loader(contents, category)
        if contents.bundle_dir == private_bundle and category == "samples":
            first = next(iter(frames))
            frames[first] = frames[first].copy()
            column = frames[first].columns[0]
            frames[first].iloc[0, frames[first].columns.get_loc(column)] = "different-member"
        return frames

    monkeypatch.setattr(
        publisher.BundleContents, "load_artifact_frames", load_altered_private_samples
    )
    dest = tmp_path / "published"

    with pytest.raises(publisher.PublicationError) as caught:
        publisher.publish(
            source,
            dest,
            bundle=private_bundle,
            public_bundle=public_bundle,
            skip_reproduce=True,
        )

    assert caught.value.code == "public_counterpart_mismatch"
    assert str(private_bundle) not in str(caught.value)
    assert not dest.exists()


def test_private_pair_rejects_equal_inputs_with_different_finding_values(
    tmp_path,
    monkeypatch,
):
    from dataclasses import replace

    private_bundle = _run_bundle(tmp_path / "private", "supports_claim", private=True)
    public_bundle = _run_bundle(tmp_path / "public", "supports_claim")
    source = _source(tmp_path, public_bundle)
    private_contents = read_bundle(private_bundle)
    public_contents = read_bundle(public_bundle)
    assert private_contents.manifest.input_identities == public_contents.manifest.input_identities
    changed_documents = {
        **private_contents.documents,
        "findings.json": json.loads(json.dumps(private_contents.documents["findings.json"])),
    }
    changed_documents["findings.json"]["findings"][0]["base"]["compatible_with"] = [0]
    altered_private = replace(private_contents, documents=changed_documents)
    read_original = publisher.read_bundle

    def read_with_altered_finding(path, *, verify=True):
        if Path(path) == private_bundle:
            return altered_private
        return read_original(path, verify=verify)

    monkeypatch.setattr(publisher, "read_bundle", read_with_altered_finding)
    dest = tmp_path / "published"

    with pytest.raises(publisher.PublicationError) as caught:
        publisher.publish(
            source,
            dest,
            bundle=private_bundle,
            public_bundle=public_bundle,
            skip_reproduce=True,
        )

    assert caught.value.code == "public_counterpart_mismatch"
    assert str(private_bundle) not in str(caught.value)
    assert not dest.exists()


@pytest.mark.parametrize("terms_origin", [PermissionTermsOrigin.CATALOG, "default_unknown"])
def test_allowed_terms_without_evidence_do_not_block_unknown_assumption(
    tmp_path, monkeypatch, terms_origin
):
    def no_evidence(source_ids):
        return {
            source: PermissionSource("allowed", "allowed", terms_origin)
            for source in source_ids
        }

    monkeypatch.setattr("hhplab.results.runner.resolve_permission_sources", no_evidence)
    bundle = _run_bundle(tmp_path, "supports_claim")
    source, _, _ = publisher._read_source(_source(tmp_path, bundle))
    prepared = publisher.prepare_publication_bundle(source, bundle, skip_reproduce=True)
    assert prepared.permission_decisions["findings.json"]["sources"]


def _variant_configuration(override):
    return {
        **RECIPE_CONFIGURATION,
        "variants": [{"id": "alternative", "applies_to": ["fit"], "override": override}],
        "findings": [
            {**RECIPE_CONFIGURATION["findings"][0], "robustness": {"variants": ["alternative"]}}
        ],
    }


@pytest.mark.parametrize(
    ("case", "code"),
    [
        ("failed_run", "run_failed"),
        ("required_analysis_failed", "analysis_incomplete"),
        ("ambiguous_variant", "variant_ambiguous"),
        ("missing_description", "variant_description_missing"),
    ],
)
def test_failed_or_ambiguous_release_has_no_public_side_effects(tmp_path, case, code):
    configuration = (
        _variant_configuration({"inference": {"method": "classical"}})
        if case in {"ambiguous_variant", "missing_description"} else None
    )
    bundle = _run_bundle(tmp_path, "supports_claim", configuration=configuration)
    manifest = json.loads((bundle / "manifest.json").read_bytes())
    if case == "failed_run":
        manifest["execution_status"] = "failed"
    elif case == "required_analysis_failed":
        manifest["execution_status"] = "partial"
        manifest["analysis_statuses"]["fit@base"] = {
            "status": "failed",
            "errors": [
                ResultError(
                    code="test_failure", message="private details", scope="analysis"
                ).to_dict()
            ],
        }
    elif case == "ambiguous_variant":
        path = bundle / "findings.json"
        findings = json.loads(path.read_bytes())
        findings["findings"][0]["variants"]["alternative"].update(
            status="ambiguous_rule", label=None, reason="private variant evaluation detail"
        )
        contents = canonical_bytes(findings)
        path.write_bytes(contents)
        record = next(item for item in manifest["files"] if item["path"] == "findings.json")
        record.update(bytes=len(contents), sha256=hashlib.sha256(contents).hexdigest())
    _write_manifest(bundle, manifest)
    descriptions = {} if case == "missing_description" else {"alternative": "Alternate fit."}
    source = _source(tmp_path, bundle, variant_descriptions=descriptions)
    dest = tmp_path / "published"
    with pytest.raises(publisher.PublicationError) as caught:
        publisher.publish(source, dest, bundle=bundle, skip_reproduce=True)
    assert caught.value.code == code
    assert "private" not in str(caught.value)
    assert not dest.exists()


@pytest.mark.parametrize(
    ("override", "alternate_year", "execution", "robustness", "headline", "variant_verdict"),
    [
        pytest.param(
            {"sample.geographies": {"include": ["missing"]}},
            False, "partial", "incomplete", "supports_claim", None,
            id="unavailable",
        ),
        pytest.param(
            {"sample.years": {"from": SOURCE_YEARS[-1], "to": SOURCE_YEARS[-1]}},
            True, "complete", "fragile", "mixed", "no_meaningful_effect",
            id="fragile",
        ),
    ],
)
def test_publication_preserves_variant_meaning(
    tmp_path, override, alternate_year, execution, robustness, headline, variant_verdict
):
    bundle = _run_bundle(
        tmp_path,
        "supports_claim",
        configuration=_variant_configuration(override),
        alternate_year=alternate_year,
        expected_execution=execution,
    )
    source, _, _ = publisher._read_source(_source(
        tmp_path,
        bundle,
        variant_descriptions={"alternative": "Uses the declared alternative sample."},
    ))
    data = publisher.prepare_publication_bundle(source, bundle, skip_reproduce=True)
    finding = data.findings["effect"]
    assert finding.robustness_status == robustness
    assert finding.headline_verdict == headline
    assert finding.variants[0].evaluation.verdict == variant_verdict
    assert finding.variants[0].agrees is (None if variant_verdict is None else False)


def test_legacy_bundle_remains_readable_and_requests_rerun_for_publication(tmp_path):
    recipe = load_recipe(RECIPE_CONFIGURATION)
    original = yaml.safe_dump(RECIPE_CONFIGURATION).encode()
    plan = plan_results(recipe, original_recipe_bytes=original)
    RunLedger(tmp_path).create_lock(
        recipe_id=recipe.id,
        recipe_sha256=hashlib.sha256(original).hexdigest(),
        components=plan.component_hashes,
        spec_hash=plan.plan_sha256,
    )
    bundle = _run_bundle(tmp_path, "supports_claim")
    contents = read_bundle(bundle)
    files = tuple(item for item in contents.manifest.files if item["path"] != "permissions.json")
    legacy = tmp_path / "legacy"
    for record in files:
        path = legacy / record["path"]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes((bundle / record["path"]).read_bytes())
    manifest = replace(
        contents.manifest, files=files, bundle_format_version=LEGACY_BUNDLE_FORMAT_VERSION
    )
    _write_manifest(legacy, manifest.to_dict())
    source, _, _ = publisher._read_source(_source(tmp_path, legacy))

    assert read_bundle(legacy).permissions is None
    with pytest.raises(publisher.PublicationError, match="Re-run the recipe"):
        publisher.prepare_publication_bundle(source, legacy, skip_reproduce=True)
    rerun = _run_bundle(tmp_path, "supports_claim")
    source = _source(tmp_path, rerun)
    dest = tmp_path / "published"
    publisher.publish(source, dest, bundle=rerun, skip_reproduce=True)
    legacy_lock = read_bundle(legacy).manifest.lock_status.to_dict()
    assert _page(dest / "study")["lock_status"] == legacy_lock
    assert contents.manifest.lock_status.to_dict() == {"status": "matched"}


@pytest.mark.parametrize(
    ("reproducibility", "allow_failure", "expected"),
    [
        ("pass", False, "pass"),
        ("partial", False, "partial"),
        ("not_run", False, "not_run"),
        ("fail", False, "replay_failure"),
        ("fail", True, "fail"),
    ],
)
def test_public_reproducibility_status_and_reasons_are_safe(
    tmp_path, monkeypatch, reproducibility, allow_failure, expected
):
    bundle = _run_bundle(tmp_path, "supports_claim")
    source, _, _ = publisher._read_source(_source(tmp_path, bundle))
    sensitive = "/private/inputs/source-result.parquet"
    report = VerificationReport(
        "pass",
        reproducibility,
        unavailable=({"path": sensitive},) if reproducibility == "partial" else (),
        errors=(sensitive,),
    )
    monkeypatch.setattr(publisher, "verify_bundle", lambda _: report)
    if expected == "replay_failure":
        with pytest.raises(publisher.PublicationError) as caught:
            publisher.prepare_publication_bundle(source, bundle)
        assert caught.value.code == expected
        assert sensitive not in str(caught.value)
    else:
        parsed = publisher.prepare_publication_bundle(
            source, bundle, allow_reproducibility_failure=allow_failure
        )
        assert parsed.reproducibility == expected
        assert all(sensitive not in reason for reason in parsed.reproducibility_reasons)


def test_strict_numeric_lint_reports_but_does_not_publish(tmp_path):
    bundle = _run_bundle(tmp_path, "supports_claim")
    source = _source(tmp_path, bundle, narrative="The proportion was 0.43.")
    dest = tmp_path / "published"
    preview = publisher.publish(source, dest, bundle=bundle, dry_run=True, skip_reproduce=True)
    assert preview["warnings"]
    with pytest.raises(publisher.PublicationError):
        publisher.publish(source, dest, bundle=bundle, strict=True, skip_reproduce=True)
    assert not dest.exists()


def test_estimate_plot_csv_and_svg_match_public_bundle(tmp_path):
    pytest.importorskip("matplotlib")
    base_finding = RECIPE_CONFIGURATION["findings"][0]
    cited_finding = {
        **base_finding,
        "criteria_source": {
            **base_finding["criteria_source"],
            "stats": {"fit_r2": {"analysis": "fit", "stat": "r2"}},
        },
        "bands": [
            {
                **base_finding["bands"][0],
                "stat_gte": {"stat": "fit_r2", "value": {"param": "fit_floor"}},
            },
            base_finding["bands"][1],
        ],
    }
    configuration = {
        **RECIPE_CONFIGURATION,
        "parameters": {**RECIPE_CONFIGURATION["parameters"], "fit_floor": 0.5},
        "analyses": [{**RECIPE_CONFIGURATION["analyses"][0], "report": ["r2"]}],
        "findings": [{**base_finding, "id": "uncited"}, cited_finding],
    }
    bundle = _run_bundle(tmp_path, "supports_claim", configuration=configuration)
    source = _source(tmp_path, bundle, figures=[{"kind": "estimate_plot", "finding": "effect"}])
    dest = tmp_path / "published"
    publisher.publish(source, dest, bundle=bundle, skip_reproduce=True)
    published = dest / "study"
    plot, = (published / "figures").glob("*.svg")
    provenance = json.loads((published / "provenance.json").read_bytes())
    plot_artifact = next(item for item in provenance["artifacts"] if item["path"].endswith(".svg"))
    csv_path = plot_artifact["csv_path"]
    rows = list(csv.DictReader((published / csv_path).read_text().splitlines()))
    contents = read_bundle(bundle)
    estimate = next(
        row for row in contents.result_tables["regression_estimates"]
        if row["base_term"] == "x"
    )
    assert len(rows) == 1
    assert float(rows[0]["estimate"]) == estimate["estimate"]
    parsed = et.parse(plot).getroot()
    description = "".join(parsed.find("{http://www.w3.org/2000/svg}desc").itertext())
    assert f"{estimate['estimate']:.2f}" in description
    assert "CI" in description and "interval" in description
    assert "fit_r2 at least 0.50" in description
    _assert_numeric_provenance_matches(contents, provenance["result_values"])
    assert any(
        item["address"].startswith("recipe/resolved.json#/recipe/findings/1/bands/")
        for item in provenance["result_values"]
    )


def _assert_numeric_provenance_matches(contents, values):
    for record in values:
        address = record["address"]
        raw = record["raw_value"]
        if address.startswith("recipe/resolved.json#/"):
            location = contents.resolved_spec
            for part in address.split("#/", 1)[1].split("/"):
                location = location[int(part)] if isinstance(location, list) else location[part]
            assert raw == location
        elif ".parquet?" in address:
            path, query = address.split("?", 1)
            keys = parse_qsl(query)
            matching = [
                row for row in contents.result_tables[Path(path).stem]
                if all(row[key] == wanted for key, wanted in keys)
            ]
            row, = matching
            numeric = {key: value for key, value in raw.items() if isinstance(value, (int, float))}
            assert numeric == {key: row[key] for key in numeric}


def test_public_assets_exclude_restricted_values_and_annotation_details(tmp_path, monkeypatch):
    pytest.importorskip("matplotlib")
    private_detail = "researcher-only-annotation-detail"
    private_value = 987654321
    public_note = "One source caveat applies to the public estimate."
    unknown_source = "sensitive-data/unreviewed"
    unmatched_aggregate = "results/uncited-aggregate.json"

    def include_unreviewed_aggregate(path, payload):
        artifact = BundleArtifact(
            unmatched_aggregate,
            canonical_bytes({"value": private_value}),
            "aggregate",
            ArtifactLineage(unmatched_aggregate, (unknown_source,), ArtifactScope.AGGREGATE),
        )
        return write_bundle(path, replace(payload, artifacts=(*payload.artifacts, artifact)))

    original_resolver = __import__(
        "hhplab.results.runner", fromlist=["resolve_permission_sources"]
    ).resolve_permission_sources

    def mark_unreviewed_source_restricted(source_ids):
        permissions = original_resolver(source_ids)
        if unknown_source in permissions:
            permissions[unknown_source] = PermissionSource(
                "restricted", "restricted", PermissionTermsOrigin.REGISTRY,
            )
        return permissions

    monkeypatch.setattr(
        "hhplab.results.runner.resolve_permission_sources", mark_unreviewed_source_restricted,
    )
    monkeypatch.setattr("hhplab.results.runner.write_bundle", include_unreviewed_aggregate)
    configuration = {
        **RECIPE_CONFIGURATION,
        "datasets": {
            **RECIPE_CONFIGURATION["datasets"],
            "other_source": {
                "provider": "sensitive-data",
                "product": "unreviewed",
                "version": 1,
                "native_geometry": {"type": "coc", "vintage": 2024},
            },
        },
        "pipelines": [
            *RECIPE_CONFIGURATION["pipelines"],
            {"id": "other_build", "target": "target",
             "steps": [{"kind": "join", "datasets": ["other_source"]}]},
        ],
        "panels": {
            **RECIPE_CONFIGURATION["panels"],
            "other": {
                "ref": {"pipeline": "other_build", "output": "panel"},
                "geo_key": "geo_id",
                "time_key": "year",
            },
        },
        "annotations": [
            {
                "id": "source-caveat",
                "summary": private_detail,
                "text": f"{private_detail} {private_value}",
                "public_text": public_note,
                "scope": {"panels": ["panel"], "columns": ["y"]},
            }
        ],
        "results": {
            **RECIPE_CONFIGURATION["results"],
            "include_panels": ["panel", "other"],
        },
    }
    bundle = _run_bundle(
        tmp_path, "supports_claim", configuration=configuration, allow_unknown_aggregates=True,
        extra_panels={"other": pd.DataFrame(
            {"geo_id": ["s-00"], "year": [SOURCE_YEARS[0]], "value": [private_value]}
        )},
    )
    contents = read_bundle(bundle)
    assert "distribution_note" in contents.annotations
    assert not (bundle / "panels/other.parquet").exists()
    assert not (bundle / unmatched_aggregate).exists()
    recorded, = contents.permissions.parents_for_path(unmatched_aggregate)
    assert recorded.written_disposition.value == "withheld"
    assert recorded.strict_disposition.value == "withheld"
    with pytest.raises(publisher.PublicationError, match="required public artifact is unavailable"):
        publisher._permission_decision(contents, unmatched_aggregate)
    source = _source(tmp_path, bundle, figures=[{"kind": "estimate_plot", "finding": "effect"}])
    dest = tmp_path / "published"
    publisher.publish(source, dest, bundle=bundle, skip_reproduce=True)
    assets = _snapshot(dest)
    assert {Path(name).suffix for name in assets} == {".csv", ".json", ".md", ".svg"}
    assert public_note.rstrip(".").encode() in assets["study/index.md"]
    for contents_bytes in assets.values():
        assert private_detail.encode() not in contents_bytes
        assert str(private_value).encode() not in contents_bytes
        assert b"sensitive-data/unreviewed" not in contents_bytes


def test_existing_release_rejects_missing_change_note_and_publish_failure(tmp_path, monkeypatch):
    first = _run_bundle(tmp_path, "supports_claim")
    second = _run_bundle(tmp_path, "no_meaningful_effect")
    dest = tmp_path / "published"
    source = _source(tmp_path, first)
    publisher.publish(source, dest, bundle=first, skip_reproduce=True)
    original = _snapshot(dest)
    source = _source(tmp_path, second)

    with pytest.raises(publisher.PublicationError, match="change note"):
        publisher.publish(source, dest, bundle=second, skip_reproduce=True)
    assert _snapshot(dest) == original

    source = _source(tmp_path, second, change_note="Release for the second synthetic run.")
    cli = CliRunner()
    command_args = [
        "--publication", str(source), "--bundle", str(second), "--dest", str(dest),
        "--skip-reproduce", "--json",
    ]
    checked = cli.invoke(app, ["results", "publish-check", *command_args])
    dry = cli.invoke(app, ["results", "publish", *command_args, "--dry-run"])
    assert checked.exit_code == dry.exit_code == 0, (checked.output, dry.output)
    assert checked.output == dry.output
    assert _snapshot(dest) == original

    with pytest.raises(publisher.PublicationError, match="staged release"):
        publisher._atomic_move(tmp_path / "absent-stage", dest / "study", replace_release=True)
    assert _snapshot(dest) == original
    atomic_move = publisher._atomic_move

    def fail_before_commit(*args, **kwargs):
        raise publisher.PublicationError("injected_failure", "Activation interrupted.")

    monkeypatch.setattr(publisher, "_atomic_move", fail_before_commit)
    with pytest.raises(publisher.PublicationError, match="interrupted"):
        publisher.publish(source, dest, bundle=second, skip_reproduce=True)
    assert _snapshot(dest) == original
    monkeypatch.setattr(publisher, "_atomic_move", atomic_move)
    publisher.publish(source, dest, bundle=second, skip_reproduce=True)
    history = _page(dest / "study")["history"]
    assert [entry["headline_verdict"] for entry in history] == [
        "supports_claim", "no_meaningful_effect"
    ]


def test_retraction_and_index_use_committed_state_without_the_old_bundle(tmp_path):
    bundle = _run_bundle(tmp_path, "supports_claim")
    dest = tmp_path / "published"
    source = _source(tmp_path, bundle)
    publisher.publish(source, dest, bundle=bundle, skip_reproduce=True)
    source = _source(
        tmp_path,
        bundle,
        status="retracted",
        bundle=None,
        findings=[],
        primary_finding=None,
        retraction_note="Permission for this release was withdrawn.",
        change_note="Withdrawn release.",
    )
    bundle.rename(tmp_path / "archived-bundle")
    publisher.publish(source, dest)
    artifacts = _snapshot(dest / "study")
    assert set(artifacts) == {"index.md", "provenance.json"}
    assert "example.org" not in artifacts["index.md"].decode()
    assert "hhplab:renderer-" not in artifacts["index.md"].decode()
    assert bundle.name not in artifacts["provenance.json"].decode()
    history = _page(dest / "study")["history"]
    assert history[0].keys() == {"published_at", "status"}
    assert history[-1]["status"] == "retracted"
    result = publisher.publish_index(dest)
    assert result["findings"][0]["headline_verdict"] is None
    assert result["findings"][0]["status"] == "retracted"
    index = (dest / "findings-index.json").read_bytes()
    publisher.publish_index(dest)
    assert (dest / "findings-index.json").read_bytes() == index
    with pytest.raises(publisher.PublicationError, match="retracted"):
        publisher.publish(source, dest)


def test_concurrent_updates_have_one_ordered_history(tmp_path):
    bundle = _run_bundle(tmp_path, "supports_claim")
    source = _source(tmp_path, bundle)
    dest = tmp_path / "published"

    def commit():
        return publisher.publish(source, dest, bundle=bundle, skip_reproduce=True)

    with ThreadPoolExecutor(max_workers=2) as workers:
        first = workers.submit(commit)
        second = workers.submit(commit)
        assert first.result()["status"] == second.result()["status"] == "ok"
    history = _page(dest / "study")["history"]
    assert len(history) == 2
    assert history[0]["published_at"] <= history[1]["published_at"]


def test_supersession_rejects_cycles_and_path_escapes(tmp_path):
    bundle = _run_bundle(tmp_path, "supports_claim")
    dest = tmp_path / "published"
    first = _source(tmp_path, bundle)
    second = _source(tmp_path, bundle, slug="replacement")
    publisher.publish(first, dest, bundle=bundle, skip_reproduce=True)
    publisher.publish(second, dest, bundle=bundle, skip_reproduce=True)
    forward = _source(
        tmp_path, bundle, status="superseded", superseded_by="replacement", change_note="Updated."
    )
    publisher.publish(forward, dest, bundle=bundle, skip_reproduce=True)
    original = _snapshot(dest)
    backward = _source(
        tmp_path, bundle, slug="replacement", status="superseded",
        superseded_by="study", change_note="Updated.",
    )
    with pytest.raises(publisher.PublicationError, match="cycle"):
        publisher.publish(backward, dest, bundle=bundle, dry_run=True, skip_reproduce=True)
    with pytest.raises(publisher.PublicationError, match="contained"):
        publisher.publish(first, dest / ".." / "outside", bundle=bundle, dry_run=True)
    assert _snapshot(dest) == original

    retirement = _source(
        tmp_path, bundle, slug="replacement", status="retracted", bundle=None, findings=[],
        primary_finding=None, retraction_note="Replacement withdrawn.", change_note="Withdrawn.",
    )
    publisher.publish(retirement, dest)
    entries = {entry["slug"]: entry for entry in publisher.publish_index(dest)["findings"]}
    assert entries["study"]["superseded_by"] == "replacement"
    assert entries["study"]["replacement_status"] == "retracted"
    assert entries["replacement"]["supersedes"] == ["study"]
