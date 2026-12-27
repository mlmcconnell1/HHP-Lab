"""Portable results bundle integrity, replay paths, and redistribution tests."""

from __future__ import annotations

import copy
import hashlib
import json
from dataclasses import replace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import hhplab.results.bundle as bundle_module
from hhplab.results.bundle import (
    BundleArtifact,
    BundleError,
    BundlePayload,
    BundleWriter,
    read_bundle,
    read_bundle_permissions,
)
from hhplab.results.lineage import ArtifactLineage
from hhplab.schema.redistribution import (
    ArtifactScope,
    LicensePolicy,
    LicenseRule,
    PermissionSource,
    PermissionTermsOrigin,
    RedistributionEvidence,
    RuleStatus,
    SourceRedistribution,
    UseCategory,
)
from hhplab.schema.results import (
    LEGACY_BUNDLE_FORMAT_VERSION,
    AnalysisStatus,
    AnalysisStatusRecord,
    DiagnosticsStatus,
    DistributionStatus,
    ExecutionStatus,
    FindingsStatus,
    InputIdentity,
    LockStatus,
    ResultError,
    StatusFields,
    Tolerance,
)
from hhplab.storage.provenance import PROVENANCE_KEY, ProvenanceBlock

UTC_TIMESTAMP = "2026-10-20T12:00:00Z"
HASH_A = "a" * 64
HASH_B = "b" * 64
PUBLIC = SourceRedistribution("allowed", "allowed")
ROW_RESTRICTED = SourceRedistribution("restricted", "allowed")
AGGREGATE_RESTRICTED = SourceRedistribution("allowed", "restricted")


def test_nullable_integer_result_columns_keep_integer_parquet_type():
    clustered = dict(RESULT_ROWS["regression_fit"][0])
    unclustered = {**clustered, "variant": "hc1", "n_clusters": None}
    contents = bundle_module._result_table_parquet("regression_fit", [clustered, unclustered])
    table = pq.read_table(pa.BufferReader(contents))
    assert table.schema.field("n_clusters").type == pa.int64()
    assert table.to_pylist() == [clustered, unclustered]


def test_empty_result_table_retains_canonical_types():
    contents = bundle_module._result_table_parquet("regression_fit", [])
    table = pq.read_table(pa.BufferReader(contents))
    assert table.schema.field("n_clusters").type == pa.int64()
    assert table.schema.field("absorbed").type == pa.list_(pa.string())
    assert table.to_pylist() == []
    provenance = ProvenanceBlock.from_json(table.schema.metadata[PROVENANCE_KEY].decode())
    assert provenance.extra["bundle_format_version"] == bundle_module.BUNDLE_FORMAT_VERSION


RESULT_ROWS = {
    "regression_estimates": [
        {
            "analysis": "fit",
            "variant": "base",
            "term": "x",
            "base_term": "x",
            "role": "predictor",
            "estimate": 12345.0,
            "se": 0.1,
            "df": 9.0,
            "ci_lo": 12344.8,
            "ci_hi": 12345.2,
            "ci_level": 0.95,
            "ci_method": "wald",
            "p": 0.01,
            "p_status": "evaluated",
            "p_reason": None,
            "inference_method": "classical",
        }
    ],
    "regression_fit": [
        {
            "analysis": "fit",
            "variant": "base",
            "sample_source": "main@base",
            "n": 12,
            "n_clusters": 4,
            "design_rank": 3,
            "k_dof": 3,
            "df_resid": 9,
            "r2": 0.4,
            "r2_status": "evaluated",
            "r2_reason": None,
            "r2_within": 0.2,
            "r2_within_status": "evaluated",
            "r2_within_reason": None,
            "absorbed": ["year"],
            "adjusted_r_squared": 0.2666666666666667,
            "adjusted_r_squared_status": "evaluated",
            "adjusted_r_squared_reason": None,
        }
    ],
    "descriptive_stats": [
        {
            "analysis": "summary",
            "variant": "base",
            "column": "value",
            "group": "{}",
            "stat": "mean",
            "value": 4.5,
            "status": "evaluated",
            "reason": None,
        }
    ],
    "correlations": [
        {
            "analysis": "corr",
            "variant": "base",
            "col_a": "x",
            "col_b": "y",
            "kind": "pearson",
            "r": 0.2,
            "partial_controls": [],
            "control_rank": 0,
            "df": 10,
            "p": 0.53313536,
            "p_status": "evaluated",
            "p_reason": None,
            "n": 12,
            "status": "evaluated",
            "reason": None,
        }
    ],
}


def _parquet_bytes(frame: pd.DataFrame) -> bytes:
    table = pa.Table.from_pandas(frame, preserve_index=False)
    metadata = dict(table.schema.metadata or {})
    metadata[PROVENANCE_KEY] = (
        ProvenanceBlock(extra={"dataset_type": "test_input", "row_count": len(frame)})
        .to_json()
        .encode("utf-8")
    )
    output = pa.BufferOutputStream()
    pq.write_table(table.replace_schema_metadata(metadata), output)
    return output.getvalue().to_pybytes()


def _payload(
    *,
    source_terms=None,
    source_permissions=None,
    private=False,
    allow_unknown_aggregates=False,
) -> BundlePayload:
    source_terms = source_terms or {"panel-source": PUBLIC, "aggregate-source": PUBLIC}
    artifacts = (
        BundleArtifact(
            "panels/cbsa.parquet",
            _parquet_bytes(pd.DataFrame({"geo_id": ["x"], "year": [2020], "value": [7.0]})),
            "panel",
            ArtifactLineage("panels/cbsa.parquet", ("panel-source",), ArtifactScope.ROW_LEVEL),
        ),
        BundleArtifact(
            "derived/cbsa.parquet",
            _parquet_bytes(pd.DataFrame({"geo_id": ["x"], "year": [2020], "change": [1.0]})),
            "derived",
            ArtifactLineage("derived/cbsa.parquet", ("panel-source",), ArtifactScope.ROW_LEVEL),
        ),
        BundleArtifact(
            "samples/fit@base.parquet",
            _parquet_bytes(
                pd.DataFrame(
                    {"geo_id": ["x"], "year": [2020], "included": [True], "reason": [None]}
                )
            ),
            "sample",
            ArtifactLineage(
                "samples/fit@base.parquet", ("panel-source",), ArtifactScope.ROW_LEVEL
            ),
        ),
    )
    tables = copy.deepcopy(RESULT_ROWS)
    tables["lagged_associations"] = []
    return BundlePayload(
        recipe_id="portable-demo",
        run_id="run-abc",
        created_at=UTC_TIMESTAMP,
        original_recipe=b"version: 2\nid: portable-demo\n# submitted bytes\n",
        recipe={
            "version": 2,
            "id": "portable-demo",
            "panels": {},
            "derive": [{"id": "change", "expression": "value"}],
        },
        plan={
            "analysis_keys": ["fit@base"],
            "analyses": [
                {
                    "result_key": "fit@base",
                    "panel_name": "cbsa",
                    "required_columns": ["value"],
                    "geo_key": "geo_id",
                    "time_key": "year",
                }
            ],
            "panels": [{"name": "cbsa", "geo_key": "geo_id", "time_key": "year"}],
        },
        statuses=StatusFields(
            ExecutionStatus.COMPLETE,
            DiagnosticsStatus.PASS,
            FindingsStatus.ALL_EVALUATED,
            DistributionStatus.FULL,
        ),
        analysis_statuses={
            "fit@base": AnalysisStatusRecord(AnalysisStatus.COMPLETE),
        },
        spec_hash=HASH_A,
        component_hashes={"analysis": HASH_B},
        lock_status=LockStatus.from_value("unlocked"),
        input_identities=(InputIdentity("cbsa", HASH_A, {"pit": "2024"}, HASH_B),),
        artifacts=artifacts,
        result_tables=tables,
        result_table_lineage={
            name: ArtifactLineage(
                bundle_module.RESULT_TABLE_PATHS[name],
                ("aggregate-source",),
                ArtifactScope.AGGREGATE,
            )
            for name in bundle_module.RESULT_TABLE_NAMES
        },
        source_terms=source_terms,
        source_permissions=source_permissions or {},
        report_payload={
            "title": "Portable synthetic results",
            "analyses": {
                "fit@base": {
                    "status": "complete",
                    "regression_estimates": tables["regression_estimates"],
                    "regression_fit": tables["regression_fit"][0],
                }
            },
            "diagnostics": {"records": [{"value": 54321.0}]},
            "findings": {"records": []},
            "exclusions": [],
            "errors": [],
            "limitations": [],
            "withheld": [],
        },
        report_tables=tables,
        report_lineage=ArtifactLineage(
            "report/index.html", ("aggregate-source",), ArtifactScope.AGGREGATE
        ),
        input_measures={"cbsa": {"population": {"unit": "persons"}}},
        measures={
            "version": 1,
            "panels": {
                "measures": [
                    {"panel": "cbsa", "column": column, "source_lineage": ["panel-source"]}
                    for column in ("geo_id", "year", "value", "change")
                ]
            },
        },
        tolerance=Tolerance(1e-10, 1e-9),
        private=private,
        allow_unknown_aggregates=allow_unknown_aggregates,
    )


def test_bundle_roundtrip_hashes_schemas_and_relative_replay_paths(tmp_path):
    source = _payload()
    result = BundleWriter(tmp_path / "bundle").write(source)

    assert result.manifest.files
    assert "manifest.json" not in {item["path"] for item in result.manifest.files}
    assert "manifest.sha256" not in {item["path"] for item in result.manifest.files}
    for item in result.manifest.files:
        assert not item["path"].startswith("/")
        contents = (tmp_path / "bundle" / item["path"]).read_bytes()
        assert hashlib.sha256(contents).hexdigest() == item["sha256"]
    assert (tmp_path / "bundle" / "recipe" / "original.yaml").read_bytes() == source.original_recipe

    moved = tmp_path / "moved-bundle"
    (tmp_path / "bundle").rename(moved)
    loaded = read_bundle(moved)
    assert loaded.execution["panels"] == {"cbsa": "panels/cbsa.parquet"}
    assert loaded.execution["derived"] == {"cbsa": "derived/cbsa.parquet"}
    assert loaded.execution["samples"] == {"fit@base": "samples/fit@base.parquet"}
    assert loaded.execution["input_measures"]["cbsa"]["population"]["unit"] == "persons"
    assert loaded.execution["tolerance"] == {"atol": 1e-10, "rtol": 1e-9}
    assert loaded.result_tables == source.result_tables
    assert "results/lagged_associations.parquet" in {
        item["path"] for item in result.manifest.files
    }
    assert not any(item["path"].startswith("figures/") for item in result.manifest.files)
    assert (moved / "tables" / "lagged_associations.csv").is_file()
    assert (moved / "tables" / "lagged_associations.html").is_file()
    assert loaded.permissions is not None
    assert loaded.manifest_sha256 == result.manifest_sha256
    assert loaded.measures == source.measures
    assert loaded.annotations == source.annotations
    assert "permissions.json" in {item["path"] for item in result.manifest.files}
    assert (
        loaded.permissions.sources["aggregate-source"].terms_origin
        is PermissionTermsOrigin.DEFAULT_UNKNOWN
    )
    resolved, execution, panel_frames = loaded.load_replay_inputs()
    assert resolved["recipe"]["id"] == "portable-demo"
    assert execution["spec_hash"] == HASH_A
    assert panel_frames["cbsa"].to_dict(orient="records") == [
        {"geo_id": "x", "year": 2020, "value": 7.0}
    ]


def test_declared_figure_is_offline_lineaged_and_inventory_hashed(tmp_path):
    source = _payload(source_terms={
        "panel-source": PUBLIC, "aggregate-source": PUBLIC, "regression-source": PUBLIC,
    })
    table_lineage = dict(source.result_table_lineage)
    table_lineage["regression_estimates"] = ArtifactLineage(
        bundle_module.RESULT_TABLE_PATHS["regression_estimates"],
        ("regression-source",), ArtifactScope.AGGREGATE,
    )
    source = replace(
        source,
        result_table_lineage=table_lineage,
        figures=(
            {
                "id": "main-estimates",
                "kind": "estimate_plot",
                "analysis": "fit",
                "variant": "base",
                "title": "Estimated effects",
            },
        ),
        figure_lineage={
            "main-estimates": ArtifactLineage(
                "figures/main-estimates.svg",
                ("aggregate-source",),
                ArtifactScope.AGGREGATE,
            )
        },
    )
    result = BundleWriter(tmp_path / "figured").write(source)

    paths = {item["path"] for item in result.manifest.files}
    assert {"figures/main-estimates.svg", "figures/main-estimates.json"} <= paths
    html = (tmp_path / "figured" / "report" / "index.html").read_text()
    assert "../figures/main-estimates.svg" in html
    assert "<script" not in html
    for record in result.manifest.files:
        contents = (tmp_path / "figured" / record["path"]).read_bytes()
        assert hashlib.sha256(contents).hexdigest() == record["sha256"]
    figure_records = {
        item["path"]: item
        for item in result.manifest.files
        if item["path"].startswith("figures/")
    }
    assert figure_records["figures/main-estimates.svg"]["role"] == "figure"
    assert "aggregate-source" in source.figure_lineage["main-estimates"].sources
    permission_by_path = {
        item.path: item for item in read_bundle(tmp_path / "figured").permissions.artifacts
    }
    assert permission_by_path["figures/main-estimates.svg"].sources == (
        "aggregate-source", "regression-source"
    )


def test_denied_figure_and_its_companions_are_not_written(tmp_path):
    source = _payload(source_terms={
        "panel-source": PUBLIC,
        "aggregate-source": PUBLIC,
        "denied-source": SourceRedistribution("restricted", "restricted"),
    })
    source = replace(
        source,
        figures=({"id": "private-estimates", "kind": "estimate_plot", "analysis": "fit"},),
        figure_lineage={"private-estimates": ArtifactLineage(
            "figures/private-estimates.svg", ("denied-source",), ArtifactScope.ROW_LEVEL,
            companions=("figures/private-sidecar.json",),
        )},
    )
    root = tmp_path / "denied-figure"
    result = BundleWriter(root).write(source)

    paths = {item["path"] for item in result.manifest.files}
    assert not any(path.startswith("figures/") for path in paths)
    assert not (root / "figures" / "private-estimates.svg").exists()
    assert not (root / "figures" / "private-estimates.json").exists()
    assert not (root / "figures" / "private-sidecar.json").exists()
    assert "withheld under source redistribution terms" in (
        root / "report" / "index.html"
    ).read_text()


def test_four_table_recipe_remains_writable_without_lagged_table(tmp_path):
    source = _payload()
    result_tables = dict(source.result_tables)
    report_tables = dict(source.report_tables)
    result_tables.pop("lagged_associations")
    report_tables.pop("lagged_associations")
    source = replace(source, result_tables=result_tables, report_tables=report_tables)

    result = BundleWriter(tmp_path / "four-table").write(source)

    paths = {item["path"] for item in result.manifest.files}
    assert "results/lagged_associations.parquet" not in paths
    assert not (tmp_path / "four-table" / "tables" / "lagged_associations.csv").exists()


def test_legacy_reader_accepts_bundles_without_permission_measure_or_annotation_docs(tmp_path):
    current_root = tmp_path / "current"
    current = BundleWriter(current_root).write(_payload())
    omitted = {"permissions.json", "measures.json", "annotations.json"}
    legacy_files = tuple(item for item in current.manifest.files if item["path"] not in omitted)
    legacy_manifest = replace(
        current.manifest,
        bundle_format_version=LEGACY_BUNDLE_FORMAT_VERSION,
        files=legacy_files,
    )
    legacy_root = tmp_path / "legacy"
    legacy_root.mkdir()
    for item in legacy_files:
        source_path = current_root / item["path"]
        target_path = legacy_root / item["path"]
        target_path.parent.mkdir(parents=True, exist_ok=True)
        target_path.write_bytes(source_path.read_bytes())
    manifest_bytes = bundle_module.canonical_bytes(legacy_manifest.to_dict())
    (legacy_root / "manifest.json").write_bytes(manifest_bytes)
    manifest_sha256 = hashlib.sha256(manifest_bytes).hexdigest()
    (legacy_root / "manifest.sha256").write_text(
        f"{manifest_sha256}  manifest.json\n", encoding="utf-8"
    )

    loaded = read_bundle(legacy_root)

    assert loaded.permissions is None
    assert loaded.measures == {}
    assert loaded.annotations == {}
    assert loaded.manifest_sha256 == manifest_sha256


def test_permissions_record_is_inventoried_and_binds_every_policy_artifact(tmp_path):
    result = BundleWriter(tmp_path / "bundle").write(_payload())
    loaded = read_bundle(tmp_path / "bundle")

    assert loaded.permissions is not None
    permission_paths = {item.path for item in loaded.permissions.artifacts}
    assert "permissions.json" in permission_paths
    assert "results/results.json" in permission_paths
    assert "report/index.html" in permission_paths
    report = next(
        item for item in loaded.permissions.artifacts if item.path == "report/index.html"
    )
    assert "tables/coefficients.csv" in report.companions
    assert loaded.permissions.sources["panel-source"].evidence == ()
    assert (
        loaded.permissions.sources["panel-source"].terms_origin
        is PermissionTermsOrigin.DEFAULT_UNKNOWN
    )
    assert result.manifest_sha256 == loaded.manifest_sha256


def test_permissions_artifact_path_is_reserved(tmp_path):
    payload = _payload()
    artifact = BundleArtifact(
        "permissions.json",
        b"{}",
        "permission-override",
        ArtifactLineage("permissions.json", ("aggregate-source",), ArtifactScope.AGGREGATE),
    )
    payload = replace(payload, artifacts=(*payload.artifacts, artifact))

    with pytest.raises(BundleError, match="reserved by bundle format"):
        BundleWriter(tmp_path / "bundle").write(payload)
    assert not (tmp_path / "bundle").exists()


def _permission_source(terms: SourceRedistribution) -> PermissionSource:
    return PermissionSource(
        terms.row_level,
        terms.aggregate,
        PermissionTermsOrigin.CATALOG,
        (
            RedistributionEvidence(
                "https://example.org/terms", "2026-11-20", "synthetic test source"
            ),
        ),
    )


@pytest.mark.parametrize(
    ("aggregate_terms", "expected_strict", "expected_written", "included"),
    [
        pytest.param(PUBLIC, "included", "included", True, id="eligible"),
        pytest.param(AGGREGATE_RESTRICTED, "withheld", "withheld", False, id="denied"),
    ],
)
def test_permissions_record_matches_eligible_and_denied_artifacts(
    tmp_path, aggregate_terms, expected_strict, expected_written, included
):
    payload = _payload(
        source_terms={"panel-source": PUBLIC, "aggregate-source": aggregate_terms},
        source_permissions={
            "panel-source": _permission_source(PUBLIC),
            "aggregate-source": _permission_source(aggregate_terms),
        },
    )
    result = BundleWriter(tmp_path / "bundle").write(payload)
    loaded = read_bundle(tmp_path / "bundle")
    estimate = next(
        item
        for item in loaded.permissions.artifacts
        if item.path == "results/regression_estimates.parquet"
    )

    assert estimate.strict_disposition.value == expected_strict
    assert estimate.written_disposition.value == expected_written
    assert (estimate.path in {item["path"] for item in result.manifest.files}) is included
    assert (
        loaded.permissions.sources["aggregate-source"].terms_origin
        is PermissionTermsOrigin.CATALOG
    )
    assert loaded.permissions.sources["aggregate-source"].evidence


def test_permission_reader_rejects_missing_or_invalid_record(tmp_path):
    result = BundleWriter(tmp_path / "bundle").write(_payload())
    without_record = replace(
        result.manifest,
        files=tuple(item for item in result.manifest.files if item["path"] != "permissions.json"),
    )
    with pytest.raises(BundleError, match="requires exactly one inventoried permissions.json"):
        read_bundle_permissions(tmp_path / "bundle", without_record)

    permission_path = tmp_path / "bundle" / "permissions.json"
    invalid_document = json.loads(permission_path.read_bytes())
    invalid_document["schema_version"] = "permissions/unknown"
    invalid_bytes = bundle_module.canonical_bytes(invalid_document)
    permission_path.write_bytes(invalid_bytes)
    updated_files = []
    for item in result.manifest.files:
        updated = dict(item)
        if updated["path"] == "permissions.json":
            updated["bytes"] = len(invalid_bytes)
            updated["sha256"] = hashlib.sha256(invalid_bytes).hexdigest()
        updated_files.append(updated)
    invalid_manifest = replace(result.manifest, files=tuple(updated_files))
    with pytest.raises(BundleError, match="invalid permissions.json"):
        read_bundle_permissions(tmp_path / "bundle", invalid_manifest)


def test_permission_reader_checks_private_flag_and_inventory_parent_coverage(tmp_path):
    result = BundleWriter(tmp_path / "bundle").write(_payload(private=True))
    wrong_private = replace(
        result.manifest,
        private=False,
        statuses=replace(result.manifest.statuses, distribution_status=DistributionStatus.FULL),
    )
    with pytest.raises(BundleError, match="private flag does not match"):
        read_bundle_permissions(tmp_path / "bundle", wrong_private)

    orphan_record = {
        "path": "orphan.txt",
        "sha256": hashlib.sha256(b"").hexdigest(),
        "bytes": 0,
        "role": "artifact",
    }
    manifest_with_orphan = replace(
        result.manifest, files=(*result.manifest.files, orphan_record)
    )
    with pytest.raises(BundleError, match="no artifact parent.*orphan.txt"):
        read_bundle_permissions(tmp_path / "bundle", manifest_with_orphan)


def test_permission_reader_rejects_sample_scope_and_forged_withheld_row_file(tmp_path):
    scoped_root = tmp_path / "scope"
    scoped = BundleWriter(scoped_root).write(_payload())
    permission_path = scoped_root / "permissions.json"
    permission_document = json.loads(permission_path.read_bytes())
    sample = next(
        item for item in permission_document["artifacts"]
        if item["path"] == "samples/fit@base.parquet"
    )
    sample["scope"] = "sample"
    permission_bytes = bundle_module.canonical_bytes(permission_document)
    permission_path.write_bytes(permission_bytes)
    scoped_files = tuple(
        {
            **item,
            "bytes": len(permission_bytes),
            "sha256": hashlib.sha256(permission_bytes).hexdigest(),
        }
        if item["path"] == "permissions.json"
        else item
        for item in scoped.manifest.files
    )
    with pytest.raises(BundleError, match="must classify.*as row_level"):
        read_bundle_permissions(scoped_root, replace(scoped.manifest, files=scoped_files))

    denied_root = tmp_path / "denied"
    denied = BundleWriter(denied_root).write(
        _payload(source_terms={"panel-source": ROW_RESTRICTED, "aggregate-source": PUBLIC})
    )
    sample_path = "samples/fit@base.parquet"
    forged_contents = _parquet_bytes(
        pd.DataFrame({"geo_id": ["x"], "year": [2020], "included": [True], "reason": [None]})
    )
    forged_path = denied_root / sample_path
    forged_path.parent.mkdir(parents=True)
    forged_path.write_bytes(forged_contents)
    forged_record = {
        "path": sample_path,
        "sha256": hashlib.sha256(forged_contents).hexdigest(),
        "bytes": len(forged_contents),
        "role": "sample",
    }
    with pytest.raises(BundleError, match="marks inventoried row-level path.*as withheld"):
        read_bundle_permissions(
            denied_root,
            replace(denied.manifest, files=(*denied.manifest.files, forged_record)),
        )


def test_conflicting_source_terms_fail_before_creating_bundle(tmp_path):
    payload = _payload(
        source_terms={"panel-source": PUBLIC, "aggregate-source": AGGREGATE_RESTRICTED},
        source_permissions={"aggregate-source": _permission_source(PUBLIC)},
    )
    target = tmp_path / "bundle"

    with pytest.raises(BundleError, match="source term mismatch for 'aggregate-source'"):
        BundleWriter(target).write(payload)
    assert not target.exists()


def test_restricted_row_level_files_are_withheld_without_hiding_allowed_aggregates(tmp_path):
    result = BundleWriter(tmp_path / "bundle").write(
        _payload(source_terms={"panel-source": ROW_RESTRICTED, "aggregate-source": PUBLIC})
    )

    paths = {item["path"] for item in result.manifest.files}
    assert "panels/cbsa.parquet" not in paths
    assert "derived/cbsa.parquet" not in paths
    assert "samples/fit@base.parquet" not in paths
    assert "results/regression_estimates.parquet" in paths
    assert result.manifest.statuses.distribution_status is DistributionStatus.WITHHELD
    loaded = read_bundle(tmp_path / "bundle")
    assert loaded.execution["panels"] == {}
    assert "regression_estimates" in loaded.result_tables
    assert loaded.documents["withheld.json"]["withheld"]
    assert "12345" in (tmp_path / "bundle" / "report" / "index.html").read_text()


def test_zori_denominator_lineage_withholds_derived_and_sample_artifacts(tmp_path):
    zori_terms = SourceRedistribution("restricted", "restricted")
    payload = _payload(
        source_terms={
            "panel-source": PUBLIC,
            "aggregate-source": PUBLIC,
            "zori": zori_terms,
        }
    )
    artifacts = tuple(
        replace(
            artifact,
            lineage=ArtifactLineage(
                artifact.path,
                tuple(sorted(set(artifact.lineage.sources) | {"zori"})),
                ArtifactScope.ROW_LEVEL,
                artifact.lineage.replay_dependencies,
                artifact.lineage.companions,
                transformations=(
                    "per_capita", "reconstructable:panel-source", "reconstructable:zori"
                ),
                use_category="transformed_observations",
            ),
        )
        if artifact.path.startswith(("derived/", "samples/"))
        else artifact
        for artifact in payload.artifacts
    )
    measures = copy.deepcopy(payload.measures)
    measures["panels"]["measures"].append(
        {"panel": "cbsa", "column": "population", "source_lineage": ["zori"]}
    )
    measures["panels"]["measures"][-2]["source_lineage"] = ["panel-source", "zori"]
    result = BundleWriter(tmp_path / "zori-denominator").write(
        replace(
            payload,
            artifacts=artifacts,
            recipe={
                **payload.recipe,
                "derive": [
                    {"id": "change", "op": "per_capita", "of": "value", "pop": "population"}
                ],
            },
            plan={
                **payload.plan,
                "analyses": [
                    {**payload.plan["analyses"][0], "required_columns": ["change"]}
                ],
            },
            measures=measures,
        )
    )

    paths = {item["path"] for item in result.manifest.files}
    assert "derived/cbsa.parquet" not in paths
    assert "samples/fit@base.parquet" not in paths
    withheld_by_path = {
        item["path"]: item
        for item in json.loads(
            (tmp_path / "zori-denominator" / "withheld.json").read_bytes()
        )["withheld"]
    }
    for path in ("derived/cbsa.parquet", "samples/fit@base.parquet"):
        assert "zori" in withheld_by_path[path]["sources"]
    permission_by_path = {
        item.path: item
        for item in read_bundle(tmp_path / "zori-denominator").permissions.artifacts
    }
    assert permission_by_path["derived/cbsa.parquet"].sources == ("panel-source", "zori")
    assert permission_by_path["samples/fit@base.parquet"].sources == ("panel-source", "zori")


def test_denied_aggregate_data_never_reaches_json_or_html(tmp_path):
    payload = _payload(
        source_terms={"panel-source": ROW_RESTRICTED, "aggregate-source": AGGREGATE_RESTRICTED}
    )
    result = BundleWriter(tmp_path / "bundle").write(payload)
    paths = {item["path"] for item in result.manifest.files}

    assert "results/regression_estimates.parquet" not in paths
    assert "results/results.json" in paths
    assert "diagnostics.json" not in paths
    assert "findings.json" not in paths
    html = (tmp_path / "bundle" / "report" / "index.html").read_text()
    assert "12345" not in html
    assert "54321" not in html
    assert b"12345" not in (tmp_path / "bundle" / "results" / "results.json").read_bytes()
    assert "Withheld under source redistribution terms" in html
    assert result.manifest.statuses.distribution_status is DistributionStatus.WITHHELD
    assert result.withheld_paths
    permissions = read_bundle(tmp_path / "bundle").permissions
    status_report = next(
        item for item in permissions.artifacts if item.path == "report/index.html"
    )
    assert status_report.scope is ArtifactScope.AGGREGATE
    assert status_report.strict_disposition.value == "withheld"
    assert status_report.written_disposition.value == "withheld"
    assert "tables/coefficients.csv" in status_report.companions
    withheld_paths = {
        item["path"]
        for item in read_bundle(tmp_path / "bundle").documents["withheld.json"]["withheld"]
    }
    assert "README.md" not in withheld_paths


def test_unknown_aggregate_is_assumed_permitted_and_private_includes_restricted_rows(tmp_path):
    unknown = SourceRedistribution("unknown", "unknown")
    withheld = BundleWriter(tmp_path / "unknown").write(
        _payload(source_terms={"aggregate-source": unknown})
    )
    assert "results/regression_estimates.parquet" in {
        item["path"] for item in withheld.manifest.files
    }

    allowed = BundleWriter(tmp_path / "override").write(
        _payload(source_terms={"aggregate-source": unknown}, allow_unknown_aggregates=True)
    )
    assert "results/regression_estimates.parquet" in {
        item["path"] for item in allowed.manifest.files
    }
    allowed_record = read_bundle(tmp_path / "override").permissions
    allowed_estimate = next(
        item
        for item in allowed_record.artifacts
        if item.path == "results/regression_estimates.parquet"
    )
    assert allowed_estimate.strict_disposition.value == "included"
    assert allowed_estimate.written_disposition.value == "included"

    private = BundleWriter(tmp_path / "private").write(
        _payload(
            source_terms={"panel-source": ROW_RESTRICTED, "aggregate-source": AGGREGATE_RESTRICTED},
            private=True,
        )
    )
    assert private.manifest.private is True
    assert private.manifest.statuses.distribution_status is DistributionStatus.PRIVATE
    assert "panels/cbsa.parquet" in {item["path"] for item in private.manifest.files}


def test_frozen_model_output_policy_withholds_companions_and_replays(tmp_path):
    policy = LicensePolicy("reviewed/2026-12", (
        LicenseRule("model-deny", "aggregate-source", UseCategory.MODEL_OUTPUTS,
                    RuleStatus.RESTRICTED),
    ))
    payload = replace(
        _payload(source_terms={"panel-source": PUBLIC, "aggregate-source": PUBLIC}),
        license_policy=policy,
    )
    result = BundleWriter(tmp_path / "bundle").write(payload)
    paths = {item["path"] for item in result.manifest.files}
    assert "results/regression_estimates.parquet" not in paths
    assert "tables/coefficients.csv" not in paths
    loaded = read_bundle(tmp_path / "bundle")
    estimate = next(
        item for item in loaded.permissions.artifacts
        if item.path == "results/regression_estimates.parquet"
    )
    assert estimate.strict_use_decision.use is UseCategory.MODEL_OUTPUTS
    assert loaded.permissions.license_policy.policy_version == "reviewed/2026-12"
    from hhplab.results.verify import verify_bundle

    assert verify_bundle(tmp_path / "bundle").integrity == "pass"


def test_bundle_writer_refuses_to_overwrite_and_marks_interrupted_packaging(tmp_path, monkeypatch):
    existing = tmp_path / "existing"
    existing.mkdir()
    with pytest.raises(BundleError, match="refusing to overwrite"):
        BundleWriter(existing).write(_payload())

    interrupted = tmp_path / "interrupted"

    def fail_serialization(*_args, **_kwargs):
        raise OSError("synthetic parquet interruption")

    monkeypatch.setattr(bundle_module, "_result_table_parquet", fail_serialization)
    with pytest.raises(BundleError, match="packaging interrupted"):
        BundleWriter(interrupted).write(_payload())
    marker = json.loads((interrupted / ".packaging-incomplete.json").read_bytes())
    assert marker["status"] == "interrupted"
    assert marker["written_paths"]


def test_failed_and_partial_bundles_preserve_explicit_status(tmp_path):
    base = _payload()
    empty_tables = {name: [] for name in bundle_module.RESULT_TABLE_NAMES}
    failed = replace(
        base,
        statuses=StatusFields(
            ExecutionStatus.FAILED,
            DiagnosticsStatus.INCOMPLETE,
            FindingsStatus.SOME_NOT_EVALUATED,
            DistributionStatus.FULL,
        ),
        analysis_statuses={
            "fit@base": AnalysisStatusRecord(
                AnalysisStatus.FAILED,
                (ResultError("estimation_failed", "synthetic failure", "analysis"),),
            )
        },
        artifacts=(),
        result_tables=empty_tables,
        report_tables=empty_tables,
        report_payload={
            "analyses": {"fit@base": {"status": "failed", "error": "synthetic failure"}},
            "diagnostics": {},
            "findings": {},
        },
    )
    failed_result = BundleWriter(tmp_path / "failed").write(failed)
    assert failed_result.manifest.statuses.execution_status is ExecutionStatus.FAILED
    assert failed_result.manifest.analysis_statuses["fit@base"].status is AnalysisStatus.FAILED

    partial = replace(
        base,
        statuses=StatusFields(
            ExecutionStatus.PARTIAL,
            DiagnosticsStatus.INCOMPLETE,
            FindingsStatus.SOME_NOT_EVALUATED,
            DistributionStatus.FULL,
        ),
        analysis_statuses={
            "fit@base": AnalysisStatusRecord(AnalysisStatus.SKIPPED),
        },
        result_tables=empty_tables,
        report_tables=empty_tables,
        report_payload={
            "analyses": {"fit@base": {"status": "skipped"}},
            "diagnostics": {},
            "findings": {},
        },
    )
    partial_result = BundleWriter(tmp_path / "partial").write(partial)
    assert partial_result.manifest.statuses.execution_status is ExecutionStatus.PARTIAL
    assert "panels/cbsa.parquet" in {item["path"] for item in partial_result.manifest.files}


def test_corrupt_inventory_and_manifest_sidecar_are_rejected(tmp_path):
    BundleWriter(tmp_path / "bundle").write(_payload())
    target = tmp_path / "bundle" / "results" / "regression_fit.parquet"
    target.write_bytes(target.read_bytes() + b"tamper")
    with pytest.raises(BundleError, match="byte count mismatch|hash mismatch"):
        read_bundle(tmp_path / "bundle")

    second = tmp_path / "second"
    BundleWriter(second).write(_payload())
    (second / "manifest.sha256").write_text("0" * 64 + "  manifest.json\n")
    with pytest.raises(BundleError, match="manifest.sha256"):
        read_bundle(second)


def test_missing_result_lineage_withholds_report_and_every_companion(tmp_path):
    payload = _payload()
    lineage = dict(payload.result_table_lineage)
    del lineage["regression_fit"]
    payload = replace(payload, result_table_lineage=lineage)

    result = BundleWriter(tmp_path / "bundle").write(payload)
    included = {record["path"] for record in result.manifest.files}
    assert "report/index.html" in included  # status-only standalone report
    assert "tables/coefficients.csv" not in included
    assert "tables/fit.csv" not in included
    assert "results/regression_fit.parquet" not in included
    html = (tmp_path / "bundle" / "report" / "index.html").read_text()
    assert "12345" not in html
    assert "54321" not in html
    assert "Withheld under source redistribution terms" in html
    withheld = json.loads((tmp_path / "bundle" / "withheld.json").read_bytes())
    withheld_records = {record["path"]: record for record in withheld["withheld"]}
    assert "tables/fit.csv" in withheld_records
    assert withheld_records["tables/fit.csv"]["reason"] == "source_terms_withheld"
    assert withheld_records["tables/fit.csv"]["message"] == (
        "Source redistribution terms do not permit this artifact."
    )


def test_nonportable_metadata_fails_before_creating_bundle(tmp_path):
    payload = replace(_payload(), plan={"invalid": float("nan")})
    target = tmp_path / "bundle"
    with pytest.raises(BundleError, match="not portable JSON"):
        BundleWriter(target).write(payload)
    assert not target.exists()


def test_read_rejects_symlink_even_when_inventory_verification_is_disabled(tmp_path):
    BundleWriter(tmp_path / "bundle").write(_payload())
    external = tmp_path / "outside.json"
    external.write_text("{}")
    link = tmp_path / "bundle" / "unexpected.json"
    link.symlink_to(external)
    with pytest.raises(BundleError, match="cannot contain symlinks"):
        read_bundle(tmp_path / "bundle", verify=False)
