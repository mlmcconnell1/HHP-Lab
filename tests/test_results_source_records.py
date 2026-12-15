"""Source-record contracts: bind manifest hashes, preserve unknowns, and fail closed."""

from __future__ import annotations

import hashlib
import io
import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from hhplab.cli.results_sources import sources_app
from hhplab.registry.source_registry import register_source
from hhplab.results.source_records import (
    ExternalSourceRecordError,
    build_external_source_record,
    fetch_recorded_source,
    verify_local_source,
    write_external_source_record,
)
from hhplab.schema.redistribution import RedistributionEvidence, SourceRedistribution

SHA256 = hashlib.sha256(b"zillow source bytes").hexdigest()
OTHER_SHA256 = hashlib.sha256(b"different curated bytes").hexdigest()
SOURCE_URL = "https://data.example.test/zori.csv"
WAYBACK_URL = "https://web.archive.org/web/20261212000000/https://data.example.test/zori.csv"
TERMS_EVIDENCE = RedistributionEvidence(
    "https://www.zillow.com/corporate/terms-of-use/",
    "2026-12-12",
    "Test evidence for source-record contract.",
)


def _manifest(path: Path, *, wrong_digest: bool = False) -> Path:
    path.write_text(
        json.dumps(
            {
                "release_id": "fixture-release",
                "inputs": {
                    "source_manifests": {
                        "roster": {
                            "source_files": {
                                "zori_download": {
                                    "path": "data/raw/zori.csv",
                                    "sha256": OTHER_SHA256 if wrong_digest else SHA256,
                                }
                            }
                        },
                        "controls": {
                            "inputs": {
                                "zori": {
                                    "path": "/private/machine/cache/zori.csv",
                                    "sha256": SHA256,
                                }
                            }
                        },
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    return path


def _registry(path: Path, *, sha256: str = SHA256, source_url: str = SOURCE_URL) -> None:
    register_source(
        "zori",
        source_url,
        sha256,
        source_name="Zillow ZORI county monthly file",
        local_path="data/raw/zori.csv",
        metadata={
            "download_date": "2026-12-12",
            "curated_path": "data/curated/zori/zori__county__Z2026.parquet",
            "wayback_url": WAYBACK_URL,
        },
        registry_path=path,
        redistribution=SourceRedistribution("restricted", "restricted"),
        redistribution_evidence=(TERMS_EVIDENCE,),
    )


def test_source_record_binds_exact_hash_and_inventories_both_manifest_sections(tmp_path):
    manifest_path = _manifest(tmp_path / "release_manifest.json")
    registry_path = tmp_path / "registry.parquet"
    _registry(registry_path)

    record = build_external_source_record(manifest_path, registry_path=registry_path)

    assert record["status"] == "complete"
    assert record["release"]["release_id"] == "fixture-release"
    assert record["unresolved_inputs"] == []
    assert len(record["source_records"]) == 1
    source = record["source_records"][0]
    assert source["source_id"] == "zori"
    assert source["publisher"] == "Zillow ZORI county monthly file"
    assert source["release_label"] == "download_date=2026-12-12"
    assert source["access_date"] == "2026-12-12"
    assert source["sha256"] == SHA256
    assert source["wayback_url"] == WAYBACK_URL
    assert source["terms_links"] == [TERMS_EVIDENCE.url]
    assert source["redistribution_status"] == "restricted"
    assert {item["file_id"] for item in source["manifest_inputs"]} == {
        "source_files/zori_download",
        "inputs/zori",
    }
    assert source["manifest_inputs"][0]["path"] != "/private/machine/cache/zori.csv"
    assert "fetch" in source["acquisition_command"]
    assert "external-sources.json" not in record["release"]


@pytest.mark.parametrize(
    "metadata",
    [
        {"download_date": "2019-01-02"},
        {"downloaded_at": "2019-01-02T23:15:00Z"},
    ],
)
def test_access_date_is_independent_of_release_and_registration(tmp_path, metadata):
    registry_path = tmp_path / "registry.parquet"
    register_source(
        "zori", SOURCE_URL, SHA256,
        metadata={"year": 2018, **metadata},
        registry_path=registry_path,
    )
    record = build_external_source_record(
        _manifest(tmp_path / "release_manifest.json"), registry_path=registry_path
    )
    (source,) = record["source_records"]
    assert source["release_label"] == "year=2018"
    assert source["access_date"] == "2019-01-02"


def test_invalid_download_date_cannot_be_replaced_by_registration_time(tmp_path):
    registry_path = tmp_path / "registry.parquet"
    register_source(
        "zori", SOURCE_URL, SHA256,
        metadata={"download_date": "2019-02-30"},
        registry_path=registry_path,
    )
    record = build_external_source_record(
        _manifest(tmp_path / "release_manifest.json"), registry_path=registry_path
    )
    (source,) = record["source_records"]
    assert record["status"] == "incomplete"
    assert source["access_date"] == ""
    assert any(
        "acquisition date is missing or invalid" in reason
        for reason in record["incomplete_reasons"]
    )


def test_registry_registration_time_is_not_reported_as_acquisition_date(tmp_path):
    registry_path = tmp_path / "registry.parquet"
    register_source(
        "zori",
        SOURCE_URL,
        SHA256,
        source_name="Zillow ZORI county monthly file",
        local_path="data/raw/zori.csv",
        registry_path=registry_path,
    )

    record = build_external_source_record(
        _manifest(tmp_path / "release_manifest.json"), registry_path=registry_path
    )

    (source,) = record["source_records"]
    assert record["status"] == "incomplete"
    assert source["access_date"] == ""
    assert any(
        "registration time is not acquisition evidence" in reason
        for reason in record["incomplete_reasons"]
    )


def test_path_match_cannot_bind_a_different_registry_hash(tmp_path):
    manifest_path = tmp_path / "release_manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "inputs": {
                    "source_manifests": {
                        "controls": {
                            "inputs": {
                                "zori": {
                                    "path": "data/raw/zori.csv",
                                    "sha256": OTHER_SHA256,
                                }
                            }
                        }
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    registry_path = tmp_path / "registry.parquet"
    _registry(registry_path, sha256=SHA256)

    record = build_external_source_record(manifest_path, registry_path=registry_path)

    assert record["status"] == "incomplete"
    assert record["source_records"] == []
    assert record["unresolved_inputs"][0]["sha256"] == OTHER_SHA256
    assert "no source-registry" in record["unresolved_inputs"][0]["reason"]


def test_derived_artifact_links_only_after_its_manifest_hash_is_verified(tmp_path):
    manifest_path = tmp_path / "release_manifest.json"
    derived_path = tmp_path / "data/curated/zori/derived.parquet"
    derived_path.parent.mkdir(parents=True)
    derived_path.write_bytes(b"derived curated artifact")
    derived_sha256 = hashlib.sha256(derived_path.read_bytes()).hexdigest()
    raw_sha256 = hashlib.sha256(b"upstream raw download").hexdigest()
    manifest_path.write_text(
        json.dumps(
            {
                "inputs": {
                    "source_manifests": {
                        "controls": {
                            "inputs": {
                                "zori": {
                                    "path": "data/curated/zori/derived.parquet",
                                    "sha256": derived_sha256,
                                }
                            }
                        }
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    registry_path = tmp_path / "registry.parquet"
    register_source(
        "zori",
        SOURCE_URL,
        raw_sha256,
        source_name="Zillow ZORI county monthly file",
        local_path="data/raw/zori.csv",
        metadata={
            "download_date": "2026-12-12",
            "curated_path": "data/curated/zori/derived.parquet",
            "wayback_url": WAYBACK_URL,
        },
        registry_path=registry_path,
        redistribution=SourceRedistribution("restricted", "restricted"),
        redistribution_evidence=(TERMS_EVIDENCE,),
    )

    record = build_external_source_record(manifest_path, registry_path=registry_path)

    assert record["status"] == "complete"
    source = record["source_records"][0]
    assert source["sha256"] == raw_sha256
    input_file = source["manifest_inputs"][0]
    assert input_file["sha256"] == derived_sha256
    assert input_file["binding"] == "unique_curated_path"


@pytest.mark.parametrize(
    "key,raw_hash,url,changed,accepted",
    [
        pytest.param(b"hhplab_provenance", SHA256, SOURCE_URL, False, True, id="current"),
        pytest.param(b"coclab_provenance", SHA256, SOURCE_URL, False, True, id="archived"),
        pytest.param(b"hhplab_provenance", OTHER_SHA256, SOURCE_URL, False, False, id="raw"),
        pytest.param(b"hhplab_provenance", SHA256, SOURCE_URL + "x", False, False, id="url"),
        pytest.param(b"hhplab_provenance", SHA256, SOURCE_URL, True, False, id="changed"),
    ],
)
def test_embedded_download_requires_verified_artifact_and_registry(
    tmp_path, key, raw_hash, url, changed, accepted
):
    registry = tmp_path / "registry.parquet"
    _registry(registry)
    artifact = tmp_path / "archived.parquet"
    download_date = "2026-03-04"
    extra = {
        "raw_sha256": raw_hash,
        "download_url": url,
        "downloaded_at": f"{download_date}T01:02:03Z",
    }
    table = pa.table({"value": [1]}).replace_schema_metadata(
        {key: json.dumps({"extra": extra}).encode()}
    )
    pq.write_table(table, artifact)
    digest = hashlib.sha256(artifact.read_bytes()).hexdigest()
    item = {"path": artifact.name, "sha256": OTHER_SHA256 if changed else digest}
    manifest = tmp_path / "release_manifest.json"
    inputs = {"source_manifests": {"controls": {"inputs": {"zori": item}}}}
    manifest.write_text(json.dumps({"inputs": inputs}))

    record = build_external_source_record(manifest, registry_path=registry)
    if not accepted:
        assert record["status"] == "incomplete"
        assert not record["source_records"]
        return
    (source,) = record["source_records"]
    assert source["sha256"] == SHA256
    assert source["access_date"] == download_date
    assert source["redistribution_status"] == "restricted"
    assert source["manifest_inputs"][0]["binding"] == "embedded_raw_sha256"
    assert source["manifest_inputs"][0]["sha256"] == digest


def test_derived_artifact_path_does_not_select_between_revised_raw_hashes(tmp_path):
    manifest_path = tmp_path / "release_manifest.json"
    derived_path = tmp_path / "data/curated/zori/derived.parquet"
    derived_path.parent.mkdir(parents=True)
    derived_path.write_bytes(b"derived curated artifact")
    derived_sha256 = hashlib.sha256(derived_path.read_bytes()).hexdigest()
    manifest_path.write_text(
        json.dumps(
            {
                "inputs": {
                    "source_manifests": {
                        "controls": {
                            "inputs": {
                                "zori": {
                                    "path": "data/curated/zori/derived.parquet",
                                    "sha256": derived_sha256,
                                }
                            }
                        }
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    registry_path = tmp_path / "registry.parquet"
    for raw_value in (b"upstream raw release one", b"revised upstream raw release"):
        register_source(
            "zori",
            SOURCE_URL,
            hashlib.sha256(raw_value).hexdigest(),
            source_name="Zillow ZORI county monthly file",
            local_path="data/raw/zori.csv",
            metadata={
                "download_date": "2026-12-12",
                "curated_path": "data/curated/zori/derived.parquet",
            },
            registry_path=registry_path,
            redistribution=SourceRedistribution("restricted", "restricted"),
            redistribution_evidence=(TERMS_EVIDENCE,),
        )

    record = build_external_source_record(manifest_path, registry_path=registry_path)

    assert record["status"] == "incomplete"
    assert record["source_records"] == []
    assert "multiple distinct source-registry" in record["unresolved_inputs"][0]["reason"]


def test_unreviewed_terms_make_record_incomplete(tmp_path):
    manifest_path = _manifest(tmp_path / "release_manifest.json")
    registry_path = tmp_path / "registry.parquet"
    register_source(
        "other",
        SOURCE_URL,
        SHA256,
        source_name="Unreviewed example source",
        local_path="data/raw/zori.csv",
        metadata={"download_date": "2026-12-12"},
        registry_path=registry_path,
    )

    record = build_external_source_record(manifest_path, registry_path=registry_path)

    assert record["status"] == "incomplete"
    assert record["source_records"][0]["redistribution_status"] == "unknown"
    assert record["source_records"][0]["terms_links"] == []
    assert any("terms are unknown" in reason for reason in record["incomplete_reasons"])


@pytest.mark.parametrize(
    "policy,expected",
    [
        pytest.param(None, "complete", id="different-local-path"),
        pytest.param(SourceRedistribution("unknown", "unknown"), "incomplete",
                     id="explicit-unknown-vs-catalog"),
    ],
)
def test_same_download_requires_consistent_permissions(tmp_path, policy, expected):
    manifest = _manifest(tmp_path / "release_manifest.json")
    registry = tmp_path / "registry.parquet"
    for folder, declaration in (("a", policy), ("b", None)):
        register_source(
            "zori", SOURCE_URL, SHA256, source_name="Zillow",
            metadata={"download_date": "2026-12-12", "curated_path": f"{folder}/zori.parquet"},
            registry_path=registry, redistribution=declaration,
        )
    record = build_external_source_record(manifest, registry_path=registry)
    assert record["status"] == expected
    if expected == "incomplete":
        assert not record["source_records"]
        assert len(record["unresolved_inputs"]) == 2


def test_same_hash_with_conflicting_registry_evidence_stays_unresolved(tmp_path):
    manifest_path = _manifest(tmp_path / "release_manifest.json")
    registry_path = tmp_path / "registry.parquet"
    _registry(registry_path)
    register_source(
        "zori",
        SOURCE_URL,
        SHA256,
        source_name="A different publisher label",
        local_path="data/raw/zori.csv",
        metadata={"download_date": "2026-12-12"},
        registry_path=registry_path,
        redistribution=SourceRedistribution("restricted", "restricted"),
        redistribution_evidence=(TERMS_EVIDENCE,),
    )

    record = build_external_source_record(manifest_path, registry_path=registry_path)

    assert record["status"] == "incomplete"
    assert record["source_records"] == []
    assert "multiple distinct source-registry" in record["unresolved_inputs"][0]["reason"]


def test_writer_refuses_to_overwrite_existing_source_record(tmp_path):
    manifest_path = _manifest(tmp_path / "release_manifest.json")
    registry_path = tmp_path / "registry.parquet"
    _registry(registry_path)
    output_dir = tmp_path / "release"
    output_dir.mkdir()
    (output_dir / "external-sources.json").write_text("existing", encoding="utf-8")

    with pytest.raises(ExternalSourceRecordError, match="refusing to overwrite"):
        write_external_source_record(manifest_path, output_dir, registry_path=registry_path)


def test_writer_surfaces_incomplete_reasons_in_json_result_and_markdown(tmp_path):
    manifest_path = tmp_path / "release_manifest.json"
    manifest_path.write_text(json.dumps({"inputs": {"source_manifests": {}}}))
    output_dir = tmp_path / "output"

    result = write_external_source_record(manifest_path, output_dir)

    assert result["status"] == "incomplete"
    assert result["incomplete_reasons"]
    markdown = (output_dir / "external-sources.md").read_text(encoding="utf-8")
    assert "## Incomplete record" in markdown
    assert result["incomplete_reasons"][0] in markdown


def test_reader_owned_source_check_reports_dependency_and_affected_findings(tmp_path):
    manifest_path = _manifest(tmp_path / "release_manifest.json")
    registry_path = tmp_path / "registry.parquet"
    _registry(registry_path)
    record = build_external_source_record(manifest_path, registry_path=registry_path)
    record_path = tmp_path / "external-sources.json"
    record_path.write_text(json.dumps(record), encoding="utf-8")
    source_path = tmp_path / "reader-owned-zori.csv"
    source_path.write_bytes(b"zillow source bytes")

    checked = verify_local_source(
        record_path, record["source_records"][0]["record_id"], source_path,
        affected_findings=("shelter-rise",),
    )

    assert checked["status"] == "verified"
    assert checked["dependent_on_restricted_source"] is True
    assert checked["affected_findings"] == ["shelter-rise"]
    assert "reader-supplied source zori" in checked["dependency_label"]

    source_path.write_bytes(b"different source bytes")
    mismatch = verify_local_source(
        record_path, record["source_records"][0]["record_id"], source_path
    )
    assert mismatch["status"] == "hash_mismatch"
    assert mismatch["dependency_label"] is None


def test_reader_owned_source_check_refuses_missing_source_and_unreadable_file(tmp_path):
    manifest_path = _manifest(tmp_path / "release_manifest.json")
    registry_path = tmp_path / "registry.parquet"
    _registry(registry_path)
    record = build_external_source_record(manifest_path, registry_path=registry_path)
    record_path = tmp_path / "external-sources.json"
    record_path.write_text(json.dumps(record), encoding="utf-8")

    with pytest.raises(ExternalSourceRecordError, match="missing or ambiguous"):
        verify_local_source(record_path, "missing-record", tmp_path / "source.csv")
    with pytest.raises(ExternalSourceRecordError, match="cannot read local source file"):
        verify_local_source(
            record_path, record["source_records"][0]["record_id"], tmp_path / "missing.csv"
        )


def test_fetch_reports_hash_mismatch_without_writing(tmp_path, monkeypatch):
    manifest_path = _manifest(tmp_path / "release_manifest.json")
    registry_path = tmp_path / "registry.parquet"
    _registry(registry_path)
    record = build_external_source_record(manifest_path, registry_path=registry_path)
    record_path = tmp_path / "external-sources.json"
    record_path.write_text(json.dumps(record), encoding="utf-8")
    output_path = tmp_path / "download.csv"

    import urllib.request

    monkeypatch.setattr(
        urllib.request, "urlopen", lambda *a, **k: io.BytesIO(b"revised upstream file")
    )
    result = fetch_recorded_source(
        record_path, record["source_records"][0]["record_id"], output_path
    )

    assert result["status"] == "hash_mismatch"
    assert result["output_written"] is False
    assert "revised vintage" in result["explanation"]
    assert not output_path.exists()
    assert not (tmp_path / "download.csv.receipt.json").exists()
    monkeypatch.setattr(
        urllib.request, "urlopen", lambda *a, **k: io.BytesIO(b"zillow source bytes")
    )
    record_id = record["source_records"][0]["record_id"]
    fetched = fetch_recorded_source(record_path, record_id, output_path)
    assert fetched["status"] == "verified"
    receipt = Path(fetched["receipt"])
    assert datetime.fromisoformat(fetched["retrieved_at"]).tzinfo == UTC
    assert json.loads(receipt.read_bytes())["sha256"] == SHA256
    original = build_external_source_record(
        manifest_path, registry_path=registry_path, receipts=(receipt,)
    )["source_records"][0]
    assert original["access_date"] == "2026-12-12"
    assert "verified_retrieved_at" not in original
    assert output_path.read_bytes() == b"zillow source bytes"
    with pytest.raises(ExternalSourceRecordError, match="already exists"):
        fetch_recorded_source(record_path, record_id, output_path)


@pytest.mark.parametrize("fault", [None, "url", "sha256", "timestamp", "bytes", "record_id"])
def test_verified_fetch_receipt_recovers_only_missing_access_date(tmp_path, monkeypatch, fault):
    import urllib.request

    manifest = _manifest(tmp_path / "release.json")
    registry = tmp_path / "registry.parquet"
    register_source(
        "zori", SOURCE_URL, SHA256, source_name="Zillow", metadata={"vintage": "2025"},
        registry_path=registry, redistribution=SourceRedistribution("restricted", "restricted"),
        redistribution_evidence=(TERMS_EVIDENCE,),
    )
    before = write_external_source_record(manifest, tmp_path / "before", registry_path=registry)
    assert before["status"] == "incomplete"
    path = Path(before["external_sources_json"])
    record_id = json.loads(path.read_bytes())["source_records"][0]["record_id"]
    monkeypatch.setattr(
        urllib.request, "urlopen", lambda *a, **k: io.BytesIO(b"zillow source bytes")
    )
    download = tmp_path / "verified.csv"
    result = fetch_recorded_source(path, record_id, download)
    receipt = Path(result["receipt"])
    if fault:
        other = tmp_path / "other.csv"
        other.write_bytes(b"different" if fault == "bytes" else download.read_bytes())
        data = json.loads(receipt.read_bytes())
        if fault != "bytes":
            data["retrieved_at" if fault == "timestamp" else fault] = "invalid"
        invalid = tmp_path / "other.csv.receipt.json"
        invalid.write_text(json.dumps(data))
        with pytest.raises(ExternalSourceRecordError, match="Cannot verify"):
            build_external_source_record(manifest, registry_path=registry, receipts=(invalid,))
        return
    dest = tmp_path / "after"
    cli = CliRunner().invoke(sources_app, [
        "record", "--manifest", str(manifest), "--registry", str(registry),
        "--output-dir", str(dest), "--receipt", str(receipt), "--json",
    ])
    assert cli.exit_code == 0, cli.output
    row = json.loads((dest / "external-sources.json").read_bytes())["source_records"][0]
    assert row["access_date"] == result["retrieved_at"][:10]
    assert row["access_date_basis"] == "verified_redownload"
    assert row["redistribution_status"] == "restricted"
    assert "verified re-download" in (dest / "external-sources.md").read_text()


def test_tiger_file_hash_is_used_for_publisher_replay(tmp_path):
    registry = tmp_path / "registry.parquet"
    register_source(
        "census_county", SOURCE_URL, OTHER_SHA256, registry_path=registry,
        metadata={"file_sha256": SHA256, "year": 2020},
    )
    record = build_external_source_record(_manifest(tmp_path / "m.json"), registry_path=registry)
    assert record["source_records"][0]["sha256"] == SHA256


def test_fetch_refuses_missing_or_ambiguous_record_before_network_access(tmp_path, monkeypatch):
    manifest_path = _manifest(tmp_path / "release_manifest.json")
    registry_path = tmp_path / "registry.parquet"
    _registry(registry_path)
    record = build_external_source_record(manifest_path, registry_path=registry_path)
    record_path = tmp_path / "external-sources.json"
    record_path.write_text(json.dumps(record), encoding="utf-8")

    import urllib.request

    monkeypatch.setattr(
        urllib.request, "urlopen", lambda *a, **k: pytest.fail("network must not be used")
    )
    with pytest.raises(ExternalSourceRecordError, match="missing or ambiguous"):
        fetch_recorded_source(record_path, "missing-record", tmp_path / "download.csv")


def test_record_cli_returns_nonzero_and_writes_explicit_incomplete_report(tmp_path):
    manifest_path = tmp_path / "release_manifest.json"
    manifest_path.write_text(json.dumps({"inputs": {"source_manifests": {}}}), encoding="utf-8")
    output_dir = tmp_path / "output"
    result = CliRunner().invoke(
        sources_app,
        [
            "record", "--manifest", str(manifest_path), "--output-dir", str(output_dir),
            "--json",
        ],
    )

    assert result.exit_code == 2
    report = json.loads(result.stdout)
    assert report["status"] == "incomplete"
    assert report["source_record_count"] == 0
    assert report["unresolved_input_count"] == 0
