"""A retained CPI bulk file can supply either product or both in one Results run."""

import hashlib
import json
from datetime import UTC, datetime

import pytest

from hhplab.results.source_records import build_external_source_record
from hhplab.sources.bls.cpi.acquisition import register_cpi_download

NATIONAL = "CUUR0000SA0"
LOCAL = "CUUSS11ASEHA"
DOWNLOADED = datetime(2026, 12, 26, tzinfo=UTC)
VINTAGE = "2026-12"
SELECTION = {
    NATIONAL: ("bls/cpi_u_all_items", "0000", "M13"),
    LOCAL: ("bls/cpi_u_local_rent", "S11A", "S03"),
}


@pytest.mark.parametrize("series", [(NATIONAL,), (LOCAL,), (NATIONAL, LOCAL)],
                         ids=["national", "local", "shared-file"])
def test_registered_cpi_products_reach_results(tmp_path, series):
    raw = tmp_path / "cu.data.0.Current"
    raw.write_text("series_id\tyear\tperiod\tvalue\n" + "".join(
        f"{sid}\t2023\t{period}\t100.0\n" for sid, (_, _, period) in SELECTION.items()
    ))
    digest = hashlib.sha256(raw.read_bytes()).hexdigest()
    registry = tmp_path / "registry.parquet"
    entries = register_cpi_download(
        raw, series_ids=series, vintage=VINTAGE, downloaded_at=DOWNLOADED, registry_path=registry,
    )
    assert {
        (e.metadata["source_id"], *e.metadata["area_codes"], e.metadata["period"])
        for e in entries
    } == {SELECTION[sid] for sid in series}
    manifest = tmp_path / "release_manifest.json"
    manifest.write_text(json.dumps({
        "release_id": "cpi-fixture",
        "inputs": {"source_manifests": {"bls": {"source_files": {
            "bulk": {"path": raw.name, "sha256": digest},
        }}}},
    }))
    result = build_external_source_record(manifest, registry_path=registry)
    assert result["unresolved_inputs"] == []
    assert {
        (r["source_id"], r["sha256"], r["release_label"], r["access_date"],
         r["redistribution_status"], r["manifest_inputs"][0]["input_class"])
        for r in result["source_records"]
    } == {
        (SELECTION[sid][0], digest, f"vintage={VINTAGE}", DOWNLOADED.date().isoformat(),
         "allowed", "verified_download") for sid in series
    }
    assert {r["source_id"] for r in result["source_credits"]["sources"]} == {
        SELECTION[sid][0] for sid in series
    }


@pytest.mark.parametrize("series", [(), ("CUURS11ASEHA",), ("CUUS0000SEHA",), ("CUSR0000SA0",)])
def test_cpi_rejects_unknown_product_before_writing(tmp_path, series):
    with pytest.raises(ValueError, match="CPI"):
        register_cpi_download(
            tmp_path / "cu.series", series_ids=series, vintage=VINTAGE, downloaded_at=DOWNLOADED,
            registry_path=tmp_path / "registry.parquet",
        )


def test_conflicting_vintages_do_not_count_as_one_acquisition(tmp_path):
    raw = tmp_path / "cu.series"
    raw.write_text(f"series_id\n{NATIONAL}\n{LOCAL}\n")
    registry = tmp_path / "registry.parquet"
    first, = register_cpi_download(
        raw, series_ids=[NATIONAL], vintage=VINTAGE, downloaded_at=DOWNLOADED,
        registry_path=registry,
    )
    register_cpi_download(
        raw, series_ids=[LOCAL], vintage="different-release", downloaded_at=DOWNLOADED,
        registry_path=registry,
    )
    manifest = tmp_path / "release_manifest.json"
    manifest.write_text(json.dumps({
        "release_id": "cpi-conflict",
        "inputs": {"source_manifests": {"bls": {"source_files": {
            "catalog": {"path": raw.name, "sha256": first.raw_sha256},
        }}}},
    }))
    result = build_external_source_record(manifest, registry_path=registry)
    assert result["source_records"] == []
    issue, = result["unresolved_inputs"]
    assert "multiple distinct" in issue["reason"]
