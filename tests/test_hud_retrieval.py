"""Tests for fresh HUD workbook verification receipts."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from hhplab.sources.hud.retrieval import read_receipt, verify_archived_workbook

HUD_URL = "https://www.huduser.gov/portal/sites/default/files/xls/2007-2024-PIT-Counts-by-CoC.xlsb"
WORKBOOK_BYTES = b"workbook fixture bytes"
VERIFIED_AT = "2026-12-14T12:00:00Z"


def test_manual_matching_workbook_writes_valid_receipt_and_preserves_archive(
    tmp_path: Path,
) -> None:
    archive = tmp_path / "archive.xlsb"
    fresh = tmp_path / "fresh.xlsb"
    receipt = tmp_path / "evidence.json"
    archive.write_bytes(WORKBOOK_BYTES)
    fresh.write_bytes(WORKBOOK_BYTES)
    archive_before = archive.read_bytes()

    result = verify_archived_workbook(
        "pit", archive, receipt, HUD_URL, manual_file=fresh, verified_at=VERIFIED_AT
    )

    assert result["source_type"] == "pit"
    assert result["source_url"] == HUD_URL
    assert result["verified_at"] == VERIFIED_AT
    assert result["downloaded_at"] is None
    assert result["raw_sha256"] == hashlib.sha256(WORKBOOK_BYTES).hexdigest()
    assert result["file_size"] == len(WORKBOOK_BYTES)
    assert result["retrieval_method"] == "manual"
    assert json.loads(receipt.read_text()) == result
    assert archive.read_bytes() == archive_before
    assert read_receipt(receipt, str(result["raw_sha256"]), "pit") == result


def test_manual_mismatch_writes_no_receipt_and_does_not_change_archive(tmp_path: Path) -> None:
    archive = tmp_path / "archive.csv"
    fresh = tmp_path / "fresh.csv"
    receipt = tmp_path / "evidence.json"
    archive.write_bytes(WORKBOOK_BYTES)
    fresh.write_bytes(b"different workbook")

    with pytest.raises(ValueError, match="does not match the archive"):
        verify_archived_workbook(
            "hic", archive, receipt, HUD_URL, manual_file=fresh, verified_at=VERIFIED_AT
        )

    assert not receipt.exists()
    assert archive.read_bytes() == WORKBOOK_BYTES


@pytest.mark.parametrize(
    ("name", "status", "headers", "body", "error_match"),
    [
        pytest.param(
            "empty", 200, {"content-type": "application/octet-stream"}, b"", "empty", id="empty"
        ),
        pytest.param(
            "waf", 202, {"x-amzn-waf-action": "challenge"}, b"challenge", "challenge", id="waf"
        ),
        pytest.param(
            "html", 200, {"content-type": "text/html"}, b"plain html", "challenge", id="html"
        ),
    ],
)
def test_rejects_empty_challenge_and_html_http_responses(
    tmp_path: Path,
    httpx_mock,
    name: str,
    status: int,
    headers: dict[str, str],
    body: bytes,
    error_match: str,
) -> None:
    archive = tmp_path / "archive.xlsb"
    archive.write_bytes(WORKBOOK_BYTES)
    url = f"{HUD_URL}?case={name}"
    httpx_mock.add_response(url=url, status_code=status, headers=headers, content=body)
    receipt = tmp_path / f"{name}.json"
    with pytest.raises((RuntimeError, ValueError), match=error_match):
        verify_archived_workbook("pit", archive, receipt, url)
    assert not receipt.exists()


def test_http_redirect_records_final_url_and_known_original_download_time(
    tmp_path: Path, httpx_mock
) -> None:
    archive = tmp_path / "archive.xlsb"
    archive.write_bytes(WORKBOOK_BYTES)
    final_url = f"{HUD_URL}?latest=1"
    httpx_mock.add_response(url=HUD_URL, status_code=302, headers={"location": final_url})
    httpx_mock.add_response(
        url=final_url,
        content=WORKBOOK_BYTES,
        headers={"content-type": "application/vnd.ms-excel.sheet.binary.macroEnabled.12"},
    )

    result = verify_archived_workbook(
        "pit",
        archive,
        tmp_path / "redirected.json",
        HUD_URL,
        downloaded_at="2026-01-01T00:00:00Z",
    )

    assert result["source_url"] == final_url
    assert result["downloaded_at"] == "2026-01-01T00:00:00Z"
    assert result["retrieval_method"] == "http"


def test_refuses_receipt_overwrite_and_same_manual_archive(tmp_path: Path) -> None:
    archive = tmp_path / "archive.xlsb"
    archive.write_bytes(WORKBOOK_BYTES)
    receipt = tmp_path / "evidence.json"
    receipt.write_text("prior evidence")
    with pytest.raises(FileExistsError):
        verify_archived_workbook(
            "pit", archive, receipt, HUD_URL, manual_file=archive, verified_at=VERIFIED_AT
        )

    new_receipt = tmp_path / "new-evidence.json"
    with pytest.raises(ValueError, match="separate file"):
        verify_archived_workbook(
            "pit", archive, new_receipt, HUD_URL, manual_file=archive, verified_at=VERIFIED_AT
        )
    assert archive.read_bytes() == WORKBOOK_BYTES
    assert not new_receipt.exists()


def test_read_receipt_rejects_mismatched_digest(tmp_path: Path) -> None:
    receipt = tmp_path / "evidence.json"
    receipt.write_text(
        json.dumps(
            {
                "source_type": "hic",
                "source_url": HUD_URL,
                "verified_at": VERIFIED_AT,
                "downloaded_at": None,
                "raw_sha256": hashlib.sha256(WORKBOOK_BYTES).hexdigest(),
                "file_size": len(WORKBOOK_BYTES),
                "retrieval_method": "manual",
            }
        )
    )
    with pytest.raises(ValueError, match="SHA-256"):
        read_receipt(receipt, "0" * 64, "hic")


def test_rejects_original_download_date_after_verification(tmp_path: Path) -> None:
    archive = tmp_path / "archive.xlsb"
    fresh = tmp_path / "fresh.xlsb"
    archive.write_bytes(WORKBOOK_BYTES)
    fresh.write_bytes(WORKBOOK_BYTES)
    with pytest.raises(ValueError, match="later than verified_at"):
        verify_archived_workbook(
            "pit",
            archive,
            tmp_path / "evidence.json",
            HUD_URL,
            manual_file=fresh,
            verified_at=VERIFIED_AT,
            downloaded_at="2026-12-15T00:00:00Z",
        )
