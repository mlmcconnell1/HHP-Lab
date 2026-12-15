"""Fresh HUD workbook verification receipts.

This module verifies that a fresh PIT or HIC response exactly matches an
archived workbook. It never writes to or changes the archive.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlparse

import httpx

RECEIPT_FIELDS = (
    "source_type",
    "source_url",
    "verified_at",
    "downloaded_at",
    "raw_sha256",
    "file_size",
)
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_CHALLENGE_MARKERS = (
    b"verify that you're not a robot",
    b"javascript is disabled",
    b"awswaf",
    b"captcha",
)


def verify_archived_workbook(
    source_type: str,
    archive_path: str | Path,
    receipt_path: str | Path,
    source_url: str,
    *,
    manual_file: str | Path | None = None,
    verified_at: str | datetime | None = None,
    downloaded_at: str | datetime | None = None,
    timeout: float = 120.0,
) -> dict[str, object]:
    """Fetch or accept fresh workbook bytes and write a matching receipt.

    A manual browser download requires ``verified_at``: its timestamp must be
    explicitly recorded in UTC. Network retrieval records the UTC time after
    the response completes. ``downloaded_at`` is the original archived file's
    known download time and is nullable.
    """
    source_type = _validate_source_type(source_type)
    _validate_hud_url(source_url)
    archive = Path(archive_path)
    receipt = Path(receipt_path)
    if not archive.is_file():
        raise ValueError(f"Archived workbook does not exist or is not a file: {archive}")
    if receipt.exists():
        raise FileExistsError(f"Refusing to replace existing receipt: {receipt}")

    if manual_file is not None:
        if verified_at is None:
            raise ValueError("Manual verification requires an explicit UTC --verified-at timestamp")
        fresh = Path(manual_file)
        if not fresh.is_file():
            raise ValueError(f"Fresh manual workbook does not exist or is not a file: {fresh}")
        if fresh.samefile(archive):
            raise ValueError("Fresh manual file must be a separate file from the archived workbook")
        fresh_bytes = fresh.read_bytes()
        method = "manual"
        verified = _utc_timestamp(verified_at, "verified_at")
    else:
        if verified_at is not None:
            raise ValueError("--verified-at is only valid with --manual-file")
        with httpx.Client(follow_redirects=True, timeout=timeout) as client:
            response = client.get(source_url)
        _reject_http_response(response)
        source_url = _validate_hud_url(str(response.url))
        fresh_bytes = response.content
        method = "http"
        verified = datetime.now(UTC)

    _reject_challenge_bytes(fresh_bytes)
    if not fresh_bytes:
        raise ValueError("Fresh HUD response is empty; no verification receipt was written")

    archive_bytes = archive.read_bytes()
    archive_hash = hashlib.sha256(archive_bytes).hexdigest()
    fresh_hash = hashlib.sha256(fresh_bytes).hexdigest()
    if fresh_hash != archive_hash:
        raise ValueError(
            "Fresh HUD workbook does not match the archive: "
            f"fresh_sha256={fresh_hash}, archive_sha256={archive_hash}; no receipt was written"
        )

    verified = _utc_timestamp(verified, "verified_at")
    original_downloaded = (
        _utc_timestamp(downloaded_at, "downloaded_at") if downloaded_at is not None else None
    )
    if original_downloaded is not None and original_downloaded > verified:
        raise ValueError("downloaded_at cannot be later than verified_at")

    receipt_data: dict[str, object] = {
        "source_type": source_type,
        "source_url": source_url,
        "verified_at": verified.isoformat().replace("+00:00", "Z"),
        "downloaded_at": original_downloaded.isoformat().replace("+00:00", "Z")
        if original_downloaded is not None
        else None,
        "raw_sha256": archive_hash,
        "file_size": len(archive_bytes),
        "retrieval_method": method,
    }
    # Exclusive creation protects prior evidence and prevents accidental replacement.
    with receipt.open("x", encoding="utf-8") as handle:
        json.dump(receipt_data, handle, indent=2, sort_keys=True)
        handle.write("\n")
    return receipt_data


def read_receipt(
    path: str | Path,
    raw_sha256: str,
    source_type: str,
) -> dict[str, object]:
    """Load and validate retrieval evidence for an expected archived workbook."""
    expected_type = _validate_source_type(source_type)
    if not isinstance(raw_sha256, str) or not _SHA256_RE.fullmatch(raw_sha256):
        raise ValueError("Expected raw_sha256 must be a lowercase 64-character SHA-256 hex digest")
    try:
        receipt = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Cannot read valid HUD retrieval receipt at {path}: {exc}") from exc
    if not isinstance(receipt, dict):
        raise ValueError("HUD retrieval receipt must contain a JSON object")
    missing = [field for field in RECEIPT_FIELDS if field not in receipt]
    if missing:
        raise ValueError(f"HUD retrieval receipt is missing required fields: {', '.join(missing)}")
    if receipt["source_type"] != expected_type:
        raise ValueError(
            "HUD retrieval receipt source_type="
            f"{receipt['source_type']!r} does not match {expected_type!r}"
        )
    if receipt["raw_sha256"] != raw_sha256:
        raise ValueError("HUD retrieval receipt SHA-256 does not match the archived workbook")
    if type(receipt["file_size"]) is not int or receipt["file_size"] <= 0:
        raise ValueError("HUD retrieval receipt file_size must be a positive integer")
    _validate_hud_url(receipt["source_url"])
    verified_at = _utc_timestamp(receipt["verified_at"], "verified_at")
    if receipt["downloaded_at"] is not None:
        downloaded_at = _utc_timestamp(receipt["downloaded_at"], "downloaded_at")
        if downloaded_at > verified_at:
            raise ValueError("HUD retrieval receipt downloaded_at cannot be later than verified_at")
    if receipt.get("retrieval_method") not in {"http", "manual"}:
        raise ValueError("HUD retrieval receipt retrieval_method must be 'http' or 'manual'")
    return receipt


def _validate_source_type(source_type: str) -> str:
    normalized = source_type.lower() if isinstance(source_type, str) else ""
    if normalized not in {"hic", "pit"}:
        raise ValueError("source_type must be 'hic' or 'pit'")
    return normalized


def _validate_hud_url(url: object) -> str:
    if not isinstance(url, str):
        raise ValueError("source_url must be an HTTPS URL on huduser.gov")
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname not in {"huduser.gov", "www.huduser.gov"}:
        raise ValueError("source_url must be an HTTPS URL on huduser.gov")
    return url


def _utc_timestamp(value: str | datetime, name: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"{name} must be an ISO-8601 UTC timestamp") from exc
    else:
        raise ValueError(f"{name} must be an ISO-8601 UTC timestamp")
    if parsed.tzinfo is None or parsed.utcoffset() != UTC.utcoffset(parsed):
        raise ValueError(f"{name} must include a UTC timezone offset")
    return parsed.astimezone(UTC)


def _reject_http_response(response: httpx.Response) -> None:
    content_type = response.headers.get("content-type", "").lower()
    waf_action = response.headers.get("x-amzn-waf-action", "").lower()
    if response.status_code == 202 or waf_action == "challenge" or "text/html" in content_type:
        raise RuntimeError("HUD returned an interactive challenge; use a fresh browser download")
    response.raise_for_status()


def _reject_challenge_bytes(content: bytes) -> None:
    prefix = content[:1000].lower()
    document_start = content[:128].lstrip().lower()
    if document_start.startswith((b"<!doctype html", b"<html")) or any(
        marker in prefix for marker in _CHALLENGE_MARKERS
    ):
        raise RuntimeError("Fresh file appears to be a HUD challenge page, not a workbook")


def _main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-type", required=True, choices=("hic", "pit"))
    parser.add_argument("--archive", required=True, help="Existing archived workbook")
    parser.add_argument("--receipt", required=True, help="New JSON receipt path; must not exist")
    parser.add_argument("--url", required=True, help="Explicit HUD User workbook URL")
    parser.add_argument("--manual-file", help="Fresh workbook saved by a browser")
    parser.add_argument("--verified-at", help="Required UTC ISO-8601 time for manual retrieval")
    parser.add_argument("--downloaded-at", help="Known original archive download time in UTC")
    parser.add_argument("--timeout", type=float, default=120.0)
    args = parser.parse_args()
    try:
        result = verify_archived_workbook(
            args.source_type,
            args.archive,
            args.receipt,
            args.url,
            manual_file=args.manual_file,
            verified_at=args.verified_at,
            downloaded_at=args.downloaded_at,
            timeout=args.timeout,
        )
    except Exception as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
