"""Tests for acquisition evidence on Census tract relationship downloads."""

from __future__ import annotations

import hashlib
from datetime import datetime
from pathlib import Path

from hhplab.geographies.boundaries.census.ingest import tract_relationship

RELATIONSHIP_CSV = (
    b"GEOID_TRACT_20|GEOID_TRACT_10|AREALAND_PART|AREALAND_TRACT_10|"
    b"AREALAND_TRACT_20\n01001020100|01001020100|10|20|25\n"
)


class _Response:
    content = RELATIONSHIP_CSV

    def raise_for_status(self) -> None:
        pass


class _Client:
    def __init__(self, **_kwargs) -> None:
        pass

    def __enter__(self) -> _Client:
        return self

    def __exit__(self, *_args) -> None:
        pass

    def get(self, *_args, **_kwargs) -> _Response:
        return _Response()


def test_download_tract_relationship_records_acquisition_evidence(
    monkeypatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(tract_relationship.httpx, "Client", _Client)
    monkeypatch.setattr(
        tract_relationship,
        "persist_file_snapshot",
        lambda *_args, **_kwargs: (
            tmp_path / "relationship.txt",
            "stable-hash",
            len(RELATIONSHIP_CSV),
        ),
    )

    frame, _stable_hash, _size, _raw_path = tract_relationship.download_tract_relationship()

    evidence = frame.attrs["source_provenance"]
    assert datetime.fromisoformat(evidence["downloaded_at"]).utcoffset().total_seconds() == 0
    assert evidence["file_sha256"] == hashlib.sha256(RELATIONSHIP_CSV).hexdigest()
    assert evidence["raw_path"] == str(tmp_path / "relationship.txt")
