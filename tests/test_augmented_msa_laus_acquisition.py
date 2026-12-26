"""Cache and acquisition evidence tests for county LAUS API responses."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path

from hhplab.sources import augmented_msa_controls as controls


class _Response:
    def __init__(self, content: bytes) -> None:
        self.content = content

    def raise_for_status(self) -> None:
        pass


class _Client:
    def __init__(self, *, response: _Response | None = None, **_kwargs) -> None:
        self.response = response
        self.calls = 0

    def __enter__(self) -> _Client:
        return self

    def __exit__(self, *_args) -> None:
        pass

    def post(self, *_args, **_kwargs) -> _Response:
        self.calls += 1
        if self.response is None:
            raise AssertionError("The retained LAUS cache should avoid another request.")
        return self.response


def test_laus_cache_retains_exact_digest_and_original_utc_acquisition(
    monkeypatch, tmp_path: Path
) -> None:
    response_bytes = json.dumps(
        {
            "status": "REQUEST_SUCCEEDED",
            "Results": {
                "series": [
                    {
                        "seriesID": controls.build_county_laus_series_id("01001", measure),
                        "data": [{"year": "2024", "period": "M13", "value": "10"}],
                    }
                    for measure in controls.LAUS_MEASURES
                ]
            },
        }
    ).encode("utf-8")
    client = _Client(response=_Response(response_bytes))
    monkeypatch.setattr(controls.httpx, "Client", lambda **kwargs: client)

    first = controls.fetch_laus_county(["01001"], 2024, 2024, cache_dir=tmp_path)
    assert client.calls == 1
    cache_file = Path(first.loc[0, "cache_path"])
    metadata_path = cache_file.with_suffix(".meta.json")
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    assert metadata["raw_sha256"] == hashlib.sha256(response_bytes).hexdigest()
    first_time = datetime.fromisoformat(first.loc[0, "fetched_at"].replace("Z", "+00:00"))
    assert first_time.utcoffset().total_seconds() == 0

    cached_client = _Client()
    monkeypatch.setattr(controls.httpx, "Client", lambda **kwargs: cached_client)
    second = controls.fetch_laus_county(["01001"], 2024, 2024, cache_dir=tmp_path)
    assert cached_client.calls == 0
    assert second.loc[0, "raw_sha256"] == first.loc[0, "raw_sha256"]
    assert second.loc[0, "fetched_at"] == first.loc[0, "fetched_at"]
