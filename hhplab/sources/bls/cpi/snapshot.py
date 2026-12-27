"""Offline ingestion of a pinned BLS CPI release into a versioned annual table."""

from __future__ import annotations

import hashlib
import io
import json
import re
from datetime import date
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from hhplab.artifacts.naming.naming import cpi_bulk_filename
from hhplab.sources.bls.cpi.acquisition import (
    CPI_BULK_ROOT,
    CPI_U_LOCAL_RENT_SOURCE_ID,
)
from hhplab.sources.bls.cpi.bulk import CPI_BULK_COLUMNS, read_cpi_bulk
from hhplab.sources.bls.cpi.ingest import CPI_U_ALL_ITEMS_SERIES_ID, CPI_U_PRODUCER
from hhplab.storage.provenance import (
    ProvenanceBlock,
    read_provenance,
    write_parquet_with_provenance,
)

PIN_SCHEMA = "bls-cpi-release/1"
TABLE_SCHEMA = "bls-cpi-annual/1"
DEFINITIONS = frozenset({"cu.series", "cu.item", "cu.txt"})


def _unique_fields(pairs: list[tuple[str, object]]) -> dict:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate CPI pin field. Supply a single digest per input.")
    return result


def _release(pins: Path) -> tuple[dict, str]:
    release = json.loads(pins.read_text(encoding="utf-8"), object_pairs_hook=_unique_fields)
    return _validated_release(release)


def _validated_release(release: object) -> tuple[dict, str]:
    if (
        not isinstance(release, dict)
        or set(release) != {"schema", "vintage", "download_date", "files"}
        or release["schema"] != PIN_SCHEMA
        or not isinstance(release["vintage"], str)
        or not release["vintage"].strip()
        or not isinstance(release["download_date"], str)
        or not isinstance(release["files"], dict)
    ):
        raise ValueError(f"Supply a {PIN_SCHEMA} manifest with vintage, download_date and files")
    date.fromisoformat(release["download_date"])
    files = release["files"]
    data = files.keys() - DEFINITIONS
    if len(data) != 1 or not DEFINITIONS.issubset(files):
        raise ValueError("Pin cu.series, cu.item, cu.txt and one cu.data.* file")
    name = next(iter(data))
    if not re.fullmatch(r"cu\.data\.\d+\.[\w.-]+", name):
        raise ValueError("Supply the original BLS cu.data.* filename without a directory")
    for filename, digest in files.items():
        if not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest):
            raise ValueError(f"Supply a lowercase SHA-256 for {filename}")
    return release, name


def _check_inputs(input_dir: Path, files: dict[str, str]) -> None:
    for name, digest in files.items():
        with (input_dir / name).open("rb") as stream:
            actual = hashlib.file_digest(stream, "sha256").hexdigest()
        if actual != digest:
            raise ValueError(f"SHA-256 mismatch for {name}. Restore the pinned release.")
    guide = (input_dir / "cu.txt").read_text(encoding="ascii", errors="replace")
    if not re.search(r"\bM13\b[^\n]*\bS03\b[^\n]*\bannual averages\b", guide, re.I):
        raise ValueError("Check cu.txt for BLS M13 and S03 annual averages definitions")


def _table_digest(frame: pd.DataFrame) -> str:
    content = frame.to_json(orient="split", index=False, double_precision=15)
    return hashlib.sha256(content.encode()).hexdigest()


def load_cpi_snapshot(path: Path, sha256: str) -> pd.DataFrame:
    """Read the exact pinned annual table, including its release and selection checks."""
    from hhplab.storage.provenance import PROVENANCE_KEY

    payload = path.read_bytes()
    if hashlib.sha256(payload).hexdigest() != sha256:
        raise ValueError(f"CPI SHA-256 mismatch at {path}. Check the recipe and retained file.")
    table = pq.read_table(io.BytesIO(payload))
    block = (table.schema.metadata or {}).get(PROVENANCE_KEY)
    if not block:
        raise ValueError("Missing CPI provenance. Use hhplab ingest cpi-bulk.")
    extra = ProvenanceBlock.from_json(block.decode()).extra
    _validated_release(extra.get("release"))
    frame = table.to_pandas()
    if (
        extra.get("schema") != TABLE_SCHEMA
        or extra.get("producer") != CPI_U_PRODUCER
        or extra.get("source_root") != CPI_BULK_ROOT
        or frame.empty
        or tuple(frame.columns) != CPI_BULK_COLUMNS
        or extra.get("table_sha256") != _table_digest(frame)
        or extra.get("series_ids") != sorted(frame.series_id.unique())
        or extra.get("start_year") != frame.year.min()
        or extra.get("end_year") != frame.year.max()
        or frame.duplicated(["series_id", "year"]).any()
        or len(frame) != len(extra["series_ids"]) * (extra["end_year"] - extra["start_year"] + 1)
    ):
        raise ValueError("Invalid CPI snapshot or provenance. Rebuild with hhplab ingest cpi-bulk.")
    if (
        CPI_U_ALL_ITEMS_SERIES_ID not in extra["series_ids"]
        or CPI_U_LOCAL_RENT_SOURCE_ID not in set(frame.source_id)
    ):
        raise ValueError("Include both national CPI-U and local SEHA in hhplab ingest cpi-bulk.")
    frame.attrs["cpi_release"] = extra["release"]
    return frame


def _verify_national(frame: pd.DataFrame, path: Path) -> dict:
    """Compare each requested year with the original national API artifact."""
    national = frame.loc[frame.series_id == CPI_U_ALL_ITEMS_SERIES_ID]
    if national.empty:
        raise ValueError(f"Include --series {CPI_U_ALL_ITEMS_SERIES_ID} for a national check")
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        stream.seek(0)
        reference = pd.read_parquet(stream, columns=["series_id", "period", "year", "cpi_u"])
    valid = reference.series_id.eq(CPI_U_ALL_ITEMS_SERIES_ID) & reference.period.eq("M13")
    if not valid.fillna(False).all():
        raise ValueError("Use the national CUUR0000SA0 M13 artifact from hhplab ingest cpi-u")
    if reference.year.duplicated().any():
        raise ValueError("Duplicate years in the national reference. Check the API artifact.")
    expected = reference.set_index("year").cpi_u.reindex(national.year)
    actual = national.set_index("year").value
    mismatch = actual.isna() | expected.isna() | actual.ne(expected)
    if mismatch.any():
        years = actual.index[mismatch].tolist()
        raise ValueError(f"Missing or different national M13 values in {years}. Check vintages.")
    return {"sha256": digest, "matched_years": actual.index.tolist()}


def ingest_cpi_bulk(
    *,
    input_dir: Path,
    pins: Path,
    series_ids: tuple[str, ...],
    start_year: int,
    end_year: int,
    output_dir: Path,
    national_reference: Path | None = None,
) -> dict:
    """Verify all input bytes on every call. Keep conflicting artifacts intact."""
    if not 1900 <= start_year <= end_year <= 9999:
        raise ValueError("Supply four-digit CPI years in ascending order starting in 1900 or later")
    if not series_ids or len(series_ids) != len(set(series_ids)):
        raise ValueError("Supply one or more distinct CPI series IDs")
    release, data_name = _release(pins)
    _check_inputs(input_dir, release["files"])
    selected = tuple(sorted(series_ids))
    request = {
        "schema": TABLE_SCHEMA,
        "producer": CPI_U_PRODUCER,
        "source_root": CPI_BULK_ROOT,
        "release": release,
        "series_ids": list(selected),
        "start_year": start_year,
        "end_year": end_year,
    }
    digest = hashlib.sha256(json.dumps(request, sort_keys=True).encode()).hexdigest()
    path = output_dir / cpi_bulk_filename(start_year, end_year, digest)
    cached = path.exists()
    if cached:
        provenance = read_provenance(path)
        frame = pd.read_parquet(path)
        if (
            provenance is None
            or provenance.extra != {**request, "table_sha256": _table_digest(frame)}
            or tuple(frame.columns) != tuple(CPI_BULK_COLUMNS)
        ):
            raise ValueError(f"CPI cache mismatch at {path}. Use a fresh output directory.")
    else:
        frame = read_cpi_bulk(
            data_path=input_dir / data_name, series_path=input_dir / "cu.series",
            item_path=input_dir / "cu.item", series_ids=selected, start_year=start_year,
            end_year=end_year,
        )
        _check_inputs(input_dir, release["files"])
    checks = {}
    if national_reference is not None:
        checks["national_check"] = _verify_national(frame, national_reference)
    if not cached:
        provenance = ProvenanceBlock(extra={**request, "table_sha256": _table_digest(frame)})
        write_parquet_with_provenance(frame, path, provenance)
    return {
        **checks,
        "status": "ok", "output_path": str(path), "cache_hit": cached,
        "output_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "request_sha256": digest, "vintage": release["vintage"], "rows": len(frame),
        "counts": frame["status"].value_counts().to_dict(),
        "series_ids": list(selected), "start_year": start_year, "end_year": end_year,
    }
