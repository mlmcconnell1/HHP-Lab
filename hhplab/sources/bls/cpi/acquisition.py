"""Register the products selected from a retained BLS CPI bulk download."""

import hashlib
import re
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path

from hhplab.registry.source_registry import SourceRegistryEntry, register_source
from hhplab.sources.bls.cpi.ingest import (
    CPI_U_ALL_ITEMS_SERIES_ID,
    CPI_U_ALL_ITEMS_SOURCE_ID,
    CPI_U_PRODUCER,
)

CPI_U_LOCAL_RENT_SOURCE_ID = "bls/cpi_u_local_rent"
CPI_LOCAL_RENT_PATTERN = re.compile(r"CUUS(?:S[1-4][0-9][A-G]|A[0-9]{3})SEHA")
CPI_BULK_ROOT = "https://downloadt.bls.gov/pub/time.series/cu/"
CPI_PRODUCTS = frozenset({CPI_U_ALL_ITEMS_SOURCE_ID, CPI_U_LOCAL_RENT_SOURCE_ID})


def register_cpi_download(
    path: Path,
    *,
    series_ids: Iterable[str],
    vintage: str,
    downloaded_at: datetime,
    registry_path: Path | None = None,
) -> tuple[SourceRegistryEntry, ...]:
    """Record one acquisition per selected product after the caller verifies series.

    Keep the original BLS filename. One bulk file may supply both products.
    A catalog series identifier alone does not establish observation availability.
    """
    if not re.fullmatch(r"cu\.(?:data\.\d+\.[\w.-]+|series|area|item|period|txt)", path.name):
        raise ValueError("Use the original BLS CPI bulk filename, e.g. cu.data.0.Current")
    if not vintage.strip() or downloaded_at.utcoffset() is None:
        raise ValueError("Supply a CPI vintage and a timezone-aware download timestamp")
    national, local = [], []
    for series in sorted(set(series_ids)):
        if series == CPI_U_ALL_ITEMS_SERIES_ID:
            national.append(series)
        elif CPI_LOCAL_RENT_PATTERN.fullmatch(series):
            local.append(series)
        else:
            raise ValueError(f"Unsupported CPI series {series!r}. Use national SA0 or local SEHA")
    if not national and not local:
        raise ValueError("Supply at least one selected CPI series")
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    entries = []
    for source_id, selected, item, period in (
        (CPI_U_ALL_ITEMS_SOURCE_ID, national, "SA0", "M13"),
        (CPI_U_LOCAL_RENT_SOURCE_ID, local, "SEHA", "S03"),
    ):
        if not selected:
            continue
        entries.append(register_source(
            "bls_cpi", CPI_BULK_ROOT + path.name, digest,
            source_name=CPI_U_PRODUCER, file_size=path.stat().st_size, local_path=path,
            registry_path=registry_path,
            metadata={
                "source_id": source_id,
                "product": source_id.split("/")[1],
                "series_ids": selected,
                "item_code": item,
                "seasonal_adjustment": "not_seasonally_adjusted",
                "area_codes": [series[4:8] for series in selected],
                "period": period,
                "vintage": vintage,
                "downloaded_at": downloaded_at.isoformat(),
            },
        ))
    return tuple(entries)
