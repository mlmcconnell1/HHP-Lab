"""Runtime validation tests for pinned prepared-panel input artifacts."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pandas as pd
import pytest

from hhplab.recipe.executor.inputs import validate_prepared_panel_input
from hhplab.recipe.recipe_schema import DatasetSpec, GeometryRef
from hhplab.storage.provenance import ProvenanceBlock, write_parquet_with_provenance

ARTIFACT_RELATIVE_PATH = "inputs/prepared.parquet"
PARENT_RELATIVE_PATH = "inputs/source.dat"
PARENT_SOURCE_ID = "census/acs5"
PREPARATION_VERSION = "bps-period-end/v1"
MEASURE_COLUMN = "population"
GEO_COLUMN = "msa_id"
YEAR_COLUMN = "year"
DECLARED_YEARS = [2014, 2015]
BASE_FRAME = pd.DataFrame(
    {
        GEO_COLUMN: ["msa-1", "msa-1"],
        YEAR_COLUMN: [2014, 2015],
        MEASURE_COLUMN: [100, 110],
    }
)
PARENT_BYTES = b"pinned source artifact"


def _sha256_bytes(contents: bytes) -> str:
    return hashlib.sha256(contents).hexdigest()


def _build_input(
    project_root: Path,
    *,
    frame: pd.DataFrame | None = None,
    embedded_preparation: str = PREPARATION_VERSION,
    lineage_measure: str = MEASURE_COLUMN,
    parent_path: str = PARENT_RELATIVE_PATH,
) -> DatasetSpec:
    artifact_path = project_root / ARTIFACT_RELATIVE_PATH
    artifact_path.parent.mkdir(parents=True, exist_ok=True)
    parent_file = project_root / parent_path
    parent_file.parent.mkdir(parents=True, exist_ok=True)
    if not parent_file.exists():
        parent_file.write_bytes(PARENT_BYTES)

    params_without_digest = {
        "preparation": PREPARATION_VERSION,
        "parents": [
            {
                "path": parent_path,
                "sha256": _sha256_bytes(PARENT_BYTES),
                "source_id": PARENT_SOURCE_ID,
            }
        ],
        "source_lineage": {lineage_measure: [PARENT_SOURCE_ID]},
    }
    embedded_params = {
        **params_without_digest,
        "preparation": embedded_preparation,
    }
    write_parquet_with_provenance(
        frame.copy() if frame is not None else BASE_FRAME.copy(),
        artifact_path,
        ProvenanceBlock(extra={"prepared_panel": embedded_params}),
    )
    params = {
        **params_without_digest,
        "sha256": _sha256_bytes(artifact_path.read_bytes()),
    }
    return DatasetSpec(
        provider="hhplab",
        product="prepared_panel",
        version=1,
        native_geometry=GeometryRef(type="msa", source="census_msa_2023"),
        years={"years": DECLARED_YEARS},
        path=ARTIFACT_RELATIVE_PATH,
        geo_column=GEO_COLUMN,
        year_column=YEAR_COLUMN,
        params=params,
    )


def test_valid_prepared_panel_input_passes(tmp_path: Path) -> None:
    spec = _build_input(tmp_path)

    validate_prepared_panel_input(spec, tmp_path)


@pytest.mark.parametrize(
    ("parent_state", "expected_message"),
    [("missing", "not found"), ("changed", "digest mismatch")],
    ids=["missing-parent", "changed-parent"],
)
def test_parent_must_exist_and_match_its_pinned_digest(
    tmp_path: Path,
    parent_state: str,
    expected_message: str,
) -> None:
    spec = _build_input(tmp_path)
    parent_path = tmp_path / PARENT_RELATIVE_PATH
    if parent_state == "missing":
        parent_path.unlink()
    else:
        parent_path.write_bytes(b"changed source artifact")

    with pytest.raises(ValueError, match=expected_message):
        validate_prepared_panel_input(spec, tmp_path)


def test_prepared_artifact_must_match_its_pinned_digest(tmp_path: Path) -> None:
    spec = _build_input(tmp_path)
    with (tmp_path / ARTIFACT_RELATIVE_PATH).open("ab") as artifact:
        artifact.write(b"changed")

    with pytest.raises(ValueError, match="digest mismatch"):
        validate_prepared_panel_input(spec, tmp_path)


def test_embedded_preparation_must_match_recipe_params(tmp_path: Path) -> None:
    spec = _build_input(tmp_path, embedded_preparation="other-preparation/v2")

    with pytest.raises(ValueError, match="provenance metadata"):
        validate_prepared_panel_input(spec, tmp_path)


def test_parent_symlink_cannot_escape_project_root(tmp_path: Path) -> None:
    outside_file = tmp_path.parent / f"{tmp_path.name}-outside.dat"
    outside_file.write_bytes(PARENT_BYTES)
    parent_file = tmp_path / PARENT_RELATIVE_PATH
    parent_file.parent.mkdir(parents=True, exist_ok=True)
    parent_file.symlink_to(outside_file)
    spec = _build_input(tmp_path)

    with pytest.raises(ValueError, match="escapes the project root"):
        validate_prepared_panel_input(spec, tmp_path)


@pytest.mark.parametrize(
    ("frame", "expected_message"),
    [
        (
            pd.DataFrame({GEO_COLUMN: ["msa-1"], YEAR_COLUMN: [2013], MEASURE_COLUMN: [100]}),
            "year coverage",
        ),
        (
            pd.DataFrame(
                {
                    GEO_COLUMN: ["msa-1", "msa-1"],
                    YEAR_COLUMN: [2014, 2014],
                    MEASURE_COLUMN: [100, 101],
                }
            ),
            "duplicate",
        ),
        (
            pd.DataFrame(
                {
                    GEO_COLUMN: [None, "msa-1"],
                    YEAR_COLUMN: [2014, 2015],
                    MEASURE_COLUMN: [100, 110],
                }
            ),
            "non-null",
        ),
        (
            pd.DataFrame(
                {
                    GEO_COLUMN: ["msa-1", "msa-1"],
                    YEAR_COLUMN: [2014, 2015],
                    "other": [100, 110],
                }
            ),
            "source_lineage measure",
        ),
    ],
    ids=["year-coverage", "duplicate-key", "null-geography-key", "missing-measure"],
)
def test_panel_data_contract_is_checked(
    tmp_path: Path,
    frame: pd.DataFrame,
    expected_message: str,
) -> None:
    spec = _build_input(tmp_path, frame=frame)

    with pytest.raises(ValueError, match=expected_message):
        validate_prepared_panel_input(spec, tmp_path)
