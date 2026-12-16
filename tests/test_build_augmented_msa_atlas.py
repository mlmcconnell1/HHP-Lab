"""The static handoff is restricted to the reviewed same-year area set."""

import hashlib
import json

import pandas as pd
import pytest
from shapely.geometry import MultiPolygon, box

from scripts import build_augmented_msa_atlas as atlas

STUDY = ["augmented-11460", "augmented-31700"]
OTHER = "augmented-14860"


@pytest.mark.parametrize(
    ("ids", "valid"),
    [
        pytest.param([*reversed(STUDY), STUDY[0]], True, id="repeated-panel-years"),
        pytest.param([STUDY[0], OTHER], False, id="same-size-wrong-sample"),
        pytest.param([*STUDY, None], False, id="null-id"),
    ],
)
def test_study_selection(tmp_path, monkeypatch, ids, valid):
    panel = tmp_path / "panel.parquet"
    pd.DataFrame({"area_id": ids}).to_parquet(panel)
    expected = hashlib.sha256("\n".join(STUDY).encode()).hexdigest()
    monkeypatch.setattr(atlas, "STUDY_IDS_SHA256", expected)
    if valid:
        assert atlas.study_ids(panel) == STUDY
    else:
        with pytest.raises(ValueError, match="same-year"):
            atlas.study_ids(panel)


def test_release_checks_moved_roster_and_source_hashes(tmp_path):
    files = {}
    for key in atlas.ROSTER_TABLES:
        path = tmp_path / f"augmented_msa_{key}_v1.parquet"
        path.write_text(key)
        files[f"/original/{path.name}"] = {"sha256": atlas.digest(path)}
    source = tmp_path / "geometry"
    source.write_text("county")
    record = {"path": source.name, "sha256": atlas.digest(source)}
    sources = dict.fromkeys(atlas.SOURCE_KEYS, record)
    release = tmp_path / "release.json"
    inputs = {"files_sha256": files, "source_manifests": {"roster": {"source_files": sources}}}
    release.write_text(json.dumps({"inputs": inputs}))
    assert atlas.checked_sources(release, tmp_path, tmp_path)["county_geometries_c2020"] == source
    with source.open("a") as stream:
        stream.write("changed")
    with pytest.raises(ValueError, match="hash mismatch"):
        atlas.checked_sources(release, tmp_path, tmp_path)


def test_honolulu_focus_retains_remote_geometry():
    populated = box(-158.2, 21.3, -157.7, 21.7)
    remote = box(-178.4, 28.3, -178.3, 28.4)
    islands = MultiPolygon([populated, remote])
    shapes, bounds = atlas.project([islands, islands], True)
    assert shapes[0].bounds[0] < bounds[0]
    assert len(shapes[0].geoms) == 2


def test_reporting_exception_keeps_mapped_and_documented_shares_separate():
    row = pd.Series(
        {
            "area_id": STUDY[1],
            "mapped_anchor_population_share": 1.0,
            "reporting_scope_basis": "documented_municipal_footprint",
            "documented_reporting_population_share": 0.741,
        }
    )
    support = pd.DataFrame({"review_note": [None, "Reviewed", "Reviewed"]})
    notes = atlas.notes_for(row, support)
    assert "100.0%" in notes[0]
    assert "74.1%" in notes[1]
    assert notes.count("Reviewed") == 1
