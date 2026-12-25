"""End-to-end acceptance for Phase B public aggregate figures."""

from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest
import yaml

from hhplab.results import publish as publisher
from hhplab.results.bundle import read_bundle
from hhplab.schema.redistribution import (
    PermissionSource,
    PermissionTermsOrigin,
    RedistributionEvidence,
)
from hhplab.schema.results import canonical_bytes
from tests import test_results_publication as publication_fixtures


def _aggregate_panel(
    *, group_split: int = 10, shifted_group: bool = False, geography_count: int = 20,
) -> pd.DataFrame:
    records = []
    for index in range(geography_count):
        geo_id = f"G{index + 1:02}"
        if shifted_group:
            group = "C" if 5 <= index < 15 else ("A" if index < 5 else "B")
        else:
            group = "A" if index < group_split else "B"
        records.append({
            "geo_id": geo_id,
            "year": 2022,
            "x": float(index + 1),
            "y": float((index + 1) * 2 + (index % 3) / 10),
            "group": group,
        })
    panel = pd.DataFrame(records)
    panel.attrs["measures"] = {"x": {"unit": "beds"}, "y": {"unit": "people"}}
    return panel


def _bundle(tmp_path, *, private: bool = False, panel: pd.DataFrame | None = None) -> Path:
    return publication_fixtures._run_bundle(
        tmp_path,
        "supports_claim",
        private=private,
        extra_panels={"panel": panel if panel is not None else _aggregate_panel()},
    )


def _figure_source(root, bundle: Path, figure: dict, *, slug: str = "study") -> Path:
    return publication_fixtures._source(root, bundle, slug=slug, figures=[figure])


def _published_figure_paths(package: Path) -> tuple[Path, Path, dict]:
    provenance = json.loads((package / "provenance.json").read_bytes())
    figure_record = next(
        item for item in provenance["artifacts"] if item.get("path", "").endswith(".svg")
    )
    data = package / figure_record["csv_path"]
    figure = package / figure_record["path"]
    return data, figure, provenance


@pytest.mark.parametrize(
    "figure",
    [
        pytest.param(
            {"kind": "binned_scatter", "finding": "effect", "x": "x", "y": "y"},
            id="binned-scatter",
        ),
        pytest.param(
            {"kind": "group_trend", "finding": "effect", "group": "group", "y": "y"},
            id="group-trend",
        ),
    ],
)
def test_public_aggregate_figures_match_preview_and_hide_rows(tmp_path, figure):
    pytest.importorskip("matplotlib")
    bundle = _bundle(tmp_path / "build")
    source = _figure_source(tmp_path, bundle, figure)
    destination = tmp_path / "published"

    preview = publisher.publish(source, destination, bundle=bundle, dry_run=True)

    assert not destination.exists()
    committed = publisher.publish(source, destination, bundle=bundle)

    assert preview["paths"] == committed["paths"]
    package = destination / "study"
    data_path, figure_path, provenance = _published_figure_paths(package)
    with data_path.open(newline="", encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) >= 1
    assert sum(int(row["n_geographies"]) for row in rows) == 20
    required_units = ("beds", "people") if figure["kind"] == "binned_scatter" else ("people",)
    data_text = data_path.read_text(encoding="utf-8")
    svg_text = figure_path.read_text(encoding="utf-8")
    assert all(unit in data_text + svg_text for unit in required_units)
    assert data_path.is_file() and figure_path.is_file()
    assert all(
        f"G{index:02}".encode() not in data_path.read_bytes() + figure_path.read_bytes()
        for index in range(1, 21)
    )
    assert str(bundle).encode() not in (package / "provenance.json").read_bytes()
    assert provenance["bundle"]["run_id"] == read_bundle(bundle).manifest.run_id


@pytest.mark.parametrize(
    "figure",
    [
        pytest.param(
            {"kind": "binned_scatter", "finding": "effect", "x": "x", "y": "y"},
            id="scatter-needs-two-drawable-bins",
        ),
        pytest.param(
            {"kind": "group_trend", "finding": "effect", "group": "group", "y": "y"},
            id="trend-needs-drawable-cells",
        ),
    ],
)
def test_aggregate_figure_refuses_when_suppression_leaves_no_drawable_cells(tmp_path, figure):
    panel = _aggregate_panel(group_split=9)
    if figure["kind"] == "binned_scatter":
        panel = _aggregate_panel(geography_count=18)
    else:
        panel["group"] = ["A"] * 6 + ["B"] * 7 + ["C"] * 7
    bundle = _bundle(tmp_path / "build", panel=panel)
    source = _figure_source(tmp_path, bundle, figure)
    destination = tmp_path / "published"

    with pytest.raises(publisher.PublicationError) as caught:
        publisher.publish(source, destination, bundle=bundle)

    assert caught.value.code == "figure_failed"
    assert not destination.exists()


@pytest.mark.parametrize(
    "figure",
    [
        pytest.param(
            {"kind": "binned_scatter", "finding": "effect", "x": "x", "y": "y"},
            id="binned-scatter",
        ),
        pytest.param(
            {"kind": "group_trend", "finding": "effect", "group": "group", "y": "y"},
            id="group-trend",
        ),
    ],
)
def test_paired_private_figure_reads_public_rows_and_leaves_private_details_out(
    tmp_path, figure,
):
    pytest.importorskip("matplotlib")
    public_bundle = _bundle(tmp_path / "public")
    private_bundle = _bundle(tmp_path / "private", private=True)
    source = _figure_source(tmp_path, public_bundle, figure)
    destination = tmp_path / "published"

    publisher.publish(
        source,
        destination,
        bundle=private_bundle,
        public_bundle=public_bundle,
    )

    package = destination / "study"
    public_contents = read_bundle(public_bundle)
    private_contents = read_bundle(private_bundle)
    assert public_contents.manifest.input_identities == private_contents.manifest.input_identities
    assert json.loads((package / "provenance.json").read_bytes())["bundle"]["run_id"] == (
        public_contents.manifest.run_id
    )
    serialized = b"".join(path.read_bytes() for path in package.rglob("*") if path.is_file())
    assert private_contents.manifest.run_id.encode() not in serialized
    assert private_contents.manifest_sha256.encode() not in serialized
    assert str(private_bundle).encode() not in serialized


def test_aggregate_figure_requires_strict_public_row_level_permission(tmp_path, monkeypatch):
    def denied_rows(source_ids):
        return {
            source: PermissionSource(
                row_level="restricted",
                aggregate="allowed",
                terms_origin=PermissionTermsOrigin.CATALOG,
                evidence=(RedistributionEvidence(
                    "https://example.org/synthetic-terms",
                    "2026-12-25",
                    "Synthetic aggregate permission only",
                ),),
            )
            for source in source_ids
        }

    monkeypatch.setattr("hhplab.results.runner.resolve_permission_sources", denied_rows)
    bundle = _bundle(tmp_path / "build")
    source = _figure_source(
        tmp_path,
        bundle,
        {"kind": "group_trend", "finding": "effect", "group": "group", "y": "y"},
    )
    destination = tmp_path / "published"

    with pytest.raises(publisher.PublicationError):
        publisher.publish(source, destination, bundle=bundle)

    assert not destination.exists()


def test_group_trend_suppresses_small_cells_and_counts_each_geography_once(tmp_path):
    pytest.importorskip("matplotlib")
    panel = _aggregate_panel(group_split=9)
    # Repeated annual rows must not turn nine distinct geographies into a
    # publishable cell. The fixture helper's one-year base is expanded here.
    panel = pd.concat([panel.assign(year=2021), panel], ignore_index=True)
    panel.attrs["measures"] = {"x": {"unit": "beds"}, "y": {"unit": "people"}}
    bundle = _bundle(tmp_path / "build", panel=panel)
    source = _figure_source(
        tmp_path,
        bundle,
        {"kind": "group_trend", "finding": "effect", "group": "group", "y": "y"},
    )
    destination = tmp_path / "published"

    publisher.publish(source, destination, bundle=bundle)

    data_path, _, _ = _published_figure_paths(destination / "study")
    with data_path.open(newline="", encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    # Only the 11-geography cell remains for each of two years.
    assert {(row["group_value"], int(row["n_geographies"])) for row in rows} == {("B", 11)}
    assert len(rows) == 2
    assert "G01" not in data_path.read_text(encoding="utf-8")


def test_disclosure_ledger_blocks_partial_cross_slug_overlap_after_retraction(
    tmp_path,
):
    pytest.importorskip("matplotlib")
    first_bundle = _bundle(tmp_path / "first")
    destination = tmp_path / "published"
    first_source = _figure_source(
        tmp_path,
        first_bundle,
        {"kind": "group_trend", "finding": "effect", "group": "group", "y": "y"},
    )
    publisher.publish(first_source, destination, bundle=first_bundle)
    first_page = publication_fixtures._page(destination / "study")
    receipt_id = first_page["history"][-1]["disclosure_receipt"]
    ledger_receipt = publisher._release_root(destination) / f"disclosure-{receipt_id}.json"
    assert ledger_receipt.is_file()

    retraction = publication_fixtures._source(
        tmp_path / "retraction-source",
        first_bundle,
        status="retracted",
        bundle=None,
        findings=[],
        primary_finding=None,
        retraction_note="Permission for this synthetic release was withdrawn.",
        change_note="Withdrawn synthetic release.",
    )
    publisher.publish(retraction, destination)
    committed = publication_fixtures._snapshot(destination)

    second_bundle = _bundle(
        tmp_path / "second", panel=_aggregate_panel(shifted_group=True),
    )
    second_source = _figure_source(
        tmp_path,
        second_bundle,
        {"kind": "group_trend", "finding": "effect", "group": "group", "y": "y"},
        slug="another-study",
    )
    with pytest.raises(publisher.PublicationError) as caught:
        publisher.publish(second_source, destination, bundle=second_bundle)

    assert caught.value.code == "disclosure_overlap"
    assert publication_fixtures._snapshot(destination) == committed
    assert ledger_receipt.is_file()


def test_repeated_identical_aggregate_release_reuses_disclosure_without_refusal(tmp_path):
    pytest.importorskip("matplotlib")
    bundle = _bundle(tmp_path / "build")
    destination = tmp_path / "published"
    source = _figure_source(
        tmp_path,
        bundle,
        {"kind": "group_trend", "finding": "effect", "group": "group", "y": "y"},
    )

    publisher.publish(source, destination, bundle=bundle)
    publisher.publish(source, destination, bundle=bundle)

    page = publication_fixtures._page(destination / "study")
    assert len(page["history"]) == 2
    token = page["history"][-1]["disclosure_receipt"]
    receipt_path = publisher._release_root(destination) / f"disclosure-{token}.json"
    assert json.loads(receipt_path.read_bytes())["cells"] == []


def test_missing_disclosure_receipt_blocks_later_aggregate_publish(tmp_path):
    pytest.importorskip("matplotlib")
    bundle = _bundle(tmp_path / "first")
    destination = tmp_path / "published"
    source = _figure_source(
        tmp_path,
        bundle,
        {"kind": "group_trend", "finding": "effect", "group": "group", "y": "y"},
    )
    publisher.publish(source, destination, bundle=bundle)

    page_path = destination / "study" / "index.md"
    frontmatter, body = page_path.read_text(encoding="utf-8").split("---\n", 2)[1:]
    page = yaml.safe_load(frontmatter)
    page["history"][-1]["disclosure_receipt"] = "0" * 64
    page_path.write_text(
        "---\n" + yaml.safe_dump(page, sort_keys=False, allow_unicode=True)
        + "---\n" + body,
        encoding="utf-8",
    )
    provenance_path = page_path.with_name("provenance.json")
    provenance = json.loads(provenance_path.read_bytes())
    provenance["asset_sha256"]["index.md"] = hashlib.sha256(page_path.read_bytes()).hexdigest()
    provenance_path.write_bytes(canonical_bytes(provenance))
    committed = publication_fixtures._snapshot(destination)
    next_bundle = _bundle(tmp_path / "second", panel=_aggregate_panel(shifted_group=True))
    next_source = _figure_source(
        tmp_path,
        next_bundle,
        {"kind": "group_trend", "finding": "effect", "group": "group", "y": "y"},
        slug="another-study",
    )

    with pytest.raises(publisher.PublicationError) as caught:
        publisher.publish(next_source, destination, bundle=next_bundle)

    assert caught.value.code == "disclosure_history"
    assert publication_fixtures._snapshot(destination) == committed


@pytest.mark.parametrize("change", ["statistics", "partial-membership"])
def test_conflicting_cells_in_one_request_fail_before_activation(tmp_path, change):
    members = [[f"G{i}", 2024] for i in range(10)]
    cell = {"measure": "beds", "members": members, "statistics": [5.0, 10]}
    other = dict(cell)
    if change == "statistics":
        other["statistics"] = [6.0, 10]
    else:
        other["members"] = [*members[1:], ["G10", 2024]]
    with pytest.raises(publisher.PublicationError) as caught:
        publisher._disclosure_reservation(tmp_path, {}, [cell, other])
    assert caught.value.code == "disclosure_overlap"
    assert not list(tmp_path.iterdir())
