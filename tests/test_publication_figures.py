"""Synthetic tests for deterministic, permission-fed publication figures."""

from __future__ import annotations

import csv
import io
import json
import statistics
import xml.etree.ElementTree as ET

import pytest

from hhplab.results.figures import (
    FigureError,
    PublicationForest,
    _render_estimate_svg,
    render_aggregate_figure,
    render_forest_svg,
    render_interval_svg,
    render_publication_forest,
    render_research_assets,
)

INTERVAL = dict(title="Annual change", units="people per 100 beds",
                method="Bootstrap", estimate=1.5, lower=-12.8, upper=4.2, level=.95)


def test_supplementary_interval_preserves_asymmetry_and_accessible_labels():
    svg = render_interval_svg(**INTERVAL)
    assert svg == render_interval_svg(**INTERVAL)
    root = ET.fromstring(svg)
    assert root[0].text == INTERVAL["title"]
    assert "Estimate +1.50 people per 100 beds" in root[1].text
    assert "95% confidence interval −12.80 to +4.20 (Bootstrap)" in root[1].text
    assert root.attrib["role"] == "img"


@pytest.mark.parametrize("change", [
    {"level": 1}, {"estimate": float("nan")}, {"upper": 0}, {"lower": 5}, {"method": ""},
])
def test_invalid_supplementary_interval(change):
    with pytest.raises(FigureError):
        render_interval_svg(**(INTERVAL | change))


FOREST = dict(title="Annual changes", units="People", method="WCR-C", level=.95,
              rows=[("First & second", 1, -2, 3), ("Later", -1, -3, 2)], ticks=[-4, 0, 4])


def test_forest_directional_scale():
    svg = render_forest_svg(**(FOREST | dict(ticks=list(range(-100, 101, 25)))),
                            directions=("Fewer", "More"), references=(-100, -50))
    root = ET.fromstring(svg)
    lines = root.findall("{*}line")
    assert len(lines) == 9
    assert [i for i, line in enumerate(lines) if line.get("stroke-width") == "2"] == [0, 2, 4]
    assert float(lines[4].get("x1")) == 444
    assert "Left: Fewer. Right: More." in root[1].text
    assert "+100" in [node.text for node in root.findall("{*}text")]


def test_forest_shared_axis_and_accessible_values():
    svg = render_forest_svg(**FOREST)
    assert svg == render_forest_svg(**FOREST)
    root = ET.fromstring(svg)
    assert "First & second +1.00  [−2.00, +3.00]" in root[1].text
    assert [float(c.get("cx")) for c in root.findall("{*}circle")] == [400, 336]
    assert float(root.findall("{*}line")[1].get("x1")) == 368


@pytest.mark.parametrize("change", [
    {"rows": []}, {"rows": FOREST["rows"] * 2}, {"ticks": [-4, 1, 4]},
    {"ticks": [-2, 0, 4]}, {"rows": [("Missing", float("nan"), 0, 1)]},
])
def test_invalid_forest(change):
    with pytest.raises(FigureError):
        render_forest_svg(**(FOREST | change))


def _publication_rows():
    common = {
        "method": "WCR", "observations": "120", "clusters": "24",
        "source_sha256": "a" * 64, "level": "0.95", "seed": "123",
        "draws": "999", "units": "Units per hour", "run_id": "run-synthetic",
        "sample_source": "sample-synthetic@base", "investigation": "investigation-synthetic@rev1",
        "comparisons_sha256": "b" * 64,
        "selection": "all", "drop": "0", "inference": "WCR-C", "predictor_scale": "1",
        "manifest_sha256": "c" * 64, "panel_sha256": "d" * 64, "sample_sha256": "e" * 64,
        "membership_sha256": "f" * 64, "roster_sha256": "0" * 64, "replay_sha256": "1" * 64,
    }
    return [
        common | {
            "label": "All sites", "sample": "full",
            "model": "main", "scope": "all", "estimate": "1.2300",
            "lower": "-0.5000", "upper": "2.7500", "term": "hours",
        },
        common | {
            "label": "Trimmed sites", "sample": "trimmed", "observations": "118",
            "selection": "drop_largest", "drop": "2",
            "model": "main", "scope": "trimmed", "estimate": "-2.125",
            "lower": "-4.000", "upper": "-0.250", "term": "hours",
        },
    ]


def _publication_forest():
    return PublicationForest(
        id="forest-synthetic", title="Association across samples",
        units="Units per hour", caption="Intervals show the declared WCR-C comparison.",
        alt_text="Two estimates with confidence intervals, first positive and second negative.",
        ticks=[-5, -2, 0, 2, 5], directions=("Fewer", "More"),
        reference=0, investigation="investigation-synthetic@rev1",
        comparisons_file="comparisons/synthetic.csv", comparisons_sha256="b" * 64,
        sample_source="sample-synthetic@base", term="hours", method="WCR-C", level=0.95,
        seed=123, draws=999, estimate_column="estimate", lower_column="lower",
        upper_column="upper", observations_column="observations", clusters_column="clusters",
        rows=[
            {"label": "All sites", "sample": "full",
             "model": "main", "scope": "all", "selection": "all", "observations": 120,
             "clusters": 24, "source_sha256": "a" * 64},
            {"label": "Trimmed sites", "sample": "trimmed",
             "model": "main", "scope": "trimmed", "selection": "drop_largest", "drop": 2,
             "observations": 118, "clusters": 24, "source_sha256": "a" * 64},
        ],
    )


def test_publication_forest_preserves_exact_rows_metadata_and_accessibility():
    rows = _publication_rows()
    evidence = {
        "id": "evidence-synthetic", "finding": "finding-synthetic", "run_id": "run-synthetic",
        "inputs_sha256": "c" * 64, "selection": "synthetic-selection",
        "drop": "none", "sample_sha256": "d" * 64, "panel_sha256": "e" * 64,
        "manifest_sha256": "f" * 64, "replay_sha256": "0" * 64,
        "compared_columns": ["estimate", "lower", "upper"], "inference": "WCR-C",
    }
    assets = render_publication_forest(
        finding="finding-synthetic", forest=_publication_forest(), rows=rows, evidence=evidence
    )
    assert set(assets.assets) == {"figures/forest-synthetic.svg", "data/forest-synthetic.csv"}
    assert assets == render_publication_forest(
        finding="finding-synthetic", forest=_publication_forest(), rows=rows, evidence=evidence
    )
    parsed_rows = list(
        csv.DictReader(io.StringIO(assets.assets["data/forest-synthetic.csv"].decode()))
    )
    assert parsed_rows == rows
    assert [row["estimate"] for row in parsed_rows] == ["1.2300", "-2.125"]
    root = ET.fromstring(assets.assets["figures/forest-synthetic.svg"])
    assert b"<svg " in assets.assets["figures/forest-synthetic.svg"]
    assert b"ns0:" not in assets.assets["figures/forest-synthetic.svg"]
    assert root.attrib["role"] == "img"
    assert "Two estimates" in root.find("{*}desc").text
    metadata = json.loads(root.find("{*}metadata").text)
    assert metadata["rows"] == rows
    assert metadata["evidence"] == evidence
    assert metadata["forest"]["caption"] == _publication_forest().caption
    assert assets.artifacts[0]["strict_disposition"] == "included"
    assert assets.artifacts[0]["source_table"] == "results/regression_estimates.parquet"
    assert assets.artifacts[0]["row_filter"] == assets.artifacts[1]["row_filter"]
    assert assets.artifacts[0]["row_filter"]["finding_id"] == "finding-synthetic"
    assert assets.artifacts[0]["row_filter"]["evidence"] == evidence
    assert "[Download figure data](<data/forest-synthetic.csv>)" in assets.figures_markdown


def test_publication_forest_rejects_mixed_inference_contract():
    rows = _publication_rows()
    rows[1]["draws"] = "1000"
    with pytest.raises(FigureError, match="seed, draws, or units"):
        render_publication_forest(
            finding="finding-synthetic", forest=_publication_forest(), rows=rows,
            evidence={"inference": "WCR-C"},
        )


def _render(*, finding_ids=("effect",)):
    estimate_rows = (
        {
            "analysis": "fit",
            "variant": "base",
            "term": "x",
            "base_term": "x",
            "estimate": 1.0,
            "se": 0.2,
            "ci_level": 0.95,
            "ci_lo": 0.6,
            "ci_hi": 1.4,
            "p": 0.01,
        },
    )
    fit_rows = ({"analysis": "fit", "variant": "base", "n": 36, "n_clusters": 12, "r2": 0.8},)
    findings = {
        finding_id: {
            "claim": "Estimate for x",
            "variants": [
                {
                    "id": "base",
                    "description": "=formula text",
                    "evaluation_status": "evaluated",
                    "verdict": "supports_claim",
                    "agrees": True,
                    "unavailable_reason": None,
                }
            ],
        }
        for finding_id in finding_ids
    }
    declarations = {
        finding_id: {
            "reference_values": [0.0],
            "bands": [{"label": "similar", "equivalent_to": {"value": 1.0, "margin": 0.2}}],
        }
        for finding_id in finding_ids
    }
    references = [
        {
            "owner_id": finding_id,
            "result_key": "fit@base",
            "base_term": "x",
            "term": "x",
            "stat": "estimate",
        }
        for finding_id in finding_ids
    ]
    return render_research_assets(
        figure_findings=tuple(finding_ids),
        findings=findings,
        declarations=declarations,
        references=references,
        analyses={"fit@base": {"panel_name": "panel", "effective_spec": {"outcome": "y"}}},
        parameters={},
        rows=lambda table: estimate_rows if table == "regression_estimates" else fit_rows,
        optional_rows=lambda table: estimate_rows if table == "regression_estimates" else fit_rows,
        unit_for=lambda _field, _key, _term: "people",
        escape_text=lambda value: value,
    )


def test_research_assets_are_repeatable_and_tables_have_traceable_csv():
    first = _render()
    second = _render()
    assert first.assets == second.assets
    assert {
        "data/effect-estimates.csv",
        "data/research-coefficients.csv",
        "data/research-fit.csv",
        "data/research-variants.csv",
    } <= set(first.assets)
    coefficient_csv = first.assets["data/research-coefficients.csv"].decode()
    coefficient = list(csv.DictReader(io.StringIO(coefficient_csv)))
    assert coefficient[0]["estimate"] == "1"
    assert coefficient[0]["row_address"] == (
        "results/regression_estimates.parquet?analysis=fit&variant=base&term=x&base_term=x"
    )
    variant = list(csv.DictReader(io.StringIO(first.assets["data/research-variants.csv"].decode())))
    assert variant[0]["description"] == "'=formula text"
    assert variant[0]["row_address"] == "findings.json#finding=effect&variant=base"
    artifact_paths = {artifact["path"] for artifact in first.artifacts}
    assert set(first.assets) <= artifact_paths
    svg = ET.fromstring(first.assets["figures/effect-estimates.svg"])
    assert svg.attrib["role"] == "img"
    assert "1.00" in " ".join(element.text or "" for element in svg.iter())
    assert all(
        not value or value.startswith("#")
        for element in svg.iter()
        for key, value in element.attrib.items()
        if key.endswith("href")
    )


def test_asset_name_collision_fails_closed():
    with pytest.raises(FigureError, match="same public asset name"):
        _render(finding_ids=("a/b", "a b"))


def test_variant_substituting_a_term_uses_a_separate_axis():
    base = {
        "panel_name": "panel", "outcome": "y", "base_term": "x", "term": "x", "variant": "base",
        "units": "people", "estimate": 1.0, "ci_level": 0.95, "ci_lo": 0.6, "ci_hi": 1.4,
    }
    substituted = {**base, "term": "lag_x", "variant": "lag"}

    svg, description = _render_estimate_svg("effect", {}, {}, (base, substituted), (), ())

    assert b' id="axes_2"' in svg
    assert "Separate panels preserve different outcomes, terms, or effect scales." in description


def test_publication_callback_errors_keep_their_original_type():
    class PublicationDenied(Exception):
        pass

    with pytest.raises(PublicationDenied, match="table denied"):
        render_research_assets(
            figure_findings=(),
            findings={},
            declarations={},
            references=(),
            analyses={},
            parameters={},
            rows=lambda _table: (),
            optional_rows=lambda _table: (_ for _ in ()).throw(PublicationDenied("table denied")),
            unit_for=lambda _field, _key, _term: None,
            escape_text=lambda value: value,
        )


def _aggregate_rows(count=20):
    return [
        {"geo": f"G{index:02d}", "year": 2024, "x": float(index), "y": float(index * 2)}
        for index in range(count)
    ]


def _render_scatter(rows):
    return render_aggregate_figure(
        kind="binned_scatter",
        finding="shelter-effect",
        analysis="base-model",
        panel="metro-panel",
        x="beds",
        y="unsheltered",
        group=None,
        rows=rows,
        units={"beds": "beds per 1,000", "unsheltered": "people"},
        ci_level=0.95,
    )


def test_aggregate_scatter_is_repeatable_and_contains_only_supported_cells():
    first, disclosure = _render_scatter(_aggregate_rows())
    second, _ = _render_scatter(list(reversed(_aggregate_rows())))

    assert first.assets == second.assets
    csv_path = next(path for path in first.assets if path.startswith("data/"))
    svg_path = next(path for path in first.assets if path.startswith("figures/"))
    csv_rows = list(csv.DictReader(io.StringIO(first.assets[csv_path].decode())))
    assert len(csv_rows) == 2
    assert [row["n_geographies"] for row in csv_rows] == ["10", "10"]
    assert all(
        row["cell_address"].startswith("samples/base-model@base.parquet?")
        for row in csv_rows
    )
    assert len(disclosure) == 4
    assert all(len(record["members"]) == 10 for record in disclosure)
    assert all(set(record) == {"measure", "members", "statistics"} for record in disclosure)
    assert "[Download figure data](<" + csv_path + ">)" in first.figures_markdown
    root = ET.fromstring(first.assets[svg_path])
    assert root.attrib["role"] == "img"
    assert "Student-t interval" in root[1].text
    assert all("G" not in (element.text or "") for element in root.iter())


def test_aggregate_scatter_merges_small_tied_bucket_forward_without_boundaries():
    rows = []
    for x_value, start, stop in ((0.0, 0, 8), (1.0, 8, 20), (2.0, 20, 30), (3.0, 30, 40)):
        for index in range(start, stop):
            rows.append({"geo": f"G{index:02d}", "year": 2024, "x": x_value, "y": float(index)})

    assets, _ = _render_scatter(rows)
    csv_content = next(
        content for path, content in assets.assets.items() if path.startswith("data/")
    )
    csv_rows = list(csv.DictReader(io.StringIO(csv_content.decode())))

    assert len(csv_rows) == 3
    assert all(int(row["n_geographies"]) >= 10 for row in csv_rows)
    assert all("x_min" not in row and "x_max" not in row for row in csv_rows)


def test_scatter_weights_geographies_equally_and_uses_their_degrees_of_freedom():
    rows = _aggregate_rows()
    # Two x ties make the boundary independent of the extra observation.
    for row in rows:
        row["x"] = float(row["x"] >= 10)
    extra = {**rows[0], "year": 2023, "y": 100.0}
    assets, _ = _render_scatter([*rows, extra])
    csv_bytes = next(value for path, value in assets.assets.items() if path.endswith(".csv"))
    first = next(csv.DictReader(io.StringIO(csv_bytes.decode())))
    means = [statistics.mean([extra["y"], rows[0]["y"]]), *(r["y"] for r in rows[1:10])]
    expected = statistics.mean(means)
    critical_t_95_df9 = 2.2621571628540993
    margin = critical_t_95_df9 * statistics.stdev(means) / len(means) ** 0.5
    assert int(first["n_geographies"]) == len(means)
    assert float(first["mean_y"]) == pytest.approx(expected)
    assert float(first["ci_lo"]) == pytest.approx(expected - margin)
    assert float(first["ci_hi"]) == pytest.approx(expected + margin)


def test_aggregate_scatter_suppresses_five_repeated_geographies_across_years():
    rows = [
        {"geo": f"G{index:02d}", "year": year, "x": 1.0, "y": float(index + year)}
        for index in range(5)
        for year in (2023, 2024)
    ]

    with pytest.raises(FigureError, match="Fewer than two supported scatter bins"):
        _render_scatter(rows)


def test_aggregate_rejects_duplicate_geo_year_and_missing_values():
    rows = _aggregate_rows()
    with pytest.raises(FigureError, match="duplicate geography-year"):
        _render_scatter([*rows, rows[0]])
    with pytest.raises(FigureError, match="missing or invalid"):
        _render_scatter([
            {**row, "y": None} if index == 0 else row
            for index, row in enumerate(rows)
        ])


def test_aggregate_trend_suppresses_unsupported_year_and_breaks_line_gap():
    rows = []
    for year, count in ((2020, 10), (2021, 9), (2022, 10)):
        rows.extend(
            {"geo": f"G{index:02d}", "year": year, "group": "A", "y": float(index + year)}
            for index in range(count)
        )
    assets, disclosure = render_aggregate_figure(
        kind="group_trend",
        finding="shelter-effect",
        analysis="base-model",
        panel="metro-panel",
        x=None,
        y="unsheltered",
        group="state",
        rows=rows,
        units={"unsheltered": "people"},
        ci_level=0.95,
    )

    csv_content = next(
        content for path, content in assets.assets.items() if path.startswith("data/")
    )
    csv_rows = list(csv.DictReader(io.StringIO(csv_content.decode())))
    svg_content = next(
        content for path, content in assets.assets.items() if path.startswith("figures/")
    )
    assert [row["year"] for row in csv_rows] == ["2020", "2022"]
    assert "2021" not in ET.fromstring(svg_content)[1].text
    assert all(record["statistics"][-1] == 10.0 for record in disclosure)
