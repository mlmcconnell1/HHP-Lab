"""Public, permission-filtered figures and research tables for result bundles."""

from __future__ import annotations

import csv
import hashlib
import html
import io
import json
import math
import re
import xml.etree.ElementTree as ET
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlencode

from hhplab.schema.publication import PublicationForest
from hhplab.schema.results import RESEARCH_CSV_SCHEMAS, canonical_bytes, csv_label

_ESTIMATE_TABLE = "results/regression_estimates.parquet"
_FIT_TABLE = "results/regression_fit.parquet"
_SVG_NS = "http://www.w3.org/2000/svg"
_ID_PATTERN = re.compile(r"[^A-Za-z0-9_.-]+")
_FOREST_COLUMNS = (
    "label", "sample", "model", "scope", "selection", "drop", "observations", "clusters",
    "source_sha256", "method", "estimate", "lower", "upper", "inference", "level", "seed",
    "draws", "units", "run_id", "sample_source", "term", "investigation", "comparisons_sha256",
    "manifest_sha256", "panel_sha256", "sample_sha256", "membership_sha256", "roster_sha256",
    "predictor_scale", "replay_sha256",
)


@dataclass(frozen=True)
class ResearchAssets:
    """Generated publication assets and the exact values that support them."""

    assets: dict[str, bytes]
    figures_markdown: str
    research_markdown: str
    result_values: tuple[Mapping[str, Any], ...]
    artifacts: tuple[Mapping[str, Any], ...]


class FigureError(ValueError):
    """A safe, stable failure while building public figure or table content."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(message)


def replay_forest_rows(
    *, forest: PublicationForest, frame: Any, plan: Mapping[str, Any],
    comparisons: list[dict[str, str]], evidence: dict[str, Any],
    base_estimate: float, threshold: int,
) -> list[dict[str, Any]]:
    """Replay each selection in declaration order using the same cluster draws."""
    import numpy as np

    from hhplab.analysis.resampling import replay_wcr_intervals

    geo, year = plan["geo_key"], plan["time_key"]
    spec = plan["effective_spec"]
    controls = spec.get("controls", [])
    roster = sorted(set(frame[geo]) | set(forest.extra_clusters))
    if len(roster) != frame[geo].nunique() + len(forest.extra_clusters):
        raise FigureError("invalid_roster", "Extra clusters must be outside the base sample.")
    roster_hash = hashlib.sha256(canonical_bytes(roster)).hexdigest()
    hashes = evidence["inputs_sha256"]
    raw = frame[forest.term].to_numpy(float) * forest.predictor_scale
    if not np.allclose(raw, raw.round(), atol=1e-9, rtol=0):
        raise FigureError("invalid_scale", "Check predictor_scale against the base predictor.")
    frame = frame.copy()
    frame[forest.term] = raw.round() / forest.predictor_scale
    rows = []
    for request, values in zip(forest.rows, comparisons, strict=True):
        sample = frame
        if request.selection == "positive":
            sample = frame.loc[frame[forest.term] > 0]
        elif request.selection == "drop_largest":
            ranked = frame.sort_values(forest.term, key=abs, ascending=False, kind="stable")
            sample = ranked.iloc[request.drop:]
        if (len(sample) != request.observations or sample[geo].nunique() != request.clusters
                or request.clusters < threshold):
            raise FigureError("invalid_sample", "Check sample counts and minimum cluster size.")
        years = sample[year].to_numpy()
        intercepts = (years[:, None] == np.unique(years) if spec.get("fixed_effects")
                      else np.ones((len(sample), 1)))
        nuisance = np.column_stack((intercepts, sample[controls].to_numpy(float)))
        point, intervals = replay_wcr_intervals(
            outcome=sample[spec["outcome"]].to_numpy(float), nuisance=nuisance,
            predictor=sample[forest.term].to_numpy(float), clusters=sample[geo].to_numpy(),
            roster=roster, draws=forest.draws, seed=forest.seed,
        )
        if len(intervals) != 1:
            raise FigureError(
                "disconnected_set", "A forest row requires one bounded interval without gaps."
            )
        expected = (point, *intervals[0])
        if (request.selection == "all"
                and not math.isclose(point, base_estimate, abs_tol=1e-8, rel_tol=0)):
            raise FigureError("invalid_base", "The replay disagrees with the cited base estimate.")
        for key, computed in zip(("estimate", "lower", "upper"), expected, strict=True):
            text = values[key]
            if (not re.fullmatch(r"-?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?", text, re.ASCII)
                    or not math.isfinite(computed)
                    or not math.isclose(float(text), computed, abs_tol=1e-10, rel_tol=0)):
                raise FigureError(
                    "replay_mismatch", "Check comparison values, WCR-C seed, draws and roster."
                )
        members = sample[[geo, year]].to_dict(orient="records")
        row = {
            **request.model_dump(), "method": "WCR", **values,
            "inference": forest.method, "level": forest.level, "seed": forest.seed,
            "draws": forest.draws, "units": forest.units, "run_id": evidence["run_id"],
            "sample_source": forest.sample_source, "term": forest.term,
            "investigation": forest.investigation, "comparisons_sha256": forest.comparisons_sha256,
            "manifest_sha256": hashes["manifest.json"],
            "panel_sha256": hashes[f"panels/{plan['panel_name']}.parquet"],
            "sample_sha256": hashes[f"samples/{forest.sample_source}.parquet"],
            "membership_sha256": hashlib.sha256(canonical_bytes(members)).hexdigest(),
            "roster_sha256": roster_hash, "predictor_scale": forest.predictor_scale,
        }
        replay = {"row": row, "inputs_sha256": hashes, "finding": evidence["finding"]}
        row["replay_sha256"] = hashlib.sha256(canonical_bytes(replay)).hexdigest()
        rows.append(row)
    return rows


def render_aggregate_figure(
    *,
    kind: str,
    finding: str,
    analysis: str,
    panel: str,
    x: str | None,
    y: str,
    group: str | None,
    rows: Sequence[Mapping[str, Any]],
    units: Mapping[str, str],
    ci_level: float,
) -> tuple[ResearchAssets, list[dict[str, Any]]]:
    """Render one deterministic Phase B aggregate figure from verified rows.

    The rows are already selected from the public analysis sample. The second
    return value is an internal disclosure record and must never be packaged.
    It intentionally contains membership identities only for the caller's
    private destination ledger.
    """
    if kind not in {"binned_scatter", "group_trend"}:
        raise FigureError("invalid_figure_request", "The aggregate figure kind is invalid.")
    identifiers = (finding, analysis, panel, y)
    if not all(isinstance(value, str) and value.strip() for value in identifiers):
        raise FigureError("invalid_figure_request", "Aggregate figure identifiers are invalid.")
    if kind == "binned_scatter":
        if not isinstance(x, str) or not x.strip() or group is not None or x == y:
            raise FigureError("invalid_figure_request", "Scatter columns are invalid.")
    elif x is not None or not isinstance(group, str) or not group.strip():
        raise FigureError("invalid_figure_request", "Trend columns are invalid.")
    if not isinstance(rows, Sequence) or isinstance(rows, str | bytes) or not rows:
        raise FigureError("empty_aggregate", "The public analysis sample has no eligible rows.")
    if not isinstance(units, Mapping):
        raise FigureError("invalid_unit", "Aggregate figure units are invalid.")
    if not _is_finite(ci_level) or not 0 < ci_level < 1:
        raise FigureError("invalid_interval", "The recorded confidence level is invalid.")

    normalized_rows: list[dict[str, Any]] = []
    seen_geo_year: set[tuple[str, int]] = set()
    for row in rows:
        if not isinstance(row, Mapping):
            raise FigureError("invalid_aggregate_row", "A public analysis row is invalid.")
        geo = row.get("geo")
        year = row.get("year")
        y_value = row.get("y")
        if not isinstance(geo, str) or not geo.strip() or type(year) is not int:
            raise FigureError("invalid_aggregate_row", "A geography or year is invalid.")
        if not _is_finite(y_value):
            raise FigureError(
                "invalid_aggregate_row",
                "A public measure value is missing or invalid.",
            )
        row_key = (geo, year)
        if row_key in seen_geo_year:
            raise FigureError(
                "duplicate_geo_year",
                "The public panel has duplicate geography-year rows.",
            )
        seen_geo_year.add(row_key)
        normalized = {"geo": geo, "year": year, "y": float(y_value)}
        if kind == "binned_scatter":
            x_value = row.get("x")
            if not _is_finite(x_value):
                raise FigureError(
                    "invalid_aggregate_row",
                    "A public measure value is missing or invalid.",
                )
            normalized["x"] = float(x_value)
        else:
            group_value = row.get("group")
            if not isinstance(group_value, str) or not group_value.strip():
                raise FigureError(
                    "invalid_aggregate_row",
                    "A public group value is missing or invalid.",
                )
            normalized["group"] = group_value
        normalized_rows.append(normalized)

    normalized_rows.sort(
        key=lambda row: (
            row["geo"], row["year"],
            row.get("x", 0.0), row.get("group", ""), row["y"],
        )
    )
    x_unit = _aggregate_unit(units, x) if x is not None else None
    y_unit = _aggregate_unit(units, y)
    if kind == "binned_scatter":
        cells = _aggregate_scatter_cells(normalized_rows, ci_level)
        if len(cells) < 2:
            raise FigureError(
                "insufficient_aggregate_cells",
                "Fewer than two supported scatter bins remain.",
            )
    else:
        cells = _aggregate_trend_cells(normalized_rows, ci_level)
        if not cells:
            raise FigureError("insufficient_aggregate_cells", "No supported trend cells remain.")

    safe_parts = (_asset_id(finding), _asset_id(analysis), _asset_id(panel), kind)
    identity = "\0".join((finding, analysis, panel, kind))
    identity_digest = hashlib.sha256(identity.encode()).hexdigest()[:12]
    asset_id = "aggregate-" + "-".join(safe_parts) + "-" + identity_digest
    csv_path = f"data/{asset_id}.csv"
    svg_path = f"figures/{asset_id}.svg"
    sample_path = f"samples/{analysis}@base.parquet"
    disclosure_records: list[dict[str, Any]] = []
    result_values: list[Mapping[str, Any]] = []
    cell_data: list[dict[str, Any]] = []

    for cell in cells:
        cell_id = cell["cell_id"]
        address = _aggregate_cell_address(
            sample_path, finding=finding, kind=kind, x=x, y=y, group=group, cell_id=cell_id
        )
        members = sorted(
            ([geo, year] for geo, year in cell["members"]),
            key=lambda item: (item[0], item[1]),
        )
        public_cell = {
            "cell_address": address,
            "cell_id": cell_id,
            "n_geographies": cell["n_geographies"],
            "mean_y": cell["mean_y"],
            "ci_lo": cell["ci_lo"],
            "ci_hi": cell["ci_hi"],
            "ci_level": float(ci_level),
            "y_units": y_unit,
        }
        if kind == "binned_scatter":
            public_cell.update({
                "mean_x": cell["mean_x"],
                "x_units": x_unit,
            })
            disclosure_records.append({
                "measure": x,
                "members": members,
                "statistics": [cell["mean_x"], float(cell["n_geographies"])],
            })
            result_values.append({"address": address + "&measure=x", "raw_value": cell["mean_x"]})
        else:
            public_cell["group_value"] = cell["group_value"]
            public_cell["year"] = cell["year"]
        disclosure_records.append({
            "measure": y,
            "members": members,
            "statistics": [
                cell["mean_y"], cell["ci_lo"], cell["ci_hi"],
                float(ci_level), float(cell["n_geographies"]),
            ],
        })
        result_values.append({
            "address": address + "&measure=y",
            "raw_value": {
                "mean": cell["mean_y"], "ci_lo": cell["ci_lo"],
                "ci_hi": cell["ci_hi"], "ci_level": float(ci_level),
                "n_geographies": cell["n_geographies"],
            },
        })
        cell_data.append(public_cell)

    fields = (
        (
            "cell_address", "cell_id", "mean_x", "mean_y", "ci_lo", "ci_hi",
            "ci_level", "n_geographies", "x_units", "y_units",
        )
        if kind == "binned_scatter"
        else (
            "cell_address", "cell_id", "group_value", "year", "mean_y", "ci_lo",
            "ci_hi", "ci_level", "n_geographies", "y_units",
        )
    )
    csv_bytes = _records_csv(cell_data, fields)
    title = (
        f"Binned relationship for {finding}"
        if kind == "binned_scatter"
        else f"Group trend for {finding}"
    )
    svg_bytes = _render_aggregate_svg(
        kind=kind, title=title, x=x, y=y, group=group, cells=cell_data,
        x_units=x_unit, y_units=y_unit, ci_level=float(ci_level),
    )
    assets = {csv_path: csv_bytes, svg_path: svg_bytes}
    row_filter = {
        "finding_id": finding,
        "analysis_id": analysis,
        "panel": panel,
        "kind": kind,
        "x": x,
        "y": y,
        "group": group,
    }
    derivation = {
        "source_table": sample_path,
        "source_panel": f"panels/{panel}.parquet",
        "row_filter": row_filter,
        "aggregation_method": "hhplab-publication-aggregate-v1",
        "interval_method": "student_t",
        "ci_level": float(ci_level),
        "strict_disposition": "included",
    }
    artifacts = (
        {"path": csv_path, **derivation},
        {"path": svg_path, "csv_path": csv_path, **derivation},
    )
    link = (
        f"![{kind.replace('_', ' ').capitalize()} for {_asset_id(finding)}](<{svg_path}>)"
        "\n\nEach point averages at least ten geographies with equal weight. "
        f"Bars show {ci_level * 100:g}% Student-t intervals across geography means."
        f"\n\n[Download figure data](<{csv_path}>)"
    )
    return ResearchAssets(
        assets=assets,
        figures_markdown=link,
        research_markdown="",
        result_values=tuple(result_values),
        artifacts=artifacts,
    ), disclosure_records


def render_research_assets(
    *,
    figure_findings: tuple[str, ...],
    findings: Mapping[str, Mapping[str, Any]],
    declarations: Mapping[str, Mapping[str, Any]],
    references: Sequence[Mapping[str, Any]],
    analyses: Mapping[str, Mapping[str, Any]],
    parameters: Mapping[str, Any],
    rows: Callable[[str], Sequence[Mapping[str, Any]]],
    optional_rows: Callable[[str], Sequence[Mapping[str, Any]]],
    unit_for: Callable[[str, str, str | None], str | None],
    escape_text: Callable[[str], str],
) -> ResearchAssets:
    """Render aggregate estimate plots and bundle-backed research tables.

    Required rows come only through ``rows``. Optional research tables come
    through ``optional_rows`` so denied optional material can be omitted. The
    callbacks are deliberately invoked outside plotting error handling so
    their permission and publication exceptions keep their original types.
    """
    if not isinstance(figure_findings, tuple) or any(
        not isinstance(item, str) or not item for item in figure_findings
    ):
        raise FigureError("invalid_figure_request", "Figure requests are invalid.")
    if len(figure_findings) != len(set(figure_findings)):
        raise FigureError("invalid_figure_request", "Figure requests must be unique.")

    cited_findings = tuple(findings)
    if any(key not in declarations for key in cited_findings):
        raise FigureError("invalid_finding", "A cited finding lacks its declaration.")
    if any(key not in findings for key in figure_findings):
        raise FigureError("invalid_figure_request", "A figure references an uncited finding.")

    estimate_rows = tuple(rows("regression_estimates")) if figure_findings else tuple(
        optional_rows("regression_estimates")
    )
    fit_rows = tuple(optional_rows("regression_fit"))
    _validate_rows(estimate_rows, "regression_estimates")
    _validate_rows(fit_rows, "regression_fit")

    result_values: list[Mapping[str, Any]] = []
    seen_values: set[tuple[str, str]] = set()
    assets: dict[str, bytes] = {}
    artifacts: list[Mapping[str, Any]] = []
    figure_links: list[tuple[str, str]] = []

    figure_rows: dict[str, list[dict[str, Any]]] = {}
    asset_ids: dict[str, str] = {}
    for finding_id in figure_findings:
        asset_id = _asset_id(finding_id)
        if asset_id in asset_ids and asset_ids[asset_id] != finding_id:
            raise FigureError(
                "asset_name_collision",
                "Finding identifiers map to the same public asset name.",
            )
        asset_ids[asset_id] = finding_id
    for finding_id in figure_findings:
        finding_references = [
            reference
            for reference in references
            if reference.get("owner_id") == finding_id
            and reference.get("base_term") is not None
        ]
        if not finding_references:
            raise FigureError(
                "missing_estimate_reference",
                "An estimate plot requires a cited estimate criterion.",
            )
        selected = [
            _resolve_estimate_row(reference, estimate_rows)
            for reference in finding_references
        ]
        plot_rows = []
        for reference, row in zip(finding_references, selected, strict=True):
            key = reference["result_key"]
            base_term = reference["base_term"]
            analysis = analyses.get(key)
            if not isinstance(analysis, Mapping):
                raise FigureError("invalid_analysis", "A cited analysis is unavailable.")
            unit = unit_for("estimate", key, base_term)
            if unit is not None and (not isinstance(unit, str) or not unit.strip()):
                raise FigureError("invalid_unit", "A measure unit is invalid.")
            estimate = _finite_number(row, "estimate")
            if (
                row.get("inference_method") == "wild_cluster_bootstrap"
                and (row.get("ci_lo") is None or row.get("ci_hi") is None)
            ):
                raise FigureError(
                    "confidence_interval_unavailable",
                    "A wild cluster bootstrap confidence set cannot be shown as one interval. "
                    f"Inspect results/bootstrap.json#{key}&term={row.get('term', base_term)}.",
                )
            ci_lo = _finite_number(row, "ci_lo")
            ci_hi = _finite_number(row, "ci_hi")
            ci_level = _finite_number(row, "ci_level")
            if ci_lo > ci_hi or not 0 < ci_level < 1:
                raise FigureError("invalid_interval", "A cited estimate interval is invalid.")
            result_key = str(reference["result_key"])
            analysis_id, variant_id = _split_result_key(result_key)
            term = row.get("term")
            if not isinstance(term, str) or not term:
                raise FigureError("invalid_estimate_row", "A cited estimate row is invalid.")
            row_address = _table_row_address(
                _ESTIMATE_TABLE,
                {
                    "analysis": analysis_id,
                    "variant": variant_id,
                    "term": term,
                    "base_term": base_term,
                },
            )
            row_identity = {
                "analysis": analysis_id,
                "variant": variant_id,
                "result_key": result_key,
                "term": term,
                "base_term": base_term,
            }
            plot_rows.append(
                {
                    **row_identity,
                    "finding_id": finding_id,
                    "estimate": estimate,
                    "ci_lo": ci_lo,
                    "ci_hi": ci_hi,
                    "ci_level": ci_level,
                    "units": unit or "units not declared",
                    "row_address": row_address,
                    "panel_name": analysis.get("panel_name"),
                    "outcome": analysis.get("effective_spec", {}).get("outcome"),
                }
            )
            _append_result_value(
                result_values,
                seen_values,
                row_address,
                {
                    **row_identity,
                    "estimate": estimate,
                    "ci_lo": ci_lo,
                    "ci_hi": ci_hi,
                    "ci_level": ci_level,
                    "units": unit,
                },
            )
        figure_rows[finding_id] = plot_rows

    try:
        csv_paths: dict[str, str] = {}
        for finding_id, plot_rows in figure_rows.items():
            csv_path = f"data/{asset_ids[finding_id]}-estimates.csv"
            assets[csv_path] = _estimate_csv(plot_rows)
            csv_paths[finding_id] = csv_path
            artifacts.append(
                {
                    "path": csv_path,
                    "source_table": _ESTIMATE_TABLE,
                    "row_filter": {
                        "finding_id": finding_id,
                        "result_keys": list(dict.fromkeys(row["result_key"] for row in plot_rows)),
                        "base_terms": list(dict.fromkeys(row["base_term"] for row in plot_rows)),
                    },
                    "strict_disposition": "included",
                }
            )

        for finding_id, plot_rows in figure_rows.items():
            declaration = declarations[finding_id]
            criteria, criteria_text = _figure_criteria(
                finding_id,
                declaration,
                declarations,
                parameters,
                result_values,
                seen_values,
            )
            svg_path = f"figures/{asset_ids[finding_id]}-estimates.svg"
            svg_bytes, description = _render_estimate_svg(
                finding_id,
                findings[finding_id],
                declaration,
                plot_rows,
                criteria,
                criteria_text,
            )
            assets[svg_path] = svg_bytes
            figure_links.append((svg_path, description))
            artifacts.append(
                {
                    "path": svg_path,
                    "csv_path": csv_paths[finding_id],
                    "source_table": _ESTIMATE_TABLE,
                    "row_filter": {
                        "finding_id": finding_id,
                        "result_keys": list(dict.fromkeys(
                            row["result_key"] for row in plot_rows
                        )),
                        "base_terms": list(dict.fromkeys(
                            row["base_term"] for row in plot_rows
                        )),
                    },
                    "strict_disposition": "included",
                }
            )
    except FigureError:
        raise
    except (
        ArithmeticError,
        csv.Error,
        ET.ParseError,
        ImportError,
        OSError,
        RuntimeError,
        TypeError,
        ValueError,
    ) as exc:
        raise FigureError(
            "figure_render_failed", "A public figure could not be rendered safely."
        ) from exc

    allowed_keys = _analysis_result_keys(references)
    fit_rows = tuple(row for row in fit_rows if _result_key(row) in allowed_keys)
    coefficient_rows = tuple(row for row in estimate_rows if _result_key(row) in allowed_keys)
    research_markdown, table_values = _render_research_markdown(
        findings=findings,
        declarations=declarations,
        references=references,
        analyses=analyses,
        parameters=parameters,
        coefficient_rows=coefficient_rows,
        fit_rows=fit_rows,
        escape_text=escape_text,
        unit_for=unit_for,
    )
    figure_link_text = [
        f"![{escape_text(description)}](<{path}>)" for path, description in figure_links
    ]
    for address, value in table_values["values"]:
        _append_result_value(result_values, seen_values, address, value)
    for path, content in table_values["csvs"].items():
        if path in assets:
            raise FigureError("asset_name_collision", "Generated publication assets share a path.")
        assets[path] = content
    artifacts.extend(table_values["artifacts"])

    return ResearchAssets(
        assets=assets,
        figures_markdown="\n\n".join(figure_link_text),
        research_markdown=research_markdown,
        result_values=tuple(result_values),
        artifacts=tuple(artifacts),
    )


def _validate_rows(rows: Sequence[Mapping[str, Any]], table: str) -> None:
    if any(not isinstance(row, Mapping) for row in rows):
        raise FigureError("invalid_result_table", f"The {table} result table is invalid.")


def _resolve_estimate_row(
    reference: Mapping[str, Any],
    rows: Sequence[Mapping[str, Any]],
) -> Mapping[str, Any]:
    key = reference.get("result_key")
    base_term = reference.get("base_term")
    term = reference.get("term")
    if not all(isinstance(value, str) and value for value in (key, base_term, term)):
        raise FigureError("invalid_reference", "An estimate reference is invalid.")
    matches = [
        row
        for row in rows
        if _result_key(row) == key and row.get("base_term") == base_term and row.get("term") == term
    ]
    if len(matches) != 1:
        raise FigureError("missing_estimate", "A cited estimate row is missing or ambiguous.")
    return matches[0]


def _result_key(row: Mapping[str, Any]) -> str:
    analysis = row.get("analysis")
    variant = row.get("variant")
    if not isinstance(analysis, str) or not isinstance(variant, str):
        return ""
    return f"{analysis}@{variant}"


def _analysis_result_keys(references: Sequence[Mapping[str, Any]]) -> frozenset[str]:
    return frozenset(
        value
        for reference in references
        if isinstance((value := reference.get("result_key")), str)
    )


def _split_result_key(value: str) -> tuple[str, str]:
    if "@" not in value:
        raise FigureError("invalid_result_key", "A cited result key is invalid.")
    analysis, variant = value.rsplit("@", 1)
    if not analysis or not variant:
        raise FigureError("invalid_result_key", "A cited result key is invalid.")
    return analysis, variant


def _table_row_address(path: str, identity: Mapping[str, str]) -> str:
    return f"{path}?{urlencode(identity)}"


def _finite_number(row: Mapping[str, Any], key: str) -> float:
    value = row.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise FigureError("invalid_estimate_row", "A cited estimate value is invalid.")
    return float(value)


def _append_result_value(
    records: list[Mapping[str, Any]],
    seen: set[tuple[str, str]],
    address: str,
    raw_value: Any,
) -> None:
    identity = (address, repr(raw_value))
    if identity in seen:
        return
    seen.add(identity)
    records.append({"address": address, "raw_value": raw_value})


def _estimate_csv(rows: Sequence[Mapping[str, Any]]) -> bytes:
    output = io.StringIO(newline="")
    writer = csv.DictWriter(
        output,
        fieldnames=(
            "finding_id",
            "analysis",
            "variant",
            "result_key",
            "term",
            "base_term",
            "units",
            "estimate",
            "ci_lo",
            "ci_hi",
            "ci_level",
            "row_address",
        ),
        lineterminator="\n",
        extrasaction="ignore",
    )
    writer.writeheader()
    for row in rows:
        safe_row = {
            key: value if key in {"estimate", "ci_lo", "ci_hi", "ci_level"} else _csv_text(value)
            for key, value in row.items()
        }
        writer.writerow(
            {
                **safe_row,
                "finding_id": _csv_text(row.get("finding_id", "")),
                "estimate": _csv_number(row["estimate"]),
                "ci_lo": _csv_number(row["ci_lo"]),
                "ci_hi": _csv_number(row["ci_hi"]),
                "ci_level": _csv_number(row["ci_level"]),
            }
        )
    return output.getvalue().encode("utf-8")


def _csv_number(value: float) -> str:
    if not math.isfinite(value):
        raise FigureError("invalid_estimate_row", "A cited estimate value is invalid.")
    return format(value, ".17g")


def _figure_criteria(
    finding_id: str,
    declaration: Mapping[str, Any],
    declarations: Mapping[str, Mapping[str, Any]],
    parameters: Mapping[str, Any],
    result_values: list[Mapping[str, Any]],
    seen_values: set[tuple[str, str]],
) -> tuple[list[dict[str, Any]], tuple[str, ...]]:
    finding_index = list(declarations).index(finding_id)
    condition_specs = (
        ("equivalent_to", "equivalent to"),
        ("ci_above", "above"),
        ("ci_below", "below"),
        ("ci_excludes", "excludes"),
    )
    criteria = []
    lines = []
    bands = declaration.get("bands", ())
    if not isinstance(bands, Sequence) or isinstance(bands, str | bytes):
        raise FigureError("invalid_criteria", "A finding band declaration is invalid.")
    for band_index, band in enumerate(bands):
        if not isinstance(band, Mapping):
            raise FigureError("invalid_criteria", "A finding band declaration is invalid.")
        label = str(band.get("label", f"band {band_index + 1}"))
        for condition_name, _display_name in condition_specs:
            raw_condition = band.get(condition_name)
            if raw_condition is None:
                continue
            condition_address = (
                f"recipe/resolved.json#/recipe/findings/{finding_index}/bands/"
                f"{band_index}/{condition_name}"
            )
            if condition_name == "ci_excludes":
                value, value_address = _resolve_criterion_value(
                    raw_condition,
                    parameters,
                    condition_address,
                    result_values,
                    seen_values,
                )
                criteria.append(
                    {
                        "kind": condition_name,
                        "label": label,
                        "value": value,
                        "address": value_address,
                    }
                )
                lines.append(
                    f"Band {label!r} requires the confidence interval to exclude "
                    f"{_format(value)}."
                )
                continue
            if not isinstance(raw_condition, Mapping):
                raise FigureError("invalid_criteria", "A finding interval condition is invalid.")
            value, value_address = _resolve_criterion_value(
                raw_condition.get("value"),
                parameters,
                f"{condition_address}/value",
                result_values,
                seen_values,
            )
            margin_source = raw_condition.get("margin", 0)
            margin, margin_address = _resolve_criterion_value(
                margin_source,
                parameters,
                f"{condition_address}/margin",
                result_values,
                seen_values,
            )
            if margin < 0:
                raise FigureError("invalid_criteria", "A finding margin is invalid.")
            criterion = {
                "kind": condition_name,
                "label": label,
                "value": value,
                "margin": margin,
                "address": value_address,
                "margin_address": margin_address,
            }
            if condition_name == "equivalent_to":
                criterion["lower"] = value - margin
                criterion["upper"] = value + margin
                lines.append(
                    f"Band {label!r} requires the CI to lie within "
                    f"[{_format(value - margin)}, {_format(value + margin)}]."
                )
            elif condition_name == "ci_above":
                criterion["boundary"] = value + margin
                lines.append(
                    f"Band {label!r} requires the lower CI endpoint to exceed "
                    f"{_format(value + margin)}."
                )
            else:
                criterion["boundary"] = value - margin
                lines.append(
                    f"Band {label!r} requires the upper CI endpoint to be below "
                    f"{_format(value - margin)}."
                )
            criteria.append(criterion)
        statistic_rules = []
        for condition_name, operator in (("stat_gte", "at least"), ("stat_lte", "at most")):
            raw_condition = band.get(condition_name)
            if raw_condition is None:
                continue
            if not isinstance(raw_condition, Mapping):
                raise FigureError("invalid_criteria", "A finding statistic condition is invalid.")
            condition_address = (
                f"recipe/resolved.json#/recipe/findings/{finding_index}/bands/"
                f"{band_index}/{condition_name}/value"
            )
            value, _ = _resolve_criterion_value(
                raw_condition.get("value"),
                parameters,
                condition_address,
                result_values,
                seen_values,
            )
            statistic_rules.append(f"{raw_condition['stat']} {operator} {_format(value)}")
        if statistic_rules:
            lines.append(f"Band {label!r} also requires {' and '.join(statistic_rules)}.")
    return criteria, tuple(lines)


def _resolve_criterion_value(
    source: Any,
    parameters: Mapping[str, Any],
    source_address: str,
    result_values: list[Mapping[str, Any]],
    seen_values: set[tuple[str, str]],
) -> tuple[float, str]:
    if isinstance(source, Mapping) and set(source) == {"param"}:
        name = source.get("param")
        if not isinstance(name, str) or name not in parameters:
            raise FigureError("invalid_criteria", "A finding parameter is unresolved.")
        value = parameters[name]
        address = f"recipe/resolved.json#/plan/parameters/{_json_pointer_token(name)}"
    else:
        value = source
        address = source_address
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise FigureError("invalid_criteria", "A numeric finding criterion is invalid.")
    numeric = float(value)
    _append_result_value(result_values, seen_values, address, numeric)
    return numeric, address


def _render_estimate_svg(
    finding_id: str,
    finding: Mapping[str, Any],
    declaration: Mapping[str, Any],
    rows: Sequence[Mapping[str, Any]],
    criteria: Sequence[Mapping[str, Any]],
    criteria_text: Sequence[str],
) -> tuple[bytes, str]:
    from matplotlib import rc_context
    from matplotlib.backends.backend_svg import FigureCanvasSVG
    from matplotlib.figure import Figure

    groups: dict[tuple[str, str, str, str], list[Mapping[str, Any]]] = {}
    for row in rows:
        group_key = (
            str(row.get("panel_name") or "panel not declared"),
            str(row.get("outcome") or "outcome not declared"),
            str(row["term"]),
            str(row["units"]),
        )
        groups.setdefault(group_key, []).append(row)
    if not groups:
        raise FigureError("missing_estimate", "An estimate plot has no eligible estimates.")

    group_items = list(groups.items())
    figure = Figure(figsize=(8.2, max(3.0, 1.9 * len(rows) + 0.8 * len(group_items))))
    FigureCanvasSVG(figure)
    axes = figure.subplots(len(group_items), 1, squeeze=False)[:, 0]
    alt_lines = []
    reference_values = declaration.get("reference_values", ())
    if not isinstance(reference_values, Sequence) or isinstance(reference_values, str | bytes):
        raise FigureError("invalid_reference_values", "Finding reference values are invalid.")
    refs = [_safe_number(value) for value in reference_values]

    for axis, (group_key, group_rows) in zip(axes, group_items, strict=True):
        panel_name, outcome, term, unit = group_key
        positions = list(range(len(group_rows)))
        estimates = [float(row["estimate"]) for row in group_rows]
        lows = [float(row["ci_lo"]) for row in group_rows]
        highs = [float(row["ci_hi"]) for row in group_rows]
        for reference_value in refs:
            axis.axvline(reference_value, color="#777777", linewidth=0.8, linestyle=":")
        for condition in criteria:
            if condition.get("kind") == "equivalent_to":
                axis.axvspan(
                    condition["lower"],
                    condition["upper"],
                    color="#9bbf9b",
                    alpha=0.22,
                    linewidth=0,
                )
            elif condition.get("kind") in {"ci_above", "ci_below", "ci_excludes"}:
                boundary = (
                    condition["value"]
                    if condition["kind"] == "ci_excludes"
                    else condition["boundary"]
                )
                axis.axvline(boundary, color="#777777", linewidth=0.8, linestyle="--")
        for position, estimate, low, high, row in zip(
            positions, estimates, lows, highs, group_rows, strict=True
        ):
            axis.errorbar(
                estimate,
                position,
                xerr=[[estimate - low], [high - estimate]],
                fmt="o" if row["variant"] == "base" else "s",
                color="#245b45" if row["variant"] == "base" else "#386b8a",
                ecolor="#555555",
                capsize=3,
                markersize=5,
            )
            level = _format(float(row["ci_level"] * 100), 0)
            alt_lines.append(
                f"{_variant_label(finding, row['variant'])} estimate {_format(estimate)}, "
                f"{level}% CI {_format(low)} to {_format(high)} "
                f"{row['units']}."
            )
        labels = [_variant_label(finding, row["variant"]) for row in group_rows]
        axis.set_yticks(positions, labels)
        axis.set_xlabel(f"Estimate ({unit})")
        axis.set_title(f"{outcome} · {term} · {panel_name}", fontsize=9)
        axis.grid(axis="x", color="#dddddd", linewidth=0.5)
        for spine_name in ("top", "right", "left"):
            axis.spines[spine_name].set_visible(False)
        axis.tick_params(axis="y", length=0)

    criteria_lines = list(criteria_text)
    if criteria_lines:
        alt_lines.extend(criteria_lines)
        alt_lines.append(
            "Shaded regions and dashed boundaries mark the interval conditions. "
            "The research details list all criteria."
        )
    if refs:
        alt_lines.append(
            "The declared reference values are "
            + ", ".join(_format(item) for item in refs)
            + "."
        )
    if len(group_items) > 1:
        alt_lines.append("Separate panels preserve different outcomes, terms, or effect scales.")
    description = " ".join(alt_lines)
    title = f"Estimate intervals for finding {finding_id}"
    buffer = io.BytesIO()
    try:
        with rc_context({"svg.hashsalt": "hhplab-results-publication-v1"}):
            figure.savefig(buffer, format="svg", metadata={"Date": None, "Creator": "HHP-Lab"})
        raw_svg = buffer.getvalue()
    finally:
        figure.clear()
    return _accessible_static_svg(raw_svg, title, description), description


def render_interval_svg(
    *, title: str, units: str, method: str, estimate: float,
    lower: float, upper: float, level: float, precision: int = 2,
) -> bytes:
    """Plot a reviewed supplementary interval without claiming a bundle row.

    The caller retains the source, units, permission decision and plotted data.
    The reference is zero. A single segment cannot represent a disjoint set.
    """
    from matplotlib import rc_context
    from matplotlib.backends.backend_svg import FigureCanvasSVG
    from matplotlib.figure import Figure
    from matplotlib.ticker import MaxNLocator

    if (not all(_is_finite(v) for v in (estimate, lower, upper, level))
            or not lower <= estimate <= upper or lower == upper or not 0 < level < 1
            or type(precision) is not int or not 0 <= precision <= 8):
        raise FigureError("invalid_interval", "Expected a finite interval containing the estimate.")
    if not all(isinstance(s, str) and s.strip() for s in (title, units, method)):
        raise FigureError("invalid_label", "Provide a title, units and interval method.")

    def label(number: float) -> str:
        return f"{number:+.{precision}f}".replace("-", "−")

    confidence = f"{100 * level:g}%"
    description = (
        f"Estimate {label(estimate)} {units}. {confidence} confidence interval "
        f"{label(lower)} to {label(upper)} ({method}). Dashed line at zero."
    )
    left, right = min(0, lower), max(0, upper)
    pad = (right - left) * 0.12
    with rc_context({"svg.hashsalt": "hhplab-interval-v1", "text.parse_math": False,
                     "text.usetex": False, "font.family": "DejaVu Sans"}):
        fig = Figure(figsize=(8.2, 3))
        FigureCanvasSVG(fig)
        ink, teal = "#182f43", "#09665d"
        fig.text(.05, .86, title, size=14, weight="bold", color=ink)
        fig.text(.05, .75, f"{confidence} confidence interval · {method}", size=10, color="#52677a")
        ax = fig.add_axes((.055, .26, .89, .39))
        ax.set(xlim=(left - pad, right + pad), ylim=(-1, 1), yticks=[])
        ax.xaxis.set_major_locator(MaxNLocator(nbins=8))
        ax.tick_params(axis="x", length=0, colors="#52677a", pad=6)
        ax.spines[:].set_visible(False)
        ax.grid(axis="x", color="#e5ebef")
        ax.axvline(0, color=ink, linestyle="--", linewidth=1)
        ax.hlines(0, lower, upper, color=teal, lw=3, zorder=3)
        for endpoint in (lower, upper):
            ax.vlines(endpoint, -.14, .14, color=teal, lw=2)
            ax.text(endpoint, -.53, label(endpoint), ha="center", color=ink, size=10)
        ax.plot(estimate, 0, "o", color=teal, mec="white", ms=11, zorder=4)
        ax.text(estimate, .39, label(estimate), ha="center", weight="bold", color=teal, size=12)
        fig.text(.5, .055, units, ha="center", color=ink, size=10)
        output = io.BytesIO()
        fig.savefig(output, format="svg", metadata={"Date": None, "Creator": "HHP-Lab"})
        return _accessible_static_svg(output.getvalue(), title, description)


def render_forest_svg(
    *, title: str, units: str, method: str, level: float,
    rows: Sequence[tuple[str, float, float, float]], ticks: Sequence[int],
    directions: tuple[str, str] | None = None, references: Sequence[int] = (),
) -> bytes:
    """Plot reviewed (label, estimate, lower, upper) rows on one linear scale.

    Each row must represent one connected interval. As for render_interval_svg,
    the caller supplies short labels, verifies permissions and retains the data.
    """
    if not rows or not _is_finite(level) or not 0 < level < 1:
        raise FigureError("invalid_interval", "Provide intervals and a confidence level.")
    if (len(ticks) < 3 or any(type(t) is not int for t in ticks)
            or list(ticks) != sorted(set(ticks)) or 0 not in ticks[1:-1]):
        raise FigureError(
            "invalid_axis", "Use increasing integer ticks including an interior zero."
        )
    if any(t not in ticks or t == 0 for t in references):
        raise FigureError("invalid_axis", "Use nonzero ticks as reference lines.")
    if directions is not None and (len(directions) != 2 or isinstance(directions, str)
                                   or any(not isinstance(s, str) or not s.strip()
                                          or not s.isprintable() for s in directions)):
        raise FigureError("invalid_label", "Provide two printable direction labels.")
    labels = [row[0] for row in rows]
    if (any(not isinstance(s, str) or not s.strip() or not s.isprintable()
            for s in [title, units, method, *labels]) or len(set(labels)) != len(labels)):
        raise FigureError("invalid_label", "Provide distinct row labels and printable chart text.")
    for _, point, lo, hi in rows:
        if (not all(_is_finite(v) for v in (point, lo, hi))
                or not ticks[0] <= lo <= point <= hi <= ticks[-1] or lo == hi):
            raise FigureError("invalid_interval", "Check the interval, point and axis limits.")

    span = 408 if directions else 256
    top = 111 if directions else 84

    def x(value: float) -> str:
        return f"{240 + span * (value-ticks[0]) / (ticks[-1]-ticks[0]):.4f}"

    def number(value: float) -> str:
        return f"{value:+.2f}".replace("-", "−")

    ink, muted, teal = "#182f43", "#52677a", "#09665d"
    bottom = top + len(rows)*66
    width = 680 if directions else 520
    svg = ET.Element("svg", xmlns=_SVG_NS, viewBox=f"0 0 {width} {bottom+42}",
                     attrib={"font-family": "Arial, sans-serif"})

    def text(left: str, y: int, content: str, size: int, color: str, *,
             anchor: str = "start", weight: str = "400") -> None:
        ET.SubElement(svg, "text", x=left, y=str(y), fill=color, attrib={
            "font-size": str(size), "text-anchor": anchor, "font-weight": weight,
        }).text = content

    ET.SubElement(svg, "rect", width="100%", height="100%", fill="white")
    text("18", 26, title, 21, ink, weight="700")
    text("18", 49, units, 15, muted)
    confidence = f"{level*100:g}% confidence intervals"
    text("18", 71, f"{confidence} · {method}", 15, muted)
    description = [units, confidence, method, "Dashed reference at zero."]
    if directions:
        text(x(ticks[0]), 99, "← " + directions[0], 16, ink, weight="700")
        text(x(ticks[-1]), 99, directions[1] + " →", 16, ink, anchor="end", weight="700")
        description.extend([f"Left: {directions[0]}.", f"Right: {directions[1]}."])
    for tick in ticks:
        attrs = {"stroke-dasharray": "5 4"} if tick == 0 else {}
        if tick in references or (directions and tick == 0):
            attrs["stroke-width"] = "2"
        color = ink if tick == 0 else "#9ab8be" if tick in references else "#dce6eb"
        ET.SubElement(svg, "line", x1=x(tick), x2=x(tick), y1=str(top), y2=str(bottom),
                      stroke=color, attrib=attrs)
        label = f"+{tick}" if directions and tick > 0 else str(tick).replace("-", "−")
        text(x(tick), bottom+23, label, 15, ink, anchor="middle")
    for i, (label, point, lo, hi) in enumerate(rows):
        y = top + 33 + i*66
        if i:
            ET.SubElement(svg, "path", d=f"M18 {y-33} H{width-16}", stroke="#e4ecef")
        text("18", y-4, label, 16, ink, weight="700")
        values = f"{number(point)}  [{number(lo)}, {number(hi)}]"
        text("18", y+18, values, 16, teal)
        description.append(f"{label} {values}.")
        ET.SubElement(svg, "path", stroke=teal, fill="none", attrib={"stroke-width": "3"},
                      d=f"M{x(lo)} {y} H{x(hi)} M{x(lo)} {y-7} v14 M{x(hi)} {y-7} v14")
        ET.SubElement(svg, "circle", cx=x(point), cy=str(y), r="4.5" if directions else "6.5",
                      fill=teal, stroke="white",
                      attrib={"stroke-width": "1" if directions else "2"})
    return _accessible_static_svg(ET.tostring(svg), title, " ".join(description))


def render_publication_forest(
    *,
    finding: str,
    forest: PublicationForest,
    rows: list[dict[str, Any]],
    evidence: dict[str, Any],
) -> ResearchAssets:
    """Render the publisher's ordered, already-verified comparison rows."""
    if (
        not isinstance(finding, str) or not finding.strip()
        or not isinstance(forest, PublicationForest)
        or not isinstance(evidence, dict)
        or not isinstance(rows, list) or not rows
    ):
        raise FigureError(
            "invalid_publication_forest", "The publication forest request is invalid."
        )
    if (
        evidence.get("inference") != forest.method
        or type(forest.seed) is not int or forest.seed < 0
        or type(forest.draws) is not int or forest.draws < 1
    ):
        raise FigureError(
            "invalid_publication_forest", "The publication forest display contract is invalid."
        )

    if any(set(row) != set(_FOREST_COLUMNS) for row in rows):
        raise FigureError(
            "invalid_publication_rows",
            "Publication rows must share the complete normalized schema.",
        )
    plot_rows: list[tuple[str, float, float, float]] = []
    labels: set[str] = set()
    for row in rows:
        label = row["label"]
        if not isinstance(label, str) or not label.strip() or label in labels:
            raise FigureError(
                "invalid_publication_rows",
                "Publication row labels must be non-empty and distinct.",
            )
        labels.add(label)
        try:
            row_level = float(row["level"])
            row_seed = int(row["seed"])
            row_draws = int(row["draws"])
        except (TypeError, ValueError, OverflowError) as exc:
            raise FigureError(
                "invalid_publication_rows", "Publication inference metadata is invalid."
            ) from exc
        if (row["method"] != "WCR" or row["inference"] != forest.method
                or row_level != forest.level):
            raise FigureError(
                "invalid_publication_rows",
                "Publication rows do not match the declared inference method and level.",
            )
        if row_seed != forest.seed or row_draws != forest.draws or row["units"] != forest.units:
            raise FigureError(
                "invalid_publication_rows",
                "Publication rows do not match the declared seed, draws, or units.",
            )
        numeric = (row["estimate"], row["lower"], row["upper"])
        try:
            point, low, high = (float(value) for value in numeric)
        except (TypeError, ValueError, OverflowError) as exc:
            raise FigureError(
                "invalid_publication_rows", "Publication interval values must be numeric strings."
            ) from exc
        if not all(math.isfinite(value) for value in (point, low, high)):
            raise FigureError(
                "invalid_publication_rows", "Publication interval values must be finite."
            )
        plot_rows.append((label, point, low, high))

    svg = render_forest_svg(
        title=forest.title, units=forest.units, method="Restricted wild cluster bootstrap (WCR-C)",
        level=forest.level, rows=plot_rows, ticks=forest.ticks,
        directions=forest.directions, references=(),
    )
    root = ET.fromstring(svg)
    description = root.find(f"{{{_SVG_NS}}}desc")
    if description is not None:
        description.text = f"{forest.alt_text} {forest.caption} {description.text or ''}".strip()
    metadata = {
        "finding": finding,
        "forest": {
            "id": forest.id, "title": forest.title, "units": forest.units,
            "caption": forest.caption, "alt_text": forest.alt_text,
            "ticks": list(forest.ticks),
            "directions": list(forest.directions) if forest.directions else None,
            "reference": forest.reference, "level": forest.level,
            "method": forest.method, "seed": forest.seed, "draws": forest.draws,
        },
        "rows": rows,
        "evidence": evidence,
    }
    metadata_node = ET.Element(f"{{{_SVG_NS}}}metadata")
    metadata_node.text = json.dumps(
        metadata, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    root.insert(2, metadata_node)
    # Keep the default namespace local to this SVG. Registering it globally
    # would change the serialized bytes of unrelated figures in this process.
    for element in root.iter():
        element.tag = element.tag.removeprefix(f"{{{_SVG_NS}}}")
    root.set("xmlns", _SVG_NS)
    svg = ET.tostring(root, encoding="utf-8", xml_declaration=True)

    csv_path = f"data/{forest.id}.csv"
    svg_path = f"figures/{forest.id}.svg"
    output = io.StringIO(newline="")
    writer = csv.DictWriter(
        output, fieldnames=_FOREST_COLUMNS, lineterminator="\n", extrasaction="raise"
    )
    writer.writeheader()
    writer.writerows(rows)
    csv_bytes = output.getvalue().encode("utf-8")
    row_filter = {
        "finding_id": finding,
        "forest_id": forest.id,
        "source_table": _ESTIMATE_TABLE,
        "strict_disposition": "included",
        "evidence": evidence,
        "row_keys": rows,
    }
    artifacts = (
        {"path": csv_path, "source_table": _ESTIMATE_TABLE, "row_filter": row_filter,
         "strict_disposition": "included"},
        {"path": svg_path, "source_table": _ESTIMATE_TABLE, "row_filter": row_filter,
         "strict_disposition": "included", "csv_path": csv_path},
    )
    alt = _publication_markdown_text(forest.alt_text)
    caption = _publication_markdown_text(forest.caption)
    markdown = f"![{alt}](<{svg_path}>)\n\n{caption}\n\n[Download figure data](<{csv_path}>)"
    return ResearchAssets(
        assets={csv_path: csv_bytes, svg_path: svg}, figures_markdown=markdown,
        research_markdown="", result_values=(), artifacts=artifacts,
    )


def _publication_markdown_text(value: str) -> str:
    escaped = re.sub(r"([\\`*_{}\[\]()#+.!|>~-])", r"\\\1", value)
    return html.escape(escaped, quote=False)


def _aggregate_unit(units: Mapping[str, str], column: str | None) -> str | None:
    if column is None:
        return None
    value = units.get(column, "units not declared")
    if not isinstance(value, str) or not value.strip() or any(ord(char) < 32 for char in value):
        raise FigureError("invalid_unit", "An aggregate measure unit is invalid.")
    return value.strip()


def _aggregate_cell_address(
    sample_path: str,
    *,
    finding: str,
    kind: str,
    x: str | None,
    y: str,
    group: str | None,
    cell_id: str,
) -> str:
    query = {
        "finding": finding,
        "kind": kind,
        "x": x or "",
        "y": y,
        "group": group or "",
        "cell": cell_id,
    }
    return f"{sample_path}?{urlencode(query)}"


def _aggregate_scatter_cells(
    rows: Sequence[Mapping[str, Any]], ci_level: float
) -> list[dict[str, Any]]:
    ordered = sorted(rows, key=lambda row: (row["x"], row["geo"], row["year"]))
    total_rows = len(ordered)
    buckets: dict[int, list[Mapping[str, Any]]] = {}
    rank = 0
    while rank < total_rows:
        end = rank + 1
        x_value = ordered[rank]["x"]
        while end < total_rows and ordered[end]["x"] == x_value:
            end += 1
        bucket_id = 10 * rank // total_rows
        buckets.setdefault(bucket_id, []).extend(ordered[rank:end])
        rank = end
    bucket_rows = [buckets[key] for key in sorted(buckets)]

    index = 0
    while index < len(bucket_rows):
        if len({row["geo"] for row in bucket_rows[index]}) >= 10:
            index += 1
            continue
        if index + 1 < len(bucket_rows):
            bucket_rows[index + 1] = [*bucket_rows[index], *bucket_rows[index + 1]]
            del bucket_rows[index]
            index = 0
        elif index > 0:
            bucket_rows[index - 1] = [*bucket_rows[index - 1], *bucket_rows[index]]
            del bucket_rows[index]
            index = 0
        else:
            break

    cells = []
    for bucket_index, bucket in enumerate(bucket_rows, start=1):
        geo_values: dict[str, list[tuple[float, float]]] = {}
        for row in bucket:
            geo_values.setdefault(row["geo"], []).append((row["x"], row["y"]))
        if len(geo_values) < 10:
            continue
        geo_means = [
            (
                _stable_mean([value[0] for value in values]),
                _stable_mean([value[1] for value in values]),
            )
            for _geo, values in sorted(geo_values.items())
        ]
        x_values = [pair[0] for pair in geo_means]
        y_values = [pair[1] for pair in geo_means]
        mean_y, ci_lo, ci_hi = _student_interval(y_values, ci_level)
        cells.append({
            "cell_id": f"bin-{bucket_index:02d}",
            "members": {(row["geo"], row["year"]) for row in bucket},
            "n_geographies": len(geo_values),
            "mean_x": _stable_mean(x_values),
            "mean_y": mean_y,
            "ci_lo": ci_lo,
            "ci_hi": ci_hi,
        })
    return cells


def _aggregate_trend_cells(
    rows: Sequence[Mapping[str, Any]], ci_level: float
) -> list[dict[str, Any]]:
    grouped: dict[tuple[str, int], list[Mapping[str, Any]]] = {}
    for row in rows:
        grouped.setdefault((row["group"], row["year"]), []).append(row)
    cells = []
    for group_value, year in sorted(grouped, key=lambda key: (key[0], key[1])):
        group_rows = sorted(grouped[(group_value, year)], key=lambda row: row["geo"])
        if len({row["geo"] for row in group_rows}) < 10:
            continue
        values = [float(row["y"]) for row in group_rows]
        mean_y, ci_lo, ci_hi = _student_interval(values, ci_level)
        group_digest = hashlib.sha256(group_value.encode("utf-8")).hexdigest()[:12]
        cells.append({
            "cell_id": f"group-{_asset_id(group_value)}-{group_digest}-year-{year}",
            "group_value": group_value,
            "year": year,
            "members": {(row["geo"], row["year"]) for row in group_rows},
            "n_geographies": len(group_rows),
            "mean_y": mean_y,
            "ci_lo": ci_lo,
            "ci_hi": ci_hi,
        })
    return cells


def _stable_mean(values: Sequence[float]) -> float:
    if not values:
        raise FigureError("invalid_aggregate_row", "A public aggregate cell is empty.")
    value = math.fsum(sorted(float(item) for item in values)) / len(values)
    if not math.isfinite(value):
        raise FigureError("invalid_aggregate_row", "A public aggregate statistic is invalid.")
    return value


def _student_interval(
    values: Sequence[float], ci_level: float
) -> tuple[float, float, float]:
    if len(values) < 10:
        raise FigureError(
            "insufficient_aggregate_units",
            "An aggregate cell has fewer than 10 geographies.",
        )
    try:
        from scipy.stats import t as student_t
    except ImportError as exc:  # pragma: no cover - analysis dependency is required for Phase B
        raise FigureError(
            "analysis_dependency_missing",
            "Install the analysis extra to render aggregate figures.",
        ) from exc
    ordered = sorted(float(value) for value in values)
    mean = _stable_mean(ordered)
    centered = [value - mean for value in ordered]
    variance = math.fsum(value * value for value in centered) / (len(ordered) - 1)
    critical = float(student_t.ppf((1.0 + ci_level) / 2.0, len(ordered) - 1))
    margin = critical * math.sqrt(max(0.0, variance) / len(ordered))
    low, high = mean - margin, mean + margin
    if not all(math.isfinite(value) for value in (mean, low, high)):
        raise FigureError("invalid_interval", "An aggregate confidence interval is invalid.")
    return mean, low, high


def _render_aggregate_svg(
    *,
    kind: str,
    title: str,
    x: str | None,
    y: str,
    group: str | None,
    cells: Sequence[Mapping[str, Any]],
    x_units: str | None,
    y_units: str,
    ci_level: float,
) -> bytes:
    from matplotlib import rc_context
    from matplotlib.backends.backend_svg import FigureCanvasSVG
    from matplotlib.figure import Figure
    from matplotlib.ticker import MaxNLocator

    confidence = f"{ci_level * 100:g}%"
    if kind == "binned_scatter":
        description_lines = [
            f"Bin {index} includes {cell['n_geographies']} geographies. "
            f"Mean {x} {_format(float(cell['mean_x']))} {x_units}, "
            f"mean {y} {_format(float(cell['mean_y']))} {y_units}, "
            f"{confidence} Student-t interval {_format(float(cell['ci_lo']))} to "
            f"{_format(float(cell['ci_hi']))}."
            for index, cell in enumerate(cells, start=1)
        ]
        figure = Figure(figsize=(8.2, 5), layout="constrained")
        FigureCanvasSVG(figure)
        axis = figure.subplots(1, 1)
        axis.errorbar(
            [cell["mean_x"] for cell in cells],
            [cell["mean_y"] for cell in cells],
            yerr=[
                [cell["mean_y"] - cell["ci_lo"] for cell in cells],
                [cell["ci_hi"] - cell["mean_y"] for cell in cells],
            ],
            fmt="o", color="#176b61", ecolor="#51677a", capsize=3,
        )
        axis.set_xlabel(f"{x} ({x_units})")
        axis.set_ylabel(f"{y} ({y_units})")
        axis.set_title(title)
        axis.grid(color="#e5ebef", linewidth=0.6)
    else:
        description_lines = [
            f"{cell['group_value']} in {cell['year']} had mean {y} "
            f"{_format(float(cell['mean_y']))} {y_units}, {confidence} Student-t "
            f"interval {_format(float(cell['ci_lo']))} to {_format(float(cell['ci_hi']))} over "
            f"{cell['n_geographies']} geographies."
            for cell in cells
        ]
        group_values = sorted({str(cell["group_value"]) for cell in cells})
        height = max(4.5, 2.6 + len(group_values) * 0.38)
        figure = Figure(figsize=(8.2, height), layout="constrained")
        FigureCanvasSVG(figure)
        axis = figure.subplots(1, 1)
        palette = ("#176b61", "#416b91", "#a36537", "#805a8f", "#587b3c", "#9a4b52")
        for group_index, group_value in enumerate(group_values):
            group_cells = sorted(
                (cell for cell in cells if cell["group_value"] == group_value),
                key=lambda cell: cell["year"],
            )
            color = palette[group_index % len(palette)]
            axis.errorbar(
                [cell["year"] for cell in group_cells],
                [cell["mean_y"] for cell in group_cells],
                yerr=[
                    [cell["mean_y"] - cell["ci_lo"] for cell in group_cells],
                    [cell["ci_hi"] - cell["mean_y"] for cell in group_cells],
                ],
                fmt="o", color=color, ecolor=color, capsize=3, label=group_value,
            )
            for left, right in zip(group_cells, group_cells[1:], strict=False):
                if right["year"] == left["year"] + 1:
                    axis.plot(
                        [left["year"], right["year"]],
                        [left["mean_y"], right["mean_y"]],
                        color=color, linewidth=1,
                    )
        years = sorted({cell["year"] for cell in cells})
        if len(years) <= 10:
            axis.set_xticks(years)
        else:
            axis.xaxis.set_major_locator(MaxNLocator(integer=True, nbins=10))
        axis.ticklabel_format(axis="x", useOffset=False, style="plain")
        axis.set_xlabel("Year")
        axis.set_ylabel(f"{y} ({y_units})")
        axis.set_title(title)
        axis.grid(axis="y", color="#e5ebef", linewidth=0.6)
        axis.legend(title=group or "Group", frameon=False)
    description = " ".join(description_lines)
    output = io.BytesIO()
    try:
        with rc_context({
            "svg.hashsalt": "hhplab-publication-aggregate-v1",
            "text.parse_math": False,
            "text.usetex": False,
            "font.family": "DejaVu Sans",
        }):
            figure.savefig(output, format="svg", metadata={"Date": None, "Creator": "HHP-Lab"})
        raw_svg = output.getvalue()
    finally:
        figure.clear()
    return _accessible_static_svg(raw_svg, title, description)


def _accessible_static_svg(raw_svg: bytes, title: str, description: str) -> bytes:
    root = ET.fromstring(raw_svg)
    if root.tag != f"{{{_SVG_NS}}}svg":
        raise FigureError("invalid_svg", "The rendered figure is not an SVG document.")
    title_id = "figure-title"
    description_id = "figure-description"
    root.set("role", "img")
    root.set("aria-labelledby", f"{title_id} {description_id}")
    root.insert(0, ET.Element(f"{{{_SVG_NS}}}desc", {"id": description_id}))
    root[0].text = description
    root.insert(0, ET.Element(f"{{{_SVG_NS}}}title", {"id": title_id}))
    root[0].text = title
    for element in root.iter():
        local_name = element.tag.rsplit("}", 1)[-1].lower()
        if local_name in {"script", "foreignobject", "iframe", "object", "embed"}:
            raise FigureError("unsafe_svg", "The rendered figure contains active content.")
        for attribute, value in element.attrib.items():
            local_attribute = attribute.rsplit("}", 1)[-1].lower()
            if local_attribute.startswith("on"):
                raise FigureError("unsafe_svg", "The rendered figure contains active content.")
            if local_attribute == "href" and not value.startswith("#"):
                raise FigureError("unsafe_svg", "The rendered figure contains an external link.")
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _render_research_markdown(
    *,
    findings: Mapping[str, Mapping[str, Any]],
    declarations: Mapping[str, Mapping[str, Any]],
    references: Sequence[Mapping[str, Any]],
    analyses: Mapping[str, Mapping[str, Any]],
    parameters: Mapping[str, Any],
    coefficient_rows: Sequence[Mapping[str, Any]],
    fit_rows: Sequence[Mapping[str, Any]],
    escape_text: Callable[[str], str],
    unit_for: Callable[[str, str, str | None], str | None],
) -> tuple[str, dict[str, Any]]:
    sections = []
    result_values: list[tuple[str, Any]] = []
    variant_csv_rows: list[dict[str, Any]] = []
    for finding_id in findings:
        declaration = declarations[finding_id]
        finding = findings[finding_id]
        claim = _md(escape_text, str(finding.get("claim", "")))
        sections.extend((f"### {_md(escape_text, finding_id)}", claim))
        bands = declaration.get("bands", ())
        if bands:
            sections.append("**Declared criteria**")
            sections.append(
                _band_table(finding_id, bands, declarations, parameters, escape_text, result_values)
            )
        variants = finding.get("variants", ())
        if variants:
            sections.append("**Variant comparison**")
            sections.append(
                _variant_table(
                    finding_id, finding, escape_text, result_values, variant_csv_rows
                )
            )

    keys = _analysis_result_keys(references)
    selected_coefficients = [row for row in coefficient_rows if _result_key(row) in keys]
    if selected_coefficients:
        sections.append("## Coefficients")
        sections.append(
            _coefficient_table(
                selected_coefficients, escape_text, result_values, unit_for
            )
        )
    selected_fit = [row for row in fit_rows if _result_key(row) in keys]
    if selected_fit:
        sections.append("## Model fit")
        sections.append(_fit_table(selected_fit, escape_text, result_values))
    if not selected_coefficients and not selected_fit:
        sections.append("No optional coefficient or fit tables were eligible for this release.")
    csvs: dict[str, bytes] = {}
    artifacts: list[Mapping[str, Any]] = []
    if selected_coefficients:
        path = "data/research-coefficients.csv"
        csvs[path] = _dict_csv(
            selected_coefficients,
            RESEARCH_CSV_SCHEMAS[path],
            lambda row: _coefficient_csv_row(row, unit_for),
        )
        artifacts.append(
            _research_table_artifact(path, _ESTIMATE_TABLE, selected_coefficients, "estimate")
        )
    if selected_fit:
        path = "data/research-fit.csv"
        csvs[path] = _dict_csv(
            selected_fit,
            RESEARCH_CSV_SCHEMAS[path],
            _fit_csv_row,
        )
        artifacts.append(_research_table_artifact(path, _FIT_TABLE, selected_fit, "fit"))
    if variant_csv_rows:
        path = "data/research-variants.csv"
        csvs[path] = _records_csv(
            variant_csv_rows,
            (
                "finding_id", "variant", "description", "status", "verdict", "agrees",
                "reason", "row_address",
            ),
        )
        artifacts.append({
            "path": path,
            "source_table": "findings.json",
            "row_filter": {"finding_ids": list(findings)},
            "strict_disposition": "included",
        })
    return "\n\n".join(section for section in sections if section), {
        "values": result_values,
        "csvs": csvs,
        "artifacts": artifacts,
    }


def _band_table(
    finding_id: str,
    bands: Any,
    declarations: Mapping[str, Mapping[str, Any]],
    parameters: Mapping[str, Any],
    escape_text: Callable[[str], str],
    result_values: list[tuple[str, Any]],
) -> str:
    finding_index = list(declarations).index(finding_id)
    lines = ["| Band | Public verdict | Rule |", "| --- | --- | --- |"]
    for band_index, band in enumerate(bands):
        label = str(band.get("label", f"band {band_index + 1}"))
        rules = []
        for name in (
            "equivalent_to", "ci_above", "ci_below", "ci_excludes", "stat_gte", "stat_lte"
        ):
            if name not in band or band[name] is None:
                continue
            condition = band[name]
            path = (
                f"recipe/resolved.json#/recipe/findings/{finding_index}/bands/"
                f"{band_index}/{name}"
            )
            if name == "ci_excludes":
                value, address = _criterion_for_table(condition, parameters, f"{path}")
                result_values.append((address, value))
                rules.append(f"CI excludes {_format(value)}")
            elif name.startswith("stat_"):
                if not isinstance(condition, Mapping):
                    continue
                value, address = _criterion_for_table(
                    condition.get("value"), parameters, f"{path}/value"
                )
                result_values.append((address, value))
                operator = "≥" if name == "stat_gte" else "≤"
                rules.append(f"{condition.get('stat')} {operator} {_format(value)}")
            else:
                value, address = _criterion_for_table(
                    condition.get("value"), parameters, f"{path}/value"
                )
                margin_source = condition.get("margin", 0)
                margin, margin_address = _criterion_for_table(
                    margin_source, parameters, f"{path}/margin"
                )
                result_values.extend(((address, value), (margin_address, margin)))
                if name == "equivalent_to":
                    rules.append(
                        f"CI within [{_format(value - margin)}, {_format(value + margin)}]"
                    )
                elif name == "ci_above":
                    rules.append(f"CI lower bound > {_format(value + margin)}")
                else:
                    rules.append(f"CI upper bound < {_format(value - margin)}")
        lines.append(
            "| "
            + " | ".join(
                _md(escape_text, cell)
                for cell in (
                    label,
                    str(band.get("public_verdict", "inconclusive")),
                    " and ".join(rules),
                )
            )
            + " |"
        )
    return "\n".join(lines)


def _variant_table(
    finding_id: str,
    finding: Mapping[str, Any],
    escape_text: Callable[[str], str],
    result_values: list[tuple[str, Any]],
    csv_rows: list[dict[str, Any]],
) -> str:
    lines = [
        "| Check | Description | Status | Verdict | Agrees with base | Reason |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for variant in finding.get("variants", ()):
        if not isinstance(variant, Mapping):
            raise FigureError("invalid_variant", "A public variant record is invalid.")
        variant_id = str(variant.get("id", ""))
        status = str(variant.get("evaluation_status", variant.get("status", "unknown")))
        verdict = variant.get("verdict")
        agrees = variant.get("agrees")
        reason = variant.get("unavailable_reason") or ""
        identity = urlencode({"finding": finding_id, "variant": variant_id})
        address = f"findings.json#{identity}"
        csv_rows.append({
            "finding_id": finding_id,
            "variant": variant_id,
            "description": str(variant.get("description", "")),
            "status": status,
            "verdict": verdict or "",
            "agrees": "yes" if agrees is True else "no" if agrees is False else "",
            "reason": str(reason),
            "row_address": address,
        })
        result_values.append(
            (
                address,
                {"status": status, "verdict": verdict, "agrees": agrees, "reason": reason},
            )
        )
        lines.append(
            "| "
            + " | ".join(
                _md(escape_text, str(value if value is not None else "not evaluated"))
                for value in (
                    variant_id,
                    str(variant.get("description", "")),
                    status,
                    str(verdict or "not evaluated"),
                    "yes" if agrees is True else "no" if agrees is False else "—",
                    str(reason),
                )
            )
            + " |"
        )
    return "\n".join(lines)


def _coefficient_table(
    rows: Sequence[Mapping[str, Any]],
    escape_text: Callable[[str], str],
    result_values: list[tuple[str, Any]],
    unit_for: Callable[[str, str, str | None], str | None],
) -> str:
    lines = [
        "| Analysis | Variant | Term | Estimate | SE | CI level | CI low | CI high | Units |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for row in rows:
        key = _result_key(row)
        analysis_id, variant = _split_result_key(key)
        base_term = str(row.get("base_term", ""))
        term = str(row.get("term", ""))
        address = _table_row_address(
            _ESTIMATE_TABLE,
            {
                "analysis": analysis_id,
                "variant": variant,
                "term": term,
                "base_term": base_term,
            },
        )
        numeric = {
            name: value
            for name, value in row.items()
            if name in {"estimate", "se", "ci_level", "ci_lo", "ci_hi", "p"}
            and isinstance(value, (int, float))
            and not isinstance(value, bool)
            and math.isfinite(value)
        }
        result_values.append((address, numeric))
        unit = unit_for("estimate", key, base_term)
        unit = unit.strip() if isinstance(unit, str) and unit.strip() else "units not declared"
        cells = (
            analysis_id,
            variant,
            term,
            _format_optional(row.get("estimate")),
            _format_optional(row.get("se")),
            _format_optional(row.get("ci_level"), percent=True),
            _format_optional(row.get("ci_lo")),
            _format_optional(row.get("ci_hi")),
            unit,
        )
        lines.append("| " + " | ".join(_md(escape_text, str(cell)) for cell in cells) + " |")
    return "\n".join(lines)


def _fit_table(
    rows: Sequence[Mapping[str, Any]],
    escape_text: Callable[[str], str],
    result_values: list[tuple[str, Any]],
) -> str:
    lines = [
        "| Analysis | Variant | n | Clusters | R² | Within R² |",
        "| --- | --- | ---: | ---: | ---: | ---: |",
    ]
    for row in rows:
        key = _result_key(row)
        analysis_id, variant = _split_result_key(key)
        address = _table_row_address(_FIT_TABLE, {"analysis": analysis_id, "variant": variant})
        numeric = {
            name: value
            for name, value in row.items()
            if name in {"n", "n_clusters", "r2", "r2_within"}
            and isinstance(value, (int, float))
            and not isinstance(value, bool)
            and math.isfinite(value)
        }
        result_values.append((address, numeric))
        cells = (
            analysis_id,
            variant,
            _format_optional(row.get("n"), precision=0),
            _format_optional(row.get("n_clusters"), precision=0),
            _format_optional(row.get("r2")),
            _format_optional(row.get("r2_within")),
        )
        lines.append("| " + " | ".join(_md(escape_text, str(cell)) for cell in cells) + " |")
    return "\n".join(lines)


def _coefficient_csv_row(
    row: Mapping[str, Any],
    unit_for: Callable[[str, str, str | None], str | None],
) -> dict[str, Any]:
    key = _result_key(row)
    analysis_id, variant = _split_result_key(key)
    base_term = str(row.get("base_term", ""))
    identity = {
        "analysis": analysis_id,
        "variant": variant,
        "term": str(row.get("term", "")),
        "base_term": base_term,
    }
    unit = unit_for("estimate", key, base_term)
    unit = unit.strip() if isinstance(unit, str) and unit.strip() else "units not declared"
    return {
        **identity,
        "result_key": key,
        **{
            name: _csv_number(float(row[name])) if _is_finite(row.get(name)) else ""
            for name in ("estimate", "se", "ci_level", "ci_lo", "ci_hi")
        },
        "units": unit,
        "row_address": _table_row_address(_ESTIMATE_TABLE, identity),
    }


def _fit_csv_row(row: Mapping[str, Any]) -> dict[str, Any]:
    key = _result_key(row)
    analysis_id, variant = _split_result_key(key)
    identity = {"analysis": analysis_id, "variant": variant}
    return {
        **identity,
        "result_key": key,
        **{
            name: _csv_number(float(row[name])) if _is_finite(row.get(name)) else ""
            for name in ("n", "n_clusters", "r2", "r2_within")
        },
        "row_address": _table_row_address(_FIT_TABLE, identity),
    }


def _research_table_artifact(
    path: str, source_table: str, rows: Sequence[Mapping[str, Any]], table_kind: str
) -> Mapping[str, Any]:
    result_keys = list(dict.fromkeys(_result_key(row) for row in rows))
    row_filter: dict[str, Any] = {"table": table_kind, "result_keys": result_keys}
    if table_kind == "estimate":
        row_filter["terms"] = list(dict.fromkeys(str(row.get("term", "")) for row in rows))
        row_filter["base_terms"] = list(
            dict.fromkeys(str(row.get("base_term", "")) for row in rows)
        )
    return {
        "path": path,
        "source_table": source_table,
        "row_filter": row_filter,
        "strict_disposition": "included",
    }


def _dict_csv(
    rows: Sequence[Mapping[str, Any]],
    fieldnames: Sequence[str],
    transform: Callable[[Mapping[str, Any]], Mapping[str, Any]],
) -> bytes:
    return _records_csv([transform(row) for row in rows], fieldnames)


def _records_csv(rows: Sequence[Mapping[str, Any]], fieldnames: Sequence[str]) -> bytes:
    output = io.StringIO(newline="")
    writer = csv.DictWriter(
        output, fieldnames=fieldnames, lineterminator="\n", extrasaction="ignore"
    )
    writer.writeheader()
    for row in rows:
        writer.writerow({key: _csv_text(value) for key, value in row.items()})
    return output.getvalue().encode("utf-8")


def _csv_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float):
        return _csv_number(value)
    return csv_label(str(value))


def _is_finite(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _criterion_for_table(
    source: Any,
    parameters: Mapping[str, Any],
    address: str,
) -> tuple[float, str]:
    if isinstance(source, Mapping) and set(source) == {"param"}:
        name = source.get("param")
        if not isinstance(name, str) or name not in parameters:
            raise FigureError("invalid_criteria", "A finding parameter is unresolved.")
        value = parameters[name]
        address = f"recipe/resolved.json#/plan/parameters/{_json_pointer_token(name)}"
    else:
        value = source
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise FigureError("invalid_criteria", "A numeric finding criterion is invalid.")
    return float(value), address


def _variant_label(finding: Mapping[str, Any], variant_id: str) -> str:
    if variant_id == "base":
        return "Base"
    for variant in finding.get("variants", ()):
        if isinstance(variant, Mapping) and variant.get("id") == variant_id:
            return str(variant.get("description") or variant_id)
    return variant_id


def _asset_id(value: str) -> str:
    normalized = _ID_PATTERN.sub("-", value).strip("-.")
    return normalized or "finding"


def _json_pointer_token(value: str) -> str:
    return value.replace("~", "~0").replace("/", "~1")


def _format(value: float, precision: int = 2) -> str:
    return f"{value:.{precision}f}"


def _format_optional(value: Any, precision: int = 2, *, percent: bool = False) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return "—"
    numeric = float(value) * 100 if percent else float(value)
    return f"{numeric:.{precision}f}%" if percent else f"{numeric:.{precision}f}"


def _safe_number(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise FigureError("invalid_reference_values", "Finding reference values are invalid.")
    return float(value)


def _md(escape_text: Callable[[str], str], value: str) -> str:
    escaped = escape_text(value)
    if not isinstance(escaped, str):
        raise FigureError("invalid_escaped_text", "Public text could not be escaped safely.")
    return escaped.replace("|", "\\|").replace("\n", " ").replace("\r", " ")
