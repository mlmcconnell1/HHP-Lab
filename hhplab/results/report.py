"""Offline result reports from structured, distribution-filtered payloads."""

from __future__ import annotations

import csv
import html
import io
import math
import re
from collections.abc import Mapping, Sequence
from typing import Any

from hhplab.results.figures import FigureError, render_forest_svg
from hhplab.schema.results import (
    RESULT_TABLE_SCHEMAS,
    canonical_json,
    validate_forest_plot_spec,
    validate_result_rows,
)

TABLE_NAMES = {
    "regression_estimates": "coefficients",
    "regression_fit": "fit",
    "descriptive_stats": "descriptive",
    "correlations": "correlations",
    "lagged_associations": "lagged_associations",
}
STATUS_FIELDS = ("execution_status", "diagnostics_status", "findings_status", "distribution_status")
STYLE = """body{font-family:system-ui,sans-serif;max-width:1100px;margin:2rem auto;padding:0 1rem;
line-height:1.5;color:#17212b}table{border-collapse:collapse;width:100%;margin:1rem 0}
th,td{border:1px solid #ccd3da;padding:.4rem;text-align:left;vertical-align:top}
th{background:#edf2f6}.statuses{border:2px solid #40566c;padding:1rem}
pre{white-space:pre-wrap;overflow-wrap:anywhere}h2{margin-top:2rem}.muted{color:#53616d}"""


def _safe_text(value: Any) -> str:
    text = str(value)
    # Error messages can contain local runtime paths, which are not portable.
    return re.sub(r"(?<![\w:])(?:/[A-Za-z0-9_.~-]+){2,}|[A-Za-z]:\\[^\s]+", "[local path]", text)


def _escape(value: Any) -> str:
    return html.escape(_safe_text(value), quote=True)


def _display(value: Any, *, null_label: str = "Not evaluated") -> str:
    if value is None:
        return null_label
    if isinstance(value, (Mapping, list, tuple)):
        return canonical_json(value)
    return str(value)


def _display_cell(row: Mapping[str, Any], column: str) -> str:
    null_label = "" if column.endswith("_reason") or column == "reason" else "Not evaluated"
    return _display(row.get(column), null_label=null_label)


def _table(rows: Sequence[Mapping[str, Any]], columns: Sequence[str]) -> str:
    header = "".join(f"<th>{_escape(column)}</th>" for column in columns)
    body = "".join(
        "<tr>"
        + "".join(f"<td>{_escape(_display_cell(row, column))}</td>" for column in columns)
        + "</tr>"
        for row in rows
    )
    return f"<table><thead><tr>{header}</tr></thead><tbody>{body}</tbody></table>"


def render_tables(tables: Mapping[str, Sequence[Mapping[str, Any]]]) -> dict[str, bytes]:
    """Render only supplied permitted rows, with identical CSV and HTML content."""
    artifacts = {}
    for name, rows in tables.items():
        if name not in TABLE_NAMES:
            raise ValueError(f"unsupported result table: {name!r}")
        validate_result_rows(name, rows)
        columns = RESULT_TABLE_SCHEMAS[name].column_names
        stream = io.StringIO(newline="")
        writer = csv.DictWriter(stream, fieldnames=columns, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({column: _display_cell(row, column) for column in columns})
        filename = TABLE_NAMES[name]
        artifacts[f"{filename}.csv"] = stream.getvalue().encode("utf-8")
        artifacts[f"{filename}.html"] = _document(filename, _table(rows, columns)).encode("utf-8")
    return artifacts


def _document(title: str, body: str) -> str:
    return (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        f"<title>{_escape(title)}</title><style>{STYLE}</style></head><body>{body}</body></html>"
    )


def render_estimate_figure(figure: Mapping[str, Any]) -> dict[str, bytes]:
    """Render a deterministic, self-contained SVG and source-data JSON."""
    figure_id = figure.get("id")
    rows = figure.get("rows", ())
    if not isinstance(figure_id, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]*", figure_id
    ):
        raise ValueError("figure id must be a portable filename component")
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
        raise ValueError("figure rows must be a sequence")
    selected = []
    for row in rows:
        if not isinstance(row, Mapping):
            raise ValueError("figure rows must be mappings")
        estimate = row.get("estimate")
        if (
            isinstance(estimate, bool)
            or not isinstance(estimate, (int, float))
            or not math.isfinite(estimate)
        ):
            continue
        low, high = row.get("ci_lo"), row.get("ci_hi")
        if (
            row.get("inference_method") == "wild_cluster_bootstrap"
            and (low is None or high is None)
        ):
            term = row.get("term", row.get("base_term", "estimate"))
            raise ValueError(
                "wild cluster bootstrap confidence set cannot be rendered as a single "
                f"interval; inspect results/regression_estimates.parquet#{figure.get('analysis')}"
                f"@{figure.get('variant', 'base')}&term={term} and its grid evidence"
            )
        has_interval = not (
            isinstance(low, bool) or isinstance(high, bool)
            or not isinstance(low, (int, float)) or not isinstance(high, (int, float))
            or not math.isfinite(low) or not math.isfinite(high)
        )
        selected.append(
            {
                "term": str(row.get("term", row.get("base_term", "estimate"))),
                "estimate": float(estimate),
                "ci_lo": float(low) if has_interval else None,
                "ci_hi": float(high) if has_interval else None,
                "analysis": row.get("analysis", figure.get("analysis")),
                "variant": row.get("variant", figure.get("variant", "base")),
            }
        )
    title = str(figure.get("title") or f"Estimates: {figure.get('analysis', figure_id)}")
    width, row_height = 760, 32
    height = max(150, 84 + row_height * max(1, len(selected)))
    values = [row["estimate"] for row in selected]
    values.extend(value for row in selected for value in (row["ci_lo"], row["ci_hi"])
                  if value is not None)
    values = values or [-1.0, 1.0]
    minimum, maximum = min(values), max(values)
    if minimum == maximum:
        padding = max(abs(minimum) * 0.1, 1.0)
        minimum, maximum = minimum - padding, maximum + padding
    left, right = 300, 730

    def scale(value: float) -> float:
        return left + (value - minimum) * (right - left) / (maximum - minimum)

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" role="img" aria-labelledby="title desc" '
        f'width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        f'<title id="title">{html.escape(title)}</title>',
        '<desc id="desc">Point estimates and available confidence intervals.</desc>',
        "<style>text{font:13px system-ui,sans-serif;fill:#17212b}"
        ".axis{stroke:#53616d}.ci{stroke:#245b86;stroke-width:2}"
        ".point{fill:#245b86}</style>",
    ]
    parts.append(f'<text x="{left}" y="22" font-weight="bold">{html.escape(title)}</text>')
    zero_x = scale(0.0) if minimum <= 0 <= maximum else None
    if zero_x is not None:
        parts.append(
            f'<line class="axis" x1="{zero_x:.2f}" y1="48" '
            f'x2="{zero_x:.2f}" y2="{height - 24}"/>'
        )
    tick_count = 5
    for tick in range(tick_count):
        value = minimum + (maximum - minimum) * tick / (tick_count - 1)
        x = scale(value)
        parts.append(f'<line class="axis" x1="{x:.2f}" y1="48" x2="{x:.2f}" y2="52"/>')
        parts.append(f'<text x="{x:.2f}" y="44" text-anchor="middle">{value:.3g}</text>')
    if not selected:
        parts.append(f'<text x="{left}" y="90">No publishable estimates</text>')
    for index, row in enumerate(selected):
        y = 72 + row_height * index
        parts.append(f'<text x="12" y="{y + 4}">{html.escape(row["term"])}</text>')
        if row["ci_lo"] is not None and row["ci_hi"] is not None:
            parts.append(
                f'<line class="ci" x1="{scale(row["ci_lo"]):.2f}" y1="{y}" '
                f'x2="{scale(row["ci_hi"]):.2f}" y2="{y}"/>'
            )
        parts.append(f'<circle class="point" cx="{scale(row["estimate"]):.2f}" cy="{y}" r="4"/>')
    parts.append("</svg>")
    data = canonical_json({"figure_id": figure_id, "rows": selected}).encode("utf-8")
    return {
        f"{figure_id}.svg": "".join(parts).encode("utf-8"),
        f"{figure_id}.json": data,
    }


def render_result_figure(
    figure: Mapping[str, Any], estimates: Sequence[Mapping[str, Any]]
) -> dict[str, bytes]:
    """Render a result figure from the complete regression estimate table."""
    kind = figure.get("kind", "estimate_plot")
    if kind == "estimate_plot":
        analysis = figure.get("analysis")
        variant = figure.get("variant", "base")
        rows = [
            row for row in estimates
            if row.get("analysis") == analysis and row.get("variant", "base") == variant
        ]
        return render_estimate_figure({**dict(figure), "rows": rows})
    if kind != "forest_plot":
        raise ValueError(f"unsupported result figure kind: {kind!r}")

    validate_forest_plot_spec(figure)
    figure_id = figure["id"]
    title, units = figure["title"], figure["units"]
    selectors = figure["rows"]
    ticks = figure["ticks"]
    references = figure.get("references", ())
    directions = figure.get("directions")

    selected_rows: list[dict[str, Any]] = []
    plot_rows: list[tuple[str, float, float, float]] = []
    inference_contract: tuple[Any, Any, Any] | None = None
    for selector in selectors:
        analysis, variant, term, label = (
            selector.get("analysis"), selector.get("variant", "base"),
            selector.get("term"), selector.get("label"),
        )
        matches = [
            row for row in estimates
            if row.get("analysis") == analysis
            and row.get("variant", "base") == variant
            and row.get("base_term", row.get("term")) == term
        ]
        if len(matches) != 1:
            raise ValueError(
                f"forest selector {analysis}@{variant} term {term!r} matched "
                f"{len(matches)} regression estimates; expected exactly one"
            )
        estimate_row = matches[0]
        contract = (
            estimate_row.get("ci_level"), estimate_row.get("ci_method"),
            estimate_row.get("inference_method"),
        )
        if inference_contract is None:
            inference_contract = contract
        elif contract != inference_contract:
            raise ValueError("forest rows must agree on confidence level and inference methods")
        point, low, high = (
            estimate_row.get("estimate"), estimate_row.get("ci_lo"), estimate_row.get("ci_hi")
        )
        if any(
            isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value)
            for value in (point, low, high)
        ):
            raise ValueError(
                f"forest selector {analysis}@{variant} term {term!r} has unavailable "
                "interval values"
            )
        if (
            isinstance(contract[0], bool)
            or not isinstance(contract[0], (int, float))
            or not math.isfinite(contract[0])
            or not 0 < contract[0] < 1
            or not all(isinstance(value, str) and value.strip() for value in contract[1:])
        ):
            raise ValueError("forest estimates need valid confidence and inference metadata")
        if not low <= point <= high or low == high:
            raise ValueError(
                f"forest selector {analysis}@{variant} term {term!r} has an invalid interval"
            )
        if low < ticks[0] or high > ticks[-1]:
            raise ValueError(
                f"forest plot {figure_id!r} cannot show {analysis}@{variant} term {term!r}. "
                "Extend the first or last tick to include the full confidence interval."
            )
        normalized = {
            "analysis": analysis, "variant": variant, "term": estimate_row.get("term"),
            "base_term": estimate_row.get("base_term", estimate_row.get("term")),
            "label": label,
            "estimate": float(point), "ci_lo": float(low), "ci_hi": float(high),
            "ci_level": float(contract[0]), "ci_method": contract[1],
            "inference_method": contract[2],
        }
        selected_rows.append(normalized)
        plot_rows.append((label, float(point), float(low), float(high)))

    metadata = {
        "figure_id": figure_id,
        "kind": "forest_plot",
        "title": title,
        "units": units,
        "selectors": [{"variant": "base", **selector} for selector in selectors],
        "rows": selected_rows,
        "ticks": list(ticks),
        "references": list(references),
        "directions": list(directions) if directions is not None else None,
        "ci_level": inference_contract[0],
        "ci_method": inference_contract[1],
        "inference_method": inference_contract[2],
    }
    try:
        svg = render_forest_svg(
            title=title, units=units,
            method=(
                str(inference_contract[1])
                if inference_contract[1] == inference_contract[2]
                else f"{inference_contract[1]} / {inference_contract[2]}"
            ),
            level=float(inference_contract[0]), rows=plot_rows, ticks=ticks,
            directions=tuple(directions) if directions is not None else None,
            references=references,
        )
    except FigureError as exc:
        raise ValueError(f"invalid forest figure: {exc}") from exc
    return {
        f"{figure_id}.svg": svg,
        f"{figure_id}.json": canonical_json(metadata).encode("utf-8"),
    }


def render_report(payload: Mapping[str, Any]) -> str:
    """Render every variant and status before claims, without remote assets.

    Packaging supplies already-filtered payloads. Explicit withheld entries
    receive status-only placeholders even if a caller accidentally includes
    value fields alongside them.
    """
    title = payload.get("title", payload.get("recipe_id", "Results"))
    statuses = payload.get("statuses", {})
    body = f'<h1>{_escape(title)}</h1><section class="statuses"><h2>Run status</h2>'
    body += _table(
        [{field: statuses.get(field, "unknown") for field in STATUS_FIELDS}], STATUS_FIELDS
    )
    body += f"<p>Lock: {_escape(_display(payload.get('lock_status', 'unlocked')))}</p></section>"
    for credit in payload.get("required_credits", ()):
        body += f"<p>{_escape(credit)}</p>"
    body += (
        '<p class="muted">A lock records event order in this ledger. It does not establish '
        "that the researcher had not previously examined the data or tried other specifications. "
        "An independently published lock provides an external timestamp.</p>"
    )
    if payload.get("private"):
        body += "<p><strong>Private bundle: included data may not be redistributable.</strong></p>"
    for figure in payload.get("figures", ()):
        if figure.get("withheld"):
            body += (
                f'<p>{_escape(figure.get("title", figure.get("id", "Figure")))}: '
                "withheld under source redistribution terms.</p>"
            )
            continue
        path = figure.get("path")
        if isinstance(path, str):
            caption = _escape(figure.get("title", figure.get("id", "Figure")))
            body += (
                f'<figure><img src="../{_escape(path)}" alt="{caption}"/>'
                f"<figcaption>{caption}</figcaption></figure>"
            )
    body += "<h2>Analyses and variants</h2>"
    analyses = payload.get("analyses", {})
    for key, result in analyses.items():
        body += f"<h3>{_escape(key)}</h3>"
        if result.get("withheld") or result.get("distribution") == "withheld":
            body += "<p>Withheld under source redistribution terms.</p>"
            continue
        body += f"<p>Status: {_escape(result.get('status', 'unknown'))}</p>"
        if result.get("status") != "complete":
            body += f"<pre>{_escape(_display(result.get('error', 'Not evaluated')))}</pre>"
            continue
        for table_name in TABLE_NAMES:
            rows = result.get(table_name)
            if rows is None:
                continue
            if isinstance(rows, Mapping):
                rows = [rows]
            validate_result_rows(table_name, rows)
            body += _table(rows, RESULT_TABLE_SCHEMAS[table_name].column_names)
            if table_name == "regression_estimates":
                body += _wcr_confidence_set_notes(result, key, rows)
        if "iv" in result:
            iv = result["iv"]
            ar = iv["anderson_rubin"]
            first = iv["first_stage"]
            body += (
                "<h4>Instrumental-variable diagnostics</h4>"
                f"<p>Endogenous predictor <strong>{_escape(iv['endogenous'][0])}</strong>. "
                f"Excluded instruments {_escape(', '.join(iv['instruments']))}.</p>"
                "<h5>First stage</h5>"
                + _table([first], ("status", "reason", "coefficients", "f_statistic",
                                   "numerator_df", "denominator_df", "p_value"))
                + "<h5>Anderson–Rubin confidence set</h5>"
                + _table([ar], ("status", "reason", "alpha", "confidence_set",
                                "edge_censored", "grid", "bootstrap"))
                + "<p>The set covers tested grid points only. An interval touching the "
                "grid boundary may extend farther. See results/iv.json for individual tests.</p>"
                "<p>Instrument strength alone cannot establish the exclusion restriction. "
                "Check identification assumptions and the Anderson–Rubin confidence set "
                "before interpreting the estimate.</p>"
            )
        for warning in result.get("warnings", ()):
            body += f"<p>{_escape(warning)}</p>"
    for label, field in (
        ("Diagnostics", "diagnostics"),
        ("Findings", "findings"),
        ("Research claims", "finding_claims"),
        ("Sample exclusions", "exclusions"),
        ("Errors", "errors"),
        ("Limitations", "limitations"),
        ("Withheld artifacts", "withheld"),
    ):
        body += f"<h2>{label}</h2><pre>{_escape(_display(payload.get(field, [])))}</pre>"
    notes = payload.get("notes", [])
    if notes or payload.get("annotation_conflicts"):
        body += "<h2>Annotation notes</h2>"
        for conflict in payload.get("annotation_conflicts", ()):
            body += f"<pre>{_escape(_display(conflict))}</pre>"
        for note in notes:
            note_id = note.get("id")
            revision = note.get("revision")
            summary = note.get("summary") or f"Annotation {note_id}"
            heading = f"{summary} ({note_id} r{revision})" if note_id is not None else summary
            body += f"<h3>{_escape(heading)}</h3><ul>"
            if note.get("category"):
                body += f"<li>category: {_escape(_display(note['category']))}</li>"
            if note.get("text"):
                body += f"<li>{_escape(note['text'])}</li>"
            if note.get("treatment"):
                body += f"<li>treatment: {_escape(note['treatment'])}</li>"
            if note.get("uncertainty"):
                body += f"<li>uncertainty: {_escape(note['uncertainty'])}</li>"
            if note.get("applicability_uncertainty"):
                body += f"<li>{_escape(note['applicability_uncertainty'])}</li>"
            if note.get("supersedes") is not None:
                body += f"<li>supersedes: {_escape(_display(note['supersedes']))}</li>"
            for item in note.get("evidence", ()):
                body += f"<li>evidence: {_escape(_display(item))}</li>"
            body += "</ul>"
    body += (
        "<h2>Verification</h2><p>Move the complete bundle directory as one unit. "
        "From its parent directory, run <code>hhplab results verify BUNDLE --json</code>. "
        "Verification reports integrity, environment compatibility, and reproducibility "
        "separately. Withheld replay inputs produce a partial result.</p>"
    )
    return _document(str(title), body)


def _wcr_confidence_set_notes(
    result: Mapping[str, Any], result_key: str, rows: Sequence[Mapping[str, Any]]
) -> str:
    missing = [
        row for row in rows
        if row.get("inference_method") == "wild_cluster_bootstrap"
        and (row.get("ci_lo") is None or row.get("ci_hi") is None)
    ]
    if not missing:
        return ""
    evidence = result.get("bootstrap")
    if not isinstance(evidence, Mapping):
        summary = result.get("summary")
        evidence = summary.get("bootstrap") if isinstance(summary, Mapping) else None
    grid = evidence.get("grid") if isinstance(evidence, Mapping) else None
    notes = ["<h4>Wild cluster bootstrap confidence-set evidence</h4><ul>"]
    for row in missing:
        term = row.get("term", row.get("base_term", "unknown"))
        pointer = f"results/bootstrap.json#{result_key}&term={term}"
        term_evidence = grid.get(term) if isinstance(grid, Mapping) else None
        components = term_evidence.get("components") if isinstance(term_evidence, Mapping) else None
        if isinstance(components, list) and components:
            detail = (
                f"tested confidence set components: {_escape(canonical_json(components))}. "
                f"See {_escape(pointer)}."
            )
        else:
            detail = f"components unavailable; inspect {_escape(pointer)}."
        notes.append(f"<li>{_escape(term)}: no single interval is available; {detail}</li>")
    notes.append("</ul>")
    return "".join(notes)


def render_readme(payload: Mapping[str, Any]) -> str:
    statuses = payload.get("statuses", {})
    lines = [_safe_text(payload.get("title", payload.get("recipe_id", "Results bundle"))), ""]
    if payload.get("required_credits"):
        lines.extend(["Required dataset credits", ""])
        lines.extend(_safe_text(credit) for credit in payload["required_credits"])
        lines.append("")
    lines.extend(f"{field}: {statuses.get(field, 'unknown')}" for field in STATUS_FIELDS)
    lines.extend(
        [
            "",
            f"Lock: {_safe_text(_display(payload.get('lock_status', 'unlocked')))}",
            "A ledger lock establishes event order, not absence of prior data inspection.",
            "Publish the exported lock independently for an external timestamp.",
            "",
            "Open report/index.html offline. Keep the complete directory together when moving it.",
            "Verify from the parent directory: hhplab results verify BUNDLE --json",
            "Withheld inputs prevent full replay; inspect withheld.json for rebuild instructions.",
        ]
    )
    notes = payload.get("notes", [])
    if notes or payload.get("annotation_conflicts"):
        lines.extend(["", "Notes"])
        for conflict in payload.get("annotation_conflicts", ()):
            lines.append(f"- CONFLICT: {_safe_text(_display(conflict))}")
        for note in notes:
            note_id = note.get("id")
            revision = note.get("revision")
            summary = _safe_text(note.get("summary") or f"Annotation {note_id}")
            header = f"{summary} ({note_id} r{revision})" if note_id is not None else summary
            lines.append(f"- {header}")
            if note.get("category"):
                lines.append(f"    category: {_safe_text(_display(note['category']))}")
            if note.get("text"):
                lines.append(f"    {_safe_text(note['text'])}")
            if note.get("treatment"):
                lines.append(f"    treatment: {_safe_text(note['treatment'])}")
            if note.get("uncertainty"):
                lines.append(f"    uncertainty: {_safe_text(note['uncertainty'])}")
            if note.get("applicability_uncertainty"):
                lines.append(f"    {_safe_text(note['applicability_uncertainty'])}")
            if note.get("supersedes") is not None:
                lines.append(f"    supersedes: {_safe_text(_display(note['supersedes']))}")
            for item in note.get("evidence", ()):
                lines.append(f"    evidence: {_safe_text(_display(item))}")
    return "\n".join(lines) + "\n"
