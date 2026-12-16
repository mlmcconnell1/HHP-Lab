"""Self-contained SVG atlas pages for augmented CoC geography."""

# Preserve literal HTML and SVG attributes in templates.
# ruff: noqa: E501

from __future__ import annotations

import html
from pathlib import Path
from typing import Any

_PALETTE = (
    "#df7b32",
    "#168b83",
    "#b54c68",
    "#7261a8",
    "#a68a16",
    "#2877a5",
    "#8b5e3c",
    "#4c8b50",
    "#b35ba0",
    "#526b88",
    "#3f8f6b",
    "#c26245",
    "#3c78b5",
    "#a17624",
)

ATLAS_CSS = Path(__file__).with_name("atlas.css").read_text(encoding="utf-8")
ATLAS_JS = Path(__file__).with_name("atlas.js").read_text(encoding="utf-8")


def _escape(value: object) -> str:
    return html.escape(str(value), quote=True)


def _polygons(geometry: Any) -> list[Any]:
    """Return polygon members while tolerating empty and collection geometries."""
    if geometry is None or getattr(geometry, "is_empty", True):
        return []
    kind = geometry.geom_type
    if kind == "Polygon":
        return [geometry]
    if kind in {"MultiPolygon", "GeometryCollection"}:
        return [polygon for member in geometry.geoms for polygon in _polygons(member)]
    return []


def _geometry_bounds(geometries: list[Any]) -> tuple[float, float, float, float]:
    bounds = [geometry.bounds for geometry in geometries if geometry is not None and not geometry.is_empty]
    if not bounds:
        return (0.0, 0.0, 1.0, 1.0)
    return (
        min(bound[0] for bound in bounds),
        min(bound[1] for bound in bounds),
        max(bound[2] for bound in bounds),
        max(bound[3] for bound in bounds),
    )


def _rings_to_path(geometry: Any, project: Any) -> str:
    commands: list[str] = []
    for polygon in _polygons(geometry):
        for ring in (polygon.exterior, *polygon.interiors):
            points = list(ring.coords)
            if not points:
                continue
            x, y = project(points[0][0], points[0][1])
            commands.append(f"M{x:.2f},{y:.2f}")
            for point in points[1:]:
                x, y = project(point[0], point[1])
                commands.append(f"L{x:.2f},{y:.2f}")
            commands.append("Z")
    return " ".join(commands)


def _representative_point(geometry: Any, project: Any) -> tuple[float, float] | None:
    if geometry is None or getattr(geometry, "is_empty", True):
        return None
    point = max(_polygons(geometry), key=lambda part: part.area).representative_point()
    return project(point.x, point.y)


def _share(value: object) -> str:
    if value is None:
        return "Not available"
    try:
        return f"{float(value):.1%}"
    except (TypeError, ValueError):
        return "Not available"


def _population_fraction(value: object) -> str:
    return _share(value)


_EXCEPTION_ROLES = {
    "coc_administrative_footprint": "CoC administrative footprint",
    "outside_published_admin_footprint": "Outside published administrative footprint",
    "excluded_overlap_rounding_sliver": "Excluded overlap rounding sliver",
}


def _role_label(role: object) -> str:
    value = str(role or "unspecified")
    if value == "coc_union_overlap":
        return "CoC union overlap"
    if value == "anchor_only":
        return "Census MSA only"
    if value.endswith("_administrative_footprint"):
        prefix = value.removesuffix("_administrative_footprint").replace("_", " ").title()
        return f"{prefix} administrative footprint"
    return _EXCEPTION_ROLES.get(value, value.replace("_", " "))


def _is_exception_role(role: object) -> bool:
    value = str(role or "")
    return value in _EXCEPTION_ROLES or value.endswith("_administrative_footprint")


def _area_shapes(area: dict[str, Any]) -> list[Any]:
    return [
        area.get("augmented"),
        area.get("anchor"),
        *(entry.get("geometry") for entry in area.get("cocs", [])),
        *(entry.get("geometry") for entry in area.get("counties", [])),
    ]


def _county_membership(county: dict[str, Any]) -> str:
    if county["in_anchor"] is None:
        return "Historical county • MSA defined by planning regions"
    return "Inside the Census MSA" if county["in_anchor"] else "Outside the Census MSA"


def _sample_note(area: dict[str, Any]) -> str:
    if "in_annual_sample" not in area:
        return ""
    label = "In annual sample" if area["in_annual_sample"] else "Outside annual sample"
    note = _escape(area["footnote"])
    return f'<span class="sample">{label}</span>' + (f'<small>{note}</small>' if note else "")


def render_area(area: dict[str, Any]) -> str:
    """Render one area as responsive, standalone HTML with an interactive SVG map."""
    area_id = str(area.get("area_id", "augmented-area"))
    title = str(area.get("area_name", area_id))
    anchor_name = str(area.get("anchor_cbsa", "Official anchor MSA"))
    all_shapes = _area_shapes(area)
    bounds = area.get("bounds")
    min_x, min_y, max_x, max_y = (
        tuple(float(value) for value in bounds)
        if bounds is not None
        else _geometry_bounds(all_shapes)
    )
    if max_x <= min_x or max_y <= min_y:
        raise ValueError("Area bounds must be a non-empty (xmin, ymin, xmax, ymax) tuple.")
    width_m, height_m = max_x - min_x, max_y - min_y
    view_width = 960
    view_height = max(460, min(720, round(view_width * height_m / width_m)))
    margin = 30
    scale = min((view_width - 2 * margin) / width_m, (view_height - 2 * margin) / height_m)
    drawing_width, drawing_height = width_m * scale, height_m * scale
    left = (view_width - drawing_width) / 2
    top = (view_height - drawing_height) / 2

    def project(x: float, y: float) -> tuple[float, float]:
        return (left + (x - min_x) * scale, top + (max_y - y) * scale)

    svg_parts: list[str] = []
    cocs = area.get("cocs", [])
    counties = area.get("counties", [])
    labels = []
    for index, coc in enumerate(cocs):
        color = _PALETTE[index % len(_PALETTE)]
        label = f"{coc.get('name', coc.get('coc_id', 'CoC'))} · {coc.get('coc_id', '')}"
        title_text = f"{label} · {_share(coc.get('containment_share'))} of CoC residents in the MSA"
        path = _rings_to_path(coc.get("geometry"), project)
        if path:
            svg_parts.append(
                f'<path class="layer coc-layer" data-coc="{_escape(coc.get("coc_id", ""))}" '
                f'data-name="{_escape(label)}" d="{path}" fill="{color}" fill-rule="evenodd" fill-opacity=".34" '
                f'stroke="{color}" stroke-width="2" stroke-linejoin="round" tabindex="0" '
                f'role="img" aria-label="{_escape(title_text)}"><title>{_escape(title_text)}</title></path>'
            )
        point = _representative_point(coc.get("geometry"), project)
        if point:
            labels.append(
                f'<text class="layer coc-label" x="{point[0]:.2f}" y="{point[1]:.2f}" '
                f'text-anchor="middle" aria-hidden="true">{_escape(coc.get("coc_id", "CoC"))}</text>'
            )

    # County boundaries sit above member fills so shared edges remain inspectable.
    for county in counties:
        path = _rings_to_path(county.get("geometry"), project)
        if not path:
            continue
        role = county.get("geography_role")
        is_exception = _is_exception_role(role)
        classes = "layer county-layer exception" if is_exception else "layer county-layer"
        label = f"{county.get('name', county.get('county_fips', 'County'))} · {county.get('county_fips', '')}"
        details = (
            f"{label} · {_role_label(role)} · "
            f"{_county_membership(county)} · "
            f"Assigned share of residents {_share(county.get('resident_population_fraction'))}"
        )
        svg_parts.append(
            f'<path class="{classes}" data-county="{_escape(county.get("county_fips", ""))}" '
            f'data-name="{_escape(label)}" d="{path}" fill="none" stroke="#576475" '
            f'stroke-width="1.25" stroke-opacity=".9" tabindex="0" role="img" '
            f'aria-label="{_escape(details)}"><title>{_escape(details)}</title></path>'
        )
        point = _representative_point(county.get("geometry"), project)
        county_name = str(county.get("name", county.get("county_fips", "County")))
        if point:
            labels.append(
                f'<text class="layer county-label" x="{point[0]:.2f}" y="{point[1]:.2f}" '
                f'text-anchor="middle" aria-hidden="true">{_escape(county_name)}</text>'
            )

    for shape, class_name, color, dash, stroke_width, aria_label in (
        (area.get("augmented"), "augmented-layer", "#0756b5", "", 6, f"Augmented area boundary: {title}"),
        (area.get("anchor"), "anchor-layer", "#a64b3c", "8 6", 4, f"Official MSA boundary: {anchor_name}"),
    ):
        path = _rings_to_path(shape, project)
        if path:
            dash_attr = f' stroke-dasharray="{dash}"' if dash else ""
            svg_parts.append(
                f'<path class="layer {class_name}" d="{path}" fill="none" stroke="{color}" '
                f'stroke-width="{stroke_width}" stroke-linejoin="round" stroke-linecap="round" '
                f'vector-effect="non-scaling-stroke"{dash_attr} tabindex="0" role="img" '
                f'aria-label="{_escape(aria_label)}"><title>{_escape(aria_label)}</title></path>'
            )

    svg_parts.extend(labels)
    coc_details = "".join(
        f'<li><strong>{_escape(coc.get("name", coc.get("coc_id", "CoC")))}</strong> '
        f'<span class="muted">{_escape(coc.get("coc_id", ""))}</span><br>'
        f'Containment share: {_share(coc.get("containment_share"))}</li>'
        for coc in cocs
    ) or "<li>No member CoCs supplied.</li>"
    county_details = "".join(
        f'<li class="{"exception-item" if _is_exception_role(county.get("geography_role")) else ""}">'
        f'<strong>{_escape(county.get("name", county.get("county_fips", "County")))}</strong> '
        f'<span class="muted">{_escape(county.get("county_fips", ""))}</span><br>'
        f'Role: {_escape(_role_label(county.get("geography_role")))} · '
        f'{_county_membership(county)} · '
        f'Resident population fraction: {_population_fraction(county.get("resident_population_fraction"))}</li>'
        for county in counties
    ) or "<li>No counties supplied.</li>"
    notes = "".join(f"<li>{_escape(note)}</li>" for note in area.get("notes", [])) or "<li>No administrative notes.</li>"
    map_description = (
        f"Map of {title}. It shows the augmented boundary, official MSA boundary, "
        f"{len(cocs)} member CoC{'s' if len(cocs) != 1 else ''} and "
        f"{len(counties)} {'counties' if len(counties) != 1 else 'county'}."
    )
    return f'''<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{_escape(title)} · Augmented atlas</title><link rel="stylesheet" href="atlas.css"><script src="atlas.js" defer></script></head><body>
<header><div class="eyebrow">Augmented MSA atlas</div><h1>{_escape(title)}</h1>
<div>CBSA {_escape(anchor_name)} · {_escape(area_id)}</div>
<a href="index.html">← All study areas</a></header>
<main><div class="layout"><section class="card map-card" aria-label="Interactive geography map">
<div class="map-tools" aria-label="Map layer controls">
<label class="toggle"><input type="checkbox" data-layer="augmented-layer" checked> Augmented outline</label>
<label class="toggle"><input type="checkbox" data-layer="anchor-layer" checked> Official MSA outline</label>
<label class="toggle"><input type="checkbox" data-layer="coc-layer" checked> Member CoCs</label>
<label class="toggle"><input type="checkbox" data-layer="county-layer" checked> County lines</label>
<label class="toggle"><input type="checkbox" data-layer="coc-label" checked> CoC labels</label>
<label class="toggle"><input type="checkbox" data-layer="county-label" checked> County labels</label>
<button type="button" id="zoom-in" aria-label="Zoom in">＋</button><button type="button" id="zoom-out" aria-label="Zoom out">−</button><button type="button" id="reset-view">Reset map</button></div>
<div class="svg-wrap"><svg id="atlas-map" viewBox="0 0 {view_width} {view_height}" role="group" aria-labelledby="map-title map-desc" xmlns="http://www.w3.org/2000/svg">
<title id="map-title">{_escape(title)} boundary map</title>
<desc id="map-desc">{_escape(map_description)}</desc>{''.join(svg_parts)}</svg></div>
<div class="legend"><span><i class="swatch"></i>Augmented boundary</span>
<span><i class="swatch anchor"></i>Official MSA boundary</span>
<span>Colors distinguish CoCs</span>
<span><i class="swatch exception"></i>Administrative exception</span></div>
<div class="hint" id="feature" role="status">Hover, tap or focus a feature for details. Zoom for more labels and drag to pan.</div></section>
<aside class="card side"><h2>Area details</h2>
{_sample_note(area)}
<p>The blue outline combines the member Continuums of Care (CoCs). The dashed outline follows the Census metropolitan statistical area (MSA).</p>
<div class="note-box"><strong>Population coverage</strong><ul>{notes}</ul></div>
<p class="muted">The map uses FY2024 HUD CoC boundaries, 2023 MSA membership and 2020 county boundaries.</p>
<h3>Member CoCs ({len(cocs)})</h3>
<p class="muted">Containment measures the share of a CoC's population in the anchor MSA.</p>
<ul>{coc_details}</ul><h3>Counties ({len(counties)})</h3>
<p class="muted">The resident population fraction is the share of a county's residents assigned to this study area.</p>
<ul>{county_details}</ul></aside></div></main>
</body></html>'''


def render_index(areas: list[dict[str, Any]]) -> str:
    """Render an offline searchable area directory with sibling relative links."""
    entries = []
    for area in areas:
        area_id = str(area.get("area_id", ""))
        if not area_id or "/" in area_id or "\\" in area_id or area_id in {".", ".."}:
            raise ValueError("Each area requires a simple area_id for its sibling HTML link.")
        name = str(area.get("area_name", area_id))
        anchor = str(area.get("anchor_cbsa", ""))
        search_text = " ".join((name, anchor, area_id)).casefold()
        entries.append(
            f'<li class="area" data-search="{_escape(search_text)}"><a href="{_escape(area_id)}.html">'
            f'<strong>{_escape(name)}</strong><span>CBSA {_escape(anchor)} →</span>'
            f'{_sample_note(area)}</a></li>'
        )
    rows = "".join(entries) or '<li class="empty">No augmented areas are available.</li>'
    included = sum(bool(area.get("in_annual_sample")) for area in areas)
    return f'''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Study area atlas</title><link rel="stylesheet" href="atlas.css">
<script src="atlas.js" defer></script></head><body class="atlas-index">
<header><div class="eyebrow">HHP-Lab · Study geography</div>
<h1>Augmented MSA atlas</h1>
<div>Compare each study area's Continuum of Care (CoC) boundaries with its Census metropolitan statistical area (MSA) and counties.</div>
</header><main>
<p>Of {len(areas)} mapped areas, {included} contributed at least one accepted annual comparison.
Recent count availability can differ from earlier years.</p>
<label for="area-search">Search areas</label>
<input class="search" id="area-search" type="search" placeholder="Metro name, state abbreviation or CBSA code" autocomplete="off">
<p id="result-count" aria-live="polite"></p>
<ul class="area-list" id="area-list">{rows}</ul></main></body></html>'''
