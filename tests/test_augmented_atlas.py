"""Focused coverage for standalone augmented-atlas HTML rendering."""

from shapely.geometry import box

from hhplab.viz.augmented_atlas import ATLAS_CSS, ATLAS_JS, render_area, render_index

BASE_AREA = {
    "area_id": "augmented-12345",
    "area_name": "Example augmented area",
    "anchor_cbsa": "Example MSA",
    "notes": ["Reviewed county exception."],
    "augmented": box(0, 0, 10, 10),
    "anchor": box(0, 0, 10, 10),
    "cocs": [
        {
            "coc_id": "CO-500",
            "name": "Example CoC",
            "geometry": box(0, 0, 10, 10),
            "containment_share": 0.8,
        }
    ],
    "counties": [
        {
            "county_fips": "00123",
            "name": "Example Parish",
            "geometry": box(0, 0, 5, 10),
            "resident_population_fraction": 0.5,
            "geography_role": "denver_administrative_footprint",
            "in_anchor": True,
        },
        {
            "county_fips": "00456",
            "name": "Second Parish",
            "geometry": box(5, 0, 10, 10),
            "resident_population_fraction": None,
            "geography_role": "coc_union_overlap",
            "in_anchor": True,
        },
    ],
}


def test_render_area_has_relative_assets_layers_and_accessible_details():
    html = render_area(BASE_AREA)

    assert 'href="atlas.css"' in html
    assert 'src="atlas.js" defer' in html
    assert "<style" not in html
    assert "<script>" not in html
    assert "onload=" not in html
    assert 'data-layer="augmented-layer"' in html
    assert 'data-layer="anchor-layer"' in html
    assert 'data-layer="coc-layer"' in html
    assert 'data-layer="county-layer"' in html
    assert 'aria-labelledby="map-title map-desc"' in html
    assert "FY2024 HUD CoC boundaries" in html
    assert "2023 MSA membership" in html
    assert "2020 county boundaries" in html
    assert "share of a CoC's population in the anchor MSA" in html
    assert "Example Parish" in html
    assert "Example Parish County" not in html


def test_reviewed_administrative_role_is_highlighted_but_normal_roles_are_not():
    html = render_area(BASE_AREA)

    assert 'class="layer county-layer exception"' in html
    assert "Denver administrative footprint" in html
    assert 'class="exception-item"' in html
    assert "CoC union overlap" in html
    assert "Second Parish County" not in html
    assert html.count('class="exception-item"') == 1


def test_area_bounds_override_crops_disconnected_remote_geometry():
    area = dict(BASE_AREA)
    area["bounds"] = (0, 0, 10, 10)
    area["augmented"] = box(-100, -100, 100, 100)

    html = render_area(area)

    assert 'viewBox="0 0 960 720"' in html


def test_index_has_searchable_relative_area_links_and_csp_assets():
    html = render_index(
        [
            {
                "area_id": "augmented-12345",
                "area_name": "Example area",
                "anchor_cbsa": "Example MSA",
            }
        ]
    )

    assert 'href="atlas.css"' in html
    assert 'src="atlas.js" defer' in html
    assert 'href="augmented-12345.html"' in html
    assert "data-search=\"example area example msa augmented-12345\"" in html
    assert "<style" not in html
    assert "<script>" not in html


def test_exported_assets_cover_layer_controls_and_responsive_layout():
    assert ".is-hidden" in ATLAS_CSS
    assert "@media(max-width:900px)" in ATLAS_CSS
    assert "pointermove" in ATLAS_JS
    assert "area-search" in ATLAS_JS


def test_coincident_outlines_and_labels_stay_visible_in_drawing_order():
    html = render_area(BASE_AREA)
    blue = html.index('class="layer augmented-layer"')
    dashed = html.index('class="layer anchor-layer"')
    assert blue < dashed < html.index('class="layer coc-label"')
    assert html.count('class="layer county-label"') == len(BASE_AREA["counties"])
    assert 'id="feature" role="status"' in html


def test_manifest_note_is_escaped_on_both_surfaces():
    area = dict(BASE_AREA, in_annual_sample=False, footnote="Count <gap>")
    assert "Outside annual sample" in render_index([area])
    assert "Count &lt;gap&gt;" in render_index([area])
    assert "Count &lt;gap&gt;" in render_area(area)


def test_historical_county_is_not_misclassified_as_outside_the_anchor():
    county = dict(BASE_AREA["counties"][0], in_anchor=None)
    page = render_area(dict(BASE_AREA, counties=[county]))
    assert "MSA defined by planning regions" in page
    assert "Outside the Census MSA" not in page
