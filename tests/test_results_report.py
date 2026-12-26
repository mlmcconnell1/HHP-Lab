"""Offline reports keep statuses, failures and withholding visible."""

from copy import deepcopy

import pytest

from hhplab.results.report import (
    render_estimate_figure,
    render_readme,
    render_report,
    render_tables,
)

BASE = {
    "title": "Synthetic result",
    "recipe_id": "example",
    "lock_status": "unlocked",
    "statuses": {
        "execution_status": "complete",
        "diagnostics_status": "pass",
        "findings_status": "all_evaluated",
        "distribution_status": "full",
    },
    "analyses": {"fit@base": {"status": "complete"}},
    "findings": {"bundle_format_version": "1", "findings": []},
    "finding_claims": {"finding": "An association, not a causal effect."},
}


@pytest.mark.parametrize(
    "execution,diagnostics,distribution,private",
    [
        ("complete", "pass", "full", False),
        ("partial", "incomplete", "full", False),
        ("complete", "fail", "full", False),
        ("complete", "pass", "private", True),
        ("complete", "incomplete", "withheld", False),
    ],
)
def test_statuses_precede_claims(execution, diagnostics, distribution, private):
    payload = deepcopy(BASE)
    payload["statuses"].update(
        execution_status=execution, diagnostics_status=diagnostics, distribution_status=distribution
    )
    payload["private"] = private
    rendered = render_report(payload)
    assert rendered.index("Run status") < rendered.index("An association")
    assert f"<td>{execution}</td>" in rendered
    assert f"<td>{diagnostics}</td>" in rendered
    assert f"<td>{distribution}</td>" in rendered
    assert ("Private bundle:" in rendered) is private
    assert "<script" not in rendered
    assert "src=" not in rendered
    assert "href=" not in rendered


def test_every_variant_error_and_local_path_redaction():
    payload = deepcopy(BASE)
    payload["analyses"]["fit@variant"] = {
        "status": "failed",
        "error": "Missing /home/researcher/data/input.parquet",
    }
    rendered = render_report(payload)
    assert "fit@base" in rendered and "fit@variant" in rendered
    assert "Missing [local path]" in rendered
    assert "/home/researcher" not in rendered


def test_recipe_text_is_escaped_and_withheld_values_not_rendered():
    payload = deepcopy(BASE)
    payload["title"] = "<script>alert('bad')</script>"
    payload["analyses"]["fit@base"].update(withheld=True, protected="SECRET_VALUE")
    rendered = render_report(payload)
    assert "<script>" not in rendered
    assert "&lt;script&gt;" in rendered
    assert "SECRET_VALUE" not in rendered
    assert "Withheld under source redistribution terms" in rendered


def test_undefined_cells_remain_explicit_in_both_table_formats():
    row = {
        "analysis": "a",
        "variant": "base",
        "col_a": "x",
        "col_b": "y",
        "kind": "pearson",
        "r": None,
        "n": 2,
        "status": "not_evaluated",
        "reason": "constant_input",
    }
    files = render_tables({"correlations": [row]})
    assert files["correlations.csv"].decode() == (
        "analysis,variant,col_a,col_b,kind,r,n,status,reason\n"
        "a,base,x,y,pearson,Not evaluated,2,not_evaluated,constant_input\n"
    )
    assert b"Not evaluated" in files["correlations.html"]
    assert b"constant_input" in files["correlations.html"]


def test_lagged_associations_has_offline_csv_and_html_outputs():
    files = render_tables({"lagged_associations": []})

    assert files["lagged_associations.csv"].decode() == (
        "analysis,variant,outcome,predictor,lag,n,correlation,status,reason\n"
    )
    assert b"<table>" in files["lagged_associations.html"]


def test_estimate_figure_uses_structured_rows_and_is_offline():
    figure = {
        "id": "estimate-one",
        "analysis": "fit",
        "title": "<Estimated effects>",
        "rows": [
            {"term": "beds & baths", "estimate": 0.5, "ci_lo": 0.2, "ci_hi": 0.8},
            {"term": "undefined", "estimate": None, "ci_lo": None, "ci_hi": None},
        ],
    }

    assets = render_estimate_figure(figure)
    svg = assets["estimate-one.svg"].decode()

    assert set(assets) == {"estimate-one.svg", "estimate-one.json"}
    assert "&lt;Estimated effects&gt;" in svg
    assert "beds &amp; baths" in svg
    assert "0.2" in svg and "0.8" in svg
    assert '<text x="300" y="22" font-weight="bold">&lt;Estimated effects&gt;</text>' in svg
    assert "undefined" not in svg
    assert "<script" not in svg
    assert b'"estimate":0.5' in assets["estimate-one.json"]


def test_missing_interval_is_not_rendered_as_zero_width_ci_and_data_keeps_analysis_variant():
    assets = render_estimate_figure({
        "id": "missing-interval", "analysis": "rent-fit", "variant": "lagged",
        "rows": [{"term": "rent", "estimate": 1.25, "ci_lo": None, "ci_hi": None}],
    })
    svg = assets["missing-interval.svg"].decode()
    data = assets["missing-interval.json"].decode()

    assert "class=\"ci\"" not in svg
    assert "1.25" in svg
    assert '"analysis":"rent-fit"' in data
    assert '"variant":"lagged"' in data
    assert '"ci_lo":null' in data and '"ci_hi":null' in data


def test_empty_figure_has_title_ticks_and_no_estimate_message():
    assets = render_estimate_figure({"id": "empty", "analysis": "failed", "rows": []})
    svg = assets["empty.svg"].decode()

    assert "Estimates: failed" in svg
    assert "No publishable estimates" in svg
    assert "-1" in svg and "1" in svg


def test_evaluated_estimate_with_no_p_reason_keeps_reason_cell_empty():
    row = {
        "analysis": "fit",
        "variant": "base",
        "term": "beds",
        "base_term": "beds",
        "role": "predictor",
        "estimate": 0.5,
        "se": 0.1,
        "df": 9.0,
        "ci_lo": 0.2,
        "ci_hi": 0.8,
        "ci_level": 0.95,
        "ci_method": "wald",
        "p": 0.01,
        "p_status": "evaluated",
        "p_reason": None,
        "inference_method": "classical",
    }

    files = render_tables({"regression_estimates": [row]})
    csv_text = files["coefficients.csv"].decode()

    assert csv_text.splitlines()[1].endswith(",0.01,evaluated,,classical")
    assert b"<td>0.01</td><td>evaluated</td><td></td>" in files[
        "coefficients.html"
    ]


def test_readme_snapshot():
    assert render_readme(BASE) == (
        "Synthetic result\n\nexecution_status: complete\ndiagnostics_status: pass\n"
        "findings_status: all_evaluated\ndistribution_status: full\n\nLock: unlocked\n"
        "A ledger lock establishes event order, not absence of prior data inspection.\n"
        "Publish the exported lock independently for an external timestamp.\n\n"
        "Open report/index.html offline. Keep the complete directory together when moving it.\n"
        "Verify from the parent directory: hhplab results verify BUNDLE --json\n"
        "Withheld inputs prevent full replay; inspect withheld.json for rebuild instructions.\n"
    )
