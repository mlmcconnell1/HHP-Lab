"""Downstream result consumers must preserve disconnected WCR confidence sets."""

import pytest

from hhplab.results.figures import FigureError, render_research_assets
from hhplab.results.placeholders import PlaceholderError, render_narrative
from hhplab.results.recipe_findings import evaluate_finding
from hhplab.results.report import render_estimate_figure, render_report

DISCONNECTED = {
    "status": "disconnected",
    "components": [[-2.0, -1.0], [1.0, 2.0]],
}
WCR_ROW = {
    "analysis": "fit",
    "variant": "base",
    "term": "x",
    "base_term": "x",
    "role": "predictor",
    "estimate": 0.25,
    "se": 0.1,
    "df": 10.0,
    "ci_lo": None,
    "ci_hi": None,
    "ci_level": 0.95,
    "ci_method": "bootstrap_test_inversion",
    "p": 0.2,
    "p_status": "evaluated",
    "p_reason": None,
    "inference_method": "wild_cluster_bootstrap",
}


def test_interval_reliant_finding_is_not_evaluated_for_disconnected_set():
    record = evaluate_finding(
        {
            "id": "effect",
            "claim": "effect",
            "criteria_source": {"estimate": {"analysis": "fit", "term": "x"}},
            "reference_values": [0],
            "bands": [{"label": "positive", "ci_above": {"value": 0}}],
            "otherwise": "inconclusive",
        },
        {
            "fit@base": {
                "status": "complete",
                "regression_estimates": [WCR_ROW],
                "bootstrap": {"grid": {"x": DISCONNECTED}},
            }
        },
    )

    assert record.base["status"] == "not_evaluated"
    assert "disconnected_confidence_set" in record.base["reason"]
    assert "[-2.0, -1.0]" in record.base["reason"]
    assert "results/bootstrap.json#fit@base&term=x" in record.base["reason"]


def test_stat_only_finding_stays_evaluable_when_wcr_interval_is_disconnected():
    record = evaluate_finding(
        {
            "id": "sample-size",
            "claim": "sample is large enough",
            "criteria_source": {
                "stats": {"n": {"analysis": "fit", "stat": "n"}}
            },
            "reference_values": [],
            "bands": [{"label": "adequate", "stat_gte": {"stat": "n", "value": 10}}],
            "otherwise": "inconclusive",
        },
        {
            "fit@base": {
                "status": "complete",
                "regression_fit": {"n": 24},
                "regression_estimates": [WCR_ROW],
                "bootstrap": {"grid": {"x": DISCONNECTED}},
            }
        },
    )

    assert record.base["status"] != "not_evaluated"
    assert record.base["label"] == "adequate"


def test_ci_placeholder_reports_unavailable_scalar_interval():
    with pytest.raises(PlaceholderError, match="confidence_interval_unavailable") as exc:
        render_narrative(
            "Estimate {{ estimate:fit.x|ci }}",
            rows=lambda name: [WCR_ROW] if name == "regression_estimates" else [],
            allowed_estimates=frozenset({("fit@base", "x")}),
            evaluations={},
            parameters={},
            unit_for=lambda *_args: None,
        )
    address = "results/regression_estimates.parquet#analysis=fit&variant=base&base_term=x"
    assert address in str(exc.value)


def test_publication_estimate_figure_fails_closed_for_disconnected_set():
    with pytest.raises(ValueError, match="wild cluster bootstrap confidence set"):
        render_estimate_figure({
            "id": "estimate",
            "analysis": "fit",
            "rows": [{**WCR_ROW, "term": "x"}],
        })


def test_report_shows_available_components_or_evidence_pointer():
    payload = {
        "title": "WCR report",
        "statuses": {},
        "analyses": {
            "fit@base": {
                "status": "complete",
                "regression_estimates": [WCR_ROW],
                "bootstrap": {"grid": {"x": DISCONNECTED}},
            }
        },
    }

    rendered = render_report(payload)

    assert "tested confidence set components" in rendered
    assert "[-2.0,-1.0]" in rendered
    assert "[1.0,2.0]" in rendered


def test_scalar_only_publication_figure_fails_closed_for_wcr():
    with pytest.raises(FigureError, match="cannot be shown as one interval"):
        render_research_assets(
            figure_findings=("effect",),
            findings={
                "effect": {
                    "claim": "effect",
                    "variants": [{
                        "id": "base", "description": "Base", "evaluation_status": "evaluated",
                        "verdict": "inconclusive", "agrees": None, "unavailable_reason": None,
                    }],
                }
            },
            declarations={"effect": {"reference_values": [], "bands": []}},
            references=[{
                "owner_id": "effect",
                "result_key": "fit@base",
                "base_term": "x",
                "term": "x",
            }],
            analyses={"fit@base": {"effective_spec": {"outcome": "y"}}},
            parameters={},
            rows=lambda _table: [WCR_ROW],
            optional_rows=lambda _table: (),
            unit_for=lambda *_args: "units",
            escape_text=lambda value: value,
        )
