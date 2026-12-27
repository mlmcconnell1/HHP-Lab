"""Closed dispatch from planned analyses to row-preserving numerical APIs."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import Any

from hhplab.analysis.contracts import AnalysisExecutionResult, ResolvedSampleFrame
from hhplab.analysis.correlation import correlate_resolved_sample
from hhplab.analysis.inspection import describe_resolved_sample
from hhplab.analysis.lagged import lagged_associations_resolved_sample
from hhplab.analysis.regression import iv_regress_resolved_frame, regress_resolved_frame
from hhplab.schema.results import AnalysisStatus, canonical_bytes, validate_result_rows

SUPPORTED_METHODS = frozenset(
    {"regression", "descriptive", "correlation", "lagged_association"}
)


def execute_analysis(plan: Mapping[str, Any], sample: ResolvedSampleFrame) -> dict[str, Any]:
    """Execute one result key; a numerical failure cannot suppress other results.

    The caller owns lifecycle, samples, lineage, reports and persistence.
    Dispatch never filters rows or performs estimation itself.
    """
    identity = {
        "analysis": plan["analysis_id"],
        "variant": plan["variant_id"],
        "result_key": plan["result_key"],
        "sample_source": plan["sample_source"],
    }
    try:
        _check_sample(sample)
        spec = plan["effective_spec"]
        method = spec["method"]
        if method not in SUPPORTED_METHODS:
            raise ValueError(f"capability_unavailable: Phase 1 does not support {method!r}")
        if method == "regression":
            inference = spec.get("inference", {})
            estimator = spec.get("estimator", "ols")
            if estimator == "2sls":
                if inference.get("cluster_roster") is not None or inference.get("method") in {
                    "cr2", "cv3"
                }:
                    raise ValueError("cr2, cv3 and cluster_roster are supported only for OLS")
                if spec.get("weights") is not None:
                    raise ValueError(
                        "capability_unavailable: analytic weights are not supported for 2SLS"
                    )
                result, iv = iv_regress_resolved_frame(
                    sample,
                    outcome=spec["outcome"],
                    predictors=spec["predictors"],
                    endogenous=spec.get("endogenous", ()),
                    instruments=spec.get("instruments", ()),
                    controls=spec.get("controls", ()),
                    fixed_effects=spec.get("fixed_effects", ()),
                    inference_method=inference.get("method", "classical"),
                    cluster_by=inference.get("cluster_by"),
                    ci_level=spec.get("ci_level", 0.95),
                    reps=inference.get("reps", 999),
                    seed=inference.get("seed", 0),
                    weight_type=inference.get("weight_type") or "auto",
                    analysis=identity["analysis"],
                    variant=identity["variant"],
                    sample_group=plan["sample_source"],
                    base_term_by_effective_term={
                        term: plan["base_term_by_effective_term"][term]
                        for term in (*spec["predictors"], *spec.get("controls", ()))
                    },
                )
                result.execution.validate_sample(sample)
                payload = result.to_payload()
                payload["iv"] = iv
            elif estimator != "ols":
                raise ValueError(
                    f"capability_unavailable: unsupported regression estimator {estimator!r}"
                )
            else:
                bootstrap = {}
                if inference.get("method") == "wild_cluster_bootstrap":
                    bootstrap = {
                        "reps": inference["reps"],
                        "seed": inference["seed"],
                        "weight_type": inference.get("weight_type") or "auto",
                    }
                    if inference.get("cluster_roster") is not None:
                        bootstrap["cluster_roster"] = tuple(inference["cluster_roster"])
                result = regress_resolved_frame(
                    sample,
                    outcome=spec["outcome"],
                    predictors=spec["predictors"],
                    controls=spec.get("controls", ()),
                    fixed_effects=spec.get("fixed_effects", ()),
                    weights=spec.get("weights"),
                    inference_method=inference.get("method", "classical"),
                    cluster_by=inference.get("cluster_by"),
                    ci_level=spec.get("ci_level", 0.95),
                    analysis=identity["analysis"],
                    variant=identity["variant"],
                    sample_group=plan["sample_source"],
                    **bootstrap,
                    base_term_by_effective_term={
                        term: plan["base_term_by_effective_term"][term]
                        for term in (*spec["predictors"], *spec.get("controls", ()))
                    },
                )
                result.execution.validate_sample(sample)
                payload = result.to_payload()
                if bootstrap:
                    key = identity["result_key"]
                    evidence = payload["design_evidence"][key]["wild_cluster_bootstrap"]
                    payload["bootstrap"] = {
                        "method": "wild_cluster_bootstrap",
                        "ci_level": spec.get("ci_level", 0.95),
                        **evidence,
                    }
                    if "cluster_roster" in bootstrap:
                        roster = list(bootstrap["cluster_roster"])
                        payload["bootstrap"]["roster_size"] = len(roster)
                        payload["bootstrap"]["roster_sha256"] = hashlib.sha256(
                            canonical_bytes(roster)
                        ).hexdigest()
        else:
            if method == "lagged_association":
                table = lagged_associations_resolved_sample(
                    sample,
                    analysis_id=identity["analysis"],
                    variant_id=identity["variant"],
                    outcome=spec["outcome"],
                    predictors=spec["predictors"],
                    lag=spec.get("years", 1),
                )
                table_name = "lagged_associations"
            else:
                common = {
                    "analysis_id": identity["analysis"],
                    "variant_id": identity["variant"],
                    "columns": spec["columns"],
                    "weights": spec.get("weights"),
                }
            if method == "descriptive":
                table = describe_resolved_sample(
                    sample,
                    **common,
                    stats=spec["stats"],
                    by=spec.get("by", ()),
                )
                table_name = "descriptive_stats"
            elif method == "correlation":
                table = correlate_resolved_sample(
                    sample,
                    **common,
                    kind=spec.get("kind", "pearson"),
                    partial_controls=spec.get("partial_controls", ()),
                )
                table_name = "correlations"
            if "row_keys" not in table.attrs:
                raise ValueError("sample_contract_violation: analysis omitted consumed row keys")
            try:
                AnalysisExecutionResult(
                    AnalysisStatus.COMPLETE, tuple(table.attrs["row_keys"])
                ).validate_sample(sample)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"sample_contract_violation: {exc}") from exc
            rows = table.to_dict(orient="records")
            validate_result_rows(table_name, rows)
            payload = {"status": "complete", table_name: rows, "warnings": []}
        if spec.get("checks"):
            payload["research"] = [
                _research_check(sample, spec, request) for request in spec["checks"]
            ]
        _check_sample(sample)
        return {**identity, **payload}
    except Exception as exc:
        message = str(exc)
        code = getattr(exc, "code", None)
        if code is None:
            code = (
                "sample_contract_violation"
                if "sample_contract_violation" in message
                else (
                    "capability_unavailable"
                    if "capability_unavailable" in message
                    else "analysis_failed"
                )
            )
        return {**identity, "status": "failed", "error": {"code": code, "message": message}}


def _research_check(sample, spec, request):
    """Run aggregate evidence checks without replacing the primary analysis."""
    from hhplab.analysis import contrasts, experiments, sensitivity, study_designs

    engines = {
        "contrast": contrasts,
        "experiment": experiments,
        "sensitivity": sensitivity,
        "coding_bounds": study_designs,
        "sustained": study_designs,
        "threshold_scan": study_designs,
    }
    kind = request["kind"]
    result = engines[kind].run_check(sample, spec, request)
    canonical_bytes(result)
    return {"kind": kind, "result": result}


def _check_sample(sample: ResolvedSampleFrame) -> None:
    try:
        sample.validate_frame_identity()
    except (TypeError, ValueError) as exc:
        raise ValueError(f"sample_contract_violation: {exc}") from exc
