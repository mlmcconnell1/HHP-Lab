"""Resolved-sample regression contrast checks."""

from __future__ import annotations

import math
from collections.abc import Mapping
from numbers import Real
from typing import Any

import numpy as np
import pandas as pd

from .contracts import AnalysisError, ResolvedSampleFrame
from .regression import regress_resolved_frame


def run_check(
    sample: ResolvedSampleFrame,
    spec: Mapping[str, Any],
    request: Mapping[str, Any],
) -> dict[str, Any]:
    """Run one linear contrast by exactly reparameterizing the fitted OLS design."""
    if not isinstance(sample, ResolvedSampleFrame):
        raise AnalysisError("contrast check requires a ResolvedSampleFrame")
    if not isinstance(spec, Mapping):
        raise AnalysisError("contrast effective_spec must be a mapping")
    if not isinstance(request, Mapping) or request.get("kind") != "contrast":
        raise AnalysisError("contrast request must have kind='contrast'")

    predictors = tuple(spec.get("predictors", ()))
    controls = tuple(spec.get("controls", ()))
    terms = (*predictors, *controls)
    if not terms or len(set(terms)) != len(terms):
        raise AnalysisError("contrast spec requires unique fitted predictors and controls")
    raw_coefficients = request.get("coefficients")
    if not isinstance(raw_coefficients, Mapping) or not raw_coefficients:
        raise AnalysisError("contrast coefficients must be a non-empty mapping")
    unknown = [term for term in raw_coefficients if term not in terms]
    if unknown:
        raise AnalysisError(f"contrast references terms outside the fitted design: {unknown}")

    coefficients = np.zeros(len(terms), dtype=float)
    coefficient_map: dict[str, float] = {}
    term_positions = {term: position for position, term in enumerate(terms)}
    for term, value in raw_coefficients.items():
        if not isinstance(term, str) or isinstance(value, bool) or not isinstance(value, Real):
            raise AnalysisError("contrast coefficients must map term names to finite numbers")
        numeric = float(value)
        if not math.isfinite(numeric):
            raise AnalysisError("contrast coefficients must be finite")
        coefficients[term_positions[term]] = numeric
        coefficient_map[term] = numeric
    if not np.any(coefficients):
        raise AnalysisError("contrast coefficients must define a nonzero contrast")

    scale = float(np.max(np.abs(coefficients)))
    normalized = coefficients / scale
    squared_norm = float(normalized @ normalized)
    direction = normalized / squared_norm
    _, _, right = np.linalg.svd(normalized.reshape(1, -1), full_matrices=True)
    complement = right[1:, :].T
    transform = np.column_stack((direction, complement))

    try:
        sample.validate_frame_identity()
        values = (
            sample.frame.loc[:, list(terms)]
            .apply(pd.to_numeric, errors="coerce")
            .to_numpy(dtype=float)
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise AnalysisError(f"contrast sample is missing valid fitted terms: {exc}") from exc
    if not np.isfinite(values).all():
        raise AnalysisError("contrast sample contains missing or nonfinite fitted terms")

    occupied = set(sample.frame.columns)
    transformed_names = []
    candidate = "__contrast"
    suffix = 0
    while len(transformed_names) < len(terms):
        name = candidate if suffix == 0 else f"{candidate}_{suffix}"
        if name not in occupied:
            transformed_names.append(name)
            occupied.add(name)
        suffix += 1
    transformed_frame = sample.frame.copy()
    transformed_values = values @ transform
    for position, name in enumerate(transformed_names):
        transformed_frame[name] = transformed_values[:, position]
    transformed_sample = ResolvedSampleFrame(
        transformed_frame,
        sample.row_keys,
        sample.geo_key,
        sample.time_key,
    )

    inference = spec.get("inference", {})
    if not isinstance(inference, Mapping):
        raise AnalysisError("contrast inference specification must be a mapping")
    method = inference.get("method", "classical")
    bootstrap: dict[str, Any] = {}
    if method == "wild_cluster_bootstrap":
        bootstrap = {
            "reps": inference.get("reps", 999),
            "seed": inference.get("seed", 0),
            "weight_type": inference.get("weight_type") or "auto",
        }
        if inference.get("cluster_roster") is not None:
            bootstrap["cluster_roster"] = tuple(inference["cluster_roster"])
    result = regress_resolved_frame(
        transformed_sample,
        analysis="contrast-check",
        outcome=spec["outcome"],
        predictors=(transformed_names[0],),
        controls=tuple(transformed_names[1:]),
        fixed_effects=spec.get("fixed_effects", ()),
        weights=spec.get("weights"),
        inference_method=method,
        cluster_by=inference.get("cluster_by"),
        ci_level=spec.get("ci_level", 0.95),
        base_term_by_effective_term={name: name for name in transformed_names},
        **bootstrap,
    )
    row = next(
        estimate
        for estimate in result.regression_estimates
        if estimate["term"] == transformed_names[0]
    )
    components: list[list[float | None]]
    grid_status: str | None = None
    grid_reason: str | None = None
    if method == "wild_cluster_bootstrap":
        key = "contrast-check@base"
        grid = result.design_evidence[key]["wild_cluster_bootstrap"]["grid"][transformed_names[0]]
        grid_status = str(grid.get("status", "unavailable"))
        grid_reason = grid.get("reason")
        components = [
            [None if endpoint is None else float(endpoint) for endpoint in pair]
            for pair in grid.get("components", [])
        ]
    elif row["ci_lo"] is not None and row["ci_hi"] is not None:
        components = [[float(row["ci_lo"]), float(row["ci_hi"])]]
    else:
        components = []
    status = "complete" if components else "unavailable"
    estimate = float(row["estimate"]) * scale
    standard_error = float(row["se"]) * scale
    scaled_components = [
        [None if endpoint is None else endpoint * scale for endpoint in pair] for pair in components
    ]
    if (
        not math.isfinite(estimate)
        or not math.isfinite(standard_error)
        or any(
            endpoint is not None and not math.isfinite(endpoint)
            for pair in scaled_components
            for endpoint in pair
        )
    ):
        raise AnalysisError("contrast reparameterization produced nonfinite results")
    return {
        "kind": "contrast",
        "status": status,
        "coefficients": coefficient_map,
        "estimate": estimate,
        "se": standard_error,
        "df": float(row["df"]),
        "p": row["p"],
        "p_status": row["p_status"],
        "p_reason": row["p_reason"],
        "ci_level": float(row["ci_level"]),
        "ci_method": row["ci_method"],
        "inference_method": method,
        "intervals": [
            {"lower": interval[0], "upper": interval[1]} for interval in scaled_components
        ],
        "interval_status": grid_status or ("bounded" if components else "unavailable"),
        "reason": grid_reason,
    }
