"""Resolved-sample exclusion checks for OLS regression specifications."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np
import pandas as pd

from hhplab.schema.results import canonical_json

from .contracts import AnalysisError, ResolvedSampleFrame
from .regression import regress_resolved_frame

_RANKINGS = {
    "absolute_exposure", "partial_leverage", "geography_leverage", "leave_geography_out"
}


def run_check(
    sample: ResolvedSampleFrame, spec: Mapping[str, Any], request: Mapping[str, Any]
) -> dict[str, Any]:
    """Refit frozen-membership exclusions and return JSON-safe scalar results.

    Ranking is computed once from the full resolved sample. Every omission is
    then refit on a row-key preserving subset of that sample.
    """
    if not isinstance(sample, ResolvedSampleFrame):
        raise AnalysisError("sensitivity check requires a ResolvedSampleFrame")
    if not isinstance(spec, Mapping) or not isinstance(request, Mapping):
        raise AnalysisError("sensitivity spec and request must be mappings")
    try:
        sample.validate_frame_identity()
    except (TypeError, ValueError) as exc:
        raise AnalysisError(f"sensitivity sample identity is invalid: {exc}") from exc
    if request.get("kind") != "sensitivity":
        raise AnalysisError("sensitivity request kind must be 'sensitivity'")
    term = request.get("term")
    terms = (*spec.get("predictors", ()), *spec.get("controls", ()))
    if not isinstance(term, str) or term not in terms:
        raise AnalysisError(
            "sensitivity term must name a predictor or control in the effective spec"
        )
    ranking = request.get("ranking")
    if ranking not in _RANKINGS:
        raise AnalysisError(
            "sensitivity ranking must be absolute_exposure, partial_leverage, "
            "geography_leverage or leave_geography_out"
        )
    counts = _counts(request.get("counts", ()), ranking)

    frame = sample.frame
    if term not in frame:
        raise AnalysisError(f"sensitivity term {term!r} is missing from the resolved sample")
    if ranking == "absolute_exposure":
        exposure = _finite_numeric(frame[term], term=term)
        scores = _partial_leverage_scores(frame, sample, spec, term)
        order = sorted(
            range(len(frame)),
            key=lambda i: (-abs(exposure[i]), _row_key_sort(sample.row_keys[i])),
        )
        groups = [
            (index, (index,), float(scores[index]), float(abs(exposure[index])))
            for index in order
        ]
    elif ranking == "partial_leverage":
        scores = _partial_leverage_scores(frame, sample, spec, term)
        order = sorted(
            range(len(frame)),
            key=lambda i: (-scores[i], _row_key_sort(sample.row_keys[i])),
        )
        groups = [(index, (index,), float(scores[index]), float(scores[index])) for index in order]
    else:
        scores = _partial_leverage_scores(frame, sample, spec, term)
        by_geo: dict[str, list[int]] = {}
        geo_values: dict[str, Any] = {}
        for index, value in enumerate(frame[sample.geo_key]):
            key = canonical_json(_json_scalar(value))
            by_geo.setdefault(key, []).append(index)
            geo_values[key] = value
        ordered_geographies = sorted(
            by_geo,
            key=lambda key: (-float(np.sum(scores[by_geo[key]])), key),
        )
        groups = [
            (geo_values[key], tuple(by_geo[key]), float(np.sum(scores[by_geo[key]])),
             float(np.sum(scores[by_geo[key]])))
            for key in ordered_geographies
        ]

    result = _fit_state(sample, spec, term)
    omissions: list[dict[str, Any]] = []
    if ranking == "leave_geography_out":
        total_score = float(sum(score for _label, _positions, score, _rank_score in groups))
        for index, (_label, positions, score, rank_score) in enumerate(groups):
            tied = index + 1 < len(groups) and rank_score == groups[index + 1][3]
            omissions.append(_omission_state(
                sample, spec, term, positions,
                influence_share=_share(score, total_score),
                tied_at_cutoff=tied,
            ))
    else:
        keep_positions = set(range(len(frame)))
        total_score = float(sum(score for _label, _positions, score, _rank_score in groups))
        for count in counts:
            if count > len(groups):
                omissions.append({
                    "omitted_count": count,
                    "status": "not_evaluated",
                    "reason": "requested_omission_exceeds_sample_size",
                })
                continue
            omitted = tuple(
                index for _label, position_group, _score, _rank_score in groups[:count]
                for index in position_group
            )
            keep_positions.difference_update(omitted)
            cumulative_score = float(
                sum(score for _label, _positions, score, _rank_score in groups[:count])
            )
            tied = count < len(groups) and groups[count - 1][3] == groups[count][3]
            omissions.append(_omission_state(
                sample, spec, term, omitted,
                retained_positions=keep_positions,
                influence_share=_share(cumulative_score, total_score),
                tied_at_cutoff=tied,
            ))

    return {
        "kind": "sensitivity",
        "term": term,
        "ranking": ranking,
        "baseline": result,
        "omissions": omissions,
    }


def _counts(value: Any, ranking: str) -> tuple[int, ...]:
    if ranking == "leave_geography_out":
        if value is not None and (
            not isinstance(value, Sequence) or isinstance(value, str | bytes) or len(value)
        ):
            raise AnalysisError("counts must be omitted for leave_geography_out")
        return ()
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
        raise AnalysisError("sensitivity counts must be an array of positive integers")
    counts: list[int] = []
    for count in value:
        if isinstance(count, bool) or not isinstance(count, int) or count < 1:
            raise AnalysisError("sensitivity counts must contain positive integers")
        if count in counts:
            raise AnalysisError("sensitivity counts must be unique")
        counts.append(count)
    return tuple(sorted(counts))


def _finite_numeric(series: pd.Series, *, term: str) -> np.ndarray:
    try:
        values = pd.to_numeric(series, errors="raise").to_numpy(dtype=float)
    except (TypeError, ValueError) as exc:
        raise AnalysisError(f"sensitivity term {term!r} must be numeric") from exc
    if not np.isfinite(values).all():
        raise AnalysisError(f"sensitivity term {term!r} must contain only finite values")
    return values


def _partial_leverage_scores(
    frame: pd.DataFrame, sample: ResolvedSampleFrame, spec: Mapping[str, Any], term: str
) -> np.ndarray:
    terms = (*spec.get("predictors", ()), *spec.get("controls", ()))
    nuisance_terms = [name for name in terms if name != term]
    fixed_effects = tuple(spec.get("fixed_effects", ()))
    weights_name = spec.get("weights")
    required = [*nuisance_terms, *fixed_effects]
    if weights_name is not None:
        required.append(weights_name)
    missing = [name for name in required if name not in frame]
    if missing:
        raise AnalysisError(f"sensitivity design column(s) are missing: {missing}")

    x = _finite_numeric(frame[term], term=term)
    nuisance = [np.ones(len(frame), dtype=float)]
    nuisance.extend(_finite_numeric(frame[name], term=name) for name in nuisance_terms)
    nuisance.extend(_categorical_dummies(frame[name]) for name in fixed_effects)
    design = np.column_stack(nuisance)
    if weights_name is None:
        root_weights = np.ones(len(frame), dtype=float)
    else:
        weights = _finite_numeric(frame[weights_name], term=weights_name)
        if np.any(weights <= 0):
            raise AnalysisError("sensitivity weights must be positive")
        scaled_weights = weights / float(np.max(weights))
        root_weights = np.sqrt(scaled_weights / float(np.mean(scaled_weights)))
    weighted_design = design * root_weights[:, None]
    weighted_x = x * root_weights
    residual = weighted_x - weighted_design @ np.linalg.lstsq(
        weighted_design, weighted_x, rcond=None
    )[0]
    scores = residual * residual
    if not np.isfinite(scores).all():
        raise AnalysisError("sensitivity partial-leverage scores are nonfinite")
    return scores


def _categorical_dummies(series: pd.Series) -> np.ndarray:
    if series.isna().any():
        raise AnalysisError("sensitivity fixed effects cannot contain missing values")
    values = series.astype("string")
    categories = sorted(values.unique().tolist())
    if not categories:
        return np.empty((len(series), 0), dtype=float)
    codes = pd.Categorical(values, categories=categories).codes
    matrix = np.zeros((len(series), max(0, len(categories) - 1)), dtype=float)
    for index in range(1, len(categories)):
        matrix[:, index - 1] = codes == index
    return matrix


def _fit_state(
    sample: ResolvedSampleFrame,
    spec: Mapping[str, Any],
    term: str,
    retained_positions: Sequence[int] | None = None,
) -> dict[str, Any]:
    positions = (
        tuple(range(len(sample.frame)))
        if retained_positions is None
        else tuple(retained_positions)
    )
    subset = _subset_sample(sample, positions)
    try:
        fitted = regress_resolved_frame(**_regression_kwargs(subset, spec))
    except (AnalysisError, ValueError, TypeError, np.linalg.LinAlgError) as exc:
        return {"status": "failed", "error": _safe_error(exc)}
    matches = [row for row in fitted.regression_estimates if row.get("term") == term]
    if len(matches) != 1:
        return {"status": "failed", "error": "target_term_unavailable"}
    row = matches[0]
    state = {
        "status": "complete",
        "n": len(subset.frame),
        "estimate": row.get("estimate"),
        "se": row.get("se"),
        "ci_lo": row.get("ci_lo"),
        "ci_hi": row.get("ci_hi"),
        "p": row.get("p"),
    }
    if row.get("inference_method") == "wild_cluster_bootstrap":
        result_key = f"{spec.get('analysis', 'sensitivity')}@{spec.get('variant', 'sensitivity')}"
        analysis_evidence = fitted.design_evidence.get(result_key, {})
        wcr = (
            analysis_evidence.get("wild_cluster_bootstrap", {})
            if isinstance(analysis_evidence, Mapping)
            else {}
        )
        grid = wcr.get("grid", {}) if isinstance(wcr, Mapping) else {}
        confidence_set = grid.get(term) if isinstance(grid, Mapping) else None
        if isinstance(confidence_set, Mapping):
            state["confidence_set"] = dict(confidence_set)
    return state


def _omission_state(
    sample: ResolvedSampleFrame,
    spec: Mapping[str, Any],
    term: str,
    positions: Sequence[int],
    *,
    retained_positions: Sequence[int] | None = None,
    influence_share: float,
    tied_at_cutoff: bool,
) -> dict[str, Any]:
    if retained_positions is None:
        omitted_set = set(positions)
        retained_positions = tuple(i for i in range(len(sample.frame)) if i not in omitted_set)
    state = _fit_state(sample, spec, term, retained_positions)
    omitted_keys = [sample.row_keys[index] for index in positions]
    return {
        "omitted_count": len(positions),
        "retained_n": len(retained_positions),
        "omitted_keys_digest": _digest_keys(omitted_keys),
        "influence_share": influence_share,
        "tied_at_cutoff": tied_at_cutoff,
        **state,
    }


def _regression_kwargs(sample: ResolvedSampleFrame, spec: Mapping[str, Any]) -> dict[str, Any]:
    inference = spec.get("inference", {})
    if not isinstance(inference, Mapping):
        raise AnalysisError("effective spec inference must be a mapping")
    kwargs = {
        "sample": sample,
        "analysis": str(spec.get("analysis", "sensitivity")),
        "variant": str(spec.get("variant", "sensitivity")),
        "outcome": spec.get("outcome"),
        "predictors": spec.get("predictors", ()),
        "controls": spec.get("controls", ()),
        "fixed_effects": spec.get("fixed_effects", ()),
        "weights": spec.get("weights"),
        "inference_method": inference.get("method", "classical"),
        "cluster_by": inference.get("cluster_by"),
        "ci_level": spec.get("ci_level", 0.95),
    }
    method = kwargs["inference_method"]
    if method == "wild_cluster_bootstrap":
        kwargs.update({
            "reps": inference.get("reps", 999),
            "seed": inference.get("seed", 0),
            "weight_type": inference.get("weight_type") or "auto",
            "cluster_roster": (
                tuple(inference["cluster_roster"])
                if inference.get("cluster_roster") is not None
                else None
            ),
        })
    return kwargs


def _subset_sample(sample: ResolvedSampleFrame, positions: Sequence[int]) -> ResolvedSampleFrame:
    selected = tuple(sorted(int(index) for index in positions))
    frame = sample.frame.iloc[list(selected)].copy()
    keys = tuple(sample.row_keys[index] for index in selected)
    return ResolvedSampleFrame(frame, keys, sample.geo_key, sample.time_key)


def _digest_keys(keys: Sequence[tuple[Any, Any]]) -> str:
    return hashlib.sha256(canonical_json(list(keys)).encode("utf-8")).hexdigest()


def _row_key_sort(key: tuple[Any, Any]) -> tuple[tuple[str, str], tuple[str, str]]:
    first, second = key
    return (
        (type(first).__name__, canonical_json(first)),
        (type(second).__name__, canonical_json(second)),
    )


def _json_scalar(value: Any) -> Any:
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    raise AnalysisError("sensitivity geography keys must be JSON scalar values")


def _safe_error(exc: BaseException) -> dict[str, str]:
    return {
        "code": "analysis_failed",
        "message": "The refit did not complete for this frozen-membership subset.",
        "type": type(exc).__name__,
    }


def _share(value: float, total: float) -> float:
    return float(value / total) if total > 0 else 0.0
