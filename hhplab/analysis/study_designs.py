"""Aggregate checks for prepared study rows, preserving the resolved sample."""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Mapping
from typing import Any

import numpy as np

from .contracts import AnalysisError, ResolvedSampleFrame
from .regression import regress_resolved_frame


def run_check(
    sample: ResolvedSampleFrame, spec: Mapping[str, Any], request: Mapping[str, Any]
) -> dict[str, Any]:
    """Evaluate one check using only columns already required by the analysis."""
    sample.validate_frame_identity()
    if request["kind"] == "threshold_scan":
        return _threshold_scan(sample, spec, request)
    if request["kind"] == "coding_bounds":
        return _coding_bounds(sample, spec.get("weights"), request)
    if request["kind"] == "sustained":
        return _sustained(sample, request)
    raise AnalysisError("unknown study design")


def _coding_bounds(sample, weights, request):
    lower, upper = (
        sample.frame[request[field]].to_numpy(dtype=float) for field in ("lower", "upper")
    )
    if not (np.isin(lower, [0, 1]) & np.isin(upper, [0, 1]) & (lower <= upper)).all():
        raise AnalysisError("coding bounds require ordered binary indicators")
    w = (
        np.ones(len(lower)) if weights in (None, "none")
        else sample.frame[weights].to_numpy(dtype=float)
    )
    if not len(w) or not np.isfinite(w).all() or (w <= 0).any():
        raise AnalysisError("coding bounds require positive finite weights")
    return {
        "n": len(w),
        "unresolved": int((lower != upper).sum()),
        "lower_share": float(np.average(lower, weights=w)),
        "upper_share": float(np.average(upper, weights=w)),
        "uncertainty": "coding_only",
    }


def _sustained(sample, request):
    """Match within start year with replacement on log(1 + baseline)."""
    frame = sample.frame
    baseline, early, total, outcome = (
        frame[request[key]].to_numpy(dtype=float)
        for key in ("baseline", "first_gain", "retained_gain", "outcome_change")
    )
    if not np.isfinite([baseline, early, total, outcome]).all() or (baseline < 0).any():
        raise AnalysisError("prepared sequences require finite values and nonnegative baselines")
    cutoff = request["share"] * baseline
    qualifies = np.greater if request["strict"] else np.greater_equal
    big = (baseline > 0) & qualifies(early, cutoff)
    retained = big & ((total >= early) if request["retain_all"] else qualifies(total, cutoff))
    limit = request["stable_limit"]
    if request.get("starting_inventory") is not None:
        initial = frame[request["starting_inventory"]].to_numpy(dtype=float)
        if not np.isfinite(initial).all() or (initial < 0).any():
            raise AnalysisError("starting inventory must be finite and nonnegative")
        middle = initial + early
        flat = (
            (initial > 0) & (middle > 0) & (np.abs(early) <= limit * initial)
            & (np.abs(total - early) <= limit * middle)
        )
    else:
        flat = (np.abs(early) <= limit) & (np.abs(total - early) <= limit)
    stable = (baseline > 0) & ~big & flat
    years = frame[sample.time_key].to_numpy()
    ids = frame[sample.geo_key].to_numpy()
    pairs = []
    for index in np.flatnonzero(retained):
        controls = np.flatnonzero(stable & (years == years[index]))
        ratio = (1 + baseline[controls]) / (1 + baseline[index])
        candidates = [
            (abs(math.log(r)), ids[j], j) for j, r in zip(controls, ratio, strict=True)
            if 0.5 <= r <= 2
        ]
        if candidates:
            pairs.append((index, min(candidates)[2]))
    reuse = Counter(j for _, j in pairs)
    delta = [outcome[i] - outcome[j] for i, j in pairs]
    return {
        "n": len(frame), "retained": int(retained.sum()), "stable": int(stable.sum()),
        "reversed_or_reduced": int((big & ~retained).sum()),
        "matched": len(pairs), "unmatched": int(retained.sum()) - len(pairs),
        "distinct_controls": len(reuse), "maximum_reuse": max(reuse.values(), default=0),
        "mean_paired_difference": float(np.mean(delta)) if delta else None,
        "median_paired_difference": float(np.median(delta)) if delta else None,
        "mean_baseline_difference": (
            float(np.mean([baseline[i] - baseline[j] for i, j in pairs])) if pairs else None
        ),
    }


def _threshold_scan(sample, spec, request):
    """Screen continuous slope changes with Bonferroni correction across all candidates."""
    term = request["term"]
    inference = spec["inference"]
    if inference["method"] != "clustered":
        raise AnalysisError("threshold_scan requires clustered OLS")
    frame = sample.frame
    hinge = "__threshold_hinge"
    if hinge in frame:
        raise AnalysisError("reserved threshold column already exists")
    records = []
    for threshold in request["thresholds"]:
        high = frame[term] > threshold
        counts = [int(frame.loc[mask, sample.geo_key].nunique()) for mask in (~high, high)]
        row = {"threshold": threshold, "geographies": counts}
        records.append(row)
        if min(counts) < request["min_geographies"]:
            row["status"] = "insufficient_support"
            continue
        augmented = frame.assign(**{hinge: (frame[term] - threshold).clip(lower=0)})
        try:
            fit = regress_resolved_frame(
                ResolvedSampleFrame(augmented, sample.row_keys, sample.geo_key, sample.time_key),
                analysis=spec["id"], outcome=spec["outcome"],
                predictors=[*spec["predictors"], hinge],
                controls=spec.get("controls", ()), fixed_effects=spec.get("fixed_effects", ()),
                weights=spec.get("weights"), inference_method="clustered",
                cluster_by=inference["cluster_by"],
            )
        except AnalysisError:
            row["status"] = "fit_failed"
            continue
        slope = next(item for item in fit.regression_estimates if item["term"] == hinge)
        p = slope["p"]
        row.update(
            status="evaluated" if p is not None else "undefined_test",
            slope_change=slope["estimate"], p=p,
            adjusted_p=min(1.0, p * len(request["thresholds"])) if p is not None else None,
        )
    return {"exploratory": True, "adjustment": "bonferroni", "candidates": records}
