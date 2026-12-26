"""Seeded fixed-design residual multiplier experiments for resolved OLS samples."""

from __future__ import annotations

import hashlib
import math
from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np
import pandas as pd
from scipy.stats import t

from .contracts import AnalysisError, ResolvedSampleFrame
from .model import build_absorbed_design


def run_check(
    sample: ResolvedSampleFrame,
    spec: Mapping[str, Any],
    request: Mapping[str, Any],
) -> dict[str, Any]:
    """Run a seeded cluster multiplier coverage and power experiment.

    The design is fixed. The outcome is generated from the fitted control-only
    mean plus the requested target slope, multiplied control-only OLS residuals,
    and optional independent row-level Gaussian measurement error. Coverage
    and rejection use the ordinary CR1 cluster standard error with a t critical
    value on ``clusters - 1`` degrees of freedom.
    """
    if not isinstance(sample, ResolvedSampleFrame):
        raise AnalysisError("experiment requires a ResolvedSampleFrame")
    sample.validate_frame_identity()
    if not isinstance(spec, Mapping) or not isinstance(request, Mapping):
        raise AnalysisError("experiment spec and request must be mappings")
    if request.get("kind") != "experiment":
        raise AnalysisError("experiment request kind must be 'experiment'")
    term = request.get("term")
    if not isinstance(term, str) or not term:
        raise AnalysisError("experiment term must be a nonempty string")
    law = request.get("law")
    if law not in {"sign", "normal"}:
        raise AnalysisError("experiment law must be 'sign' or 'normal'")
    seed = request.get("seed")
    draws = request.get("draws")
    if isinstance(seed, bool) or not isinstance(seed, int) or seed < 0:
        raise AnalysisError("experiment seed must be a nonnegative integer")
    if isinstance(draws, bool) or not isinstance(draws, int) or draws < 1:
        raise AnalysisError("experiment draws must be a positive integer")
    alternatives = request.get("alternatives")
    if (
        not isinstance(alternatives, Sequence)
        or isinstance(alternatives, (str, bytes))
        or not alternatives
    ):
        raise AnalysisError("experiment alternatives must be a nonempty numeric sequence")
    try:
        alternative_values = tuple(float(value) for value in alternatives)
    except (TypeError, ValueError) as exc:
        raise AnalysisError("experiment alternatives must contain finite numbers") from exc
    if not all(math.isfinite(value) for value in alternative_values):
        raise AnalysisError("experiment alternatives must contain finite numbers")
    measurement_error_sd = request.get("measurement_error_sd", 0.0)
    if (
        isinstance(measurement_error_sd, bool)
        or not isinstance(measurement_error_sd, (int, float))
        or not math.isfinite(float(measurement_error_sd))
        or measurement_error_sd < 0
    ):
        raise AnalysisError("measurement_error_sd must be finite and nonnegative")
    measurement_error_sd = float(measurement_error_sd)
    ci_level = spec.get("ci_level", 0.95)
    if (
        isinstance(ci_level, bool)
        or not isinstance(ci_level, (int, float))
        or not math.isfinite(float(ci_level))
        or not 0 < float(ci_level) < 1
    ):
        raise AnalysisError("experiment spec ci_level must be strictly between zero and one")
    ci_level = float(ci_level)

    outcome = spec.get("outcome")
    predictors = tuple(spec.get("predictors", ()))
    controls = tuple(spec.get("controls", ()))
    fixed_effects = tuple(spec.get("fixed_effects", ()))
    inference = spec.get("inference", {})
    if not isinstance(inference, Mapping):
        raise AnalysisError("experiment spec inference must be a mapping")
    cluster_by = inference.get("cluster_by")
    inference_method = inference.get("method", "clustered")
    if inference_method not in {"clustered", "wild_cluster_bootstrap"}:
        raise AnalysisError(
            "experiment supports clustered CR1 or wild-cluster regression scope only"
        )
    if spec.get("weights") is not None:
        raise AnalysisError("experiment currently supports unweighted OLS designs only")
    if not isinstance(outcome, str) or not outcome:
        raise AnalysisError("experiment spec requires an outcome column")
    model_columns = (*predictors, *controls, *fixed_effects)
    if any(not isinstance(name, str) or not name for name in model_columns):
        raise AnalysisError("experiment model columns must be nonempty strings")
    if len(set(predictors + controls)) != len(predictors + controls):
        raise AnalysisError("experiment predictors and controls must be unique and disjoint")
    model_terms = (*predictors, *controls)
    if term not in model_terms:
        raise AnalysisError("experiment term must be a fitted predictor or control")
    if not isinstance(cluster_by, str) or not cluster_by:
        raise AnalysisError("experiment inference requires a cluster_by column")
    required = [outcome, *model_terms, *fixed_effects, cluster_by]
    missing = [column for column in required if column not in sample.frame]
    if missing:
        raise AnalysisError(f"experiment sample is missing required column(s): {missing}")
    if sample.frame[cluster_by].isna().any():
        raise AnalysisError("experiment cluster column contains missing values")

    frame = sample.frame
    cluster_codes, cluster_labels = pd.factorize(frame[cluster_by], sort=False)
    cluster_count = len(cluster_labels)
    if cluster_count < 2:
        raise AnalysisError("experiment requires at least two active clusters")
    cluster_roster = request.get("cluster_roster")
    if cluster_roster is None:
        roster_indices = np.arange(cluster_count)
        roster_count = cluster_count
    else:
        if (
            not isinstance(cluster_roster, Sequence)
            or isinstance(cluster_roster, (str, bytes))
            or any(
                not isinstance(label, str) or len(label) != 64
                or any(character not in "0123456789abcdef" for character in label)
                for label in cluster_roster
            )
            or len(set(cluster_roster)) != len(cluster_roster)
        ):
            raise AnalysisError(
                "experiment cluster_roster must contain unique lowercase SHA-256 digests"
            )
        cluster_roster = tuple(cluster_roster)
        if any(not isinstance(label, str) for label in cluster_labels):
            raise AnalysisError("experiment cluster_roster requires string active cluster IDs")
        active_digests = tuple(
            hashlib.sha256(label.encode("utf-8")).hexdigest() for label in cluster_labels
        )
        if not set(active_digests).issubset(cluster_roster):
            raise AnalysisError("experiment cluster_roster must cover all active cluster IDs")
        roster_indices = np.array([cluster_roster.index(digest) for digest in active_digests])
        roster_count = len(cluster_roster)
    target = pd.to_numeric(frame[term], errors="coerce").to_numpy(float)
    y = pd.to_numeric(frame[outcome], errors="coerce").to_numpy(float)
    if not np.isfinite(target).all() or not np.isfinite(y).all():
        raise AnalysisError("experiment outcome and fitted terms must be finite numeric columns")

    control_names = tuple(name for name in model_terms if name != term)
    control_values = frame.loc[:, list(control_names)].apply(pd.to_numeric, errors="coerce")
    if not np.isfinite(control_values.to_numpy(float)).all():
        raise AnalysisError("experiment control terms must be finite numeric columns")
    x_parts = [np.ones((len(frame), 1), dtype=float)]
    if control_names:
        x_parts.append(control_values.to_numpy(float))
    for fixed_effect in fixed_effects:
        if frame[fixed_effect].isna().any():
            raise AnalysisError(
                f"experiment fixed-effect column {fixed_effect!r} contains missing values"
            )
        dummies = pd.get_dummies(
            frame[fixed_effect].astype("string"), prefix=fixed_effect,
            drop_first=True, dtype=float,
        )
        if len(dummies.columns):
            x_parts.append(dummies.to_numpy(float))
    control_x = np.column_stack(x_parts)
    full_x = np.column_stack((control_x, target))
    if np.linalg.matrix_rank(full_x) < full_x.shape[1]:
        raise AnalysisError("experiment full OLS design is rank deficient")
    control_beta, *_ = np.linalg.lstsq(control_x, y, rcond=None)
    fitted_control = control_x @ control_beta
    control_residual = y - fitted_control
    term_index = full_x.shape[1] - 1
    if np.linalg.norm(full_x[:, term_index]) <= 0:
        raise AnalysisError("experiment target term has no identifying variation")

    # Reuse the regression design's CR1 degrees-of-freedom convention, including
    # absorbed fixed effects nested within the cluster column.
    model_design = build_absorbed_design(
        frame, outcome=outcome, terms=model_terms,
        fixed_effects=fixed_effects, cluster_by=cluster_by,
    )
    dof = model_design.k_dof
    if len(frame) <= dof:
        raise AnalysisError("experiment design has no residual degrees of freedom")
    correction = (cluster_count / (cluster_count - 1)) * ((len(frame) - 1) / (len(frame) - dof))
    critical = float(t.ppf(1.0 - (1.0 - ci_level) / 2.0, cluster_count - 1))
    inverse = np.linalg.pinv(full_x)
    coefficient_influence = inverse[term_index]
    cluster_masks = [cluster_codes == cluster for cluster in range(cluster_count)]

    # Chunking bounds temporary row-level outcome and measurement-error arrays.
    chunk_size = max(1, min(128, 65536 // max(1, len(frame))))
    rng = np.random.default_rng(seed)
    counts = {
        value: {"covered": 0, "rejected_zero": 0, "correct_tail": 0, "valid": 0}
        for value in alternative_values
    }
    for start in range(0, draws, chunk_size):
        size = min(chunk_size, draws - start)
        if law == "sign":
            multipliers = rng.choice(np.array([-1.0, 1.0]), size=(size, roster_count))
        else:
            multipliers = rng.standard_normal((size, roster_count))
        multipliers = multipliers[:, roster_indices]
        residual_draws = control_residual[None, :] * multipliers[:, cluster_codes]
        if measurement_error_sd:
            endpoint_error = rng.normal(0.0, measurement_error_sd, size=(size, len(frame)))
        else:
            endpoint_error = None
        for alternative in alternative_values:
            simulated = fitted_control[None, :] + alternative * target[None, :] + residual_draws
            if endpoint_error is not None:
                simulated = simulated + endpoint_error
            estimates = simulated @ inverse[term_index]
            residuals = simulated - estimates[:, None] * full_x[:, term_index][None, :]
            # Remove all fitted control and fixed-effect contributions.
            residuals -= (simulated @ inverse.T)[:, :term_index] @ full_x[:, :term_index].T
            scores = np.column_stack(
                [residuals[:, mask] @ coefficient_influence[mask] for mask in cluster_masks]
            )
            standard_errors = np.sqrt(correction * np.einsum("ij,ij->i", scores, scores))
            valid = np.isfinite(estimates) & np.isfinite(standard_errors) & (standard_errors > 0)
            if not valid.all():
                raise AnalysisError(
                    "experiment produced degenerate simulated cluster standard errors"
                )
            covered = np.abs(estimates - alternative) <= critical * standard_errors
            rejected_zero = np.abs(estimates / standard_errors) > critical
            counts[alternative]["covered"] += int(np.count_nonzero(covered))
            counts[alternative]["rejected_zero"] += int(np.count_nonzero(rejected_zero))
            counts[alternative]["correct_tail"] += int(
                np.count_nonzero(rejected_zero & (np.sign(estimates) == np.sign(alternative)))
            )
            counts[alternative]["valid"] += size

    results = []
    for alternative in alternative_values:
        result_counts = counts[alternative]
        denominator = result_counts["valid"]
        results.append({
            "alternative": alternative,
            "coverage": result_counts["covered"] / denominator,
            "rejection_rate_zero": result_counts["rejected_zero"] / denominator,
            "directional_detection": (
                result_counts["correct_tail"] / denominator if alternative else None
            ),
            "draws": denominator,
        })
    return {
        "kind": "experiment",
        "term": term,
        "law": law,
        "seed": seed,
        "draws": draws,
        "cluster_count": cluster_count,
        "ci_level": ci_level,
        "critical_value": critical,
        "inference": "cluster_cr1_t",
        "measurement_error": {
            "sd": measurement_error_sd,
            "semantics": (
                "independent N(0, sd^2) error added to each simulated outcome row; "
                "it is separate from the cluster-multiplied control-only residual"
            ),
        },
        "assumptions": [
            "fixed observed design and active cluster membership",
            "control-only fitted mean with target term omitted",
            "control-only residuals multiplied by one seeded draw per cluster",
            "CR1 intervals use the specified level and a t reference with clusters minus one df",
            "directional detection also requires the sign of the injected effect",
            "zero test rejects when absolute t exceeds the CR1 critical value",
        ],
        "results": results,
    }
