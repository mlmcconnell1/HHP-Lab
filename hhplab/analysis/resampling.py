"""Clustered and resampling-based inference methods."""

from __future__ import annotations

import hashlib
import math
import warnings
from dataclasses import dataclass

import numpy as np
import pandas as pd

from .contracts import AnalysisError, _RegressionFit
from .estimation import (
    _fit_2sls,
    _fit_ols,
    _restricted_iv_fitted_and_residuals,
    _restricted_ols_fitted_and_residuals,
)
from .model import AbsorbedDesign
from .stats import _cr1_covariance


@dataclass(frozen=True)
class _WildClusterIntervalResult:
    """Seeded WCR p-values and inversion evidence by term."""

    p_values: dict[str, float | None]
    intervals: dict[str, tuple[float | None, float | None]]
    grid: dict[str, dict[str, object]]
    weight_type: str


def _wild_cluster_draws(
    *, cluster_count: int, reps: int, seed: int, weight_type: str
) -> tuple[str, np.ndarray]:
    """Draw one shared set of multipliers for all nulls in a test inversion."""
    if weight_type == "auto":
        weight_type = "webb" if cluster_count < 12 else "rademacher"
    if weight_type == "webb":
        support = np.array(
            [-math.sqrt(1.5), -1.0, -math.sqrt(0.5), math.sqrt(0.5), 1.0, math.sqrt(1.5)]
        )
    elif weight_type == "rademacher":
        support = np.array([-1.0, 1.0])
    else:
        raise AnalysisError("WCR weight_type must be auto, rademacher, or webb")
    return weight_type, np.random.default_rng(seed).choice(support, size=(reps, cluster_count))


def _affine_wcr_components(
    b0: np.ndarray, b1: np.ndarray, s0: np.ndarray, s1: np.ndarray,
    *, correction: float, alpha: float,
) -> list[tuple[float | None, float | None]]:
    """Return every accepted component for affine bootstrap numerators/scores.

    ``q`` is the proposed null's distance from the OLS estimate in observed-SE
    units. Each draw accepts when ``(b0 + q*b1)^2 >= q^2 * correction *
    ||s0 + q*s1||^2``. The plus-one p-value rule is applied at every open
    interval and at roots, where bootstrap ties count as exceedances.
    """
    draw_count = len(b0)
    if draw_count == 0 or s0.shape != s1.shape or len(s0) != draw_count:
        raise ValueError("Invalid affine bootstrap arrays")
    polynomials = np.empty((draw_count, 5), dtype=float)
    for row in range(draw_count):
        polynomials[row] = (
            b0[row] ** 2,
            2.0 * b0[row] * b1[row],
            b1[row] ** 2 - correction * float(s0[row] @ s0[row]),
            -2.0 * correction * float(s0[row] @ s1[row]),
            -correction * float(s1[row] @ s1[row]),
        )
    if not np.isfinite(polynomials).all():
        raise ValueError("Nonfinite affine bootstrap polynomial")
    # For the plus-one test, accept exactly when (count + 1) / (B + 1)
    # exceeds alpha. Avoid an off-by-one from 1 - 0.8 rounding downward.
    threshold = math.floor(round(alpha * (draw_count + 1), 12))
    events: list[tuple[float, int, int]] = []
    tail_count = 0
    for coefficients in polynomials:
        scale = float(np.max(np.abs(coefficients)))
        if scale == 0 or not math.isfinite(scale):
            raise ValueError("Degenerate affine bootstrap polynomial")
        normalized = coefficients / scale
        degree = 4
        while degree >= 0 and abs(normalized[degree]) <= 1e-14:
            degree -= 1
        if degree < 0:
            raise ValueError("Degenerate affine bootstrap polynomial")
        leading_sign = math.copysign(1.0, normalized[degree])
        left_sign = leading_sign * (-1.0 if degree % 2 else 1.0)
        tail_count += int(left_sign > 0)
        if degree == 0:
            continue
        roots = np.roots(normalized[: degree + 1][::-1])
        real_roots = []
        for root in roots:
            root_scale = max(abs(float(root.real)), np.finfo(float).tiny)
            if abs(float(root.imag)) > 1e-8 * root_scale:
                if abs(float(root.imag)) <= 1e-5 * root_scale:
                    raise ValueError("Unresolved near-real affine bootstrap root")
                continue
            real_roots.append(float(root.real))
        real_roots.sort()
        grouped: list[list[float]] = []
        for root in real_roots:
            if grouped and math.isclose(root, grouped[-1][-1], rel_tol=1e-8):
                grouped[-1].append(root)
            else:
                grouped.append([root])
        distinct = [float(np.mean(group)) for group in grouped]
        boundaries = [-np.inf, *distinct, np.inf]

        signs = []
        for left, right in zip(boundaries[:-1], boundaries[1:], strict=True):
            if np.isneginf(left):
                probe = right - max(1.0, abs(right) + 1.0)
            elif np.isposinf(right):
                probe = left + max(1.0, abs(left) + 1.0)
            else:
                probe = left + (right - left) / 2.0
            signs.append(np.polynomial.polynomial.polyval(probe, normalized) > 0)
        for root_index, point in enumerate(distinct):
            value = np.polynomial.polynomial.polyval(point, normalized)
            error_scale = sum(abs(normalized[i]) * abs(point) ** i for i in range(degree + 1))
            if abs(value) > 1e-7 * max(error_scale, np.finfo(float).tiny):
                raise ValueError("Unresolved affine bootstrap root")
            before = signs[root_index]
            after = signs[root_index + 1]
            tie_extra = int(not before)
            events.append((point, int(after) - int(before), tie_extra))
    if not events:
        return [(None, None)] if tail_count >= threshold else []
    events.sort(key=lambda item: item[0])
    grouped_events: list[tuple[float, int, int]] = []
    for point, change, tie_extra in events:
        if grouped_events and math.isclose(point, grouped_events[-1][0], rel_tol=1e-8):
            old_point, old_change, old_ties = grouped_events[-1]
            grouped_events[-1] = (old_point, old_change + change, old_ties + tie_extra)
        else:
            grouped_events.append((point, change, tie_extra))

    components: list[tuple[float | None, float | None]] = []
    active = tail_count >= threshold
    start: float | None = None
    count = tail_count
    for point, change, tie_extra in grouped_events:
        at_root = count + tie_extra >= threshold
        after = count + change >= threshold
        if not active and (at_root or after):
            start = point
        if active and not after:
            components.append((start, point))
            start = None
        if not active and at_root and not after:
            components.append((point, point))
            start = None
        active = after
        count += change
    if active:
        components.append((start, None))
    return components


def replay_wcr_intervals(
    *,
    outcome: np.ndarray,
    nuisance: np.ndarray,
    predictor: np.ndarray,
    clusters: np.ndarray,
    roster: list[str],
    draws: int,
    seed: int,
) -> tuple[float, list[tuple[float, float]]]:
    """Replay a 95% restricted wild cluster bootstrap confidence set.

    ``roster`` is the sorted, complete cluster draw roster. Extra roster entries
    are allowed and retain their positions in the deterministic Rademacher draw
    matrix; rows in the active sample select their columns by cluster ID.
    ``nuisance`` must already include every intended control and fixed-effect
    column. Confidence set components are returned separately in outcome units.
    """
    y = np.asarray(outcome, dtype=float)
    n_matrix = np.asarray(nuisance, dtype=float)
    x_slope = np.asarray(predictor, dtype=float)
    cluster_ids = np.asarray(clusters)
    if y.ndim != 1 or x_slope.ndim != 1 or cluster_ids.ndim != 1:
        raise ValueError("WCR outcome, predictor, and clusters must be one-dimensional")
    if n_matrix.ndim != 2 or n_matrix.shape[0] != len(y):
        raise ValueError("WCR nuisance must be a two-dimensional matrix matching outcome")
    if len(y) != len(x_slope) or len(y) != len(cluster_ids) or len(y) == 0:
        raise ValueError("WCR input vectors must have the same positive length")
    if not all(np.isfinite(values).all() for values in (y, n_matrix, x_slope)):
        raise ValueError("WCR design and outcome values must be finite")
    if any(not isinstance(label, str) for label in cluster_ids.tolist()):
        raise ValueError("WCR cluster identifiers must be strings")
    if not isinstance(roster, list) or any(not isinstance(label, str) for label in roster):
        raise ValueError("WCR roster must be a list of cluster identifier strings")
    if roster != sorted(roster) or len(set(roster)) != len(roster):
        raise ValueError("WCR roster must be sorted and contain unique cluster IDs")
    if isinstance(draws, bool) or not isinstance(draws, int) or draws < 1:
        raise ValueError("WCR draws must be a positive integer")
    if isinstance(seed, bool) or not isinstance(seed, int) or seed < 0:
        raise ValueError("WCR seed must be a nonnegative integer")

    active = sorted(set(cluster_ids.tolist()))
    if len(active) < 2:
        raise ValueError("WCR requires at least two active clusters")
    missing = set(active) - set(roster)
    if missing:
        raise ValueError("WCR roster must include every active cluster ID")
    if n_matrix.shape[1] + 1 >= len(y):
        raise ValueError("WCR design must have positive residual degrees of freedom")

    design = np.column_stack((n_matrix, x_slope))
    q, r = np.linalg.qr(design, mode="reduced")
    if np.linalg.matrix_rank(r) != design.shape[1]:
        raise ValueError("WCR design must have full column rank")
    scale = float(r[-1, -1])
    if abs(scale) <= np.finfo(float).eps * max(1.0, np.linalg.norm(x_slope)):
        raise ValueError("WCR predictor is not identified after nuisance controls")
    coefficient_influence = q[:, -1] / scale
    beta = float(coefficient_influence @ y)
    residual = y - q @ (q.T @ y)
    cluster_count = len(active)
    correction = (len(y) - 1) / (len(y) - design.shape[1])
    correction *= cluster_count / (cluster_count - 1)
    codes = {label: index for index, label in enumerate(active)}
    row_codes = np.fromiter((codes[label] for label in cluster_ids), dtype=int, count=len(y))
    observed_scores = np.bincount(
        row_codes, weights=residual * coefficient_influence, minlength=cluster_count
    )
    observed_se = math.sqrt(correction * float(observed_scores @ observed_scores))
    if not math.isfinite(observed_se) or observed_se <= 0:
        raise ValueError("WCR observed cluster standard error is undefined")

    rng = np.random.default_rng(seed)
    roster_positions = {label: index for index, label in enumerate(roster)}
    columns = [roster_positions[label] for label in active]
    b0 = np.empty(draws, dtype=float)
    b1 = np.empty(draws, dtype=float)
    s0 = np.empty((draws, cluster_count), dtype=float)
    s1 = np.empty((draws, cluster_count), dtype=float)
    masks = [row_codes == cluster for cluster in range(cluster_count)]
    # Moving the null by one observed SE changes the restricted residual
    # by minus that SE times the predictor residualized on all controls.
    null_shift = -observed_se * scale * q[:, -1]
    for start in range(0, draws, 128):
        stop = min(draws, start + 128)
        chunk_signs = rng.choice([-1.0, 1.0], size=(stop - start, len(roster)))[:, columns]
        draw0 = chunk_signs[:, row_codes] * residual
        draw1 = chunk_signs[:, row_codes] * null_shift
        noise0 = draw0 @ coefficient_influence
        noise1 = draw1 @ coefficient_influence
        residual0 = draw0 - (draw0 @ q) @ q.T
        residual1 = draw1 - (draw1 @ q) @ q.T
        b0[start:stop] = noise0
        b1[start:stop] = noise1
        for cluster, mask in enumerate(masks):
            s0[start:stop, cluster] = residual0[:, mask] @ coefficient_influence[mask]
            s1[start:stop, cluster] = residual1[:, mask] @ coefficient_influence[mask]
    s0 *= math.sqrt(correction)
    s1 *= math.sqrt(correction)
    components = _affine_wcr_components(
        b0, b1, s0, s1, correction=1.0, alpha=0.05,
    )
    if any(lower is None or upper is None for lower, upper in components):
        raise ValueError("WCR confidence set has an unbounded component")
    intervals = [
        (float(beta + observed_se * lower), float(beta + observed_se * upper))
        for lower, upper in components
    ]
    return beta, intervals


def _wild_cluster_bootstrap_intervals(
    *,
    design: AbsorbedDesign,
    clusters: pd.Series,
    terms: tuple[str, ...],
    ci_level: float,
    reps: int,
    seed: int,
    weight_type: str = "auto",
    fe_basis: np.ndarray | None = None,
    cluster_roster: tuple[str, ...] | None = None,
) -> _WildClusterIntervalResult:
    """Invert null-restricted WLS tests using chunked cluster score forms."""
    if isinstance(reps, bool) or not isinstance(reps, int) or reps < 1:
        raise AnalysisError("WCR reps must be a positive integer")
    if isinstance(seed, bool) or not isinstance(seed, int) or seed < 0:
        raise AnalysisError("WCR seed must be a nonnegative integer")
    if not math.isfinite(ci_level) or not 0 < ci_level < 1:
        raise AnalysisError("ci_level must be numeric and strictly between 0 and 1")
    if weight_type not in {"auto", "rademacher", "webb"}:
        raise AnalysisError("WCR weight_type must be auto, rademacher, or webb")
    if len(clusters) != len(design.outcome):
        raise AnalysisError("WCR cluster vector length must equal the resolved sample size")
    if clusters.isna().any():
        raise AnalysisError("cluster column cannot contain missing values")
    codes, labels = pd.factorize(clusters, sort=False)
    cluster_count = len(labels)
    if cluster_count < 2:
        raise AnalysisError("wild-cluster bootstrap requires at least two clusters")
    if cluster_roster is None:
        resolved_weight_type, multipliers = _wild_cluster_draws(
            cluster_count=cluster_count, reps=reps, seed=seed, weight_type=weight_type
        )
    else:
        if (
            not isinstance(cluster_roster, tuple)
            or any(
                not isinstance(label, str) or len(label) != 64
                or any(character not in "0123456789abcdef" for character in label)
                for label in cluster_roster
            )
            or len(set(cluster_roster)) != len(cluster_roster)
        ):
            raise AnalysisError("WCR cluster_roster must contain unique lowercase SHA-256 digests")
        if any(not isinstance(label, str) for label in labels):
            raise AnalysisError("WCR cluster_roster requires string active cluster IDs")
        active_digests = tuple(
            hashlib.sha256(label.encode("utf-8")).hexdigest() for label in labels
        )
        if not set(active_digests).issubset(cluster_roster):
            raise AnalysisError("WCR cluster_roster must cover all active cluster IDs")
        draw_weight_type = weight_type
        if draw_weight_type == "auto":
            draw_weight_type = "webb" if cluster_count < 12 else "rademacher"
        resolved_weight_type, roster_draws = _wild_cluster_draws(
            cluster_count=len(cluster_roster), reps=reps, seed=seed, weight_type=draw_weight_type
        )
        roster_index = {label: position for position, label in enumerate(cluster_roster)}
        multipliers = roster_draws[:, [roster_index[label] for label in active_digests]]
    if design.weighted_intercept is None:
        x, y, fitted_terms = design.regressors, design.outcome, design.terms
    else:
        x = np.column_stack((design.weighted_intercept, design.regressors))
        y, fitted_terms = design.outcome, ("(intercept)", *design.terms)
    term_indices = {term: fitted_terms.index(term) for term in terms}
    if any(term == "(intercept)" for term in terms):
        raise AnalysisError("WCR intervals are defined for slope terms, not the intercept")
    if fe_basis is not None and (fe_basis.ndim != 2 or fe_basis.shape[0] != len(y)):
        raise AnalysisError("WCR weighted fixed-effect basis has an invalid shape")
    beta, *_ = np.linalg.lstsq(x, y, rcond=None)
    observed_residuals = y - x @ beta
    observed_covariance = _cr1_covariance(x, observed_residuals, clusters, k_dof=design.k_dof)
    observed_se = np.sqrt(np.maximum(np.diag(observed_covariance), 0.0))
    bread = np.linalg.pinv(x.T @ x)
    x_pseudoinverse = np.linalg.pinv(x)
    correction = (cluster_count / (cluster_count - 1)) * ((len(y) - 1) / (len(y) - design.k_dof))
    alpha = 1.0 - ci_level
    p_values: dict[str, float | None] = {}
    intervals: dict[str, tuple[float | None, float | None]] = {}
    grid: dict[str, dict[str, object]] = {}
    cluster_masks = [codes == cluster for cluster in range(cluster_count)]
    chunk_size = max(1, min(128, 65536 // max(1, len(y))))

    def evaluate_null(term: str, null_value: float) -> tuple[float | None, str | None]:
        index = term_indices[term]
        observed_error = observed_se[index]
        if not math.isfinite(float(observed_error)) or observed_error <= 0:
            return None, "observed_cluster_standard_error_undefined"
        observed_t = abs((beta[index] - null_value) / observed_error)
        keep = np.arange(x.shape[1]) != index
        restricted_beta = np.zeros(x.shape[1], dtype=float)
        restricted_beta[index] = null_value
        if keep.any():
            restricted_beta[keep], *_ = np.linalg.lstsq(
                x[:, keep], y - x[:, index] * null_value, rcond=None
            )
        restricted_residuals = y - x @ restricted_beta
        coefficient_influence = x @ bread[:, index]
        exceed = 0
        for start in range(0, reps, chunk_size):
            stop = min(reps, start + chunk_size)
            draw = restricted_residuals[None, :] * multipliers[start:stop, codes]
            if fe_basis is not None:
                draw -= (draw @ fe_basis) @ fe_basis.T
            beta_noise = draw @ x_pseudoinverse.T
            draw_residuals = draw - beta_noise @ x.T
            cluster_scores = np.column_stack(
                [draw_residuals[:, mask] @ coefficient_influence[mask] for mask in cluster_masks]
            )
            standard_errors = np.sqrt(
                correction * np.einsum("ij,ij->i", cluster_scores, cluster_scores)
            )
            if not np.isfinite(standard_errors).all() or (standard_errors <= 0).any():
                return None, "degenerate_bootstrap_draws"
            statistics = np.abs(beta_noise[:, index] / standard_errors)
            if not np.isfinite(statistics).all():
                return None, "degenerate_bootstrap_draws"
            exceed += int(np.count_nonzero(statistics >= observed_t))
        return float((exceed + 1) / (reps + 1)), None

    def p_value_at(term: str, null_value: float) -> tuple[float | None, str | None]:
        probability, reason = evaluate_null(term, null_value)
        evaluations.append({"null": float(null_value), "p": probability, "reason": reason})
        return probability, reason

    for term, index in term_indices.items():
        evaluations: list[dict[str, object]] = []
        estimate = float(beta[index])
        se = float(observed_se[index])
        if not math.isfinite(estimate):
            p_values[term] = None
            intervals[term] = (None, None)
            grid[term] = {
                "status": "degenerate",
                "ci_lo": None,
                "ci_hi": None,
                "bounds": [None, None],
                "reason": "nonfinite_estimate",
            }
            continue
        p_at_zero, zero_reason = p_value_at(term, 0.0)
        p_values[term] = p_at_zero
        accepted_center = estimate
        center_p, center_reason = p_value_at(term, accepted_center)
        if center_p is None or p_at_zero is None or center_p <= alpha:
            reason = zero_reason or center_reason or "no_accepted_center"
            intervals[term] = (None, None)
            grid[term] = {
                "status": "unresolved" if reason == "no_accepted_center" else "degenerate",
                "evaluations": evaluations,
                "ci_lo": None,
                "ci_hi": None,
                "bounds": [None, None],
                "reason": reason,
            }
            continue
        if not math.isfinite(se) or se <= 0:
            intervals[term] = (None, None)
            grid[term] = {
                "status": "degenerate", "evaluations": evaluations,
                "ci_lo": None, "ci_hi": None, "bounds": [None, None],
                "components": [], "reason": "observed_cluster_standard_error_undefined",
            }
            continue
        keep = np.arange(x.shape[1]) != index
        restricted_base = np.zeros(x.shape[1], dtype=float)
        restricted_base[index] = estimate
        if keep.any():
            restricted_base[keep], *_ = np.linalg.lstsq(
                x[:, keep], y - x[:, index] * estimate, rcond=None
            )
        restricted_base_residuals = y - x @ restricted_base
        restricted_slope = np.zeros(x.shape[1], dtype=float)
        restricted_slope[index] = se
        if keep.any():
            restricted_slope[keep], *_ = np.linalg.lstsq(
                x[:, keep], -x[:, index] * se, rcond=None
            )
        restricted_slope_residuals = -x @ restricted_slope
        b0 = np.empty(reps, dtype=float)
        b1 = np.empty(reps, dtype=float)
        s0 = np.empty((reps, cluster_count), dtype=float)
        s1 = np.empty((reps, cluster_count), dtype=float)
        coefficient_influence = x @ bread[:, index]
        for start in range(0, reps, chunk_size):
            stop = min(reps, start + chunk_size)
            chunk_weights = multipliers[start:stop, codes]
            draw0 = restricted_base_residuals[None, :] * chunk_weights
            draw1 = restricted_slope_residuals[None, :] * chunk_weights
            if fe_basis is not None:
                draw0 -= (draw0 @ fe_basis) @ fe_basis.T
                draw1 -= (draw1 @ fe_basis) @ fe_basis.T
            noise0 = draw0 @ x_pseudoinverse.T
            noise1 = draw1 @ x_pseudoinverse.T
            residual0 = draw0 - noise0 @ x.T
            residual1 = draw1 - noise1 @ x.T
            b0[start:stop] = noise0[:, index]
            b1[start:stop] = noise1[:, index]
            for cluster, mask in enumerate(cluster_masks):
                s0[start:stop, cluster] = residual0[:, mask] @ coefficient_influence[mask]
                s1[start:stop, cluster] = residual1[:, mask] @ coefficient_influence[mask]
        try:
            standardized_components = _affine_wcr_components(
                b0, b1, s0, s1, correction=correction, alpha=alpha
            )
        except (ValueError, np.linalg.LinAlgError, FloatingPointError) as exc:
            intervals[term] = (None, None)
            grid[term] = {
                "status": "degenerate", "evaluations": evaluations,
                "ci_lo": None, "ci_hi": None, "bounds": [None, None],
                "components": [], "reason": str(exc),
            }
            continue
        components = [
            [None if lo is None else float(estimate + se * lo),
             None if hi is None else float(estimate + se * hi)]
            for lo, hi in standardized_components
        ]
        if not components or not any(
            (lo is None or lo <= estimate) and (hi is None or estimate <= hi)
            for lo, hi in components
        ):
            intervals[term] = (None, None)
            grid[term] = {
                "status": "unresolved", "reason": "accepted_center_missing_from_components",
                "evaluations": evaluations, "components": [], "ci_lo": None, "ci_hi": None,
                "bounds": [None, None],
            }
            continue
        if len(components) == 1 and all(value is not None for value in components[0]):
            bounds = (components[0][0], components[0][1])
            status = "bounded"
        else:
            bounds = (None, None)
            status = "disconnected" if len(components) > 1 else "unbounded"
        intervals[term] = bounds
        grid[term] = {
            "status": status,
            "ci_lo": bounds[0],
            "ci_hi": bounds[1],
            "bounds": [bounds[0], bounds[1]],
            "components": components,
            "evaluations": evaluations,
        }
    return _WildClusterIntervalResult(p_values, intervals, grid, resolved_weight_type)


def _wild_cluster_bootstrap_p_values(
    *,
    x: np.ndarray,
    y: np.ndarray,
    z: np.ndarray | None = None,
    fit: _RegressionFit,
    dof: int,
    clusters: pd.Series,
    terms: list[str],
    design_columns: pd.Index,
    reps: int,
    seed: int,
) -> dict[str, float]:
    if reps < 1:
        raise AnalysisError("--inference-reps must be positive for wild-cluster bootstrap.")
    cluster_values = clusters.dropna().unique().tolist()
    if len(cluster_values) < 2:
        raise AnalysisError("wild-cluster bootstrap requires at least two non-null clusters.")
    rng = np.random.default_rng(seed)
    term_indices = {term: int(design_columns.get_loc(term)) for term in terms}
    exceed = {term: 0 for term in terms}
    observed = {
        term: abs(float(fit.t_stats[index])) for term, index in term_indices.items()
    }
    restricted_sources: dict[str, tuple[np.ndarray, np.ndarray]] = {}
    for term, index in term_indices.items():
        if z is not None:
            restricted_sources[term] = _restricted_iv_fitted_and_residuals(
                x=x,
                z=z,
                y=y,
                restricted_index=index,
            )
        else:
            restricted_sources[term] = _restricted_ols_fitted_and_residuals(
                x=x,
                y=y,
                restricted_index=index,
            )
    cluster_array = clusters.to_numpy()
    for _ in range(reps):
        weights_by_cluster = {
            cluster: rng.choice(np.array([-1.0, 1.0])) for cluster in cluster_values
        }
        weights = np.array([weights_by_cluster.get(cluster, 0.0) for cluster in cluster_array])
        for term, index in term_indices.items():
            restricted_fitted, restricted_residuals = restricted_sources[term]
            y_star = restricted_fitted + restricted_residuals * weights
            if z is not None:
                boot_fit = _fit_2sls(x=x, z=z, y=y_star, dof=dof, clusters=clusters)
            else:
                boot_fit = _fit_ols(x=x, y=y_star, dof=dof, clusters=clusters)
            boot_se = boot_fit.std_errors[index]
            boot_t = (
                abs(float(boot_fit.beta[index] / boot_se))
                if boot_se > 0
                else np.nan
            )
            if math.isfinite(boot_t) and boot_t >= observed[term]:
                exceed[term] += 1
    return {term: float((exceed[term] + 1) / (reps + 1)) for term in terms}


def _permutation_p_values(
    *,
    model_df: pd.DataFrame,
    y: np.ndarray,
    design: pd.DataFrame,
    dof: int,
    clusters: pd.Series | None,
    terms: list[str],
    fit: _RegressionFit,
    reps: int,
    seed: int,
) -> dict[str, float]:
    if reps < 1:
        raise AnalysisError("--inference-reps must be positive for permutation inference.")
    rng = np.random.default_rng(seed)
    exceed = {term: 0 for term in terms}
    term_indices = {term: int(design.columns.get_loc(term)) for term in terms}
    observed = {term: abs(float(fit.beta[index])) for term, index in term_indices.items()}
    for _ in range(reps):
        permuted_design = design.copy()
        for term in terms:
            permuted_design[term] = rng.permutation(model_df[term].to_numpy(dtype=float))
        permuted_fit = _fit_ols(
            x=permuted_design.to_numpy(dtype=float),
            y=y,
            dof=dof,
            clusters=clusters,
        )
        for term, index in term_indices.items():
            statistic = abs(float(permuted_fit.beta[index]))
            if math.isfinite(statistic) and statistic >= observed[term]:
                exceed[term] += 1
    return {term: float((exceed[term] + 1) / (reps + 1)) for term in terms}


def _warn_if_permutation_model_has_correlated_controls(
    *,
    predictors: list[str],
    selected_inference_terms: list[str],
) -> None:
    predictor_terms = set(predictors)
    tested_terms = set(selected_inference_terms)
    if len(tested_terms) <= 1 and not (predictor_terms - tested_terms):
        return
    warnings.warn(
        "Permutation inference is calibrated for single-predictor or literal-randomization "
        "designs. Testing multiple terms, or testing one term while retaining additional "
        "correlated predictor controls, can be anti-conservative; simulations documented "
        "false-positive rates as high as roughly 30% at a nominal 5%. Prefer wild-cluster "
        "inference for observational multi-predictor regressions.",
        RuntimeWarning,
        stacklevel=2,
    )
