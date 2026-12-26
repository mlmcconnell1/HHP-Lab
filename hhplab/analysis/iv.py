"""Instrumental-variable estimation and Anderson–Rubin inference."""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from scipy import stats

from .contracts import AnalysisError, ResolvedSampleFrame, _json_safe
from .estimation import _first_stage_f_statistic, _fit_2sls, _fit_ols
from .model import _model_frame_for_regression, _regression_design, build_absorbed_design
from .resampling import _wild_cluster_draws


def _accepted_grid_intervals(
    accepted: list[float],
    *,
    grid_step: float,
) -> list[dict[str, float]]:
    if not accepted:
        return []
    values = sorted(accepted)
    intervals: list[dict[str, float]] = []
    start = prev = values[0]
    tolerance = abs(grid_step) * 1.5
    for value in values[1:]:
        if value - prev <= tolerance:
            prev = value
            continue
        intervals.append({"lower": float(start), "upper": float(prev)})
        start = prev = value
    intervals.append({"lower": float(start), "upper": float(prev)})
    return intervals


def anderson_rubin_resolved_sample(
    sample: ResolvedSampleFrame,
    *,
    outcome: str,
    predictors: tuple[str, ...],
    endogenous: str,
    instruments: tuple[str, ...],
    controls: tuple[str, ...] = (),
    fixed_effects: tuple[str, ...] = (),
    cluster_by: str | None = None,
    inference_method: str = "classical",
    seed: int = 0,
    reps: int = 999,
    weight_type: str = "auto",
    alpha: float = 0.05,
    grid_min: float = -10.0,
    grid_max: float = 10.0,
    grid_step: float = 0.05,
) -> dict[str, Any]:
    """Invert AR tests on the exact recipe-resolved sample."""
    if not 0 < alpha < 1 or grid_step <= 0 or grid_max < grid_min:
        raise AnalysisError("invalid Anderson-Rubin confidence level or grid bounds")
    if inference_method not in {"classical", "hc1", "clustered", "wild_cluster_bootstrap"}:
        raise AnalysisError(f"unsupported Anderson-Rubin inference method: {inference_method!r}")
    if endogenous not in predictors or not instruments:
        raise AnalysisError(
            "Anderson-Rubin requires one endogenous predictor and excluded instruments"
        )
    included_exogenous = tuple(predictor for predictor in predictors if predictor != endogenous)
    terms = (*included_exogenous, *controls, *instruments)
    design = build_absorbed_design(
        sample.frame,
        outcome=outcome,
        terms=terms,
        fixed_effects=fixed_effects,
        cluster_by=cluster_by,
    )
    z = design.regressors
    y = design.outcome
    endogenous_design = build_absorbed_design(
        sample.frame,
        outcome=endogenous,
        terms=terms,
        fixed_effects=fixed_effects,
        cluster_by=cluster_by,
    )
    endogenous_values = endogenous_design.outcome
    # IV currently rejects analytic weights, so the absorbed design uses unit weights.
    if np.any(np.abs(design.normalized_weights - 1.0) > 1e-12):
        raise AnalysisError("Anderson-Rubin currently requires unit analytic weights")
    clusters = sample.frame[cluster_by].rename(cluster_by) if cluster_by is not None else None
    indices = [terms.index(name) for name in instruments]
    bread = np.linalg.pinv(z.T @ z)
    z_pinv = bread @ z.T
    cluster_codes = None
    cluster_count = None
    if inference_method == "clustered":
        if clusters is None or clusters.isna().any():
            raise AnalysisError("clustered Anderson-Rubin inference requires nonmissing clusters")
        cluster_codes, labels = pd.factorize(clusters, sort=False)
        cluster_count = len(labels)
        if cluster_count < 2:
            raise AnalysisError("clustered Anderson-Rubin inference requires at least two clusters")
    if inference_method == "wild_cluster_bootstrap":
        if clusters is None or clusters.isna().any():
            raise AnalysisError(
                "wild-cluster Anderson-Rubin inference requires nonmissing clusters"
            )
        cluster_codes, labels = pd.factorize(clusters, sort=False)
        cluster_count = len(labels)
        if cluster_count < 2:
            raise AnalysisError(
                "wild-cluster Anderson-Rubin inference requires at least two clusters"
            )
        if isinstance(seed, bool) or not isinstance(seed, int) or seed < 0:
            raise AnalysisError("wild-cluster seed must be a nonnegative integer")
        if isinstance(reps, bool) or not isinstance(reps, int) or reps < 1:
            raise AnalysisError("wild-cluster repetitions must be a positive integer")
        if weight_type not in {"auto", "rademacher", "webb"}:
            raise AnalysisError("wild-cluster weight_type must be auto, rademacher, or webb")
        resolved_weight_type, multipliers = _wild_cluster_draws(
            cluster_count=cluster_count, reps=reps, seed=seed, weight_type=weight_type
        )
        cluster_order = np.argsort(cluster_codes, kind="stable")
        ordered_codes = cluster_codes[cluster_order]
        cluster_starts = np.flatnonzero(np.r_[True, ordered_codes[1:] != ordered_codes[:-1]])
        included = (*included_exogenous, *controls)
        restricted = (
            build_absorbed_design(
                sample.frame,
                outcome=outcome,
                terms=included,
                fixed_effects=fixed_effects,
                cluster_by=cluster_by,
            ).regressors
            if included
            else np.empty((len(y), 0))
        )
        fe_basis = np.empty((len(y), 0), dtype=float)
        if fixed_effects:
            fe_matrix = np.column_stack(
                [
                    pd.get_dummies(sample.frame[name].astype("string"), dtype=float).to_numpy()
                    for name in fixed_effects
                ]
            )
            left, singular_values, _ = np.linalg.svd(fe_matrix, full_matrices=False)
            tolerance = max(fe_matrix.shape) * np.finfo(float).eps * singular_values[0]
            fe_basis = left[:, singular_values > tolerance]
    # Construct by index to avoid accumulated drift at the null and endpoints.
    steps = int(math.floor((grid_max - grid_min) / grid_step + 1e-10))
    grid = grid_min + grid_step * np.arange(steps + 1)
    accepted: list[float] = []
    rows = []
    unavailable_reason = None
    for beta in grid:
        transformed = y - float(beta) * endogenous_values
        beta_hat = z_pinv @ transformed
        residuals = transformed - z @ beta_hat
        if inference_method in {"clustered", "wild_cluster_bootstrap"}:
            score_sums = np.zeros((cluster_count, z.shape[1]), dtype=float)
            np.add.at(score_sums, cluster_codes, z * residuals[:, None])
            covariance = bread @ (score_sums.T @ score_sums) @ bread
            covariance *= (cluster_count / (cluster_count - 1)) * (
                (len(y) - 1) / (len(y) - design.k_dof)
            )
            denominator_dof = cluster_count - 1
        elif inference_method == "hc1":
            scores = z * residuals[:, None]
            covariance = len(y) / design.df_resid * (bread @ (scores.T @ scores) @ bread)
            denominator_dof = design.df_resid
        else:
            covariance = bread * float(residuals @ residuals / design.df_resid)
            denominator_dof = design.df_resid
        subset = np.ix_(indices, indices)
        try:
            if np.linalg.matrix_rank(covariance[subset]) < len(indices):
                raise np.linalg.LinAlgError("singular excluded-instrument covariance")
            statistic = float(
                beta_hat[indices]
                @ np.linalg.solve(covariance[subset], beta_hat[indices])
                / len(indices)
            )
            if inference_method == "wild_cluster_bootstrap":
                restricted_beta = (
                    np.linalg.lstsq(restricted, transformed, rcond=None)[0]
                    if restricted.shape[1]
                    else np.empty(0)
                )
                restricted_fitted = (
                    restricted @ restricted_beta if restricted.shape[1] else np.zeros(len(y))
                )
                restricted_residuals = transformed - restricted_fitted
                draw_errors = restricted_residuals[None, :] * multipliers[:, cluster_codes]
                if fe_basis.shape[1]:
                    draw_errors -= (draw_errors @ fe_basis) @ fe_basis.T
                else:
                    draw_errors -= draw_errors.mean(axis=1, keepdims=True)
                bootstrap_y = restricted_fitted[None, :] + draw_errors
                bootstrap_beta = bootstrap_y @ z_pinv.T
                bootstrap_residuals = bootstrap_y - bootstrap_beta @ z.T
                row_scores = (
                    bootstrap_residuals[:, cluster_order, None] * z[cluster_order][None, :, :]
                )
                cluster_scores = np.add.reduceat(row_scores, cluster_starts, axis=1)
                bootstrap_meat = np.einsum(
                    "rga,rgb->rab", cluster_scores, cluster_scores, optimize=True
                )
                bootstrap_cov = np.einsum(
                    "ia,rab,bj->rij", bread, bootstrap_meat, bread, optimize=True
                )
                bootstrap_cov *= (cluster_count / (cluster_count - 1)) * (
                    (len(y) - 1) / (len(y) - design.k_dof)
                )
                selected_cov = bootstrap_cov[:, indices, :][:, :, indices]
                selected_beta = bootstrap_beta[:, indices]
                if not np.all(np.linalg.matrix_rank(selected_cov) == len(indices)):
                    unavailable_reason = "singular_wild_draw_instrument_covariance"
                    raise np.linalg.LinAlgError(unavailable_reason)
                solved = np.linalg.solve(selected_cov, selected_beta[..., None])[..., 0]
                draw_stats = np.einsum("ri,ri->r", selected_beta, solved, optimize=True) / len(
                    indices
                )
                p_value = float((np.count_nonzero(draw_stats >= statistic) + 1) / (reps + 1))
            else:
                p_value = float(stats.f.sf(statistic, len(indices), denominator_dof))
        except np.linalg.LinAlgError:
            if unavailable_reason is None:
                unavailable_reason = "singular_anderson_rubin_instrument_covariance"
            statistic = p_value = math.nan
        keep = bool(math.isfinite(p_value) and p_value >= alpha)
        if not math.isfinite(p_value):
            unavailable_reason = unavailable_reason or "nonfinite_anderson_rubin_statistic"
        if keep:
            accepted.append(float(beta))
        rows.append(
            {
                "beta": float(beta),
                "statistic": float(statistic) if math.isfinite(statistic) else None,
                "p_value": float(p_value) if math.isfinite(p_value) else None,
                "accepted": keep,
                "status": "ok" if math.isfinite(p_value) else "unavailable",
                "reason": None if math.isfinite(p_value) else unavailable_reason,
            }
        )
    intervals = (
        [] if unavailable_reason else _accepted_grid_intervals(accepted, grid_step=grid_step)
    )
    edge_censored = bool(
        accepted and (accepted[0] == float(grid[0]) or accepted[-1] == float(grid[-1]))
    )
    status = (
        "unavailable" if unavailable_reason else ("grid_edge_censored" if edge_censored else "ok")
    )
    return _json_safe(
        {
            "status": status,
            "reason": unavailable_reason,
            "method": "anderson_rubin",
            "inference_method": inference_method,
            "bootstrap": (
                {
                    "seed": seed,
                    "reps": reps,
                    "weight_type": resolved_weight_type,
                    "test": "restricted_wild_cluster",
                }
                if inference_method == "wild_cluster_bootstrap"
                else None
            ),
            "alpha": alpha,
            "grid": {"min": grid_min, "max": grid_max, "step": grid_step},
            "confidence_set": intervals,
            "edge_censored": edge_censored,
            "tests": rows,
        }
    )


def anderson_rubin_confidence_set(
    panel_path: Path,
    *,
    outcome: str,
    predictors: list[str],
    endogenous: str,
    instruments: list[str],
    entity_column: str = "geo_id",
    year_column: str = "year",
    entity_fe: bool = True,
    year_fe: bool = True,
    cluster_by: str | None = "geo_id",
    alpha: float = 0.05,
    grid_min: float = -10.0,
    grid_max: float = 10.0,
    grid_step: float = 0.05,
) -> dict[str, Any]:
    """Invert Anderson-Rubin tests over a beta grid for one endogenous predictor."""
    if endogenous not in predictors:
        raise AnalysisError(
            f"--endogenous '{endogenous}' must be one of the model predictors: {predictors}."
        )
    if not instruments:
        raise AnalysisError("Anderson-Rubin inference requires at least one instrument.")
    overlapping = sorted(set(instruments) & {outcome, *predictors})
    if overlapping:
        raise AnalysisError(
            f"--instruments must be excluded from the structural equation; remove "
            f"{overlapping} from the outcome/predictors or choose different instruments."
        )
    if not 0 < alpha < 1:
        raise AnalysisError("--alpha must be between 0 and 1.")
    if grid_step <= 0:
        raise AnalysisError("--grid-step must be positive.")
    if grid_max < grid_min:
        raise AnalysisError("--grid-max must be greater than or equal to --grid-min.")

    model_df = _model_frame_for_regression(
        panel_path,
        outcome=outcome,
        predictors=predictors,
        instruments=instruments,
        entity_column=entity_column,
        year_column=year_column,
        entity_fe=entity_fe,
        year_fe=year_fe,
        cluster_by=cluster_by,
    )
    if len(model_df) <= len(predictors):
        raise AnalysisError("Anderson-Rubin has too few complete rows for the requested model.")

    design = _regression_design(
        model_df,
        predictors=predictors,
        entity_column=entity_column,
        year_column=year_column,
        entity_fe=entity_fe,
        year_fe=year_fe,
    )
    x = design.to_numpy(dtype=float)
    y = model_df[outcome].to_numpy(dtype=float)
    structural_rank = int(np.linalg.matrix_rank(x))
    structural_dof = int(len(y) - structural_rank)
    if structural_dof < 1:
        raise AnalysisError(
            "Anderson-Rubin structural model is saturated or rank-deficient: "
            f"n={len(y)}, rank={structural_rank}."
        )

    controls = [predictor for predictor in predictors if predictor != endogenous]
    reduced_design = _regression_design(
        model_df,
        predictors=controls,
        entity_column=entity_column,
        year_column=year_column,
        entity_fe=entity_fe,
        year_fe=year_fe,
    )
    z_design = reduced_design.copy()
    for instrument in instruments:
        z_design[instrument] = model_df[instrument].astype(float)
    z = z_design.to_numpy(dtype=float)
    z_rank = int(np.linalg.matrix_rank(z))
    dof = int(len(y) - z_rank)
    if dof < 1:
        raise AnalysisError(
            "Anderson-Rubin reduced-form test is saturated or rank-deficient: "
            f"n={len(y)}, instrument_design_rank={z_rank}."
        )
    clusters = model_df[cluster_by].rename(cluster_by) if cluster_by is not None else None
    instrument_indices = [int(z_design.columns.get_loc(name)) for name in instruments]
    endogenous_values = model_df[endogenous].to_numpy(dtype=float)

    iv_fit = _fit_2sls(x=x, z=z, y=y, dof=structural_dof, clusters=clusters)
    endogenous_index = int(design.columns.get_loc(endogenous))
    grid = np.arange(grid_min, grid_max + grid_step / 2.0, grid_step)
    rows: list[dict[str, float | bool]] = []
    accepted: list[float] = []
    for beta in grid:
        transformed = y - float(beta) * endogenous_values
        fit = _fit_ols(x=z, y=transformed, dof=dof, clusters=clusters)
        f_stat, p_value = _first_stage_f_statistic(
            fit=fit,
            z=z,
            instrument_indices=instrument_indices,
            dof=dof,
            clusters=clusters,
        )
        accept = bool(math.isfinite(p_value) and p_value >= alpha)
        if accept:
            accepted.append(float(beta))
        rows.append(
            {
                "beta": float(beta),
                "f_statistic": float(f_stat),
                "p_value": float(p_value),
                "accepted": accept,
            }
        )

    return _json_safe(
        {
            "status": "ok",
            "analysis_type": "anderson_rubin",
            "panel_path": str(panel_path),
            "outcome": outcome,
            "predictors": predictors,
            "endogenous": endogenous,
            "instruments": instruments,
            "entity_column": entity_column,
            "year_column": year_column,
            "entity_fe": entity_fe,
            "year_fe": year_fe,
            "cluster_by": cluster_by,
            "alpha": alpha,
            "grid_min": grid_min,
            "grid_max": grid_max,
            "grid_step": grid_step,
            "n": int(len(y)),
            "design_rank": structural_rank,
            "dof": structural_dof,
            "iv_estimate": float(iv_fit.beta[endogenous_index]),
            "confidence_set": _accepted_grid_intervals(accepted, grid_step=grid_step),
            "grid": rows,
        }
    )
