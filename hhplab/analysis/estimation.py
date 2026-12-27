"""OLS, 2SLS, and restricted-fit estimation primitives."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Literal

import numpy as np
import pandas as pd
from scipy import stats

from .contracts import AnalysisError, _RegressionFit
from .model import AbsorbedDesign
from .stats import (
    _classical_covariance,
    _cluster_denominator_dof,
    _clustered_covariance,
    _clustered_standard_errors,
    _cr1_covariance,
    _hc1_covariance,
    _two_sided_p_value,
)


@dataclass(frozen=True)
class _WeightedRegressionFit:
    """Phase 1 WLS inference and finite fit-statistic results."""

    terms: tuple[str, ...]
    estimates: np.ndarray
    covariance: np.ndarray
    standard_errors: np.ndarray
    ci_lo: np.ndarray
    ci_hi: np.ndarray
    p_values: tuple[float | None, ...]
    p_status: tuple[str, ...]
    p_reasons: tuple[str | None, ...]
    inference_method: str
    inference_df: int | np.ndarray
    residuals: np.ndarray
    ssr: float
    r2: float | None
    r2_status: str
    r2_reason: str | None
    adjusted_r_squared: float | None
    adjusted_r_squared_status: str
    adjusted_r_squared_reason: str | None
    r2_within: float | None
    r2_within_status: str
    r2_within_reason: str | None


def _fit_wls(
    *,
    design: AbsorbedDesign,
    inference_method: Literal["classical", "hc1", "clustered", "cr2", "cv3"],
    clusters: pd.Series | None = None,
    ci_level: float = 0.95,
    nuisance_basis: np.ndarray | None = None,
) -> _WeightedRegressionFit:
    """Fit weighted absorbed design and compute Phase 1 finite-sample inference."""
    if inference_method not in {"classical", "hc1", "clustered", "cr2", "cv3"}:
        raise AnalysisError(f"unsupported WLS inference method: {inference_method!r}")
    if isinstance(ci_level, bool) or not isinstance(ci_level, (int, float)):
        raise AnalysisError("ci_level must be numeric and strictly between 0 and 1")
    if not math.isfinite(ci_level) or not 0 < ci_level < 1:
        raise AnalysisError("ci_level must be numeric and strictly between 0 and 1")
    n = len(design.outcome)
    if n == 0 or design.df_resid < 1:
        raise AnalysisError(
            f"WLS requires positive residual degrees of freedom; n={n}, df_resid={design.df_resid}"
        )

    if design.weighted_intercept is None:
        fit_x = design.regressors
        fit_y = design.outcome
        output_terms = design.terms
        transform = np.eye(len(output_terms), dtype=float)
        estimate_offset = np.zeros(len(output_terms), dtype=float)
        inference_df = design.df_resid
    else:
        intercept = design.weighted_intercept
        fit_x = np.column_stack((intercept, design.regressors))
        fit_y = design.outcome
        output_terms = ("(intercept)", *design.terms)
        transform = np.eye(len(output_terms), dtype=float)
        transform[0, 1:] = -design.regressor_means
        estimate_offset = np.zeros(len(output_terms), dtype=float)
        estimate_offset[0] = design.outcome_mean
        inference_df = design.df_resid
    if fit_x.shape[1] == 0:
        raise AnalysisError("WLS requires at least one requested slope or an intercept")
    if np.linalg.matrix_rank(fit_x) < fit_x.shape[1]:
        raise AnalysisError("rank_deficient: WLS design is not full rank")

    centered_coefficients, *_ = np.linalg.lstsq(fit_x, fit_y, rcond=None)
    residuals = fit_y - fit_x @ centered_coefficients
    ssr = float(residuals @ residuals)
    if not math.isfinite(ssr):
        raise AnalysisError("WLS residual sum of squares is nonfinite")
    if inference_method == "classical":
        centered_covariance = _classical_covariance(fit_x, residuals, df_resid=design.df_resid)
    elif inference_method == "hc1":
        centered_covariance = _hc1_covariance(fit_x, residuals, df_resid=design.df_resid)
    elif inference_method == "clustered":
        if clusters is None:
            raise AnalysisError("clustered inference requires a cluster vector")
        if design.k_dof >= n:
            raise AnalysisError(f"CR1 correction requires N > k_dof; N={n}, k_dof={design.k_dof}")
        centered_covariance = _cr1_covariance(fit_x, residuals, clusters, k_dof=design.k_dof)
        inference_df = _cluster_denominator_dof(clusters, design.df_resid)
    else:
        if clusters is None:
            raise AnalysisError(f"{inference_method} inference requires a cluster vector")
        if design.normalized_weights.size and not np.allclose(
            design.normalized_weights, 1.0, rtol=0.0, atol=1e-12
        ):
            raise AnalysisError(
                f"{inference_method} inference does not support analytic weights; "
                "remove weights or use classical, hc1, or clustered inference"
            )
        centered_covariance, inference_df = _small_sample_cluster_covariance(
            fit_x,
            residuals,
            clusters,
            method=inference_method,
            contrasts=transform,
            nuisance_basis=nuisance_basis,
        )

    estimates = transform @ centered_coefficients + estimate_offset
    covariance = transform @ centered_covariance @ transform.T
    covariance = (covariance + covariance.T) / 2
    if not np.isfinite(estimates).all() or not np.isfinite(covariance).all():
        raise AnalysisError("WLS produced nonfinite estimates or covariance")
    variances = np.diag(covariance)
    variance_tolerance = 1e-12 * max(1.0, float(np.max(np.abs(variances))))
    if (variances < -variance_tolerance).any():
        raise AnalysisError("WLS covariance has a materially negative variance")
    standard_errors = np.sqrt(np.maximum(variances, 0.0))
    dfs = (
        np.full(len(estimates), float(inference_df)) if np.isscalar(inference_df) else inference_df
    )
    critical_values = stats.t.ppf((1.0 + ci_level) / 2.0, dfs)
    ci_lo = estimates - critical_values * standard_errors
    ci_hi = estimates + critical_values * standard_errors
    if not np.isfinite(ci_lo).all() or not np.isfinite(ci_hi).all():
        raise AnalysisError("WLS confidence intervals contain nonfinite endpoints")

    p_values: list[float | None] = []
    p_status: list[str] = []
    p_reasons: list[str | None] = []
    for estimate, standard_error in zip(estimates, standard_errors, strict=True):
        if standard_error == 0 and estimate == 0:
            p_values.append(None)
            p_status.append("not_evaluated")
            p_reasons.append("zero_estimate_zero_se")
        elif standard_error == 0:
            p_values.append(0.0)
            p_status.append("evaluated")
            p_reasons.append(None)
        else:
            p_value = float(
                2.0 * stats.t.sf(abs(float(estimate / standard_error)), dfs[len(p_values)])
            )
            if not math.isfinite(p_value):
                raise AnalysisError("WLS produced a nonfinite p-value")
            p_values.append(min(1.0, max(0.0, p_value)))
            p_status.append("evaluated")
            p_reasons.append(None)

    r2, r2_status, r2_reason = _fit_statistic(
        ssr, design.total_sum_squares, "zero_total_sum_squares"
    )
    adjusted_r_squared, adjusted_r_squared_status, adjusted_r_squared_reason = (
        _adjusted_r_squared(r2, r2_status, r2_reason, n=n, df_resid=design.df_resid)
    )
    r2_within, r2_within_status, r2_within_reason = _fit_statistic(
        ssr, design.within_sum_squares, "zero_within_sum_squares"
    )
    return _WeightedRegressionFit(
        terms=output_terms,
        estimates=estimates,
        covariance=covariance,
        standard_errors=standard_errors,
        ci_lo=ci_lo,
        ci_hi=ci_hi,
        p_values=tuple(p_values),
        p_status=tuple(p_status),
        p_reasons=tuple(p_reasons),
        inference_method=inference_method,
        inference_df=inference_df,
        residuals=residuals,
        ssr=ssr,
        r2=r2,
        r2_status=r2_status,
        r2_reason=r2_reason,
        adjusted_r_squared=adjusted_r_squared,
        adjusted_r_squared_status=adjusted_r_squared_status,
        adjusted_r_squared_reason=adjusted_r_squared_reason,
        r2_within=r2_within,
        r2_within_status=r2_within_status,
        r2_within_reason=r2_within_reason,
    )


def _adjusted_r_squared(
    r2: float | None,
    r2_status: str,
    r2_reason: str | None,
    *,
    n: int,
    df_resid: int,
) -> tuple[float | None, str, str | None]:
    """Adjust R-squared with the estimator's complete effective design rank."""
    if r2_status != "evaluated" or r2 is None:
        return None, "not_evaluated", r2_reason or "r_squared_unavailable"
    if df_resid < 1:
        return None, "not_evaluated", "nonpositive_residual_degrees_of_freedom"
    adjusted = 1.0 - (1.0 - r2) * (n - 1) / df_resid
    if not math.isfinite(adjusted):
        return None, "not_evaluated", "nonfinite_arithmetic"
    return float(adjusted), "evaluated", None


def _fit_statistic(
    ssr: float,
    denominator: float,
    zero_reason: str,
) -> tuple[float | None, str, str | None]:
    if denominator == 0:
        return None, "not_evaluated", zero_reason
    value = 1.0 - ssr / denominator
    if not math.isfinite(value):
        return None, "not_evaluated", "nonfinite_fit_statistic"
    return value, "evaluated", None


def _small_sample_cluster_covariance(
    x: np.ndarray,
    residuals: np.ndarray,
    clusters: pd.Series,
    *,
    method: Literal["cr2", "cv3"],
    contrasts: np.ndarray | None = None,
    nuisance_basis: np.ndarray | None = None,
) -> tuple[np.ndarray, np.ndarray]:
    """Compute identity-working-covariance CR2 or full-regression CV3 inference."""
    if len(clusters) != len(residuals):
        raise AnalysisError("cluster vector length must equal the resolved sample size")
    if clusters.isna().any():
        raise AnalysisError("cluster vector cannot contain missing values")
    labels = pd.unique(clusters.to_numpy())
    cluster_count = len(labels)
    if cluster_count < 2:
        raise AnalysisError(f"{method} inference requires at least two clusters")
    bread = np.linalg.pinv(x.T @ x)
    if nuisance_basis is not None:
        if nuisance_basis.ndim != 2 or nuisance_basis.shape[0] != len(residuals):
            raise AnalysisError("small-sample nuisance basis has an invalid shape")
    contrast_matrix = np.eye(x.shape[1]) if contrasts is None else contrasts
    covariance = np.zeros((x.shape[1], x.shape[1]), dtype=float)
    cr2_maps: list[np.ndarray] = []
    for label in labels:
        positions = np.flatnonzero(clusters.to_numpy() == label)
        xg = x[positions]
        residual_g = residuals[positions]
        leverage = np.eye(len(positions)) - xg @ bread @ xg.T
        if nuisance_basis is not None:
            fe_g = nuisance_basis[positions]
            leverage -= fe_g @ fe_g.T
        leverage = (leverage + leverage.T) / 2
        eigenvalues, eigenvectors = np.linalg.eigh(leverage)
        tolerance = 1e-10 * max(1.0, float(np.max(np.abs(eigenvalues))))
        null = eigenvalues <= tolerance
        if method == "cr2":
            null_influence = contrast_matrix @ bread @ xg.T @ eigenvectors[:, null]
            if null.any() and np.linalg.norm(null_influence) > 1e-10:
                raise AnalysisError(
                    "CR2 leverage nullspace affects a requested coefficient; "
                    "the cluster design does not support the requested contrasts"
                )
            inverse_roots = np.zeros_like(eigenvalues)
            inverse_roots[~null] = 1.0 / np.sqrt(eigenvalues[~null])
            adjustment = (eigenvectors * inverse_roots) @ eigenvectors.T
            score = xg.T @ (adjustment @ residual_g)
            influence = bread @ score
            covariance += np.outer(influence, influence)
            residual_map = -xg @ bread @ x.T
            residual_map[np.arange(len(positions)), positions] += 1.0
            if nuisance_basis is not None:
                residual_map -= nuisance_basis[positions] @ nuisance_basis.T
            cr2_maps.append(bread @ xg.T @ adjustment @ residual_map)
        else:
            if null.any():
                keep = np.ones(len(x), dtype=bool)
                keep[positions] = False
                reduced_x = x[keep]
                if nuisance_basis is not None:
                    reduced_basis = nuisance_basis[keep]
                    reduced_design = np.column_stack((reduced_basis, reduced_x))
                else:
                    reduced_design = reduced_x
                _, singular_values, right = np.linalg.svd(reduced_design, full_matrices=True)
                rank_tolerance = (
                    max(reduced_design.shape) * np.finfo(float).eps * singular_values[0]
                    if len(singular_values)
                    else 0.0
                )
                rank = int(np.count_nonzero(singular_values > rank_tolerance))
                null_design = right[rank:, :]
                slope_null = null_design[:, -x.shape[1] :]
                target_null = contrast_matrix @ slope_null.T
                if np.linalg.norm(target_null) > 1e-10:
                    raise AnalysisError(
                        "CV3 deletion loses identification for a requested coefficient"
                    )
            inverse_values = np.zeros_like(eigenvalues)
            inverse_values[~null] = 1.0 / eigenvalues[~null]
            inverse = (eigenvectors * inverse_values) @ eigenvectors.T
            if np.any(eigenvalues < -tolerance):
                raise AnalysisError(
                    "CV3 cluster deletion produced a materially indefinite leverage block"
                )
            influence = bread @ xg.T @ inverse @ residual_g
            covariance += np.outer(influence, influence)
    dfs = np.full(contrast_matrix.shape[0], float(cluster_count - 1))
    if method == "cv3":
        covariance *= (cluster_count - 1) / cluster_count
    else:
        # Coefficient-specific Satterthwaite df from the CR2 cluster influence maps.
        for term_index, contrast in enumerate(contrast_matrix):
            maps = np.vstack([contrast @ mapping for mapping in cr2_maps])
            gram = maps @ maps.T
            trace = float(np.trace(gram))
            denominator = float(np.sum(gram * gram))
            if trace <= 0 or denominator <= 0 or not math.isfinite(denominator):
                raise AnalysisError(
                    f"CR2 could not compute finite degrees of freedom for term {term_index}"
                )
            dfs[term_index] = trace * trace / denominator
    covariance = (covariance + covariance.T) / 2
    if not np.isfinite(covariance).all() or not np.isfinite(dfs).all():
        raise AnalysisError(
            f"{method} inference produced nonfinite covariance or degrees of freedom"
        )
    return covariance, dfs


def _fit_ols(
    *,
    x: np.ndarray,
    y: np.ndarray,
    dof: int,
    clusters: pd.Series | None,
) -> _RegressionFit:
    beta, *_ = np.linalg.lstsq(x, y, rcond=None)
    fitted = x @ beta
    residuals = y - fitted
    sigma2 = float((residuals @ residuals) / dof)
    naive_se = np.sqrt(np.clip(np.diag(np.linalg.pinv(x.T @ x)) * sigma2, 0, None))
    if clusters is not None:
        std_errors = _clustered_standard_errors(x, residuals, clusters)
        std_error_type = f"clustered:{clusters.name}"
    else:
        std_errors = naive_se
        std_error_type = "ols"
    t_stats = beta / pd.Series(std_errors).replace(0, np.nan).to_numpy(dtype=float)
    p_value_dof = _cluster_denominator_dof(clusters, dof)
    p_values = np.array([_two_sided_p_value(float(t_stat), p_value_dof) for t_stat in t_stats])
    denom = np.sum((y - y.mean()) ** 2)
    r_squared = float(1 - (residuals @ residuals) / denom) if denom > 0 else np.nan
    return _RegressionFit(
        beta=beta,
        fitted=fitted,
        residuals=residuals,
        std_errors=std_errors,
        std_error_type=std_error_type,
        t_stats=t_stats,
        p_values=p_values,
        r_squared=r_squared,
    )


def _fit_2sls(
    *,
    x: np.ndarray,
    z: np.ndarray,
    y: np.ndarray,
    dof: int,
    clusters: pd.Series | None,
    inference_method: Literal["classical", "hc1", "clustered"] | None = None,
    k_dof: int | None = None,
) -> _RegressionFit:
    """Two-stage least squares via the projected design X-hat = P_Z X.

    Standard errors use the structural residuals y - X @ beta (not the
    second-stage OLS residuals) with the projected design as the score matrix,
    which is the conventional 2SLS sandwich.
    """
    if inference_method is None:
        inference_method = "clustered" if clusters is not None else "classical"
    zz_inv = np.linalg.pinv(z.T @ z)
    x_hat = z @ (zz_inv @ (z.T @ x))
    beta = np.linalg.pinv(x_hat.T @ x) @ (x_hat.T @ y)
    fitted = x @ beta
    residuals = y - fitted
    sigma2 = float((residuals @ residuals) / dof)
    bread = np.linalg.pinv(x_hat.T @ x_hat)
    naive_se = np.sqrt(np.clip(np.diag(bread) * sigma2, 0, None))
    if inference_method == "clustered":
        if clusters is None:
            raise AnalysisError("clustered 2SLS inference requires a cluster vector")
        if k_dof is None:
            std_errors = _clustered_standard_errors(x_hat, residuals, clusters)
        else:
            covariance = _cr1_covariance(x_hat, residuals, clusters, k_dof=k_dof)
            std_errors = np.sqrt(np.maximum(np.diag(covariance), 0.0))
        std_error_type = f"clustered:{clusters.name}"
    elif inference_method == "hc1":
        covariance = _hc1_covariance(x_hat, residuals, df_resid=dof)
        std_errors = np.sqrt(np.maximum(np.diag(covariance), 0.0))
        std_error_type = "hc1"
    else:
        if inference_method != "classical":
            raise AnalysisError(f"unsupported 2SLS inference method: {inference_method!r}")
        std_errors = naive_se
        std_error_type = "iv_homoskedastic"
    t_stats = beta / pd.Series(std_errors).replace(0, np.nan).to_numpy(dtype=float)
    p_value_clusters = clusters if inference_method == "clustered" else None
    p_value_dof = _cluster_denominator_dof(p_value_clusters, dof)
    p_values = np.array([_two_sided_p_value(float(t_stat), p_value_dof) for t_stat in t_stats])
    denom = np.sum((y - y.mean()) ** 2)
    r_squared = float(1 - (residuals @ residuals) / denom) if denom > 0 else np.nan
    return _RegressionFit(
        beta=beta,
        fitted=fitted,
        residuals=residuals,
        std_errors=std_errors,
        std_error_type=std_error_type,
        t_stats=t_stats,
        p_values=p_values,
        r_squared=r_squared,
    )


def _restricted_iv_fitted_and_residuals(
    *,
    x: np.ndarray,
    z: np.ndarray,
    y: np.ndarray,
    restricted_index: int,
    null_value: float = 0.0,
) -> tuple[np.ndarray, np.ndarray]:
    """Constrained 2SLS fit under H0: beta[restricted_index] == null_value."""
    keep = [index for index in range(x.shape[1]) if index != restricted_index]
    restricted_beta = np.zeros(x.shape[1], dtype=float)
    restricted_beta[restricted_index] = null_value
    adjusted_y = y - x[:, restricted_index] * null_value
    if keep:
        x_keep = x[:, keep]
        ztz_inv = np.linalg.pinv(z.T @ z)
        projected_x_keep = z @ (ztz_inv @ (z.T @ x_keep))
        restricted_beta[keep] = np.linalg.pinv(projected_x_keep.T @ x_keep) @ (
            projected_x_keep.T @ adjusted_y
        )
    fitted = x @ restricted_beta
    return fitted, y - fitted


def _restricted_ols_fitted_and_residuals(
    *,
    x: np.ndarray,
    y: np.ndarray,
    restricted_index: int,
    null_value: float = 0.0,
) -> tuple[np.ndarray, np.ndarray]:
    """Constrained OLS fit under H0: beta[restricted_index] == null_value."""
    keep = [index for index in range(x.shape[1]) if index != restricted_index]
    restricted_beta = np.zeros(x.shape[1], dtype=float)
    restricted_beta[restricted_index] = null_value
    adjusted_y = y - x[:, restricted_index] * null_value
    if keep:
        x_keep = x[:, keep]
        restricted_beta[keep] = np.linalg.pinv(x_keep.T @ x_keep) @ (x_keep.T @ adjusted_y)
    fitted = x @ restricted_beta
    return fitted, y - fitted


def _first_stage_f_statistic(
    *,
    fit: _RegressionFit,
    z: np.ndarray,
    instrument_indices: list[int],
    dof: int,
    clusters: pd.Series | None,
    inference_method: Literal["classical", "hc1", "clustered"] | None = None,
    k_dof: int | None = None,
) -> tuple[float, float]:
    """Wald F on the excluded instruments in the first-stage regression."""
    if inference_method is None:
        inference_method = "clustered" if clusters is not None else "classical"
    denominator_dof = dof
    if inference_method == "clustered":
        if clusters is None:
            raise AnalysisError("clustered first-stage inference requires clusters")
        covariance = (
            _clustered_covariance(z, fit.residuals, clusters)
            if k_dof is None
            else _cr1_covariance(z, fit.residuals, clusters, k_dof=k_dof)
        )
        denominator_dof = _cluster_denominator_dof(clusters, dof)
    elif inference_method == "hc1":
        covariance = _hc1_covariance(z, fit.residuals, df_resid=dof)
    else:
        sigma2 = float((fit.residuals @ fit.residuals) / dof)
        covariance = np.linalg.pinv(z.T @ z) * sigma2
    subset = np.ix_(instrument_indices, instrument_indices)
    beta_sub = fit.beta[instrument_indices]
    cov_sub = covariance[subset]
    try:
        if np.linalg.matrix_rank(cov_sub) < len(instrument_indices):
            return np.nan, np.nan
        wald = float(beta_sub @ np.linalg.solve(cov_sub, beta_sub))
    except np.linalg.LinAlgError:
        return np.nan, np.nan
    k = len(instrument_indices)
    f_stat = wald / k
    if denominator_dof < 1:
        return f_stat, np.nan
    try:
        from scipy import stats  # type: ignore[import-not-found]

        p_value = float(stats.f.sf(f_stat, k, denominator_dof))
    except Exception:
        p_value = np.nan
    return f_stat, p_value


def _parse_inference_terms(terms: list[str] | None, design_columns: pd.Index) -> list[str]:
    requested = terms or []
    if not requested:
        return []
    missing = [term for term in requested if term not in set(design_columns)]
    if missing:
        raise AnalysisError(
            f"--inference-terms references model terms not in the regression design: {missing}. "
            f"Available terms: {list(design_columns)}"
        )
    return requested
