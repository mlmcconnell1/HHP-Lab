"""Synthetic parity checks for prepared sanctuary long differences.

These checks do not validate private source joins or establish an approved study
reference; those remain in the original Python workflow until separately reviewed.
"""

from __future__ import annotations

from math import erfc, sqrt

import numpy as np
import pandas as pd
import pytest
from scipy import stats

from hhplab.recipe.loader import load_recipe
from hhplab.recipe.results_plan import plan_results
from hhplab.results.runner import replay_results
from hhplab.results.workflows import analyze_sanctuary_longdiff_robustness as analysis


def _frame() -> pd.DataFrame:
    rows = []
    states = ("CA", "CA", "NY", "NY", "TX", "TX", "PA", "PA")
    outcomes = (0.42, 0.01, 0.50, 0.04, 0.37, 0.08, 0.55, -0.02)
    for index, state in enumerate(states):
        sanctuary = int(index % 2 == 0)
        rows.append(
            {
                "msa_id": f"{index:05d}",
                "primary_state": state,
                "sanctuary": sanctuary,
                "outcome": outcomes[index],
            }
        )
    return pd.DataFrame(rows)


def test_fit_outcome_runs_all_robustness_specifications() -> None:
    outcome = analysis.OutcomeSpec("test", "outcome", "homelessness")

    result = analysis.fit_outcome(_frame(), outcome)

    assert result["specification"].tolist() == list(analysis.SPECIFICATIONS)
    assert result.set_index("specification").loc["exclude_california_hc1", "nobs"] == 6
    assert result.set_index("specification").loc["state_clustered", "state_count"] == 4


def test_add_primary_state_uses_unique_msa_mapping() -> None:
    frame = pd.DataFrame({"msa_id": ["10000"], "sanctuary": [1]})
    reference = pd.DataFrame(
        {"msa_id": ["10000", "10000"], "msa_name": ["Example, PA", "Example, PA"]}
    )

    result = analysis.add_primary_state(frame, reference)

    assert result["primary_state"].tolist() == ["PA"]


def test_add_primary_state_rejects_missing_mapping() -> None:
    frame = pd.DataFrame({"msa_id": ["10000"]})
    reference = pd.DataFrame({"msa_id": ["20000"], "msa_name": ["Example, PA"]})

    with pytest.raises(ValueError, match="missing msa_id"):
        analysis.add_primary_state(frame, reference)


def test_build_longdiff_inputs_uses_canonical_panel_and_hic_rollups(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    base = pd.DataFrame(
        {
            "msa_id": ["10000", "10000", "20000", "20000"],
            "msa_name": ["Alpha, AA", "Alpha, AA", "Beta, BB", "Beta, BB"],
            "year": [2015, 2025, 2015, 2025],
            "cohort": ["top50"] * 4,
            "population": [1000, 1100, 2000, 2200],
            "pit_sheltered": [10, 22, 40, 44],
            "log_unshelt_rate": [0.0, 0.2, 0.1, 0.4],
        }
    )
    sanctuary_path = tmp_path / "sanctuary.parquet"
    pd.DataFrame(
        {"msa_id": ["10000", "20000"], "doj_sanctuary_msa": [1, 0]}
    ).to_parquet(sanctuary_path, index=False)
    hic_path = tmp_path / "panel__msa-rollup-hic__Y2015-2025.parquet"
    pd.DataFrame(
        {
            "msa_id": ["10000", "10000", "20000", "20000"],
            "year": [2015, 2025, 2015, 2025],
            "hic_total_beds": [20, 44, 80, 88],
        }
    ).to_parquet(hic_path, index=False)
    monkeypatch.setattr(analysis, "load_pooled_base_panel", lambda: base)
    monkeypatch.setattr(analysis, "SANCTUARY_INPUT", sanctuary_path)
    monkeypatch.setattr(analysis, "HIC_ROLLUP_GLOB", str(tmp_path / "panel__*.parquet"))

    homelessness, beds, sources = analysis.build_longdiff_inputs()

    assert homelessness.set_index("msa_id").loc[
        "10000", "d_log_unshelt_rate_15_25"
    ] == pytest.approx(0.2)
    assert beds.set_index("msa_id").loc["10000", "d_log_beds_15_25"] == pytest.approx(
        np.log(2.0)
    )
    assert str(hic_path) in sources

    pd.read_parquet(hic_path).to_parquet(tmp_path / "panel__overlap.parquet", index=False)
    with pytest.raises(ValueError, match="Overlapping HIC rollups"):
        analysis.build_longdiff_inputs()


OUTCOMES = analysis.OUTCOMES


def test_workflow_uses_2015_2025_long_differences() -> None:
    assert analysis.LONGDIFF_YEARS == (2015, 2025)


def _prepared_rows() -> pd.DataFrame:
    """Prepared long differences, with nonmissing and CA-exclusion cases."""
    rng = np.random.default_rng(529)
    states = ("CA", "CA", "NY", "NY", "TX", "TX", "PA", "PA", "IL", "IL")
    rows = []
    for index, state in enumerate(states):
        sanctuary = int(index % 2 == 0)
        rows.append(
            {
                "msa_id": f"{index:05d}",
                "year": 2025,
                "primary_state": state,
                "is_california": int(state == "CA"),
                "sanctuary": sanctuary,
                "d_log_unshelt_rate_15_25": (
                    0.15 * sanctuary + 0.025 * index + rng.normal(scale=0.08)
                ),
                "d_log_shelt_rate_15_25": (
                    -0.08 * sanctuary + 0.012 * index + rng.normal(scale=0.07)
                ),
                "d_log_beds_15_25": (
                    0.11 * sanctuary - 0.01 * index + rng.normal(scale=0.09)
                ),
            }
        )
    # These are intentionally removed by the same complete-case rule in both paths.
    rows[1]["d_log_unshelt_rate_15_25"] = np.nan
    rows[4]["sanctuary"] = np.nan
    rows[7]["primary_state"] = np.nan
    return pd.DataFrame(rows)


def _recipe_data() -> dict[str, object]:
    analyses = []
    for outcome in OUTCOMES:
        for specification in analysis.SPECIFICATIONS:
            model_id = f"{outcome.name}_{specification}"
            analyses.append(
                {
                    "id": model_id,
                    "method": "regression",
                    "input": "panels.panel",
                    "sample": {
                        "require": [
                            outcome.column,
                            "sanctuary",
                            "primary_state",
                            "is_california",
                        ],
                        "drop_singletons": False,
                    },
                    "outcome": outcome.column,
                    "predictors": ["sanctuary"],
                    "inference": (
                        {"method": "clustered", "cluster_by": "primary_state"}
                        if specification == "state_clustered"
                        else {"method": "hc1"}
                    ),
                }
            )
    california_variants = [
        {
            "id": "exclude_california",
            "applies_to": [
                f"{outcome.name}_exclude_california_hc1" for outcome in OUTCOMES
            ],
            "override": {
                "sample.geographies": {
                    "exclude": {"column": "is_california", "equals": 1}
                }
            },
        }
    ]
    return {
        "version": 2,
        "id": "sanctuary-longdiff-synthetic-parity",
        "title": "Synthetic sanctuary long-difference parity",
        "authors": ["test"],
        "universe": {"range": "2015-2025"},
        "targets": [{"id": "target", "geometry": {"type": "cbsa", "vintage": 2020}}],
        "datasets": {},
        "pipelines": [{"id": "build", "target": "target", "steps": []}],
        "panels": {
            "panel": {
                "ref": {"pipeline": "build", "output": "panel"},
                "geo_key": "msa_id",
                "time_key": "year",
            }
        },
        "analyses": analyses,
        "variants": california_variants,
        "diagnostics": [],
        "findings": [],
        "results": {
            "bundle_dir": "results/{id}/{run_id}",
            "include_panels": ["panel"],
            "report": {"title": "Synthetic parity"},
        },
    }


@pytest.mark.parametrize("outcome", OUTCOMES, ids=lambda outcome: outcome.name)
@pytest.mark.parametrize("specification", analysis.SPECIFICATIONS)
def test_recipe_matches_python_membership_and_estimate(
    outcome: analysis.OutcomeSpec, specification: str
) -> None:
    frame = _prepared_rows()
    model_id = f"{outcome.name}_{specification}"
    recipe = load_recipe(_recipe_data())
    plan = plan_results(recipe, original_recipe_bytes=b"synthetic sanctuary pilot")
    replay = replay_results(
        {
            "recipe": recipe.model_dump(mode="json", by_alias=True, exclude_none=True),
            "plan": plan.to_dict(),
        },
        {"spec_hash": plan.plan_sha256},
        {"panel": frame},
    )

    python_result = (
        analysis.fit_outcome(frame, outcome)
        .set_index("specification")
        .loc[specification]
    )
    variant = (
        "exclude_california"
        if specification == "exclude_california_hc1"
        else "base"
    )
    result_key = f"{model_id}@{variant}"
    recipe_sample = replay["samples"][result_key]
    python_sample = frame.dropna(subset=[outcome.column, "sanctuary", "primary_state"])
    if specification == "exclude_california_hc1":
        python_sample = python_sample.loc[python_sample["primary_state"] != "CA"]
    recipe_members = set(recipe_sample.loc[recipe_sample.included, "msa_id"])
    assert recipe_members == set(python_sample["msa_id"])
    assert int(recipe_sample.included.sum()) == int(python_result["nobs"])

    estimate = next(
        row
        for row in replay["tables"]["regression_estimates"]
        if row["analysis"] == model_id
        and row["variant"] == variant
        and row["term"] == "sanctuary"
    )
    fit = next(
        row
        for row in replay["tables"]["regression_fit"]
        if row["analysis"] == model_id and row["variant"] == variant
    )
    assert estimate["estimate"] == pytest.approx(
        python_result["estimate"], abs=1e-10, rel=1e-8
    )
    assert fit["n"] == int(python_result["nobs"])
    # Both paths use the same HC1 / state-cluster covariance scale here. Check
    # the variance ratio explicitly so a future correction change is visible.
    assert (estimate["se"] ** 2) / (python_result["std_error"] ** 2) == pytest.approx(
        1.0, abs=1e-10, rel=1e-8
    )
    if specification == "state_clustered":
        assert fit["n_clusters"] == int(python_result["state_count"])
    # The legacy helper uses statsmodels' normal reference for robust p-values;
    # RecipeV2 uses a t reference with residual df or cluster_count - 1.
    python_normal_p = erfc(abs(float(python_result["t_stat"])) / sqrt(2.0))
    assert python_result["p_value"] == pytest.approx(
        python_normal_p, abs=1e-10, rel=1e-8
    )
    assert estimate["p"] == pytest.approx(
        2
        * stats.t.sf(
            abs(float(estimate["estimate"]) / float(estimate["se"])),
            df=float(estimate["df"]),
        ),
        abs=1e-10,
        rel=1e-8,
    )
    assert estimate["p"] != pytest.approx(python_result["p_value"], rel=1e-8)
