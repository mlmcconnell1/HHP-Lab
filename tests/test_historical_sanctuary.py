"""Synthetic roundtrip coverage for the historical sanctuary pilot.

The opt-in private run uses the retained 50-MSA panel and is deliberately
separate from this synthetic contract test. It must not publish study values.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import pandas as pd
import pytest
import yaml
from scipy import stats

from hhplab.recipe.loader import load_recipe
from hhplab.results.runner import run_results
from hhplab.results.verify import verify_bundle
from hhplab.results.workflows import analyze_sanctuary_longdiff_robustness as reference
from tests.test_analyze_sanctuary_longdiff_robustness import _recipe_data
from tests.test_results_runner import _recipe

SYNTHETIC_PANEL = pd.DataFrame(
    {
        "geo_id": ["01", "02", "03", "04", "05", "06"],
        "year": [2025] * 6,
        "sanctuary": [0, 0, 0, 1, 1, 1],
        "growth": [0.1, 0.2, 0.0, 0.6, 0.7, 0.5],
    }
)


def _sanctuary_recipe():
    data = _recipe().model_dump(mode="json", by_alias=True, exclude_none=True)
    data["id"] = "historical-sanctuary-roundtrip-test"
    data["title"] = "Synthetic historical sanctuary roundtrip"
    fit = data["analyses"][0]
    fit.update(
        input="panels.panel",
        outcome="growth",
        predictors=["sanctuary"],
        inference={"method": "hc1"},
    )
    return data


def test_synthetic_sanctuary_results_bundle_roundtrips(tmp_path: Path) -> None:
    data = _sanctuary_recipe()
    result = run_results(
        load_recipe(data),
        original_recipe_bytes=yaml.safe_dump(data).encode(),
        outputs_root=tmp_path,
        panel_frames={"panel": SYNTHETIC_PANEL},
        private=True,
    )

    bundle = Path(result["bundle_path"])
    report = verify_bundle(bundle)
    assert report.integrity == "pass", report
    assert report.reproducibility == "pass", report
    included = pd.read_parquet(bundle / "samples/fit@base.parquet")
    assert set(included.loc[included.included, "geo_id"]) == set(SYNTHETIC_PANEL.geo_id)
    estimates = pd.read_parquet(bundle / "results/regression_estimates.parquet")
    sanctuary = estimates.loc[
        estimates.term.eq("sanctuary") & estimates.variant.eq("base")
    ]
    assert len(sanctuary) == 1
    assert sanctuary.iloc[0].estimate > 0


@pytest.mark.skipif(
    not os.environ.get("HHPLAB_SANCTUARY_PRIVATE_ROOT"),
    reason="set HHPLAB_SANCTUARY_PRIVATE_ROOT to a fresh private directory",
)
def test_private_sanctuary_reference_bundle_verifies() -> None:
    destination = Path(os.environ["HHPLAB_SANCTUARY_PRIVATE_ROOT"])
    destination.mkdir(mode=0o700, exist_ok=False)
    homelessness, beds, sources = reference.build_longdiff_inputs()
    frame = homelessness.merge(
        beds, on=["msa_id", "msa_name", "sanctuary"], how="outer", validate="one_to_one"
    )
    frame = reference.add_primary_state(frame, pd.read_parquet(reference.MSA_PANEL_INPUT))
    frame["year"] = reference.LONGDIFF_YEARS[-1]
    frame["is_california"] = frame.primary_state.eq("CA").astype(int)
    data = _recipe_data()
    data.update(id="sanctuary-longdiff-review", title="Sanctuary long differences")
    data["authors"] = ["HHP-Lab"]
    data["targets"][0]["geometry"] = {"type": "msa", "source": "census_msa_2023"}
    data["results"]["report"]["title"] = data["title"]
    result = run_results(
        load_recipe(data),
        original_recipe_bytes=yaml.safe_dump(data).encode(),
        outputs_root=destination,
        panel_frames={"panel": frame},
        private=True,
    )
    bundle = Path(result["bundle_path"])
    report = verify_bundle(bundle)
    assert report.integrity == "pass", report
    assert report.reproducibility == "pass", report
    manifest = json.loads((bundle / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["execution_status"] == "complete"
    table = pd.read_parquet(bundle / "results/regression_estimates.parquet")
    estimates = table.loc[table.term.eq("sanctuary")].set_index(["analysis", "variant"])
    fits = pd.read_parquet(bundle / "results/regression_fit.parquet").set_index(
        ["analysis", "variant"]
    )
    legacy = pd.read_parquet(reference.RESULTS_PARQUET)
    assert set(zip(legacy.outcome, legacy.specification, strict=True)) == {
        (outcome.name, spec)
        for outcome in reference.OUTCOMES
        for spec in reference.SPECIFICATIONS
    }
    comparisons = {}
    for row in legacy.itertuples():
        model = f"{row.outcome}_{row.specification}"
        variant = "exclude_california" if row.california_excluded else "base"
        key = f"{model}@{variant}"
        sample = pd.read_parquet(bundle / f"samples/{key}.parquet")
        eligible = frame.dropna(subset=[row.outcome_column, "sanctuary", "primary_state"])
        if row.california_excluded:
            eligible = eligible[eligible.primary_state.ne("CA")]
        included = sample.loc[sample.included]
        assert set(included.msa_id) == set(eligible.msa_id)
        assert set(sample.msa_id) == set(frame.msa_id)
        fit = fits.loc[(model, variant)]
        assert len(included) == row.nobs == fit["n"]
        if row.specification == "state_clustered":
            assert fit.n_clusters == row.state_count == eligible.primary_state.nunique()
        estimate = estimates.loc[(model, variant)]
        assert estimate.estimate == pytest.approx(row.estimate, abs=1e-10, rel=1e-8)
        assert estimate.se == pytest.approx(row.std_error, abs=1e-10, rel=1e-8)
        assert estimate.p == pytest.approx(2 * stats.t.sf(abs(row.t_stat), estimate.df))
        comparisons[key] = {
            "n": row.nobs, "normal_p": row.p_value, "t_p": float(estimate.p),
            "df": float(estimate.df), "crosses_05": bool((estimate.p < .05) != (row.p_value < .05)),
        }
    files = [*map(Path, sources), reference.RESULTS_PARQUET, bundle / "manifest.json"]
    evidence = {
        "digests": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in files},
        "models": comparisons,
    }
    (destination / "comparison.json").write_text(json.dumps(evidence, indent=2) + "\n")
