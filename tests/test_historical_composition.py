"""Rebuild the seven approved composition panels and replay their primary models."""

import hashlib
import os
from functools import partial
from importlib import import_module
from pathlib import Path

import pandas as pd
import pytest

from hhplab.results.workflows import build_household_size_composition_panel as household
from hhplab.results.workflows._paths import write_result_parquet
from tests.test_historical_poverty import APPROVED_COHORT_SHA256
from tests.test_historical_prepared_regressions import check_fd_screen

CHANNELS = (
    "employment_labor_force", "household_size", "housing_cost_burden", "income_inequality",
    "local_income", "recent_mover_income", "renter_household_share",
)
COHORTS = {
    "top50": "top50_msa_longitudinal_2010_2025.parquet",
    "rank51_150": (
        "msa_rank51_150_replication/panel__msa_rank51_150__Y2015-2025@Mcensusmsa2023.parquet"
    ),
}
KEYS = ["msa_id", "year"]


@pytest.fixture(scope="module")
def composition_inputs():
    vintage = os.getenv("HHPLAB_HISTORICAL_VINTAGE_DIR")
    window = os.getenv("HHPLAB_HISTORICAL_WINDOW_DIR")
    output = os.getenv("HHPLAB_HISTORICAL_COMPOSITION_OUTPUTS")
    if not (vintage and window and output):
        pytest.skip("set historical VINTAGE_DIR, WINDOW_DIR and fresh COMPOSITION_OUTPUTS")
    root = Path(output).resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    sources = {key: Path(vintage).resolve() / path for key, path in COHORTS.items()}
    hashes = {key: hashlib.sha256(path.read_bytes()).hexdigest() for key, path in sources.items()}
    assert hashes == APPROVED_COHORT_SHA256
    pooled = pd.concat([pd.read_parquet(path) for path in sources.values()], ignore_index=True)
    assert len(pooled) == 1750 and not pooled.duplicated(KEYS).any()
    assert not pooled.year.eq(2021).any()
    assert pooled.loc[pooled.year < 2015, "msa_id"].nunique() == 50
    panel = root / "approved-cohorts.parquet"
    write_result_parquet(pooled, panel, index=False, extra={"input_sha256": hashes})
    return root, Path(window).resolve() / "composition_rent_population", panel


@pytest.mark.parametrize("channel", CHANNELS)
def test_composition_cli(channel, composition_inputs, monkeypatch):
    root, reference, panel = composition_inputs
    stem = f"{channel}_composition"
    builder = import_module(f"hhplab.results.workflows.build_{stem}_panel")
    loader = partial(household.load_pooled_base_panel, panel)
    monkeypatch.setattr(builder, "load_pooled_base_panel", loader)
    levels = builder.build_levels_panel()
    fd = levels.loc[levels.year_gap.eq(1)].copy()
    assert len(levels) == 1750 and len(fd) == 1450
    for suffix, actual in (("levels", levels), ("fd", fd)):
        expected = pd.read_parquet(reference / f"{stem}_{suffix}.parquet")
        pd.testing.assert_frame_equal(
            actual.sort_values(KEYS).reset_index(drop=True),
            expected.sort_values(KEYS).reset_index(drop=True),
            check_exact=True,
        )
    parent = root / f"{stem}_fd.parquet"
    write_result_parquet(fd, parent, index=False, extra={
        "cohort_sha256": hashlib.sha256(panel.read_bytes()).hexdigest(),
    })
    models = [
        (spec.name, spec.outcome, spec.predictors, getattr(spec, "fixed_effects", ("year",))[0])
        for spec in builder._model_specs()
    ]
    estimates = pd.read_parquet(reference / f"{stem}_fd_regressions.parquet")
    assert {(name, term) for name, _, predictors, _ in models for term in predictors} == set(
        zip(estimates.model, estimates.term, strict=True)
    )
    check_fd_screen(
        root / channel, channel.replace("_", "-"), parent, models, estimates,
        lambda frame, column: frame[column], monkeypatch,
    )
