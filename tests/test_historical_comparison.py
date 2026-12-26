"""Repeatable synthetic parity checks for historical Results bundles.

Truth table:

| fixture | rows on both sides | expected result |
|---|---:|---|
| same-size sample with a different member | 2 | reproducibility failure |
| same estimate with changed standard error | 1 | reproducibility failure |
| required result table absent from replay | 0 | missing-output failure |

These fixtures test verifier behavior only. They do not certify any study or
replace private comparisons against retained historical inputs and outputs.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from hhplab.results.verify import verify_bundle
from tests.test_results_verify import (
    BASE_TABLES,
    ENVIRONMENT,
    _json_bytes,
    _make_bundle,
    _refresh_inventory,
    _replay,
    _write,
)

SAMPLE_CONTEXT = "fit@base"
SAMPLE_ROWS = pd.DataFrame(
    {
        "geo_id": ["A", "B"],
        "year": [2020, 2021],
        "included": [True, False],
        "reason": [None, "excluded_by_mask"],
        "sample_source": [SAMPLE_CONTEXT, SAMPLE_CONTEXT],
    }
)
ESTIMATE = {
    "analysis": "fit",
    "variant": "base",
    "term": "rent_growth",
    "base_term": "rent_growth",
    "role": "predictor",
    "estimate": 0.25,
    "se": 0.1,
    "df": 8.0,
    "ci_lo": 0.02,
    "ci_hi": 0.48,
    "ci_level": 0.95,
    "ci_method": "wald",
    "p": 0.04,
    "p_status": "available",
    "p_reason": None,
    "inference_method": "hc1",
}


def _replay_with(*, samples: dict[str, list[dict[str, Any]]] | None = None, tables=None):
    base = _replay(tables=tables)

    def replay(resolved, execution, panels):
        return {**base(resolved, execution, panels), "samples": samples or {}}

    return replay


def test_identical_membership_estimates_and_uncertainty_pass_reproduction(tmp_path: Path) -> None:
    tables = BASE_TABLES | {"regression_estimates": [ESTIMATE]}
    bundle = _make_bundle(tmp_path / "bundle", tables=tables)

    report = verify_bundle(
        bundle,
        replay=_replay_with(tables=tables),
        current_environment=ENVIRONMENT,
    )

    assert report.integrity == "pass"
    assert report.reproducibility == "pass"
    assert report.differences == ()


def _add_sample_artifact(bundle: Path, rows: pd.DataFrame) -> None:
    path = bundle / "samples" / f"{SAMPLE_CONTEXT}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    rows.to_parquet(path, index=False)
    execution_path = bundle / "recipe" / "execution.json"
    execution = json.loads(execution_path.read_text(encoding="utf-8"))
    execution["samples"] = {SAMPLE_CONTEXT: f"samples/{SAMPLE_CONTEXT}.parquet"}
    _write(execution_path, _json_bytes(execution))
    _refresh_inventory(bundle)


@pytest.mark.parametrize(
    ("column", "replacement"),
    [
        pytest.param("geo_id", "C", id="changed-member"),
        pytest.param("year", 2022, id="changed-join-year"),
        pytest.param("reason", "missing_value", id="changed-exclusion"),
    ],
)
def test_equal_sample_counts_with_different_records_fail_reproduction(
    tmp_path: Path, column: str, replacement: str | int
) -> None:
    bundle = _make_bundle(tmp_path / "bundle")
    _add_sample_artifact(bundle, SAMPLE_ROWS)
    replay_rows = SAMPLE_ROWS.copy()
    replay_rows.loc[1, column] = replacement

    report = verify_bundle(
        bundle,
        replay=_replay_with(samples={SAMPLE_CONTEXT: replay_rows.to_dict(orient="records")}),
        current_environment=ENVIRONMENT,
    )

    assert report.integrity == "pass"
    assert report.reproducibility == "fail"
    assert any(item["path"].startswith("samples/fit@base") for item in report.differences)


def test_changed_standard_error_fails_reproduction(tmp_path: Path) -> None:
    bundled = BASE_TABLES | {"regression_estimates": [ESTIMATE]}
    replayed_estimate = {**ESTIMATE, "se": 0.11}
    replayed = BASE_TABLES | {"regression_estimates": [replayed_estimate]}
    bundle = _make_bundle(tmp_path / "bundle", tables=bundled)

    report = verify_bundle(
        bundle,
        replay=_replay_with(tables=replayed),
        current_environment=ENVIRONMENT,
    )

    assert report.integrity == "pass"
    assert report.reproducibility == "fail"
    assert any(
        item["path"].endswith(".se") and item["reason"] == "numeric_value_differs"
        for item in report.differences
    )


def test_missing_result_table_is_reported_as_missing_output(tmp_path: Path) -> None:
    bundled = dict(BASE_TABLES)
    bundled.pop("correlations")
    bundle = _make_bundle(tmp_path / "bundle", tables=bundled)

    report = verify_bundle(
        bundle,
        replay=_replay(),
        current_environment=ENVIRONMENT,
    )

    assert report.integrity == "pass"
    assert report.reproducibility == "fail"
    assert any(
        item["path"] == "results/results.json:correlations"
        and item["reason"] == "missing_copy"
        for item in report.differences
    )
