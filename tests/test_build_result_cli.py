"""Tests for package-controlled result replication workflows."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
from typer.testing import CliRunner

from hhplab.cli.build_cmds.results import _run_workflow_module
from hhplab.cli.main import app

runner = CliRunner()


def test_run_workflow_module_uses_structured_run_contract() -> None:
    module = SimpleNamespace(
        __name__="hhplab.results.workflows.example",
        run=lambda: {"row_count": 3, "models": [{"term": "x"}]},
        main=lambda: None,
    )

    with patch("hhplab.cli.build_cmds.results.importlib.import_module", return_value=module):
        payload = _run_workflow_module("example")

    assert payload["module"] == "hhplab.results.workflows.example"
    assert payload["stdout"] == []
    assert payload["result"] == {"row_count": 3, "models": [{"term": "x"}]}


def test_run_workflow_module_reads_legacy_summary_stdout(tmp_path) -> None:
    summary_path = tmp_path / "summary.json"
    summary_path.write_text(json.dumps({"row_count": 2}) + "\n", encoding="utf-8")

    def main() -> None:
        print(f"summary -> {summary_path}")

    module = SimpleNamespace(__name__="hhplab.results.workflows.legacy", main=main)

    with patch("hhplab.cli.build_cmds.results.importlib.import_module", return_value=module):
        payload = _run_workflow_module("legacy")

    assert payload["stdout"] == [f"summary -> {summary_path}"]
    assert payload["result"] == {"row_count": 2}


def test_run_workflow_module_coerces_numpy_scalars_so_json_dumps_succeeds() -> None:
    # Regression test: vera_hic_pit_correlations.py and
    # overdose_hic_category_correlations.py returned `year` from
    # `Series.unique()` (numpy.int64) directly in their result dicts, which
    # crashed `hhplab build result <name> --json` with an uncaught
    # `TypeError: Object of type int64 is not JSON serializable` at the final
    # json.dumps in build_result_cmd -- not caught by the per-module
    # try/except, so it surfaced as a raw traceback instead of a clean error.
    module = SimpleNamespace(
        __name__="hhplab.results.workflows.example",
        run=lambda: {
            "year": np.int64(2020),
            "r": np.float64(0.5),
            "flag": np.bool_(True),
            "years": np.array([2019, 2020]),
            "rows": [{"year": np.int64(2021), "n": 5}],
        },
        main=lambda: None,
    )

    with patch("hhplab.cli.build_cmds.results.importlib.import_module", return_value=module):
        payload = _run_workflow_module("example")

    result = payload["result"]
    assert result == {
        "year": 2020,
        "r": 0.5,
        "flag": True,
        "years": [2019, 2020],
        "rows": [{"year": 2021, "n": 5}],
    }
    assert not isinstance(result["year"], np.generic)
    # Must not raise -- this is what actually broke before the fix.
    json.dumps(payload)


@pytest.mark.parametrize("args", [["--list", "--json"], ["supply-iv", "--json"], ["--help"]])
def test_named_study_command_is_absent(args):
    result = runner.invoke(app, ["reference", "study", *args])
    assert result.exit_code == 2
    assert "No such command" in result.output


@pytest.mark.parametrize("command", ["ledger", "iv-ar", "correlate", "regress"])
def test_remaining_reference_commands_are_available(command):
    help_result = runner.invoke(app, ["reference", "--help"])
    assert help_result.exit_code == 0
    assert "study" not in help_result.output
    assert command in help_result.output
    assert runner.invoke(app, ["reference", command, "--help"]).exit_code == 0


def test_supply_module_uses_defaults_without_outer_cli_args():
    with (
        patch(
            "hhplab.results.workflows.build_supply_iv_panel.build_supply_iv_panel",
            return_value=(pd.DataFrame([{"row": 1}]), pd.DataFrame([{"row": 2}]), {}),
        ) as build_panel,
        patch(
            "hhplab.results.workflows.build_supply_iv_panel.build_top150_outputs"
        ) as build_top150,
    ):
        payload = _run_workflow_module("build_supply_iv_panel")
    assert payload["module"] == "hhplab.results.workflows.build_supply_iv_panel"
    build_panel.assert_called_once()
    build_top150.assert_called_once_with()
