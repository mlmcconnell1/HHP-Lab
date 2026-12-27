"""Guard the frozen historical workflow inventory and recovery guidance."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from importlib import import_module
from pathlib import Path

import pytest

INVENTORY_PATH = Path(__file__).parents[1] / "docs" / "reference-study-workflows.md"

FROZEN_MODULE_ORDER = (
    "generate_top50_msa_coc_pit_contract_rent_2010_2020",
    "build_poverty_longitudinal_panel",
    "build_irs_migration_pooled_panel",
    "build_supply_iv_panel",
    "build_vera_hic_pit_panel",
    "build_vera_hic_pit_longitudinal",
    "build_vera_hic_pit_longitudinal_pooled",
    "vera_hic_pit_correlations",
    "build_overdose_lag_panel",
    "overdose_hic_category_correlations",
    "build_renter_household_share_composition_panel",
    "build_household_size_composition_panel",
    "build_recent_mover_income_composition_panel",
    "build_local_income_composition_panel",
    "build_employment_labor_force_composition_panel",
    "build_income_inequality_composition_panel",
    "build_housing_cost_burden_composition_panel",
    "build_noncompositional_rent_population_panel",
    "build_subsidized_housing_stock_panel",
    "build_eviction_rate_timing_panel",
    "build_qcew_labor_market_panel",
    "build_bps_valuation_benchmark",
    "build_bps_valuation_rent_channel",
    "analyze_composition_rent_population_robustness",
    "analyze_noncompositional_rent_population_robustness",
    "analyze_core_rent_shock_state_year_fe",
    "analyze_sanctuary_longdiff_robustness",
    "analyze_overdose_psh_state_year_robustness",
    "analyze_rent_growth_r2_decomposition",
)

FROZEN_WORKFLOWS = {
    "all-documented-results": FROZEN_MODULE_ORDER,
    "bps-valuation-benchmark": ("build_bps_valuation_benchmark",),
    "bps-valuation-rent-channel": ("build_bps_valuation_rent_channel",),
    "composition-rent-population": (
        "build_renter_household_share_composition_panel",
        "build_household_size_composition_panel",
        "build_recent_mover_income_composition_panel",
        "build_local_income_composition_panel",
        "build_employment_labor_force_composition_panel",
        "build_income_inequality_composition_panel",
        "build_housing_cost_burden_composition_panel",
        "analyze_composition_rent_population_robustness",
    ),
    "composition-rent-population-robustness": (
        "analyze_composition_rent_population_robustness",
    ),
    "core-rent-shock-state-year-fe": ("analyze_core_rent_shock_state_year_fe",),
    "employment-labor-force-composition": (
        "build_employment_labor_force_composition_panel",
    ),
    "eviction-rate-timing": ("build_eviction_rate_timing_panel",),
    "household-size-composition": ("build_household_size_composition_panel",),
    "housing-cost-burden-composition": (
        "build_housing_cost_burden_composition_panel",
    ),
    "income-inequality-composition": ("build_income_inequality_composition_panel",),
    "irs-migration-pooled": ("build_irs_migration_pooled_panel",),
    "local-income-composition": ("build_local_income_composition_panel",),
    "noncompositional-rent-population": (
        "build_noncompositional_rent_population_panel",
        "analyze_noncompositional_rent_population_robustness",
    ),
    "overdose-hic": (
        "build_overdose_lag_panel",
        "overdose_hic_category_correlations",
    ),
    "overdose-hic-category-correlations": ("overdose_hic_category_correlations",),
    "overdose-lag": ("build_overdose_lag_panel",),
    "overdose-psh-state-year-robustness": (
        "build_overdose_lag_panel",
        "analyze_overdose_psh_state_year_robustness",
    ),
    "poverty-longitudinal": ("build_poverty_longitudinal_panel",),
    "qcew-labor-market": ("build_qcew_labor_market_panel",),
    "recent-mover-income-composition": (
        "build_recent_mover_income_composition_panel",
    ),
    "rent-growth-r2-decomposition": ("analyze_rent_growth_r2_decomposition",),
    "renter-household-share-composition": (
        "build_renter_household_share_composition_panel",
    ),
    "sanctuary-longdiff-robustness": ("analyze_sanctuary_longdiff_robustness",),
    "subsidized-housing-stock": ("build_subsidized_housing_stock_panel",),
    "supply-iv": ("build_supply_iv_panel",),
    "top50-msa-coc-pit-contract-rent-2010-2020": (
        "generate_top50_msa_coc_pit_contract_rent_2010_2020",
    ),
    "vera-hic-pit": (
        "build_vera_hic_pit_panel",
        "build_vera_hic_pit_longitudinal",
        "build_vera_hic_pit_longitudinal_pooled",
        "vera_hic_pit_correlations",
    ),
    "vera-hic-pit-correlations": ("vera_hic_pit_correlations",),
    "vera-hic-pit-longitudinal": ("build_vera_hic_pit_longitudinal",),
    "vera-hic-pit-longitudinal-pooled": (
        "build_vera_hic_pit_longitudinal_pooled",
    ),
    "vera-hic-pit-panel": ("build_vera_hic_pit_panel",),
}


def _inventory_rows() -> dict[str, tuple[list[str], str, str]]:
    text = INVENTORY_PATH.read_text(encoding="utf-8")
    inventory = text.split("## Frozen historical inventory", maxsplit=1)[1]
    inventory = inventory.split("\n\nThe unique module order", maxsplit=1)[0]
    rows: dict[str, tuple[list[str], str, str]] = {}
    for line in inventory.splitlines():
        if not line.startswith("| `"):
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        assert len(cells) == 4, line
        name = cells[0].strip("`")
        modules = (
            list(FROZEN_MODULE_ORDER)
            if cells[1] == "all 29 modules, in the order below"
            else [module.strip(" `") for module in cells[1].split(",")]
        )
        command = cells[2].strip("`")
        evidence = cells[3]
        rows[name] = (modules, command, evidence)
    return rows


@pytest.mark.parametrize("workflow_name", sorted(FROZEN_WORKFLOWS))
def test_documented_workflow_mapping_is_frozen(workflow_name: str) -> None:
    row = _inventory_rows()[workflow_name]
    modules, command, evidence = row

    assert modules == list(FROZEN_WORKFLOWS[workflow_name])
    assert command == (
        "HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study "
        f"{workflow_name} --json"
    )
    assert evidence


@pytest.mark.parametrize("module", FROZEN_MODULE_ORDER)
def test_retained_module_has_structured_contract(module):
    assert callable(import_module(f"hhplab.results.workflows.{module}").run)


def test_inventory_pins_9081c47_and_all_32_discovery_names() -> None:
    text = INVENTORY_PATH.read_text(encoding="utf-8")
    rows = _inventory_rows()

    assert "\n".join(FROZEN_MODULE_ORDER) in text
    assert "source commit `9081c47`" in text
    assert list(rows) == sorted(FROZEN_WORKFLOWS)
    assert len(rows) == 32
    assert len(set(FROZEN_MODULE_ORDER)) == 29
    assert "docs/historical-baselines.md" in text


def test_lookup_covers_every_name_and_retained_module():
    lookup = INVENTORY_PATH.read_text().split("## Frozen historical inventory")[0]
    entries = [line.split("|") for line in lookup.splitlines() if line.startswith("| `")]
    assert sorted(row[1].strip(" `") for row in entries) == sorted(FROZEN_WORKFLOWS)
    for row in entries:
        for check in row[2].strip().split(", "):
            assert Path(__file__).with_name(f"test_historical_{check}.py").is_file()
    assert set(FROZEN_MODULE_ORDER) == {
        module for name, modules in FROZEN_WORKFLOWS.items()
        if name != "all-documented-results" for module in modules
    }
    for modules in FROZEN_WORKFLOWS.values():
        assert tuple(sorted(set(modules), key=FROZEN_MODULE_ORDER.index)) == modules


def test_archived_aggregate_handoffs():
    vintage = os.getenv("HHPLAB_HISTORICAL_VINTAGE_DIR")
    if not vintage:
        pytest.skip("provide the private historical vintage to audit aggregate handoffs")
    root = Path(vintage)
    steps = json.loads((root / "all.json").read_text())["steps"]
    outputs, findings = [], []
    for module, step in zip(FROZEN_MODULE_ORDER, steps, strict=True):
        assert step["module"] == f"hhplab.results.workflows.{module}"
        assert step["script"] == f"scripts/{module}.py"
        result = step["result"]
        if module == "build_supply_iv_panel":
            assert len(result["manifests"]) == 3
            for manifest in result["manifests"]:
                outputs.extend([manifest["fd_path"], manifest["longdiff_path"]])
        else:
            outputs.extend(result["outputs"].values())
        if "finding_sidecar" in step:
            path = Path(step["finding_sidecar"])
            assert path.name == f"all-documented-results__{module}.finding.json"
            assert json.loads(path.read_text())
            findings.append(path)
    assert len(findings) == 15
    paths = [root / str(path).removeprefix("outputs/") for path in outputs]
    assert len(paths) == len(set(paths)) == 113
    for path in paths:
        assert path.is_relative_to(root) and path.is_file(), path


def test_historical_hic_inputs_follow_isolated_output_root(tmp_path: Path) -> None:
    # Workflow modules resolve their paths when first imported.
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from hhplab.results.workflows import analyze_sanctuary_longdiff_robustness as s, "
            "build_overdose_lag_panel as o; "
            "print(s.HIC_ROLLUP_GLOB); print(o.HIC_BY_CATEGORY_GLOB)",
        ],
        env={**os.environ, "HHPLAB_OUTPUT_ROOT": str(tmp_path)},
        capture_output=True,
        text=True,
        check=True,
    )
    expected = tmp_path / "overdose_lag/hic_by_category/panel__msa-rollup-hic__*.parquet"
    assert result.stdout.splitlines() == [str(expected), str(expected)]


def test_missing_input_recovery_describes_cli_evidence_and_replay() -> None:
    text = INVENTORY_PATH.read_text(encoding="utf-8")

    assert "## Recovering a missing input" in text
    for field in (
        "`workflow`",
        "`failed_module`",
        "`failed_script`",
        "`error`",
        "`completed_steps`",
    ):
        assert field in text
    assert "hhplab status --json" in text
    assert "Re-run the same workflow command" in text
