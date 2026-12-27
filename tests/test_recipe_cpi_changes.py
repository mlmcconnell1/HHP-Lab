from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
from pydantic import ValidationError

from hhplab.recipe.executor import panel as panel_executor
from hhplab.recipe.executor.core import ExecutorError
from hhplab.recipe.recipe_schema import (
    CpiChangesPolicy,
    JoinStep,
    PanelPolicy,
    RecipeV1,
)

_SHA256 = "a" * 64
_OUTPUTS = [
    "cpi_rent_change",
    "cpi_inflation",
    "cpi_real_rent_change",
    "cpi_start_year",
    "cpi_end_year",
    "cpi_area_code",
    "cpi_status",
    "cpi_match_status",
    "cpi_inflation_status",
]


def _policy(**overrides: object) -> PanelPolicy:
    values: dict[str, object] = {"path": "data/cpi-annual.parquet", "sha256": _SHA256}
    values.update(overrides)
    return PanelPolicy(cpi_changes=CpiChangesPolicy(**values))


@pytest.mark.parametrize(
    ("geo_type", "panel_columns", "expected_anchor"),
    [
        ("msa", ["msa_id", "year"], "msa_id"),
        ("metro", ["cbsa_code", "geo_id", "year"], "cbsa_code"),
        ("metro", ["metro_id", "geo_id", "year"], "metro_id"),
        ("augmented_msa", ["geo_id", "year"], "geo_id"),
    ],
)
def test_apply_cpi_changes_uses_effective_default_anchor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    geo_type: str,
    panel_columns: list[str],
    expected_anchor: str,
) -> None:
    cpi_path = tmp_path / "data" / "cpi-annual.parquet"
    cpi_path.parent.mkdir()
    cpi_path.touch()
    policy = _policy().cpi_changes
    assert policy is not None
    source = pd.DataFrame({column: [1] for column in panel_columns})
    annual = pd.DataFrame({"fixture": [1]})
    annual.attrs["cpi_release"] = {"vintage": "fixture"}
    result = source.assign(cpi_inflation=0.03)
    coverage = {"panel_rows": 1, "coverage": {"inflation": 1}}
    load_snapshot = Mock(return_value=annual)
    apply_changes = Mock(return_value=(result, coverage))
    monkeypatch.setattr(
        "hhplab.sources.bls.cpi.snapshot.load_cpi_snapshot", load_snapshot
    )
    monkeypatch.setattr(
        "hhplab.sources.bls.cpi.panel.apply_cpi_changes", apply_changes
    )
    record_asset = Mock()
    monkeypatch.setattr(panel_executor, "_record_panel_policy_asset", record_asset)
    ctx = SimpleNamespace(project_root=tmp_path)

    actual, summary = panel_executor._apply_cpi_changes(
        source,
        policy=PanelPolicy(cpi_changes=policy),
        ctx=ctx,
        target_geo_type=geo_type,
    )

    assert actual is result
    assert summary is not None
    assert summary["schema_version"] == "cpi-changes/1"
    assert summary["source_ids"] == ["bls/cpi_u_all_items", "bls/cpi_u_local_rent"]
    assert summary["path"] == "data/cpi-annual.parquet"
    assert summary["sha256"] == _SHA256
    assert summary["mode"] == "historical"
    assert summary["anchor_column"] == expected_anchor
    assert summary["year_column"] == "year"
    assert summary["year_offset"] == -1
    assert summary["output_columns"] == ["cpi_inflation"]
    assert summary["coverage"] == coverage
    load_snapshot.assert_called_once_with(cpi_path, _SHA256)
    apply_changes.assert_called_once_with(
        source,
        annual,
        anchor_column=expected_anchor,
        year_column="year",
        counties_column=None,
        start_counties_column=None,
        mode="historical",
        year_offset=-1,
        nominal_column=None,
    )
    record_asset.assert_called_once_with(ctx, cpi_path, role="cpi_changes_snapshot")


def test_apply_cpi_changes_preserves_explicit_anchor_and_county_columns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cpi_path = tmp_path / "cpi.parquet"
    cpi_path.touch()
    policy = _policy(
        anchor_column="cbsa_code",
        counties_column="end_counties",
        start_counties_column="start_counties",
        nominal_column="rent_change",
        mode="legacy_prices",
        year_offset=0,
    ).cpi_changes
    assert policy is not None
    panel = pd.DataFrame(
        {
            "cbsa_code": ["12345"],
            "year": [2020],
            "end_counties": ["01001"],
            "start_counties": ["01003"],
            "rent_change": [0.05],
        }
    )
    apply_changes = Mock(
        return_value=(panel.assign(cpi_real_change=0.02), {"panel_rows": 1})
    )
    annual = pd.DataFrame()
    annual.attrs["cpi_release"] = {"vintage": "fixture"}
    monkeypatch.setattr(
        "hhplab.sources.bls.cpi.snapshot.load_cpi_snapshot",
        Mock(return_value=annual),
    )
    monkeypatch.setattr(
        "hhplab.sources.bls.cpi.panel.apply_cpi_changes", apply_changes
    )
    monkeypatch.setattr(panel_executor, "_record_panel_policy_asset", Mock())

    _, summary = panel_executor._apply_cpi_changes(
        panel,
        policy=PanelPolicy(cpi_changes=policy),
        ctx=SimpleNamespace(project_root=tmp_path),
        target_geo_type="metro",
    )

    assert summary is not None
    assert summary["anchor_column"] == "cbsa_code"
    assert summary["counties_column"] == "end_counties"
    assert summary["start_counties_column"] == "start_counties"
    assert summary["nominal_column"] == "rent_change"
    assert summary["output_columns"] == ["cpi_real_change"]
    assert apply_changes.call_count == 1
    args, kwargs = apply_changes.call_args
    assert args[0] is panel
    pd.testing.assert_frame_equal(args[1], pd.DataFrame())
    assert kwargs == {
        "anchor_column": "cbsa_code",
        "year_column": "year",
        "counties_column": "end_counties",
        "start_counties_column": "start_counties",
        "mode": "legacy_prices",
        "year_offset": 0,
        "nominal_column": "rent_change",
    }


def test_explicit_missing_anchor_is_an_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    policy = _policy(anchor_column="cbsa_code").cpi_changes
    assert policy is not None
    monkeypatch.setattr(
        "hhplab.sources.bls.cpi.snapshot.load_cpi_snapshot", Mock()
    )
    with pytest.raises(ExecutorError, match="missing panel columns.*cbsa_code"):
        panel_executor._apply_cpi_changes(
            pd.DataFrame({"geo_id": ["12345"], "year": [2020]}),
            policy=PanelPolicy(cpi_changes=policy),
            ctx=SimpleNamespace(project_root=tmp_path),
            target_geo_type="msa",
        )


@pytest.mark.parametrize(
    "overrides",
    [
        {"path": "../outside.parquet"},
        {"path": "/absolute.parquet"},
        {"sha256": "A" * 64},
        {"year_offset": True},
        {"year_offset": "-1"},
        {"counties_column": "footprint", "start_counties_column": "footprint"},
    ],
)
def test_cpi_changes_policy_rejects_invalid_configuration(
    overrides: dict[str, object],
) -> None:
    values = {"path": "data/cpi.parquet", "sha256": _SHA256}
    values.update(overrides)
    with pytest.raises(ValidationError):
        CpiChangesPolicy(**values)


def test_none_cpi_changes_policy_is_excluded_from_serialized_panel_policy() -> None:
    assert "cpi_changes" not in PanelPolicy().model_dump()


def test_prepared_panel_rejection_is_scoped_to_cpi_target_pipeline() -> None:
    recipe = RecipeV1.model_construct(
        targets=[
            SimpleNamespace(
                id="cpi_target",
                panel_policy=SimpleNamespace(cpi_changes=object()),
            ),
            SimpleNamespace(id="other_target", panel_policy=None),
        ],
        datasets={
            "prepared": SimpleNamespace(provider="hhplab", product="prepared_panel"),
            "source": SimpleNamespace(provider="hud", product="pit"),
        },
        pipelines=[
            SimpleNamespace(target="cpi_target", steps=[JoinStep(datasets=["source"])]),
            SimpleNamespace(target="other_target", steps=[JoinStep(datasets=["prepared"])]),
        ],
    )

    assert recipe._validate_cpi_changes_not_prepared_panel() is recipe


def test_prepared_panel_is_rejected_when_used_by_cpi_target_pipeline() -> None:
    recipe = RecipeV1.model_construct(
        targets=[
            SimpleNamespace(
                id="cpi_target",
                panel_policy=SimpleNamespace(cpi_changes=object()),
            ),
        ],
        datasets={
            "prepared": SimpleNamespace(provider="hhplab", product="prepared_panel"),
        },
        pipelines=[
            SimpleNamespace(target="cpi_target", steps=[JoinStep(datasets=["prepared"])]),
        ],
    )

    with pytest.raises(ValueError, match="prepared_panel dataset.*prepared"):
        recipe._validate_cpi_changes_not_prepared_panel()
