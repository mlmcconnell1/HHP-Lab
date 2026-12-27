"""Contract tests for the pinned prepared_panel recipe adapter."""

import copy

import pytest

from hhplab.recipe.adapters import DatasetAdapterRegistry
from hhplab.recipe.default_dataset_adapters import (
    register_dataset_defaults,
    validate_prepared_panel_spec,
)
from hhplab.recipe.recipe_schema import DatasetSpec, FileSetSpec, GeometryRef

SHA = "a" * 64
PARENT_SHA = "b" * 64
BASE_PARAMS = {
    "sha256": SHA,
    "preparation": "bps-period-end/v1",
    "parents": [
        {"path": "inputs/source.csv", "sha256": PARENT_SHA, "source_id": "census/acs5"}
    ],
    "source_lineage": {"population": ["census/acs5"]},
}


def _spec(**overrides) -> DatasetSpec:
    values = {
        "provider": "hhplab",
        "product": "prepared_panel",
        "version": 1,
        "native_geometry": GeometryRef(type="msa", source="census_msa_2023"),
        "years": {"years": [2014]},
        "path": "inputs/prepared.parquet",
        "geo_column": "msa_id",
        "year_column": "year",
        "params": copy.deepcopy(BASE_PARAMS),
    }
    values.update(overrides)
    return DatasetSpec(**values)


def test_valid_prepared_panel_spec_and_registry_registration():
    validate_prepared_panel_spec(_spec())
    registry = DatasetAdapterRegistry()
    register_dataset_defaults(registry)
    assert ("hhplab", "prepared_panel") in registry.registered_products()
    assert registry.validate(_spec()) == []


@pytest.mark.parametrize(
    ("override", "message"),
    [
        ({"version": 2}, "version"),
        ({"path": "../prepared.parquet"}, "project-relative"),
        ({"path": "C:\\tmp\\prepared.parquet"}, "project-relative"),
        ({"path": "inputs/prepared.csv"}, "parquet"),
        ({"geo_column": None}, "geo_column"),
        ({"year_column": "  "}, "year_column"),
        ({"year_column": "msa_id"}, "distinct"),
        ({"years": None}, "years"),
        ({"years": {"years": []}}, "integer years"),
        ({"optional": True}, "optional"),
        (
            {
                "file_set": FileSetSpec(
                    path_template="inputs/{year}.parquet",
                    segments=[
                        {"years": {"years": [2014]}, "geometry": {"type": "msa"}}
                    ],
                )
            },
            "file_set",
        ),
    ],
    ids=[
        "version", "traversal", "absolute", "wrong-suffix", "geo-column",
        "year-column", "same-key-column", "years", "empty-years", "optional",
        "file-set",
    ],
)
def test_rejects_invalid_dataset_contract_fields(override, message):
    with pytest.raises(ValueError, match=message):
        validate_prepared_panel_spec(_spec(**override))


@pytest.mark.parametrize(
    ("key", "value", "message"),
    [
        ("sha256", "A" * 64, "sha256"),
        ("preparation", "prepared panel", "versioned"),
        ("preparation", " bps/v1", "versioned"),
        ("parents", [], "nonempty"),
        (
            "parents",
            [{"path": "../input.csv", "sha256": PARENT_SHA, "source_id": "census/acs5"}],
            "project-relative",
        ),
        (
            "parents",
            [{"path": "inputs/prepared.parquet", "sha256": PARENT_SHA, "source_id": "census/acs5"}],
            "differ",
        ),
        ("parents", [{"path": "input.csv", "sha256": "bad", "source_id": "census/acs5"}], "sha256"),
        (
            "parents",
            [{"path": "input.csv", "sha256": PARENT_SHA, "source_id": "Census ACS5"}],
            "canonical",
        ),
        ("source_lineage", {}, "source_lineage"),
        ("source_lineage", {"population": []}, "nonempty"),
        ("source_lineage", {"population": ["hud/pit"]}, "declared parent"),
        ("unexpected", "value", "unsupported"),
    ],
    ids=[
        "sha-case", "unversioned-preparation", "whitespace-preparation", "no-parents",
        "parent-traversal", "same-parent-path", "parent-digest", "source-id",
        "empty-lineage", "empty-measure-lineage", "unknown-lineage-parent", "unknown-param",
    ],
)
def test_rejects_invalid_provenance_params(key, value, message):
    params = copy.deepcopy(BASE_PARAMS)
    params[key] = value
    with pytest.raises(ValueError, match=message):
        validate_prepared_panel_spec(_spec(params=params))


@pytest.mark.parametrize(
    ("period", "years", "valid"),
    [
        ([2010, 2014], [2014], True),
        ([2010, 2014], [2010, 2014], False),
        ([2014, 2010], [2010], False),
        ([2010, 2014.0], [2014], False),
    ],
    ids=["period-end", "must-be-single-year", "reversed", "integer-years-only"],
)
def test_reference_period_declares_its_single_end_year(period, years, valid):
    params = copy.deepcopy(BASE_PARAMS)
    params["reference_period"] = period
    spec = _spec(params=params, years={"years": years})
    if valid:
        validate_prepared_panel_spec(spec)
    else:
        with pytest.raises(ValueError, match="reference_period"):
            validate_prepared_panel_spec(spec)
