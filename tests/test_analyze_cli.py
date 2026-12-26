"""Python analysis API coverage and specialized reference CLI checks."""

from __future__ import annotations

import json
import warnings
from pathlib import Path

import pandas as pd
import pytest
from typer.testing import CliRunner

from hhplab.analysis.analyze import (
    AnalysisError,
    correlate_panel,
    describe_panel,
    lagged_associations_panel,
    regress_panel,
)
from hhplab.artifacts.naming.naming import (
    analysis_manifest_filename,
    analysis_manifest_path,
    analysis_output_filename,
    analysis_output_path,
)
from hhplab.cli.main import app
from hhplab.panel.conformance import PanelRequest, run_conformance
from hhplab.sources.mpi.mpi_contract import MPI_MEASURE_COLUMNS
from hhplab.storage.provenance import (
    ProvenanceBlock,
    read_provenance,
    write_parquet_with_provenance,
)

runner = CliRunner()


def _panel_fixture(path: Path) -> Path:
    df = pd.DataFrame(
        {
            "geo_id": ["A", "A", "A", "A", "B", "B", "B", "B", "C", "C", "C", "C"],
            "year": [2020, 2021, 2022, 2023] * 3,
            "pit_total": [10.0, 12.0, 14.0, 15.0, 20.0, 19.0, 18.0, 17.0, 8.0, 9.0, 11.0, 12.0],
            "total_population": [
                1000.0,
                1000.0,
                1010.0,
                1015.0,
                2000.0,
                2000.0,
                2010.0,
                2020.0,
                900.0,
                910.0,
                915.0,
                920.0,
            ],
            "median_gross_rent": [
                900.0,
                950.0,
                1000.0,
                1040.0,
                1100.0,
                1125.0,
                1150.0,
                1175.0,
                850.0,
                875.0,
                900.0,
                925.0,
            ],
            "unemployment_rate": [
                0.05,
                0.06,
                0.055,
                0.052,
                0.08,
                0.075,
                0.07,
                0.068,
                0.045,
                0.047,
                0.049,
                0.048,
            ],
            "policy_indicator": [0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 1],
            "constant_policy_indicator": [1] * 12,
        }
    )
    write_parquet_with_provenance(
        df,
        path,
        ProvenanceBlock(
            geo_type="coc",
            extra={"recipe": "test-panel"},
        ),
    )
    return path


def _saturated_panel_fixture(path: Path) -> Path:
    df = pd.DataFrame(
        {
            "geo_id": ["A", "A", "A", "B", "B", "B"],
            "year": [2020, 2021, 2022, 2020, 2021, 2022],
            "pit_total": [10.0, 12.0, 14.0, 20.0, 19.0, 18.0],
            "median_gross_rent": [900.0, 950.0, 1000.0, 1100.0, 1125.0, 1150.0],
            "unemployment_rate": [0.05, 0.06, 0.055, 0.08, 0.075, 0.07],
        }
    )
    df.to_parquet(path)
    return path


def _run_lagged_api(panel: Path, *, outcome: str, predictors: str, lags: str, output: Path):
    return lagged_associations_panel(
        panel,
        outcome=outcome,
        predictors=[column.strip() for column in predictors.split(",")],
        lags=[int(lag.strip()) for lag in lags.split(",")],
        output_path=output,
    )


class TestAnalysisApiAndReferenceCli:
    def test_reference_regress_help_documents_inference_exceptions(self):
        result = runner.invoke(app, ["reference", "regress", "--help"])

        assert result.exit_code == 0
        help_text = " ".join(result.output.split())
        assert "permutation" in help_text
        assert "cross-sectional" in help_text
        assert "term-specific" in help_text
        assert "wild-cluster" in help_text
        assert "--inference-term" in help_text

    def test_reference_regress_requires_an_unsupported_extension(self, tmp_path: Path):
        panel = _panel_fixture(tmp_path / "panel.parquet")
        result = runner.invoke(
            app,
            [
                "reference",
                "regress",
                "--panel",
                str(panel),
                "--outcome",
                "pit_total",
                "--predictors",
                "median_gross_rent",
                "--json",
            ],
        )

        assert result.exit_code != 0
        payload = json.loads(result.output)
        assert payload["code"] == "unsupported_reference_option"
        assert "use a recipe for ordinary regression" in payload["error"]

    def test_reference_regress_directs_general_wild_cluster_to_results(self, tmp_path: Path):
        panel = _panel_fixture(tmp_path / "panel.parquet")
        result = runner.invoke(
            app,
            [
                "reference",
                "regress",
                "--panel",
                str(panel),
                "--outcome",
                "pit_total",
                "--predictors",
                "median_gross_rent",
                "--inference",
                "wild-cluster",
                "--json",
            ],
        )

        assert result.exit_code != 0
        payload = json.loads(result.output)
        assert "use Results for general wild-cluster inference" in payload["error"]

    @pytest.mark.parametrize(
        "controls_args",
        [
            pytest.param([], id="missing-controls"),
            pytest.param(["--partial-controls", ""], id="blank-controls"),
        ],
    )
    def test_reference_correlate_requires_partial_controls(
        self, tmp_path: Path, controls_args: list[str]
    ):
        panel = _panel_fixture(tmp_path / "panel.parquet")
        result = runner.invoke(
            app,
            [
                "reference",
                "correlate",
                "--panel",
                str(panel),
                "--columns",
                "pit_total,median_gross_rent",
                *controls_args,
                "--json",
            ],
        )

        assert result.exit_code != 0
        payload = json.loads(result.output)
        assert payload["code"] == "unsupported_reference_option"
        assert "--partial-controls" in payload["error"]

    def test_describe_panel_writes_result_and_provenance(self, tmp_path: Path):
        panel = _panel_fixture(tmp_path / "panel.parquet")
        output = tmp_path / "describe.parquet"

        result = describe_panel(
            panel,
            columns=["pit_total", "total_population"],
            output_path=output,
        )
        payload = result.to_payload()
        assert payload["status"] == "ok"
        assert payload["analysis_type"] == "describe"
        assert payload["column_count"] == 2
        assert output.exists()
        manifest = output.with_suffix(".manifest.json")
        assert manifest.exists()
        provenance = read_provenance(output)
        assert provenance is not None
        assert provenance.extra["analysis_type"] == "describe"
        assert provenance.extra["input_panel"] == str(panel)
        manifest_payload = json.loads(manifest.read_text(encoding="utf-8"))
        assert manifest_payload["analysis_type"] == "describe"
        assert manifest_payload["specification"]["parameters"]["columns"] == [
            "pit_total",
            "total_population",
        ]
        assert manifest_payload["panel"]["name"] == "panel"
        assert manifest_payload["panel"]["provenance"]["extra"]["recipe"] == "test-panel"
        assert manifest_payload["result_summary"]["row_count"] == 2
        assert set(manifest_payload["result_summary"]["columns"]) >= {"column", "mean"}
        assert payload["manifest_path"] == str(manifest)

    def test_default_analysis_paths_round_trip_through_naming_helpers(self, tmp_path: Path):
        panel = _panel_fixture(tmp_path / "panel__Y2020-2023@B2025.parquet")
        expected_output = analysis_output_path(panel, "describe")
        expected_manifest = analysis_manifest_path(expected_output)

        assert (
            analysis_output_filename(panel.name, "describe")
            == "panel__Y2020-2023@B2025__analysis_describe.parquet"
        )
        assert (
            analysis_manifest_filename(expected_output.name)
            == "panel__Y2020-2023@B2025__analysis_describe.manifest.json"
        )

        result = describe_panel(panel, columns=["pit_total"])
        payload = result.to_payload()
        assert Path(payload["output_path"]) == expected_output
        assert Path(payload["manifest_path"]) == expected_manifest
        assert expected_output.exists()
        assert expected_manifest.exists()

    def test_correlate_outputs_pairwise_and_partial_correlations(self, tmp_path: Path):
        panel = _panel_fixture(tmp_path / "panel.parquet")
        output = tmp_path / "correlate.parquet"

        result = runner.invoke(
            app,
            [
                "reference",
                "correlate",
                "--panel",
                str(panel),
                "--columns",
                "pit_total,median_gross_rent,total_population",
                "--partial-controls",
                "unemployment_rate",
                "--output",
                str(output),
                "--json",
            ],
        )

        assert result.exit_code == 0
        payload = json.loads(result.output)
        assert payload["analysis_type"] == "correlate"
        assert payload["pair_count"] == 3
        assert pd.read_parquet(output).shape[0] == 3
        provenance = read_provenance(output)
        assert provenance is not None
        assert provenance.extra["parameters"]["partial_controls"] == ["unemployment_rate"]

    def test_correlate_panel_accepts_mpi_covariates_with_existing_panel_series(
        self,
        tmp_path: Path,
    ):
        panel = tmp_path / "mpi_panel.parquet"
        write_parquet_with_provenance(
            pd.DataFrame(
                {
                    "geo_type": ["msa", "msa", "msa"],
                    "geo_id": ["11111", "22222", "33333"],
                    "year": [2024, 2024, 2024],
                    "pit_total": [10.0, 20.0, 30.0],
                    "unauthorized_immigrant_population": [1000.0, 2500.0, 3600.0],
                    "unauthorized_immigrant_share_of_us_total": [0.01, 0.02, 0.03],
                }
            ),
            panel,
            ProvenanceBlock(
                geo_type="msa",
                extra={"recipe": "mpi-panel"},
            ),
        )
        output = tmp_path / "mpi_correlate.parquet"

        result = correlate_panel(
            panel,
            columns=["pit_total", "unauthorized_immigrant_population"],
            output_path=output,
        )
        payload = result.to_payload()
        assert payload["analysis_type"] == "correlate"
        records = pd.read_parquet(output)
        assert records.loc[0, "left"] == "pit_total"
        assert records.loc[0, "right"] == "unauthorized_immigrant_population"
        assert records.loc[0, "n"] == 3

        conformance = run_conformance(
            pd.read_parquet(panel),
            PanelRequest(
                start_year=2024,
                end_year=2024,
                geo_type="msa",
                measure_columns=list(MPI_MEASURE_COLUMNS),
            ),
        )
        assert conformance.passed

        with pytest.raises(AnalysisError, match="correlate references missing panel columns"):
            correlate_panel(panel, columns=["pit_total", "missing_mpi_measure"])

    def test_regress_panel_outputs_fixed_effect_coefficients(self, tmp_path: Path):
        panel = _panel_fixture(tmp_path / "panel.parquet")
        output = tmp_path / "regress.parquet"

        result = regress_panel(
            panel,
            outcome="pit_total",
            predictors=["median_gross_rent", "unemployment_rate"],
            output_path=output,
        )
        payload = result.to_payload()
        assert payload["analysis_type"] == "regress"
        assert payload["std_error_type"] == "clustered:geo_id"
        regression = pd.read_parquet(output)
        terms = set(regression["term"])
        assert {"Intercept", "median_gross_rent", "unemployment_rate"} <= terms
        assert (regression["dof"] > 0).all()
        assert "p_value" in regression.columns
        assert payload["dof"] > 0

    def test_regress_standardizes_predictors_and_flags_binary_terms(self, tmp_path: Path):
        panel = _panel_fixture(tmp_path / "panel.parquet")
        output = tmp_path / "regress_standardized.parquet"

        result = runner.invoke(
            app,
            [
                "reference",
                "regress",
                "--panel",
                str(panel),
                "--outcome",
                "pit_total",
                "--predictors",
                "median_gross_rent,policy_indicator",
                "--no-entity-fe",
                "--no-year-fe",
                "--cluster-by",
                "",
                "--standardize",
                "predictors",
                "--output",
                str(output),
                "--json",
            ],
        )

        assert result.exit_code == 0
        payload = json.loads(result.output)
        assert payload["standardize"] == "predictors"
        assert payload["standardized_terms"] == ["median_gross_rent"]
        assert payload["unstandardized_terms"] == ["policy_indicator"]

        regression = pd.read_parquet(output).set_index("term")
        rent = regression.loc["median_gross_rent"]
        policy = regression.loc["policy_indicator"]
        assert bool(rent["standardized"])
        assert rent["standardization"] == "predictors"
        assert rent["standardization_std"] > 0
        assert not bool(policy["standardized"])
        assert policy["standardization_note"] == "binary_indicator_not_standardized"

        provenance = read_provenance(output)
        assert provenance is not None
        assert provenance.extra["parameters"]["standardize"] == "predictors"
        assert (
            provenance.extra["parameters"]["standardization"]["policy_indicator"]["note"]
            == "binary_indicator_not_standardized"
        )

    def test_regress_wild_cluster_bootstrap_p_values_are_recorded(self, tmp_path: Path):
        panel = _panel_fixture(tmp_path / "panel.parquet")
        output = tmp_path / "regress_wild_cluster.parquet"

        result = runner.invoke(
            app,
            [
                "reference",
                "regress",
                "--panel",
                str(panel),
                "--outcome",
                "pit_total",
                "--predictors",
                "median_gross_rent,unemployment_rate",
                "--cluster-by",
                "geo_id",
                "--inference",
                "wild-cluster",
                "--inference-reps",
                "19",
                "--inference-seed",
                "123",
                "--inference-terms",
                "median_gross_rent",
                "--output",
                str(output),
                "--json",
            ],
        )

        assert result.exit_code == 0
        payload = json.loads(result.output)
        assert payload["inference"] == "wild-cluster"
        assert payload["inference_reps"] == 19
        assert payload["inference_terms"] == ["median_gross_rent"]

        regression = pd.read_parquet(output).set_index("term")
        rent = regression.loc["median_gross_rent"]
        unemployment = regression.loc["unemployment_rate"]
        assert rent["inference_method"] == "wild-cluster"
        assert bool(rent["inference_term"])
        assert 0 <= rent["p_value"] <= 1
        assert rent["asymptotic_p_value"] != rent["p_value"]
        assert not bool(unemployment["inference_term"])
        assert unemployment["p_value"] == unemployment["asymptotic_p_value"]

        provenance = read_provenance(output)
        assert provenance is not None
        assert provenance.extra["parameters"]["inference"] == "wild-cluster"
        assert provenance.extra["parameters"]["inference_terms"] == ["median_gross_rent"]

    def test_regress_permutation_warns_when_control_predictors_are_retained(
        self,
        tmp_path: Path,
    ):
        panel = _panel_fixture(tmp_path / "panel.parquet")
        output = tmp_path / "regress_permutation.parquet"

        with pytest.warns(
            RuntimeWarning,
            match="Permutation inference is calibrated for single-predictor",
        ):
            result = runner.invoke(
                app,
                [
                    "reference",
                    "regress",
                    "--panel",
                    str(panel),
                    "--outcome",
                    "pit_total",
                    "--predictors",
                    "median_gross_rent,policy_indicator",
                    "--no-entity-fe",
                    "--no-year-fe",
                    "--cluster-by",
                    "",
                    "--inference",
                    "permutation",
                    "--inference-reps",
                    "19",
                    "--inference-seed",
                    "456",
                    "--inference-terms",
                    "policy_indicator",
                    "--output",
                    str(output),
                    "--json",
                ],
            )

        assert result.exit_code == 0
        payload = json.loads(result.output)
        assert payload["inference"] == "permutation"
        assert payload["inference_terms"] == ["policy_indicator"]

        regression = pd.read_parquet(output).set_index("term")
        policy = regression.loc["policy_indicator"]
        rent = regression.loc["median_gross_rent"]
        assert policy["inference_method"] == "permutation"
        assert bool(policy["inference_term"])
        assert 0 <= policy["p_value"] <= 1
        assert policy["asymptotic_p_value"] != policy["p_value"]
        assert not bool(rent["inference_term"])
        assert rent["p_value"] == rent["asymptotic_p_value"]

    def test_regress_permutation_single_predictor_does_not_warn(
        self,
        tmp_path: Path,
    ):
        panel = _panel_fixture(tmp_path / "panel.parquet")
        output = tmp_path / "regress_permutation.parquet"

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            result = runner.invoke(
                app,
                [
                    "reference",
                    "regress",
                    "--panel",
                    str(panel),
                    "--outcome",
                    "pit_total",
                    "--predictors",
                    "policy_indicator",
                    "--no-entity-fe",
                    "--no-year-fe",
                    "--cluster-by",
                    "",
                    "--inference",
                    "permutation",
                    "--inference-reps",
                    "19",
                    "--inference-seed",
                    "456",
                    "--inference-terms",
                    "policy_indicator",
                    "--output",
                    str(output),
                    "--json",
                ],
            )

        runtime_warnings = [
            warning
            for warning in caught
            if issubclass(warning.category, RuntimeWarning)
        ]
        assert runtime_warnings == []
        assert result.exit_code == 0

        payload = json.loads(result.output)
        assert payload["inference"] == "permutation"
        assert payload["inference_terms"] == ["policy_indicator"]

    def test_regress_permutation_rejects_fixed_effect_models(self, tmp_path: Path):
        panel = _panel_fixture(tmp_path / "panel.parquet")

        result = runner.invoke(
            app,
            [
                "reference",
                "regress",
                "--panel",
                str(panel),
                "--outcome",
                "pit_total",
                "--predictors",
                "policy_indicator",
                "--inference",
                "permutation",
                "--inference-reps",
                "9",
                "--json",
            ],
        )

        assert result.exit_code != 0
        assert "without fixed effects" in result.output

    def test_regress_standardize_rejects_constant_binary_predictor(self, tmp_path: Path):
        panel = _panel_fixture(tmp_path / "panel.parquet")

        result = runner.invoke(
            app,
            [
                "reference",
                "regress",
                "--panel",
                str(panel),
                "--outcome",
                "pit_total",
                "--predictors",
                "median_gross_rent,constant_policy_indicator",
                "--no-entity-fe",
                "--no-year-fe",
                "--cluster-by",
                "",
                "--standardize",
                "predictors",
                "--json",
            ],
        )

        assert result.exit_code != 0
        assert "constant_policy_indicator" in result.output
        assert "standard deviation is zero or undefined" in result.output

    def test_regress_panel_rejects_saturated_fixed_effect_model(self, tmp_path: Path):
        panel = _saturated_panel_fixture(tmp_path / "panel.parquet")

        with pytest.raises(AnalysisError, match="saturated or rank-deficient"):
            regress_panel(
                panel,
                outcome="pit_total",
                predictors=["median_gross_rent", "unemployment_rate"],
            )

    def test_describe_panel_uses_null_for_non_finite_values(self, tmp_path: Path):
        panel = tmp_path / "panel.parquet"
        pd.DataFrame({"geo_id": ["A"], "year": [2020], "pit_total": [10.0]}).to_parquet(panel)

        result = describe_panel(panel, columns=["pit_total"])
        assert result.table.loc[0, "std"] is None or pd.isna(result.table.loc[0, "std"])

    def test_lagged_api_outputs_lagged_associations(self, tmp_path: Path):
        panel = _panel_fixture(tmp_path / "panel.parquet")
        output = tmp_path / "lagged.parquet"

        result = lagged_associations_panel(
            panel,
            outcome="pit_total",
            predictors=["median_gross_rent", "unemployment_rate"],
            lags=[1, 2],
            output_path=output,
        )
        payload = result.to_payload()
        assert payload["analysis_type"] == "lagged"
        assert payload["association_count"] == 4
        assert set(pd.read_parquet(output)["lag"]) == {1, 2}

    def test_lagged_api_year_gap_aligns_by_calendar_year(self, tmp_path: Path):
        """Excluding 2021 must not pair 2020 with 2022 as lag 1; lag 2 pairs them."""
        panel = tmp_path / "panel.parquet"
        pd.DataFrame(
            {
                "geo_id": ["A", "A", "A", "B", "B", "B"],
                "year": [2020, 2022, 2023, 2020, 2021, 2022],
                "pit_total": [100.0, 200.0, 300.0, 50.0, 150.0, 250.0],
                "median_gross_rent": [10.0, 20.0, 30.0, 25.0, 15.0, 5.0],
            }
        ).to_parquet(panel)
        output = tmp_path / "lagged.parquet"

        result = _run_lagged_api(
            panel, outcome="pit_total", predictors="median_gross_rent", lags="1,2", output=output
        )
        table = result.table.set_index("lag")
        # Lag 1 pairs A:2023->2022 and B:2021->2020, 2022->2021 (3 pairs);
        # A:2022 has no 2021 predictor because 2021 is excluded.
        assert table.loc[1, "n"] == 3
        # Lag 2 pairs A:2022->2020 and B:2022->2020 (2 pairs), perfectly positive.
        assert table.loc[2, "n"] == 2
        assert table.loc[2, "correlation"] == pytest.approx(1.0)

    @pytest.mark.parametrize(
        ("panel_df", "lags", "expected_pairs"),
        [
            pytest.param(
                pd.DataFrame(
                    {
                        "geo_id": ["A", "A", "A", "A", "B", "B", "B", "B"],
                        "year": [2020, 2021, 2022, 2023] * 2,
                        "pit_total": [10.0, 12.0, 14.0, 15.0, 20.0, 19.0, 18.0, 17.0],
                        "median_gross_rent": [
                            900.0,
                            950.0,
                            1000.0,
                            1040.0,
                            1100.0,
                            1125.0,
                            1150.0,
                            1175.0,
                        ],
                    }
                ),
                [1, 2],
                {1: 6, 2: 4},
                id="contiguous-multiple-entities",
            ),
            pytest.param(
                pd.DataFrame(
                    {
                        "geo_id": ["A", "A", "A"],
                        "year": [2020, 2022, 2023],
                        "pit_total": [100.0, 200.0, 300.0],
                        "median_gross_rent": [10.0, 20.0, 30.0],
                    }
                ),
                [1, 2],
                {1: 1, 2: 1},
                id="year-gap-single-entity",
            ),
        ],
    )
    def test_lagged_pair_counts_follow_exact_calendar_alignment(
        self,
        tmp_path: Path,
        panel_df: pd.DataFrame,
        lags: list[int],
        expected_pairs: dict[int, int],
    ):
        panel = tmp_path / "panel.parquet"
        panel_df.to_parquet(panel)
        output = tmp_path / "lagged.parquet"

        result = _run_lagged_api(
            panel,
            outcome="pit_total",
            predictors="median_gross_rent",
            lags=",".join(str(lag) for lag in lags),
            output=output,
        )
        table = result.table.set_index("lag")
        for lag, expected_n in expected_pairs.items():
            assert table.loc[lag, "n"] == expected_n

    def test_lagged_rejects_duplicate_entity_year_keys(self, tmp_path: Path):
        panel = tmp_path / "panel.parquet"
        pd.DataFrame(
            {
                "geo_id": ["A", "A", "A", "B", "B"],
                "year": [2020, 2021, 2021, 2020, 2021],
                "pit_total": [10.0, 12.0, 13.0, 20.0, 22.0],
                "median_gross_rent": [900.0, 950.0, 960.0, 1100.0, 1125.0],
            }
        ).to_parquet(panel)
        output = tmp_path / "lagged.parquet"

        duplicate_key_error = "duplicate geo_id/year keys.*Aggregate or deduplicate"
        with pytest.raises(AnalysisError, match=duplicate_key_error):
            _run_lagged_api(
                panel,
                outcome="pit_total",
                predictors="median_gross_rent",
                lags="1",
                output=output,
            )

    @pytest.mark.parametrize(
        ("year_values", "message"),
        [
            pytest.param(["2020", "twenty-one", "2022"], "year column", id="non-numeric-years"),
            pytest.param([2020.0, 2021.5, 2022.0], "year column", id="fractional-years"),
            pytest.param([2020.0, None, 2022.0], "year column", id="null-year"),
        ],
    )
    def test_lagged_rejects_invalid_year_keys(
        self, tmp_path: Path, year_values: list, message: str
    ):
        panel = tmp_path / "panel.parquet"
        pd.DataFrame(
            {
                "geo_id": ["A", "A", "A"],
                "year": year_values,
                "pit_total": [10.0, 12.0, 14.0],
                "median_gross_rent": [900.0, 950.0, 1000.0],
            }
        ).to_parquet(panel)

        with pytest.raises(AnalysisError, match=message):
            lagged_associations_panel(
                panel, outcome="pit_total", predictors=["median_gross_rent"], lags=[1]
            )

    @pytest.mark.parametrize(
        ("index_values", "year_values", "geo_id_values", "message"),
        [
            pytest.param(
                ["first", "second", "third"],
                ["2020", "bad", "2022"],
                ["A", "B", "C"],
                "year column",
                id="invalid-year-string-index",
            ),
            pytest.param(
                [10, 20, 30],
                [2020.0, 2021.5, 2022.0],
                ["A", "B", "C"],
                "year column",
                id="invalid-year-offset-index",
            ),
            pytest.param(
                ["first", "second", "third"],
                [2020, 2021, 2022],
                [None, "B", "C"],
                "entity column",
                id="invalid-entity-string-index",
            ),
            pytest.param(
                [10, 20, 30],
                [2020, 2021, 2022],
                [None, "B", "C"],
                "entity column",
                id="invalid-entity-offset-index",
            ),
        ],
    )
    def test_lagged_rejects_invalid_keys_with_nondefault_index(
        self,
        tmp_path: Path,
        index_values: list,
        year_values: list,
        geo_id_values: list,
        message: str,
    ):
        panel = tmp_path / "panel.parquet"
        pd.DataFrame(
            {
                "geo_id": geo_id_values,
                "year": year_values,
                "pit_total": [10.0, 12.0, 14.0],
                "median_gross_rent": [900.0, 950.0, 1000.0],
            },
            index=index_values,
        ).to_parquet(panel)

        with pytest.raises(AnalysisError, match=message):
            lagged_associations_panel(
                panel, outcome="pit_total", predictors=["median_gross_rent"], lags=[1]
            )

    def test_lagged_api_accepts_valid_nondefault_index_panel(self, tmp_path: Path):
        panel = tmp_path / "panel.parquet"
        pd.DataFrame(
            {
                "geo_id": ["A", "A", "B", "B"],
                "year": [2020, 2021, 2020, 2021],
                "pit_total": [100.0, 200.0, 50.0, 250.0],
                "median_gross_rent": [10.0, 20.0, 25.0, 15.0],
            },
            index=["a", "b", "c", "d"],
        ).to_parquet(panel)
        output = tmp_path / "lagged.parquet"

        result = _run_lagged_api(
            panel, outcome="pit_total", predictors="median_gross_rent", lags="1", output=output
        )
        table = result.table
        assert table.loc[0, "n"] == 2
        assert table.loc[0, "correlation"] == pytest.approx(1.0)

    def test_ledger_list_and_show_expose_analysis_manifests(self, tmp_path: Path):
        panel = _panel_fixture(tmp_path / "panel.parquet")
        describe_output = tmp_path / "describe.parquet"
        correlate_output = tmp_path / "correlate.parquet"

        describe_panel(
            panel,
            columns=["pit_total", "total_population"],
            output_path=describe_output,
        )
        correlate_panel(
            panel,
            columns=["pit_total", "total_population"],
            output_path=correlate_output,
        )
        (tmp_path / "malformed.manifest.json").write_text("{not-json", encoding="utf-8")

        list_result = runner.invoke(
            app,
            [
                "reference",
                "ledger",
                "list",
                "--directory",
                str(tmp_path),
                "--analysis-type",
                "describe",
                "--json",
            ],
        )
        assert list_result.exit_code == 0
        list_payload = json.loads(list_result.output)
        assert list_payload["analysis_count"] == 1
        [analysis] = list_payload["analyses"]
        assert analysis["analysis_type"] == "describe"
        assert analysis["panel_path"] == str(panel)
        assert analysis["output_path"] == str(describe_output)

        show_result = runner.invoke(
            app,
            [
                "reference",
                "ledger",
                "show",
                "--manifest",
                analysis["manifest_path"],
                "--json",
            ],
        )
        assert show_result.exit_code == 0
        show_payload = json.loads(show_result.output)
        assert show_payload["manifest"]["analysis_type"] == "describe"
        assert show_payload["manifest"]["output"]["path"] == str(describe_output)
