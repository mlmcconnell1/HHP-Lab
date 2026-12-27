"""Closed RecipeV2 models for reproducible results specifications."""

from __future__ import annotations

import math
from itertools import product
from typing import Annotated, Any, Literal

from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictFloat,
    StrictInt,
    StrictStr,
    field_validator,
    model_validator,
)

from hhplab.recipe.recipe_schema import RecipeV1
from hhplab.schema.columns import HIC_PANEL_MEASURE_COLUMNS
from hhplab.schema.contracts import (
    AnnotationEvidence as AnnotationEvidence,
)
from hhplab.schema.contracts import (
    AnnotationScope as AnnotationScope,
)
from hhplab.schema.contracts import (
    DataAnnotationSpec as DataAnnotationSpec,
)
from hhplab.schema.contracts import (
    validate_annotation_revisions as _validate_annotation_supersedes_graph,
)
from hhplab.schema.publication import BandVerdict
from hhplab.schema.results import validate_forest_plot_spec

PIT_SITE_YEAR_MEASURE_COLUMNS = frozenset(
    {"pit_total", "pit_sheltered", "pit_unsheltered"}
)
HIC_SITE_YEAR_MEASURE_COLUMNS = frozenset(HIC_PANEL_MEASURE_COLUMNS)


class ClosedModel(BaseModel):
    """Base for result-recipe records with no unrecognized fields."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class UnresolvedMarker(ClosedModel):
    """A deliberately unfinished value that static preflight can report."""

    unresolved: StrictStr = Field(min_length=1)


class ParameterReference(ClosedModel):
    """A reference to a named recipe parameter."""

    param: StrictStr = Field(min_length=1)


class YearInterval(ClosedModel):
    """Inclusive calendar interval used by samples and temporal operations."""

    from_year: StrictInt = Field(alias="from")
    to_year: StrictInt = Field(alias="to")
    step: StrictInt = Field(default=1, ge=1)

    @model_validator(mode="after")
    def validate_interval(self) -> YearInterval:
        if self.from_year > self.to_year:
            raise ValueError("year interval 'from' must be less than or equal to 'to'")
        return self


FiniteNumber = StrictInt | Annotated[StrictFloat, Field(allow_inf_nan=False)]
NumericValue = FiniteNumber | ParameterReference | UnresolvedMarker
YearSelection = YearInterval | list[StrictInt]


class PanelReference(ClosedModel):
    """One named panel output produced by an exact build pipeline."""

    pipeline: StrictStr = Field(min_length=1)
    output: Literal["panel"] = "panel"


class SiteUniverseSource(ClosedModel):
    """One saved MSA/CoC site artifact, either local files or a portable bundle."""

    artifact_id: StrictStr = Field(min_length=1)
    bundle_path: StrictStr | None = Field(default=None, min_length=1)
    sites_path: StrictStr | None = Field(default=None, min_length=1)
    memberships_path: StrictStr | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def validate_locator(self) -> SiteUniverseSource:
        bundle = self.bundle_path is not None
        files = self.sites_path is not None or self.memberships_path is not None
        if bundle == files:
            raise ValueError(
                "site_universe.source must use bundle_path or both sites_path and "
                "memberships_path, but not both"
            )
        if files and (self.sites_path is None or self.memberships_path is None):
            raise ValueError(
                "site_universe.source file form requires both sites_path and memberships_path"
            )
        return self


class SiteUniverseSpec(ClosedModel):
    """Explicit reference to one threshold-selected MSA/CoC artifact."""

    source: SiteUniverseSource
    threshold: FiniteNumber
    site_key: Literal["msa_id"]

    @field_validator("threshold")
    @classmethod
    def validate_threshold(cls, value: int | float) -> int | float:
        numeric = float(value)
        if not math.isfinite(numeric) or not 0.5 < numeric <= 1:
            raise ValueError("site_universe.threshold must be finite and in (0.5, 1]")
        return value


class SiteYearOutcomeBinding(ClosedModel):
    """One CoC/year source panel and its explicitly selected additive measures."""

    panel: StrictStr = Field(min_length=1)
    measures: list[StrictStr] = Field(min_length=1)

    @field_validator("measures")
    @classmethod
    def validate_unique_measures(cls, values: list[str]) -> list[str]:
        if len(set(values)) != len(values):
            raise ValueError("site_year outcome measures must be unique")
        return values


class SiteYearOutcomes(ClosedModel):
    pit: SiteYearOutcomeBinding
    hic: SiteYearOutcomeBinding

    @model_validator(mode="after")
    def validate_measure_registry(self) -> SiteYearOutcomes:
        for name, binding, allowed in (
            ("pit", self.pit, PIT_SITE_YEAR_MEASURE_COLUMNS),
            ("hic", self.hic, HIC_SITE_YEAR_MEASURE_COLUMNS),
        ):
            invalid = sorted(set(binding.measures) - allowed)
            if invalid:
                raise ValueError(
                    f"site_year {name} measures are not registered additive columns: {invalid}"
                )
        return self


class SiteYearCovariateBinding(ClosedModel):
    """One native MSA/year panel joined onto each frozen site-year row."""

    panel: StrictStr = Field(min_length=1)
    columns: list[StrictStr] = Field(min_length=1)
    require_match: StrictBool = True

    @field_validator("columns")
    @classmethod
    def validate_unique_columns(cls, values: list[str]) -> list[str]:
        normalized = [value.strip() for value in values]
        if any(not value for value in normalized):
            raise ValueError("site_year covariate column names must be non-empty")
        if len(set(normalized)) != len(normalized):
            raise ValueError("site_year covariate columns must be unique")
        if {"msa_id", "year"}.intersection(normalized):
            raise ValueError("site_year covariate columns cannot select join keys")
        return normalized


class BoundaryEvidenceBinding(ClosedModel):
    path: StrictStr = Field(min_length=1)


class SiteYearPanelBinding(ClosedModel):
    """Derived panel from frozen memberships, CoC outcomes, and MSA covariates."""

    universe: Literal["site_universe"] = "site_universe"
    boundary_evidence: BoundaryEvidenceBinding
    outcomes: SiteYearOutcomes
    covariates: list[SiteYearCovariateBinding] = Field(default_factory=list)


class PanelBinding(ClosedModel):
    """Named analysis panel and its required key-column contract."""

    ref: PanelReference | UnresolvedMarker | None = None
    site_year: SiteYearPanelBinding | None = None
    geo_key: StrictStr | None = None
    time_key: StrictStr | None = None

    @model_validator(mode="after")
    def validate_keys(self) -> PanelBinding:
        if isinstance(self.ref, UnresolvedMarker):
            if self.site_year is not None:
                raise ValueError("unresolved panel refs cannot also declare site_year")
            return self
        if (self.ref is None) == (self.site_year is None):
            raise ValueError("panel binding must declare exactly one of ref or site_year")
        if self.site_year is not None:
            if self.geo_key != "msa_id" or self.time_key != "year":
                raise ValueError("site_year panels require geo_key=msa_id and time_key=year")
            return self
        if not self.geo_key or not self.time_key:
            raise ValueError("resolved panel references require geo_key and time_key")
        if self.geo_key == self.time_key:
            raise ValueError("panel geo_key and time_key must be distinct")
        return self


class MaskGeographies(ClosedModel):
    include: list[StrictStr] | None = None


class MaskSpec(ClosedModel):
    id: StrictStr = Field(min_length=1)
    panels: list[StrictStr] = Field(default_factory=list)
    columns: list[StrictStr] = Field(min_length=1)
    years: list[StrictInt] = Field(min_length=1)
    reason: StrictStr = Field(min_length=1)
    geographies: MaskGeographies | None = None


class DeriveBase(ClosedModel):
    id: StrictStr = Field(min_length=1)
    panels: list[StrictStr] = Field(default_factory=list)


class SumDerivation(DeriveBase):
    op: Literal["sum"]
    of: list[StrictStr] = Field(min_length=1)
    require_all: bool = False


class ProductDerivation(DeriveBase):
    op: Literal["product"]
    of: list[StrictStr] = Field(min_length=2)


class DifferenceDerivation(DeriveBase):
    op: Literal["difference"]
    of: list[StrictStr] = Field(min_length=2, max_length=2)


class RatioDerivation(DeriveBase):
    op: Literal["ratio"]
    num: StrictStr
    den: StrictStr
    zero_den: Literal["null", "error"] = "null"


class PerCapitaDerivation(DeriveBase):
    op: Literal["per_capita"]
    of: StrictStr
    pop: StrictStr
    scale: NumericValue


class TimeDerivation(DeriveBase):
    op: Literal["diff", "lag"]
    of: StrictStr
    years: StrictInt = Field(ge=1)


class GrowthDerivation(DeriveBase):
    op: Literal["growth"]
    of: StrictStr
    years: StrictInt = Field(ge=1)
    kind: Literal["pct", "log"]


class LogDerivation(DeriveBase):
    op: Literal["log"]
    of: StrictStr
    offset: NumericValue = 0


class IndicatorDerivation(DeriveBase):
    op: Literal["indicator"]
    of: StrictStr
    values: list[NumericValue] | None = Field(default=None, alias="in")
    gte: NumericValue | None = None
    lte: NumericValue | None = None

    @model_validator(mode="after")
    def validate_condition(self) -> IndicatorDerivation:
        choices = (
            int(self.values is not None) + int(self.gte is not None) + int(self.lte is not None)
        )
        if choices != 1:
            raise ValueError("indicator requires exactly one of 'in', 'gte', or 'lte'")
        return self


class ShareDerivation(DeriveBase):
    op: Literal["share"]
    of: StrictStr
    total: StrictStr
    zero_den: Literal["null", "error"] = "null"


DerivationSpec = Annotated[
    SumDerivation
    | ProductDerivation
    | DifferenceDerivation
    | RatioDerivation
    | PerCapitaDerivation
    | TimeDerivation
    | GrowthDerivation
    | LogDerivation
    | IndicatorDerivation
    | ShareDerivation,
    Field(discriminator="op"),
]


class GeographyPredicate(ClosedModel):
    column: StrictStr = Field(min_length=1)
    equals: NumericValue


class GeographySelection(ClosedModel):
    include: list[StrictStr] | None = None
    exclude: GeographyPredicate | None = None


class SampleSpec(ClosedModel):
    years: YearSelection | None = None
    exclude_years: list[StrictInt] = Field(default_factory=list)
    geographies: GeographySelection | None = None
    require: list[StrictStr] = Field(default_factory=list)
    min_obs_per_geography: StrictInt = Field(default=1, ge=1)
    drop_singletons: bool = True


class SampleGroupReference(ClosedModel):
    group: StrictStr = Field(min_length=1)


SampleSelection = SampleSpec | SampleGroupReference


class SampleGroupSpec(ClosedModel):
    sample: SampleSpec


class ShareStatistic(ClosedModel):
    share_gte: dict[StrictStr, NumericValue] | None = None
    share_lte: dict[StrictStr, NumericValue] | None = None

    @model_validator(mode="after")
    def validate_one_statistic(self) -> ShareStatistic:
        if (self.share_gte is None) == (self.share_lte is None):
            raise ValueError("share statistic requires exactly one of share_gte or share_lte")
        selected = self.share_gte if self.share_gte is not None else self.share_lte
        if len(selected or {}) != 1:
            raise ValueError("share statistic requires exactly one column and threshold")
        return self


Statistic = (
    Literal[
        "n",
        "mean",
        "sd",
        "min",
        "p10",
        "p25",
        "median",
        "p75",
        "p90",
        "max",
    ]
    | ShareStatistic
)


class AnalysisBase(ClosedModel):
    id: StrictStr = Field(min_length=1)
    input: StrictStr = Field(min_length=1)
    sample: SampleSelection
    sample_from: list[StrictStr] = Field(default_factory=list, exclude_if=lambda value: not value)
    weights: StrictStr | Literal["none"] | None = None
    report: list[StrictStr] = Field(default_factory=list)

    @field_validator("sample_from")
    @classmethod
    def validate_sample_from(cls, values: list[str]) -> list[str]:
        if len(set(values)) != len(values):
            raise ValueError("sample_from result keys must be unique")
        for value in values:
            if value.count("@") != 1:
                raise ValueError(
                    "sample_from entries must be exact result keys in analysis@variant form"
                )
            analysis, variant = value.split("@", 1)
            if not analysis.strip() or not variant.strip() or variant == "all":
                raise ValueError(
                    "sample_from entries must be exact result keys in analysis@variant form"
                )
        return values

    @field_validator("id")
    @classmethod
    def validate_result_key_id(cls, value: str) -> str:
        return _validate_result_key_id(value, kind="analysis")


class CodingBounds(ClosedModel):
    kind: Literal["coding_bounds"]
    lower: StrictStr
    upper: StrictStr


class SustainedSequence(ClosedModel):
    kind: Literal["sustained"]
    baseline: StrictStr
    first_gain: StrictStr
    retained_gain: StrictStr
    outcome_change: StrictStr
    share: FiniteNumber = Field(ge=0)
    stable_limit: FiniteNumber = Field(ge=0)
    starting_inventory: StrictStr | None = None
    strict: StrictBool = True
    retain_all: StrictBool = False


class DescriptiveAnalysis(AnalysisBase):
    method: Literal["descriptive"]
    columns: list[StrictStr] = Field(min_length=1)
    stats: list[Statistic] = Field(min_length=1)
    by: list[StrictStr] = Field(default_factory=list)
    checks: list[Annotated[CodingBounds | SustainedSequence, Field(discriminator="kind")]] = Field(
        default_factory=list, exclude_if=lambda value: not value
    )

    @model_validator(mode="after")
    def validate_check_inputs(self) -> DescriptiveAnalysis:
        for check in self.checks:
            if isinstance(check, CodingBounds):
                names = [check.lower, check.upper]
            else:
                names = [
                    check.baseline, check.first_gain, check.retained_gain, check.outcome_change
                ]
                if check.starting_inventory is not None:
                    names.append(check.starting_inventory)
                if self.weights not in (None, "none"):
                    raise ValueError("sustained checks require equal weights")
            if len(names) != len(set(names)) or not set(names).issubset(self.columns):
                raise ValueError("check inputs must be distinct declared descriptive columns")
            if self.by:
                raise ValueError("descriptive checks require a single ungrouped sample")
        return self

class CorrelationAnalysis(AnalysisBase):
    method: Literal["correlation"]
    columns: list[StrictStr] = Field(min_length=2)
    kind: Literal["pearson", "spearman"] = "pearson"
    partial_controls: list[StrictStr] = Field(default_factory=list)

    @field_validator("columns", "partial_controls")
    @classmethod
    def validate_correlation_columns(cls, values: list[str]) -> list[str]:
        if any(not value.strip() for value in values):
            raise ValueError("correlation columns must be non-empty names")
        if len(set(values)) != len(values):
            raise ValueError("correlation columns must be unique")
        return values

    @model_validator(mode="after")
    def validate_partial_controls(self) -> CorrelationAnalysis:
        overlap = sorted(set(self.columns).intersection(self.partial_controls))
        if overlap:
            raise ValueError(
                f"partial controls must be distinct from correlation columns: {overlap}"
            )
        if self.kind == "spearman" and self.partial_controls:
            raise ValueError("partial controls are supported only for Pearson correlation")
        return self

    @model_validator(mode="after")
    def reject_weighted_correlation(self) -> CorrelationAnalysis:
        if self.weights not in (None, "none"):
            raise ValueError(
                "capability_unavailable: weighted_correlation is not supported in Phase 1"
            )
        return self


CLUSTER_METHODS = frozenset({"clustered", "cr2", "cv3", "wild_cluster_bootstrap"})


class InferenceSpec(ClosedModel):
    method: Literal[
        "classical", "hc1", "clustered", "cr2", "cv3", "wild_cluster_bootstrap"
    ] = "classical"
    cluster_by: StrictStr | None = None
    reps: StrictInt | None = Field(default=None, ge=1)
    seed: StrictInt | None = Field(default=None, ge=0)
    weight_type: Literal["rademacher", "webb"] | None = None
    cluster_roster: list[Annotated[StrictStr, Field(pattern=r"^[0-9a-f]{64}$")]] | None = Field(
        default=None, min_length=2, exclude_if=lambda value: value is None
    )

    @model_validator(mode="after")
    def validate_inference(self) -> InferenceSpec:
        if self.method in CLUSTER_METHODS and not self.cluster_by:
            raise ValueError("clustered inference requires cluster_by")
        if self.method == "wild_cluster_bootstrap":
            if self.reps is None or self.seed is None:
                raise ValueError("wild_cluster_bootstrap requires explicit reps and seed")
            if self.cluster_roster and len(set(self.cluster_roster)) != len(self.cluster_roster):
                raise ValueError("cluster_roster must contain unique cluster digests")
        elif any(
            value is not None
            for value in (self.reps, self.seed, self.weight_type, self.cluster_roster)
        ):
            raise ValueError(
                "reps, seed, weight_type and cluster_roster require wild_cluster_bootstrap"
            )
        return self


class ContrastCheck(ClosedModel):
    kind: Literal["contrast"]
    coefficients: dict[StrictStr, FiniteNumber] = Field(min_length=1)


class SensitivityCheck(ClosedModel):
    kind: Literal["sensitivity"]
    term: StrictStr
    ranking: Literal[
        "absolute_exposure", "partial_leverage", "geography_leverage", "leave_geography_out"
    ]
    counts: list[Annotated[StrictInt, Field(gt=0)]] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_counts(self) -> SensitivityCheck:
        if bool(self.counts) == (self.ranking == "leave_geography_out"):
            raise ValueError("supply counts only for cumulative sensitivity rankings")
        if self.counts != sorted(set(self.counts)):
            raise ValueError("counts must be strictly increasing")
        return self


class ExperimentCheck(ClosedModel):
    kind: Literal["experiment"]
    term: StrictStr
    law: Literal["sign", "normal"]
    seed: StrictInt = Field(ge=0)
    draws: StrictInt = Field(gt=0)
    alternatives: list[FiniteNumber] = Field(min_length=1)
    measurement_error_sd: FiniteNumber = Field(default=0.0, ge=0)
    cluster_roster: list[Annotated[StrictStr, Field(pattern=r"^[0-9a-f]{64}$")]] | None = Field(
        default=None, min_length=2, exclude_if=lambda value: value is None
    )


class ThresholdCheck(ClosedModel):
    kind: Literal["threshold_scan"]
    term: StrictStr
    thresholds: list[FiniteNumber] = Field(min_length=1)
    min_geographies: StrictInt = Field(ge=2)


RegressionCheck = Annotated[
    ContrastCheck | SensitivityCheck | ExperimentCheck | ThresholdCheck, Field(discriminator="kind")
]


class RegressionAnalysis(AnalysisBase):
    method: Literal["regression"]
    estimator: Literal["ols", "2sls"] = "ols"
    outcome: StrictStr = Field(min_length=1)
    predictors: list[StrictStr] = Field(min_length=1)
    endogenous: list[StrictStr] = Field(default_factory=list, exclude_if=lambda value: not value)
    instruments: list[StrictStr] = Field(default_factory=list, exclude_if=lambda value: not value)
    controls: list[StrictStr] = Field(default_factory=list)
    fixed_effects: list[StrictStr] = Field(default_factory=list)
    inference: InferenceSpec = Field(default_factory=InferenceSpec)
    checks: list[RegressionCheck] = Field(default_factory=list, exclude_if=lambda value: not value)
    ci_level: Annotated[StrictFloat, Field(gt=0.0, lt=1.0, allow_inf_nan=False)] = 0.95

    @model_validator(mode="after")
    def validate_regression(self) -> RegressionAnalysis:
        if self.checks and self.estimator != "ols":
            raise ValueError("regression checks require OLS")
        if self.inference.method in {"cr2", "cv3"} and self.weights not in (None, "none"):
            raise ValueError("cr2 and cv3 require unweighted OLS")
        for check in self.checks:
            if isinstance(check, ContrastCheck):
                if not any(check.coefficients.values()) or not set(check.coefficients).issubset(
                    self.predictors + self.controls
                ):
                    raise ValueError("contrast needs a nonzero combination of fitted slopes")
            elif check.term not in self.predictors:
                raise ValueError("check term must be a declared predictor")
            if isinstance(check, ThresholdCheck):
                if check.thresholds != sorted(set(check.thresholds)):
                    raise ValueError("thresholds must be strictly increasing")
            if isinstance(check, ExperimentCheck):
                roster = check.cluster_roster
                if roster and len(set(roster)) != len(roster):
                    raise ValueError("experiment cluster_roster must contain unique digests")
                if len(set(check.alternatives)) != len(check.alternatives):
                    raise ValueError("alternatives must be distinct")
        if self.weights == "none":
            object.__setattr__(self, "weights", None)
        terms = [self.outcome, *self.predictors, *self.controls, *self.fixed_effects]
        if len(set(terms)) != len(terms):
            raise ValueError(
                "regression outcome, predictors, controls, and fixed effects must be distinct"
            )
        if len(set(self.endogenous)) != len(self.endogenous):
            raise ValueError("regression endogenous predictors must be unique")
        if len(set(self.instruments)) != len(self.instruments):
            raise ValueError("regression instruments must be unique")
        if any(not value.strip() for value in (*self.endogenous, *self.instruments)):
            raise ValueError("regression endogenous and instrument names must be non-empty")
        if self.estimator == "ols":
            if self.endogenous or self.instruments:
                raise ValueError("endogenous and instruments are only valid with estimator=2sls")
        else:
            if self.inference.method in {"cr2", "cv3"} or self.inference.cluster_roster:
                raise ValueError("cr2, cv3 and cluster_roster are supported only for OLS")
            if len(self.endogenous) != 1:
                raise ValueError("2sls requires exactly one endogenous predictor")
            if self.endogenous[0] not in self.predictors:
                raise ValueError("2sls endogenous variable must be listed in predictors")
            if not self.instruments:
                raise ValueError("2sls requires at least one excluded instrument")
            all_roles = set(terms)
            overlap = sorted(all_roles.intersection(self.instruments))
            if overlap:
                raise ValueError(f"2sls instruments must be distinct excluded columns: {overlap}")
            if self.weights is not None:
                raise ValueError(
                    "capability_unavailable: analytic weights are not supported with 2sls"
                )
        return self


class LaggedAssociationAnalysis(AnalysisBase):
    method: Literal["lagged_association"]
    outcome: StrictStr = Field(min_length=1)
    predictors: list[StrictStr] = Field(min_length=1)
    years: StrictInt = Field(default=1, ge=1)

    @field_validator("predictors")
    @classmethod
    def validate_predictors(cls, values: list[str]) -> list[str]:
        if len(set(values)) != len(values):
            raise ValueError("lagged association predictors must be unique")
        return values

    @model_validator(mode="after")
    def reject_weighted_lagged_association(self) -> LaggedAssociationAnalysis:
        if self.weights not in (None, "none"):
            raise ValueError(
                "capability_unavailable: weighted_lagged_association is not supported"
            )
        return self


AnalysisSpec = Annotated[
    DescriptiveAnalysis | CorrelationAnalysis | RegressionAnalysis | LaggedAssociationAnalysis,
    Field(discriminator="method"),
]


class VariantOverride(ClosedModel):
    override: dict[StrictStr, Any] = Field(default_factory=dict)
    substitute: dict[StrictStr, StrictStr] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_override_paths(self) -> VariantOverride:
        allowed_paths = {
            "input",
            "sample",
            "sample.years",
            "sample.exclude_years",
            "sample.geographies",
            "sample.require",
            "sample.min_obs_per_geography",
            "sample.drop_singletons",
            "weights",
            "outcome",
            "predictors",
            "controls",
            "fixed_effects",
            "inference",
            "inference.method",
            "inference.cluster_by",
            "inference.reps",
            "inference.seed",
            "inference.weight_type",
            "inference.cluster_roster",
            "ci_level",
        }
        invalid = sorted(
            path for path in self.override if path not in allowed_paths or not path.strip()
        )
        if invalid:
            raise ValueError(f"unsupported variant override path(s): {invalid}")
        return self


class VariantSpec(ClosedModel):
    id: StrictStr = Field(min_length=1)
    applies_to: list[StrictStr] = Field(min_length=1)
    stack: list[StrictStr] | None = Field(default=None, exclude_if=lambda value: value is None)
    override: dict[StrictStr, Any] = Field(default_factory=dict)
    substitute: dict[StrictStr, StrictStr] = Field(default_factory=dict)

    @field_validator("id")
    @classmethod
    def validate_result_key_id(cls, value: str) -> str:
        return _validate_result_key_id(value, kind="variant", reserved={"base"})

    @model_validator(mode="after")
    def validate_variant(self) -> VariantSpec:
        if self.stack is not None:
            if not self.stack:
                raise ValueError("variant stack must contain at least one atomic variant")
            if self.override or self.substitute:
                raise ValueError(
                    "stack variants cannot mix stack with inline override or substitute edits"
                )
            if len(set(self.stack)) != len(self.stack):
                raise ValueError("variant stack choices must be unique")
        VariantOverride(override=self.override, substitute=self.substitute)
        if len(set(self.applies_to)) != len(self.applies_to):
            raise ValueError("variant applies_to entries must be unique")
        if any(
            not source.strip() or not destination.strip()
            for source, destination in self.substitute.items()
        ):
            raise ValueError(
                "variant substitutions require non-empty source and destination columns"
            )
        if len(set(self.substitute.values())) != len(self.substitute.values()):
            raise ValueError("variant substitution destinations must be unique")
        return self


class GridSpec(ClosedModel):
    """Bounded Cartesian expansion over explicitly named atomic variants."""

    id: StrictStr = Field(min_length=1)
    applies_to: list[StrictStr] = Field(min_length=1)
    axes: list[list[StrictStr]] = Field(min_length=1)

    @field_validator("id")
    @classmethod
    def validate_grid_id(cls, value: str) -> str:
        return _validate_result_key_id(value, kind="grid", reserved={"base"})

    @model_validator(mode="after")
    def validate_grid(self) -> GridSpec:
        if len(set(self.applies_to)) != len(self.applies_to):
            raise ValueError("grid applies_to entries must be unique")
        for index, axis in enumerate(self.axes):
            if not axis:
                raise ValueError(f"grid {self.id!r} axis {index} must not be empty")
            if len(set(axis)) != len(axis):
                raise ValueError(f"grid {self.id!r} axis {index} choices must be unique")
        all_choices = [choice for axis in self.axes for choice in axis]
        if len(set(all_choices)) != len(all_choices):
            raise ValueError(f"grid {self.id!r} cannot repeat an atomic variant across axes")
        return self


def _grid_cells(axes: list[list[str]]) -> list[tuple[str, ...]]:
    """Return cells in declaration order with the rightmost axis fastest."""
    return list(product(*axes))


def _compose_variant_edits(
    variant_id: str,
    choices: list[str] | tuple[str, ...],
    atomic: dict[str, VariantSpec],
) -> tuple[dict[str, Any], dict[str, str]]:
    override: dict[str, Any] = {}
    substitute: dict[str, str] = {}
    override_sources: dict[str, str] = {}
    substitution_sources: dict[str, str] = {}
    for choice in choices:
        variant = atomic[choice]
        for path, value in variant.override.items():
            conflict = next(
                (
                    old for old in override
                    if old == path or old.startswith(path + ".") or path.startswith(old + ".")
                ),
                None,
            )
            if conflict is not None:
                raise ValueError(
                    f"variant {variant_id!r} has conflicting override writes from "
                    f"{override_sources[conflict]!r} and {choice!r}: {conflict!r} vs {path!r}"
                )
            override[path] = value
            override_sources[path] = choice
        for source, destination in variant.substitute.items():
            if source in substitute and substitute[source] != destination:
                raise ValueError(
                    f"variant {variant_id!r} has ambiguous substitutions for {source!r} "
                    f"from {substitution_sources[source]!r} and {choice!r}"
                )
            if destination in substitute.values() and substitute.get(source) != destination:
                raise ValueError(
                    f"variant {variant_id!r} has duplicate substitution destination "
                    f"{destination!r}"
                )
            substitute[source] = destination
            substitution_sources[source] = choice
    return override, substitute


class LinearIdentityTerm(ClosedModel):
    analysis: StrictStr = Field(min_length=1)
    term: StrictStr = Field(min_length=1)
    sign: StrictInt


class LinearIdentityDiagnostic(ClosedModel):
    id: StrictStr = Field(min_length=1)
    op: Literal["linear_identity"]
    terms: list[LinearIdentityTerm] = Field(min_length=2)
    variants: Literal["all"] | list[StrictStr] = "all"
    require_same_design: bool = False


class ColumnIdentityRows(ClosedModel):
    group: StrictStr = Field(min_length=1)


class ColumnIdentityDiagnostic(ClosedModel):
    id: StrictStr = Field(min_length=1)
    op: Literal["column_identity"]
    panel: StrictStr = Field(min_length=1)
    lhs: StrictStr = Field(min_length=1)
    rhs: list[StrictStr] = Field(min_length=1)
    rows: Literal["unmasked"] | ColumnIdentityRows = "unmasked"


DiagnosticSpec = Annotated[
    LinearIdentityDiagnostic | ColumnIdentityDiagnostic,
    Field(discriminator="op"),
]


class CriterionSource(ClosedModel):
    analysis: StrictStr = Field(min_length=1)
    term: StrictStr | None = None
    stat: StrictStr | None = None

    @model_validator(mode="after")
    def validate_source(self) -> CriterionSource:
        if (self.term is None) == (self.stat is None):
            raise ValueError("criterion source requires exactly one of term or stat")
        return self


class StatCondition(ClosedModel):
    stat: StrictStr = Field(min_length=1)
    value: NumericValue


class ValueMarginCondition(ClosedModel):
    value: NumericValue
    margin: NumericValue = 0


class BandCondition(ClosedModel):
    equivalent_to: ValueMarginCondition | None = None
    ci_above: ValueMarginCondition | None = None
    ci_below: ValueMarginCondition | None = None
    ci_excludes: NumericValue | None = None
    stat_gte: StatCondition | None = None
    stat_lte: StatCondition | None = None

    @model_validator(mode="after")
    def validate_conditions(self) -> BandCondition:
        selected = [
            self.equivalent_to,
            self.ci_above,
            self.ci_below,
            self.ci_excludes,
            self.stat_gte,
            self.stat_lte,
        ]
        if not any(value is not None for value in selected):
            raise ValueError("a finding band must declare at least one condition")
        return self


class FindingBand(ClosedModel):
    label: StrictStr = Field(min_length=1)
    public_verdict: BandVerdict | None = None
    equivalent_to: ValueMarginCondition | None = None
    ci_above: ValueMarginCondition | None = None
    ci_below: ValueMarginCondition | None = None
    ci_excludes: NumericValue | None = None
    stat_gte: StatCondition | None = None
    stat_lte: StatCondition | None = None

    @model_validator(mode="after")
    def validate_band(self) -> FindingBand:
        BandCondition(
            equivalent_to=self.equivalent_to,
            ci_above=self.ci_above,
            ci_below=self.ci_below,
            ci_excludes=self.ci_excludes,
            stat_gte=self.stat_gte,
            stat_lte=self.stat_lte,
        )
        for name in ("equivalent_to", "ci_above", "ci_below"):
            values = getattr(self, name)
            if values is not None:
                margin = values.margin
                if isinstance(margin, (int, float)) and margin < 0:
                    raise ValueError(f"{name}.margin must be nonnegative")
        return self


class RobustnessSpec(ClosedModel):
    variants: list[StrictStr] = Field(min_length=1)


class FindingSpec(ClosedModel):
    id: StrictStr = Field(min_length=1)
    claim: StrictStr = Field(min_length=1)
    criteria_source: dict[StrictStr, Any]
    reference_values: list[FiniteNumber] = Field(default_factory=list)
    bands: list[FindingBand] = Field(min_length=1)
    otherwise: Literal["inconclusive"] = "inconclusive"
    robustness: RobustnessSpec | None = None
    limitations: list[StrictStr] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_finding(self) -> FindingSpec:
        labels = [band.label for band in self.bands]
        if len(set(labels)) != len(labels):
            raise ValueError("finding band labels must be unique")
        if not isinstance(self.criteria_source, dict) or set(self.criteria_source) - {
            "estimate",
            "stats",
        }:
            raise ValueError("criteria_source permits only estimate and stats")
        if "estimate" not in self.criteria_source and not self.criteria_source.get("stats"):
            raise ValueError("criteria_source requires estimate or at least one stat")
        if "estimate" in self.criteria_source:
            CriterionSource.model_validate(self.criteria_source["estimate"])
        stats = self.criteria_source.get("stats", {})
        if not isinstance(stats, dict):
            raise ValueError("criteria_source.stats must be a mapping")
        for source in stats.values():
            CriterionSource.model_validate(source)
        return self


class ResultsReport(ClosedModel):
    title: StrictStr = Field(min_length=1)


class ResultFigure(ClosedModel):
    """An offline estimate plot built from a structured regression result table."""

    id: StrictStr = Field(min_length=1)
    kind: Literal["estimate_plot"]
    analysis: StrictStr = Field(min_length=1)
    variant: StrictStr = Field(default="base", min_length=1)
    title: StrictStr | None = Field(default=None, min_length=1)


class ForestPlotRow(ClosedModel):
    analysis: StrictStr = Field(min_length=1)
    variant: StrictStr = Field(default="base", min_length=1)
    term: StrictStr = Field(min_length=1)
    label: StrictStr = Field(min_length=1)


class ForestPlot(ClosedModel):
    """Declarative ordered coefficient selectors for a forest plot."""

    id: StrictStr = Field(min_length=1)
    kind: Literal["forest_plot"]
    title: StrictStr = Field(min_length=1)
    units: StrictStr = Field(min_length=1)
    rows: list[ForestPlotRow] = Field(min_length=1)
    ticks: list[StrictInt] = Field(min_length=3)
    references: list[StrictInt] = Field(default_factory=list)
    directions: tuple[StrictStr, StrictStr] | None = None

    @model_validator(mode="after")
    def validate_plot(self) -> ForestPlot:
        validate_forest_plot_spec(self.model_dump(mode="python", exclude_none=True))
        return self


class ResultsSpec(ClosedModel):
    bundle_dir: StrictStr = Field(min_length=1)
    include_panels: list[StrictStr] = Field(min_length=1)
    tables: list[
        Literal[
            "coefficients",
            "fit",
            "sample_summary",
            "exclusions",
            "variant_comparison",
            "diagnostics",
        ]
    ] = Field(default_factory=list)
    report: ResultsReport


class RecipeV2(RecipeV1):
    """RecipeV1 build plan extended with a closed Phase-1 analysis contract."""

    version: Literal[2] = 2
    name: StrictStr = Field(validation_alias=AliasChoices("id", "name"), serialization_alias="id")
    title: StrictStr = Field(min_length=1)
    authors: list[StrictStr] = Field(min_length=1)
    panels: dict[StrictStr, PanelBinding] = Field(min_length=1)
    parameters: dict[StrictStr, FiniteNumber | UnresolvedMarker] = Field(default_factory=dict)
    masks: list[MaskSpec] = Field(default_factory=list)
    annotations: list[DataAnnotationSpec] = Field(default_factory=list)
    derive: list[DerivationSpec] = Field(default_factory=list)
    sample_groups: dict[StrictStr, SampleGroupSpec] = Field(default_factory=dict)
    analyses: list[AnalysisSpec] = Field(min_length=1)
    figures: list[ResultFigure | ForestPlot] = Field(
        default_factory=list, exclude_if=lambda value: not value
    )
    variants: list[VariantSpec] = Field(default_factory=list)
    grids: list[GridSpec] = Field(default_factory=list, exclude_if=lambda value: not value)
    diagnostics: list[DiagnosticSpec] = Field(default_factory=list)
    findings: list[FindingSpec] = Field(default_factory=list)
    results: ResultsSpec
    site_universe: SiteUniverseSpec | None = None

    @property
    def id(self) -> str:
        """Return the serialized V2 identity (stored in the inherited name field)."""
        return self.name

    @model_validator(mode="after")
    def validate_results_recipe(self) -> RecipeV2:
        for label, records in (
            ("masks", self.masks),
            ("derive", self.derive),
            ("analyses", self.analyses),
            ("figures", self.figures),
            ("variants", self.variants),
            ("grids", self.grids),
            ("diagnostics", self.diagnostics),
            ("findings", self.findings),
        ):
            ids = [record.id for record in records]
            if len(set(ids)) != len(ids):
                raise ValueError(f"{label} ids must be unique")

        identity_keys = [(record.id, record.revision) for record in self.annotations]
        if len(set(identity_keys)) != len(identity_keys):
            raise ValueError("annotations must be unique per (id, revision)")
        _validate_annotation_supersedes_graph(
            [record.model_dump(mode="python") for record in self.annotations],
            require_exists=False,
        )

        mask_ids = {mask.id for mask in self.masks}
        for annotation in self.annotations:
            for mask_id in annotation.applies_to_masks:
                if mask_id not in mask_ids:
                    raise ValueError(
                        f"annotation {annotation.id!r} references unknown mask "
                        f"{mask_id!r}"
                    )

        pipeline_by_id = {pipeline.id: pipeline for pipeline in self.pipelines}
        panel_refs: set[tuple[str, str]] = set()
        for panel_name, panel in self.panels.items():
            if panel.site_year is not None:
                continue
            if isinstance(panel.ref, UnresolvedMarker):
                continue
            if panel.ref is None:
                raise ValueError(f"panel {panel_name!r} requires a build reference")
            pipeline = pipeline_by_id.get(panel.ref.pipeline)
            if pipeline is None:
                raise ValueError(
                    f"panel {panel_name!r} references unknown pipeline {panel.ref.pipeline!r}"
                )
            target = next(target for target in self.targets if target.id == pipeline.target)
            if "panel" not in target.outputs:
                raise ValueError(
                    f"panel {panel_name!r} pipeline {pipeline.id!r} does not produce panel output"
                )
            identity = (panel.ref.pipeline, panel.ref.output)
            if identity in panel_refs:
                raise ValueError(f"panel output {identity!r} is assigned to more than one name")
            panel_refs.add(identity)

        panel_names = set(self.panels)
        site_year_panels = [
            (name, panel)
            for name, panel in self.panels.items()
            if panel.site_year is not None
        ]
        if self.site_universe is None and site_year_panels:
            raise ValueError("site_year panel requires top-level site_universe")
        if self.site_universe is not None and len(site_year_panels) != 1:
            raise ValueError("site_universe requires exactly one derived site_year panel")
        if self.site_universe is None and len(site_year_panels) > 1:
            raise ValueError("only one derived site_year panel is supported")
        for _panel_name, panel in site_year_panels:
            assert panel.site_year is not None
            outcome_panels = panel.site_year.outcomes
            for source_name, binding in (
                ("pit", outcome_panels.pit),
                ("hic", outcome_panels.hic),
            ):
                source = self.panels.get(binding.panel)
                if source is None or source.site_year is not None:
                    raise ValueError(
                        f"site_year {source_name} source references unknown or derived panel "
                        f"{binding.panel!r}"
                    )
                if isinstance(source.ref, UnresolvedMarker):
                    raise ValueError(
                        f"site_year {source_name} source panel {binding.panel!r} is unresolved"
                    )
                if source.geo_key != "coc_id" or source.time_key != "year":
                    raise ValueError(
                        f"site_year {source_name} source panel {binding.panel!r} requires "
                        "geo_key=coc_id and time_key=year"
                    )
                source_pipeline = pipeline_by_id[source.ref.pipeline]
                source_target = next(
                    target for target in self.targets if target.id == source_pipeline.target
                )
                if source_target.geometry.type != "coc":
                    raise ValueError(
                        f"site_year {source_name} source panel {binding.panel!r} "
                        "must target CoC geometry"
                    )
            covariate_panels: set[str] = set()
            for binding in panel.site_year.covariates:
                source = self.panels.get(binding.panel)
                if source is None or source.site_year is not None:
                    raise ValueError(
                        f"site_year covariate source references unknown or derived panel "
                        f"{binding.panel!r}"
                    )
                if isinstance(source.ref, UnresolvedMarker) or source.ref is None:
                    raise ValueError(
                        f"site_year covariate source panel {binding.panel!r} is unresolved"
                    )
                if binding.panel in covariate_panels:
                    raise ValueError(
                        f"site_year covariate panel {binding.panel!r} may be bound only once"
                    )
                covariate_panels.add(binding.panel)
                if source.geo_key != "msa_id" or source.time_key != "year":
                    raise ValueError(
                        f"site_year covariate source panel {binding.panel!r} requires "
                        "geo_key=msa_id and time_key=year"
                    )
                source_pipeline = pipeline_by_id[source.ref.pipeline]
                source_target = next(
                    target for target in self.targets if target.id == source_pipeline.target
                )
                geometry = source_target.geometry
                if (
                    geometry.type not in {"msa", "metro"}
                    or geometry.subset_profile is not None
                    or geometry.subset_profile_definition_version is not None
                ):
                    raise ValueError(
                        f"site_year covariate source panel {binding.panel!r} must target a "
                        "canonical MSA geometry without a subset profile"
                    )
                if geometry.type == "msa" and not geometry.source:
                    raise ValueError(
                        f"site_year covariate source panel {binding.panel!r} must declare its "
                        "canonical MSA definition in target geometry.source"
                    )
            reserved_columns = {"msa_id", "year"}
            for outcome in (panel.site_year.outcomes.pit, panel.site_year.outcomes.hic):
                reserved_columns.update(outcome.measures)
                for measure in outcome.measures:
                    reserved_columns.update(
                        f"{measure}__{suffix}"
                        for suffix in (
                            "expected_coc_count", "observed_coc_count", "missing_coc_ids",
                            "unknown_boundary_coc_ids", "incompatible_boundary_coc_ids",
                            "unobserved_count_coc_ids", "partial_count_coc_ids",
                            "unknown_count_type_coc_ids", "status",
                        )
                    )
            selected_covariates: set[str] = set()
            for binding in panel.site_year.covariates:
                collisions = selected_covariates.intersection(binding.columns)
                collisions.update(reserved_columns.intersection(binding.columns))
                if collisions:
                    raise ValueError(
                        "site_year covariate columns collide with output columns: "
                        f"{sorted(collisions)}"
                    )
                selected_covariates.update(binding.columns)
        analysis_ids = {analysis.id for analysis in self.analyses}
        group_ids = set(self.sample_groups)
        for analysis in self.analyses:
            input_name = analysis.input.removeprefix("panels.")
            if input_name not in panel_names:
                raise ValueError(
                    f"analysis {analysis.id!r} references unknown panel {analysis.input!r}"
                )
            if (
                isinstance(analysis.sample, SampleGroupReference)
                and analysis.sample.group not in group_ids
            ):
                raise ValueError(
                    f"analysis {analysis.id!r} references unknown sample group "
                    f"{analysis.sample.group!r}"
                )
        for variant in self.variants:
            missing = sorted(set(variant.applies_to) - analysis_ids)
            if missing:
                raise ValueError(f"variant {variant.id!r} references unknown analyses: {missing}")
        variant_by_id = {variant.id: variant for variant in self.variants}
        variant_applies_by_id = {
            variant.id: set(variant.applies_to) for variant in self.variants
        }
        for index, variant in enumerate(self.variants):
            if variant.stack is None:
                continue
            for choice in variant.stack:
                selected = variant_by_id.get(choice)
                if selected is None:
                    raise ValueError(
                        f"variant {variant.id!r} stack references unknown variant {choice!r}"
                    )
                if selected.stack is not None:
                    raise ValueError(
                        f"variant {variant.id!r} stack choices must be atomic variants"
                    )
                if self.variants.index(selected) >= index:
                    raise ValueError(
                        f"variant {variant.id!r} may stack only earlier atomic variants"
                    )
                if not set(variant.applies_to).issubset(selected.applies_to):
                    raise ValueError(
                        f"variant {variant.id!r} stack choice {choice!r} is not applicable "
                        "to every target analysis"
                    )
        for grid in self.grids:
            for choices in _grid_cells(grid.axes):
                variant_applies_by_id[f"{grid.id}__" + "__".join(choices)] = set(
                    grid.applies_to
                )
            missing = sorted(set(grid.applies_to) - analysis_ids)
            if missing:
                raise ValueError(f"grid {grid.id!r} references unknown analyses: {missing}")
            for axis in grid.axes:
                for choice in axis:
                    selected = variant_by_id.get(choice)
                    if selected is None:
                        raise ValueError(
                            f"grid {grid.id!r} references unknown variant {choice!r}"
                        )
                    if selected.stack is not None:
                        raise ValueError(f"grid {grid.id!r} axes must reference atomic variants")
                    if not set(grid.applies_to).issubset(selected.applies_to):
                        raise ValueError(
                            f"grid {grid.id!r} choice {choice!r} is not applicable to every "
                            "target analysis"
                        )
        generated_count = sum(math.prod(len(axis) for axis in grid.axes) for grid in self.grids)
        if generated_count > 256:
            raise ValueError("grid expansion exceeds the 256 generated-cell recipe limit")
        generated_ids = [
            f"{grid.id}__" + "__".join(choice for choice in cell)
            for grid in self.grids
            for cell in _grid_cells(grid.axes)
        ]
        all_variant_ids = [variant.id for variant in self.variants] + generated_ids
        if len(set(all_variant_ids)) != len(all_variant_ids):
            raise ValueError("grid expansion creates a variant ID collision")
        for analysis in self.analyses:
            for result_key in analysis.sample_from:
                source_analysis, source_variant = result_key.split("@", 1)
                if source_analysis not in analysis_ids:
                    raise ValueError(
                        f"analysis {analysis.id!r} sample_from references unknown analysis "
                        f"{source_analysis!r}"
                    )
                if source_variant == "base":
                    continue
                selected = variant_by_id.get(source_variant)
                if selected is None and source_variant not in generated_ids:
                    raise ValueError(
                        f"analysis {analysis.id!r} sample_from references unknown variant "
                        f"{source_variant!r}"
                    )
                if selected is not None and source_analysis not in selected.applies_to:
                    raise ValueError(
                        f"analysis {analysis.id!r} sample_from key {result_key!r} is not applicable"
                    )
                if (
                    selected is None
                    and source_variant in variant_applies_by_id
                    and source_analysis not in variant_applies_by_id[source_variant]
                ):
                    raise ValueError(
                        f"analysis {analysis.id!r} sample_from key {result_key!r} is not applicable"
                    )
        for mask in self.masks:
            missing = sorted(set(mask.panels) - panel_names)
            if missing:
                raise ValueError(f"mask {mask.id!r} references unknown panels: {missing}")
        for derivation in self.derive:
            missing = sorted(set(derivation.panels) - panel_names)
            if missing:
                raise ValueError(
                    f"derivation {derivation.id!r} references unknown panels: {missing}"
                )
        for diagnostic in self.diagnostics:
            if isinstance(diagnostic, LinearIdentityDiagnostic):
                missing = sorted({term.analysis for term in diagnostic.terms} - analysis_ids)
                if missing:
                    raise ValueError(
                        f"diagnostic {diagnostic.id!r} references unknown analyses: {missing}"
                    )
            elif diagnostic.panel not in panel_names:
                raise ValueError(
                    f"diagnostic {diagnostic.id!r} references unknown panel {diagnostic.panel!r}"
                )
        for finding in self.findings:
            sources = []
            if "estimate" in finding.criteria_source:
                sources.append(CriterionSource.model_validate(finding.criteria_source["estimate"]))
            sources.extend(
                CriterionSource.model_validate(source)
                for source in finding.criteria_source.get("stats", {}).values()
            )
            for source in sources:
                if source.analysis not in analysis_ids:
                    raise ValueError(
                        f"finding {finding.id!r} references unknown analysis {source.analysis!r}"
                    )
            if finding.robustness is not None:
                missing = sorted(
                    set(finding.robustness.variants) - set(variant_applies_by_id)
                )
                if missing:
                    raise ValueError(
                        f"finding {finding.id!r} references unknown variants: {missing}"
                    )
                for source in sources:
                    inapplicable = sorted(
                        variant_id
                        for variant_id in finding.robustness.variants
                        if source.analysis not in variant_applies_by_id[variant_id]
                    )
                    if inapplicable:
                        raise ValueError(
                            f"finding {finding.id!r} robustness variants are not applicable "
                            f"to analysis {source.analysis!r}: {inapplicable}"
                        )
        missing_result_panels = sorted(set(self.results.include_panels) - panel_names)
        if missing_result_panels:
            raise ValueError(f"results include unknown panels: {missing_result_panels}")

        self._validate_derivation_graph()
        self._validate_parameter_references()
        self._validate_resolved_margins()
        return self

    def expanded_variants(self) -> list[VariantSpec]:
        """Resolve declared stacks and grid cells into ordinary effective variants.

        The returned order preserves atomic declaration order, then stack
        declaration order, then grid declaration and Cartesian cell order.
        """
        atomic = {variant.id: variant for variant in self.variants if variant.stack is None}
        expanded: list[VariantSpec] = []
        for variant in self.variants:
            if variant.stack is None:
                expanded.append(variant)
                continue
            override, substitute = _compose_variant_edits(variant.id, variant.stack, atomic)
            expanded.append(VariantSpec(id=variant.id, applies_to=variant.applies_to,
                                        override=override, substitute=substitute))
        for grid in self.grids:
            for choices in _grid_cells(grid.axes):
                variant_id = f"{grid.id}__" + "__".join(choices)
                override, substitute = _compose_variant_edits(variant_id, choices, atomic)
                expanded.append(VariantSpec(id=variant_id, applies_to=grid.applies_to,
                                            override=override, substitute=substitute))
        return expanded

    def variant_expansions(self) -> list[dict[str, Any]]:
        """Return provenance records aligned with :meth:`expanded_variants`."""
        records: list[dict[str, Any]] = []
        for variant in self.variants:
            if variant.stack is not None:
                records.append({"variant_id": variant.id, "stack": list(variant.stack)})
            else:
                records.append({"variant_id": variant.id})
        for grid in self.grids:
            for choices in _grid_cells(grid.axes):
                records.append({
                    "variant_id": f"{grid.id}__" + "__".join(choices),
                    "grid_id": grid.id,
                    "coordinates": list(choices),
                })
        return records

    def unresolved_values(self) -> tuple[tuple[str, str], ...]:
        """Return unresolved markers as ``(model path, description)`` pairs."""
        found: list[tuple[str, str]] = []

        def visit(value: Any, path: str) -> None:
            if isinstance(value, UnresolvedMarker):
                found.append((path, value.unresolved))
            elif isinstance(value, BaseModel):
                for field_name in type(value).model_fields:
                    visit(getattr(value, field_name), f"{path}.{field_name}")
            elif isinstance(value, dict):
                for key, item in value.items():
                    visit(item, f"{path}.{key}")
            elif isinstance(value, (list, tuple)):
                for index, item in enumerate(value):
                    visit(item, f"{path}[{index}]")

        visit(self, "recipe")
        return tuple(found)

    def _validate_parameter_references(self) -> None:
        parameter_names = set(self.parameters)

        def visit(value: Any, path: str) -> None:
            if isinstance(value, ParameterReference) and value.param not in parameter_names:
                raise ValueError(f"{path} references unknown parameter {value.param!r}")
            if isinstance(value, BaseModel):
                for field_name in type(value).model_fields:
                    visit(getattr(value, field_name), f"{path}.{field_name}")
            elif isinstance(value, dict):
                for key, item in value.items():
                    visit(item, f"{path}.{key}")
            elif isinstance(value, (list, tuple)):
                for index, item in enumerate(value):
                    visit(item, f"{path}[{index}]")

        visit(self, "recipe")

    def _validate_resolved_margins(self) -> None:
        """Check margins after resolving parameter references when possible."""
        for finding in self.findings:
            for band in finding.bands:
                for name in ("equivalent_to", "ci_above", "ci_below"):
                    condition = getattr(band, name)
                    if condition is None:
                        continue
                    margin = condition.margin
                    if isinstance(margin, ParameterReference):
                        margin = self.parameters.get(margin.param)
                    if isinstance(margin, (int, float)) and margin < 0:
                        raise ValueError(
                            f"finding {finding.id!r} {name}.margin must be nonnegative"
                        )

    def _validate_derivation_graph(self) -> None:
        dependencies: dict[str, set[str]] = {}
        for derivation in self.derive:
            if isinstance(
                derivation,
                (
                    SumDerivation,
                    TimeDerivation,
                    GrowthDerivation,
                    LogDerivation,
                    IndicatorDerivation,
                    ShareDerivation,
                ),
            ):
                columns = [derivation.of]
                if isinstance(derivation, SumDerivation):
                    columns = derivation.of
                elif isinstance(derivation, ShareDerivation):
                    columns.append(derivation.total)
            elif isinstance(derivation, RatioDerivation):
                columns = [derivation.num, derivation.den]
            elif isinstance(derivation, PerCapitaDerivation):
                columns = [derivation.of, derivation.pop]
            else:
                columns = []
            dependencies[derivation.id] = set(columns) & {item.id for item in self.derive}

        visiting: list[str] = []
        visited: set[str] = set()

        def visit(node: str) -> None:
            if node in visiting:
                cycle = visiting[visiting.index(node) :] + [node]
                raise ValueError(f"derive dependency cycle: {' -> '.join(cycle)}")
            if node in visited:
                return
            visiting.append(node)
            for dependency in sorted(dependencies[node]):
                visit(dependency)
            visiting.pop()
            visited.add(node)

        for node in sorted(dependencies):
            visit(node)


def is_finite_number(value: object) -> bool:
    """Return whether ``value`` is a finite, non-boolean JSON number."""
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value)


def _validate_result_key_id(
    value: str,
    *,
    kind: str,
    reserved: set[str] | None = None,
) -> str:
    """Keep IDs safe for the documented ``<analysis>@<variant>`` result key."""
    if not value.strip():
        raise ValueError(f"{kind} id must contain a non-whitespace character")
    if "@" in value:
        raise ValueError(f"{kind} id may not contain the reserved '@' result-key delimiter")
    if value in (reserved or set()):
        raise ValueError(f"{kind} id {value!r} is reserved")
    return value
