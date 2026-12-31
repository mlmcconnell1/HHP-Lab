"""Contracts for researcher-authored recipe-bundle publication sources."""

from __future__ import annotations

import math
import re
from collections.abc import Sequence
from datetime import datetime
from enum import StrEnum
from pathlib import PurePosixPath, PureWindowsPath
from typing import Any, Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, StrictStr, field_validator, model_validator

from hhplab.schema.results import SHA256_PATTERN, RobustnessStatus, canonical_bytes, csv_label

type BandVerdict = Literal[
    "supports_claim",
    "partly_supports_claim",
    "no_meaningful_effect",
    "contradicts_claim",
]
"""A verdict that a researcher may assign to a recipe finding band."""

type PublicationStatus = Literal["active", "superseded", "retracted"]
type FigureKind = Literal["estimate_plot", "binned_scatter", "group_trend", "forest_plot"]
type ReproducibilityStatus = Literal["pass", "partial", "fail", "not_run"]
type ProvenanceTier = Literal["recipe_bundle"]
type CompatibleWithState = Literal[
    "not_applicable",
    "no_references_declared",
    "none_compatible",
    "some_compatible",
]

BAND_VERDICT_VALUES = frozenset(
    {
        "supports_claim",
        "partly_supports_claim",
        "no_meaningful_effect",
        "contradicts_claim",
    }
)


class PublicVerdict(StrEnum):
    """Evaluated public verdicts, including an evaluation-derived outcome."""

    SUPPORTS_CLAIM = "supports_claim"
    PARTLY_SUPPORTS_CLAIM = "partly_supports_claim"
    NO_MEANINGFUL_EFFECT = "no_meaningful_effect"
    CONTRADICTS_CLAIM = "contradicts_claim"
    INCONCLUSIVE = "inconclusive"


class HeadlineVerdict(StrEnum):
    """Headline vocabulary; mixed is a display state, never recipe input."""

    SUPPORTS_CLAIM = "supports_claim"
    PARTLY_SUPPORTS_CLAIM = "partly_supports_claim"
    NO_MEANINGFUL_EFFECT = "no_meaningful_effect"
    CONTRADICTS_CLAIM = "contradicts_claim"
    INCONCLUSIVE = "inconclusive"
    MIXED = "mixed"


STANDARD_VERDICT_TEXT: dict[HeadlineVerdict, str] = {
    HeadlineVerdict.SUPPORTS_CLAIM: "The evidence supports this.",
    HeadlineVerdict.PARTLY_SUPPORTS_CLAIM: "The evidence partly supports this.",
    HeadlineVerdict.NO_MEANINGFUL_EFFECT: (
        "The range of effects supported by the data lies within the study's equivalence margin."
    ),
    HeadlineVerdict.CONTRADICTS_CLAIM: "The evidence points the other way.",
    HeadlineVerdict.INCONCLUSIVE: "The data can't settle this.",
    HeadlineVerdict.MIXED: "The alternative analyses give mixed results.",
}
STANDARD_HEADLINE_TEXTS = frozenset(
    text.casefold() for text in STANDARD_VERDICT_TEXT.values()
)


class SafeUnavailableReason(StrEnum):
    """Closed public wording for an unavailable robustness check."""

    ANALYSIS_NOT_AVAILABLE = "The alternative analysis was not available."
    ANALYSIS_DID_NOT_COMPLETE = "The alternative analysis did not complete."
    REQUIRED_VALUE_NOT_AVAILABLE = (
        "The alternative did not produce all values needed for this finding."
    )
    EVALUATION_NOT_AVAILABLE = "This check could not be evaluated from the available results."

SLUG_PATTERN = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")


class PublicationModel(BaseModel):
    """Strict base for publication source records."""

    model_config = ConfigDict(extra="forbid", strict=True)


class PublicationBundleReference(PublicationModel):
    """Identity and public locator for the one source bundle being cited."""

    recipe_id: StrictStr = Field(min_length=1)
    run_id: StrictStr = Field(min_length=1)
    manifest_sha256: StrictStr
    public_url: StrictStr = Field(min_length=1)
    doi: StrictStr | None = None

    @field_validator("recipe_id", "run_id", "public_url", "doi")
    @classmethod
    def validate_nonblank(cls, value: str | None, info) -> str | None:
        if value is not None and not value.strip():
            raise ValueError(f"{info.field_name} must not be blank")
        return value

    @field_validator("manifest_sha256")
    @classmethod
    def validate_manifest_digest(cls, value: str) -> str:
        if not SHA256_PATTERN.fullmatch(value):
            raise ValueError("manifest_sha256 must be a lowercase 64-character SHA-256 digest")
        return value

    @field_validator("public_url")
    @classmethod
    def validate_public_url(cls, value: str) -> str:
        if any(
            character in "<>"
            or character.isspace()
            or ord(character) < 0x20
            or ord(character) == 0x7F
            for character in value
        ):
            raise ValueError(
                "public_url cannot contain whitespace, control characters, or angle brackets"
            )
        parts = urlsplit(value)
        if (
            parts.scheme not in {"http", "https"}
            or not parts.hostname
            or parts.username is not None
            or parts.password is not None
        ):
            raise ValueError("public_url must be an HTTP(S) URL without embedded credentials")
        return value


class PublicationForestRow(PublicationModel):
    """One ordered, researcher-selected comparison in a publication forest plot."""

    label: StrictStr = Field(min_length=1)
    sample: StrictStr = Field(min_length=1)
    model: StrictStr = Field(min_length=1)
    scope: StrictStr = Field(min_length=1)
    selection: Literal["all", "positive", "drop_largest"]
    drop: int = Field(default=0, ge=0)
    observations: int = Field(gt=0)
    clusters: int = Field(gt=0)
    source_sha256: StrictStr

    @field_validator("label", "sample", "model", "scope")
    @classmethod
    def validate_row_text(cls, value: str, info) -> str:
        if not value.strip() or not value.isprintable():
            raise ValueError(f"{info.field_name} must be non-empty printable text")
        if info.field_name in {"label", "model", "scope"} and csv_label(value) != value:
            raise ValueError(f"{info.field_name} must not start with a spreadsheet formula marker")
        return value

    @field_validator("sample")
    @classmethod
    def validate_sample_identifier(cls, value: str) -> str:
        if not SLUG_PATTERN.fullmatch(value):
            raise ValueError("sample must be a safe identifier")
        return value

    @field_validator("source_sha256")
    @classmethod
    def validate_source_digest(cls, value: str) -> str:
        if not SHA256_PATTERN.fullmatch(value):
            raise ValueError("source_sha256 must be lowercase hexadecimal SHA-256")
        return value

    @model_validator(mode="after")
    def validate_drop_selection(self) -> PublicationForestRow:
        if self.selection == "drop_largest" and self.drop <= 0:
            raise ValueError("drop must be positive when selection is drop_largest")
        if self.selection != "drop_largest" and self.drop != 0:
            raise ValueError("drop is only allowed when selection is drop_largest")
        return self


class PublicationForest(PublicationModel):
    """Closed declaration for a replayable, researcher-selected interval figure."""

    id: StrictStr = Field(min_length=1)
    title: StrictStr = Field(min_length=1)
    units: StrictStr = Field(min_length=1)
    caption: StrictStr = Field(min_length=1)
    alt_text: StrictStr = Field(min_length=1)
    ticks: list[int] = Field(min_length=3)
    directions: tuple[StrictStr, StrictStr]
    reference: Literal[0]
    investigation: StrictStr = Field(min_length=1)
    comparisons_file: StrictStr = Field(min_length=1)
    comparisons_sha256: StrictStr
    sample_source: StrictStr = Field(min_length=1)
    term: StrictStr = Field(min_length=1)
    method: Literal["WCR-C"]
    level: Literal[0.95]
    seed: int = Field(ge=0)
    draws: int = Field(ge=1, le=100_000)
    extra_clusters: list[StrictStr] = Field(default_factory=list)
    predictor_scale: int = Field(default=1, gt=0)
    estimate_column: StrictStr = Field(min_length=1)
    lower_column: StrictStr = Field(min_length=1)
    upper_column: StrictStr = Field(min_length=1)
    observations_column: StrictStr = Field(min_length=1)
    clusters_column: StrictStr = Field(min_length=1)
    rows: list[PublicationForestRow] = Field(min_length=1)

    @field_validator("directions", mode="before")
    @classmethod
    def accept_yaml_directions(cls, value: Any) -> Any:
        # YAML sequences decode as lists; retain the public tuple contract while
        # accepting the natural YAML representation.
        if isinstance(value, list):
            return tuple(value)
        return value

    @field_validator("id")
    @classmethod
    def validate_forest_id(cls, value: str) -> str:
        if not SLUG_PATTERN.fullmatch(value):
            raise ValueError("forest id must be a safe slug")
        return value

    @field_validator("title", "units", "caption", "alt_text", "term")
    @classmethod
    def validate_forest_text(cls, value: str, info) -> str:
        if not value.strip() or not value.isprintable():
            raise ValueError(f"{info.field_name} must be non-empty printable text")
        if info.field_name in {"units", "term"} and csv_label(value) != value:
            raise ValueError(f"{info.field_name} must not start with a spreadsheet formula marker")
        return value

    @field_validator("reference", mode="before")
    @classmethod
    def validate_zero_reference(cls, value: Any) -> Any:
        if type(value) is not int or value != 0:
            raise ValueError("reference must be integer zero")
        return value

    @field_validator("investigation")
    @classmethod
    def validate_investigation_reference(cls, value: str) -> str:
        if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*@[a-z0-9]+(?:-[a-z0-9]+)*", value):
            raise ValueError("investigation must use a safe id@revision identifier")
        return value

    @field_validator("comparisons_file")
    @classmethod
    def validate_comparisons_file(cls, value: str) -> str:
        if (
            not _is_relative_artifact_path(value)
            or not value.endswith(".csv")
            or not value.isprintable()
        ):
            raise ValueError("comparisons_file must be a printable safe relative .csv path")
        return value

    @field_validator("comparisons_sha256")
    @classmethod
    def validate_comparisons_digest(cls, value: str) -> str:
        if not SHA256_PATTERN.fullmatch(value):
            raise ValueError("comparisons_sha256 must be lowercase hexadecimal SHA-256")
        return value

    @field_validator("sample_source")
    @classmethod
    def validate_sample_source_reference(cls, value: str) -> str:
        if not re.fullmatch(r"[a-z0-9]+(?:[-_][a-z0-9]+)*@base", value):
            raise ValueError("sample_source must use a safe analysis@base identifier")
        return value

    @field_validator("directions")
    @classmethod
    def validate_directions(cls, value: tuple[str, str]) -> tuple[str, str]:
        if any(not direction.strip() or not direction.isprintable() for direction in value):
            raise ValueError("directions must be non-empty printable text")
        return value

    @field_validator("ticks")
    @classmethod
    def validate_ticks(cls, value: list[int]) -> list[int]:
        if any(left >= right for left, right in zip(value, value[1:], strict=False)):
            raise ValueError("ticks must be strictly increasing")
        if 0 not in value[1:-1]:
            raise ValueError("ticks must place zero in the interior")
        return value

    @field_validator("extra_clusters")
    @classmethod
    def validate_extra_clusters(cls, value: list[str]) -> list[str]:
        if any(not cluster.strip() or not cluster.isprintable() for cluster in value):
            raise ValueError("extra_clusters must contain printable identifiers")
        if len(value) != len(set(value)):
            raise ValueError("extra_clusters must be unique")
        return value

    @model_validator(mode="after")
    def validate_columns_and_rows(self) -> PublicationForest:
        columns = [
            self.estimate_column,
            self.lower_column,
            self.upper_column,
            self.observations_column,
            self.clusters_column,
        ]
        reserved = {"model", "scope", "method", "source_sha256"}
        if any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", column) for column in columns):
            raise ValueError("forest CSV columns must be safe CSV names")
        if len(set(columns)) != len(columns) or set(columns) & reserved:
            raise ValueError("forest CSV columns must be distinct and not reserved selector names")
        samples = [row.sample for row in self.rows]
        labels = [row.label for row in self.rows]
        selectors = [(row.model, row.scope) for row in self.rows]
        if len(samples) != len(set(samples)):
            raise ValueError("forest row samples must be unique")
        if len(labels) != len(set(labels)):
            raise ValueError("forest row labels must be unique")
        if len(selectors) != len(set(selectors)):
            raise ValueError("forest row (model, scope) selectors must be unique")
        return self


class PublicationFigure(PublicationModel):
    """A cited finding and exactly the columns required by its figure kind."""

    kind: FigureKind
    finding: StrictStr = Field(min_length=1)
    forest: PublicationForest | None = None
    x: StrictStr | None = None
    y: StrictStr | None = None
    group: StrictStr | None = None

    @model_validator(mode="after")
    def validate_columns(self) -> PublicationFigure:
        if self.kind == "forest_plot":
            if self.forest is None or self.model_fields_set - {"kind", "finding", "forest"}:
                raise ValueError("forest_plot requires only finding and forest")
            return self
        if self.forest is not None:
            raise ValueError("forest is only allowed for forest_plot")
        required = {
            "estimate_plot": set(),
            "binned_scatter": {"x", "y"},
            "group_trend": {"group", "y"},
        }[self.kind]
        if self.model_fields_set - {"kind", "finding"} != required:
            raise ValueError(f"unexpected or missing columns for figure kind {self.kind}")
        columns = [getattr(self, field) for field in required]
        if any(
            not value or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value)
            for value in columns
        ):
            raise ValueError("figure columns must be named panel fields")
        if len(set(columns)) != len(columns):
            raise ValueError("figure columns must be distinct")
        return self


class BackingNoteAsset(PublicationModel):
    """A note attachment with an explicit public-use decision and digest."""

    path: StrictStr = Field(min_length=1)
    sha256: StrictStr
    permission: Literal["public"]

    @field_validator("path")
    @classmethod
    def validate_asset_path(cls, value: str) -> str:
        if not _is_relative_artifact_path(value):
            raise ValueError("backing note asset paths must be normalized relative paths")
        return value

    @field_validator("sha256")
    @classmethod
    def validate_asset_digest(cls, value: str) -> str:
        if not SHA256_PATTERN.fullmatch(value):
            raise ValueError("backing note asset SHA-256 must be lowercase hexadecimal")
        return value


class BackingNoteReplayInput(PublicationModel):
    reference: StrictStr = Field(min_length=1)
    sha256: StrictStr

    @field_validator("reference")
    @classmethod
    def validate_replay_reference(cls, value: str) -> str:
        if not _is_relative_artifact_path(value):
            raise ValueError("replay input reference must be normalized and relative")
        return value

    @field_validator("sha256")
    @classmethod
    def validate_replay_digest(cls, value: str) -> str:
        if not SHA256_PATTERN.fullmatch(value):
            raise ValueError("replay input SHA-256 must be lowercase hexadecimal")
        return value


class BackingNoteResultReference(PublicationModel):
    recipe_id: StrictStr = Field(min_length=1)
    run_id: StrictStr = Field(min_length=1)
    manifest_sha256: StrictStr
    finding: StrictStr = Field(min_length=1)
    variant: StrictStr = Field(min_length=1)
    table: StrictStr = Field(min_length=1)
    row_selector: dict[StrictStr, Any]
    data_sha256: StrictStr

    @field_validator("manifest_sha256", "data_sha256")
    @classmethod
    def validate_result_digest(cls, value: str) -> str:
        if not SHA256_PATTERN.fullmatch(value):
            raise ValueError("result evidence digests must be lowercase hexadecimal")
        return value

    @field_validator("row_selector")
    @classmethod
    def validate_row_selector(cls, value: dict[str, Any]) -> dict[str, Any]:
        if not value or any(not key.strip() for key in value):
            raise ValueError("result evidence requires a non-empty exact row selector")
        return value


class BackingNoteInvestigation(PublicationModel):
    id: StrictStr = Field(min_length=1)
    revision: int = Field(ge=1)
    method: StrictStr = Field(min_length=1)
    software: dict[StrictStr, StrictStr]
    replay_inputs: list[BackingNoteReplayInput]
    results: list[BackingNoteResultReference] = Field(default_factory=list)
    evidence: list[BackingNoteAsset] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_pinned_investigation(self) -> BackingNoteInvestigation:
        if not self.software or any(not name.strip() or not value.strip()
                                    for name, value in self.software.items()):
            raise ValueError("investigation requires software names and versions")
        if not self.replay_inputs or not (self.results or self.evidence):
            raise ValueError("investigation requires hashed replay inputs and pinned evidence")
        return self

    @property
    def reference(self) -> str:
        return f"{self.id}@{self.revision}"


class PreliminaryInvestigation(PublicationModel):
    """Brief description of preliminary work without pinned result evidence."""

    id: StrictStr = Field(min_length=1)
    revision: int = Field(ge=1)
    kind: Literal["preliminary"]
    method: StrictStr = Field(min_length=1)

    @field_validator("id")
    @classmethod
    def validate_investigation_id(cls, value: str) -> str:
        if not SLUG_PATTERN.fullmatch(value):
            raise ValueError("investigation id must be a canonical slug")
        return value

    @field_validator("method")
    @classmethod
    def validate_method(cls, value: str) -> str:
        if not value.strip() or not value.isprintable():
            raise ValueError("preliminary method must be nonblank printable text")
        return value

    @property
    def reference(self) -> str:
        return f"{self.id}@{self.revision}"


type InvestigationRecord = BackingNoteInvestigation | PreliminaryInvestigation


def parse_investigation_record(item: dict[str, Any]) -> InvestigationRecord:
    """Parse either supported pinned or preliminary investigation record shape."""
    if item.get("kind") == "preliminary":
        return PreliminaryInvestigation.model_validate(item)
    return BackingNoteInvestigation.model_validate(item)


def _validate_investigation_references(values: list[str]) -> list[str]:
    if any(not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*@[1-9][0-9]*", value) for value in values):
        raise ValueError("investigations must be stable id@revision references")
    if len(values) != len(set(values)):
        raise ValueError("investigation references must be unique")
    return values


def _validate_note_record_refs(
    investigations: list[str], records: list[InvestigationRecord], assets: list[Any]
) -> None:
    refs = [item.reference for item in records]
    if not refs or refs != investigations:
        raise ValueError("each note investigation reference requires exactly one pinned record")
    if any(isinstance(item, PreliminaryInvestigation) for item in records):
        if len(records) != 1 or assets:
            raise ValueError(
                "a preliminary investigation must be the note's sole record with no assets"
            )


class BackingNote(PublicationModel):
    """Authored, versioned research note attached to one published finding."""

    finding: StrictStr = Field(min_length=1)
    note_id: StrictStr | None = None
    path: StrictStr = Field(min_length=1)
    revision: int = Field(ge=1)
    investigations: list[StrictStr] = Field(default_factory=list)
    assets: list[BackingNoteAsset] = Field(default_factory=list)
    investigation_records: list[InvestigationRecord] = Field(default_factory=list)

    @field_validator("finding", "note_id", "path")
    @classmethod
    def validate_backing_note_text(cls, value: str, info) -> str:
        if value is not None and not value.strip():
            raise ValueError(f"{info.field_name} must not be blank")
        if info.field_name == "path" and not _is_relative_artifact_path(value):
            raise ValueError("backing note path must be a normalized relative path")
        return value

    @model_validator(mode="after")
    def validate_note_id(self) -> BackingNote:
        if self.note_id is None:
            object.__setattr__(self, "note_id", self.finding)
        if not SLUG_PATTERN.fullmatch(self.note_id or ""):
            raise ValueError("note_id must be a canonical slug")
        _validate_note_record_refs(
            self.investigations, self.investigation_records, self.assets
        )
        return self

    @field_validator("investigations")
    @classmethod
    def validate_investigation_refs(cls, values: list[str]) -> list[str]:
        return _validate_investigation_references(values)

    @field_validator("assets")
    @classmethod
    def validate_note_assets(cls, values: list[BackingNoteAsset]) -> list[BackingNoteAsset]:
        paths = [v.path for v in values]
        if len(paths) != len(set(paths)):
            raise ValueError("backing note assets must be unique")
        return values


class PackagedBackingNote(PublicationModel):
    """Verified package metadata for one note, with package asset paths and digest."""

    finding: StrictStr = Field(min_length=1)
    note_id: StrictStr
    path: StrictStr = Field(min_length=1)
    revision: int = Field(ge=1)
    investigations: list[StrictStr] = Field(min_length=1)
    assets: list[StrictStr]
    sha256: StrictStr
    investigation_records: list[InvestigationRecord] = Field(min_length=1)

    @field_validator("finding", "note_id", "path")
    @classmethod
    def validate_packaged_text(cls, value: str, info) -> str:
        if not value.strip():
            raise ValueError(f"{info.field_name} must not be blank")
        if info.field_name == "path" and not _is_relative_artifact_path(value):
            raise ValueError("backing note path must be a normalized relative path")
        return value

    @field_validator("note_id")
    @classmethod
    def validate_packaged_note_id(cls, value: str) -> str:
        if not SLUG_PATTERN.fullmatch(value):
            raise ValueError("note_id must be a canonical slug")
        return value

    @field_validator("sha256")
    @classmethod
    def validate_note_digest(cls, value: str) -> str:
        if not SHA256_PATTERN.fullmatch(value):
            raise ValueError("backing note SHA-256 must be lowercase hexadecimal")
        return value

    @field_validator("assets")
    @classmethod
    def validate_packaged_assets(cls, values: list[str]) -> list[str]:
        if any(not _is_relative_artifact_path(value) for value in values):
            raise ValueError("backing note asset paths must be normalized relative paths")
        if len(values) != len(set(values)):
            raise ValueError("backing note assets must be unique")
        return values

    @field_validator("investigations")
    @classmethod
    def validate_packaged_investigations(cls, values: list[str]) -> list[str]:
        return _validate_investigation_references(values)

    @model_validator(mode="after")
    def validate_packaged_note(self) -> PackagedBackingNote:
        expected_path = f"backing-notes/{self.note_id}/r{self.revision}.md"
        if self.path != expected_path:
            raise ValueError(f"backing note path must be {expected_path!r}")
        asset_dir = PurePosixPath("backing-notes", self.note_id, "assets")
        if any(PurePosixPath(asset).parent != asset_dir for asset in self.assets):
            raise ValueError("backing note assets must be inside the note's assets directory")
        _validate_note_record_refs(
            self.investigations, self.investigation_records, self.assets
        )
        return self


def validate_backing_notes(
    notes: Sequence[BackingNote | PackagedBackingNote], findings: set[str] | None
) -> None:
    """Validate cross-note identity, citation, and shared investigation consistency."""
    note_ids = [note.note_id for note in notes]
    if len(note_ids) != len(set(note_ids)):
        raise ValueError("backing note IDs must be unique")
    paths = [note.path for note in notes]
    if len(paths) != len(set(paths)):
        raise ValueError("backing note paths must be unique")
    if findings is not None and any(note.finding not in findings for note in notes):
        raise ValueError("backing notes must belong to cited findings")

    pins: dict[str, tuple[int, bytes]] = {}
    for note in notes:
        for record in note.investigation_records:
            raw = canonical_bytes(record.model_dump(mode="json"))
            prior_revision, prior_record = pins.setdefault(record.id, (record.revision, raw))
            if prior_revision != record.revision:
                raise ValueError("a publication may use only one revision per investigation ID")
            if prior_record != raw:
                raise ValueError("shared investigation records must be identical across notes")
            if isinstance(record, BackingNoteInvestigation) and findings is not None:
                invalid_findings = {result.finding for result in record.results} - findings
                if invalid_findings:
                    raise ValueError(
                        "investigation result findings must be cited by this publication"
                    )


class PublicationLockStatus(PublicationModel):
    """Normalized lock state copied from the verified bundle."""

    status: Literal["matched", "modified", "unlocked"]
    components: list[StrictStr] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_components(self) -> PublicationLockStatus:
        if self.status == "modified" and not self.components:
            raise ValueError("modified lock status requires components")
        if self.status != "modified" and self.components:
            raise ValueError("only modified lock status may list components")
        if len(self.components) != len(set(self.components)):
            raise ValueError("lock status components must be unique")
        return self


class PublicationPageVariant(PublicationModel):
    """One page-renderable robustness check."""

    id: StrictStr = Field(min_length=1)
    description: StrictStr = Field(min_length=1)
    evaluation_status: StrictStr = Field(min_length=1)
    verdict: PublicVerdict | None = None
    agrees: bool | None = None
    unavailable_reason: SafeUnavailableReason | None = None

    @field_validator("verdict", mode="before")
    @classmethod
    def parse_verdict(cls, value: Any) -> PublicVerdict | None:
        if value is None or isinstance(value, PublicVerdict):
            return value
        if isinstance(value, str):
            try:
                return PublicVerdict(value)
            except ValueError as exc:
                raise ValueError("invalid public verdict") from exc
        raise ValueError("verdict must be a public verdict string")

    @field_validator("unavailable_reason", mode="before")
    @classmethod
    def parse_unavailable_reason(cls, value: Any) -> SafeUnavailableReason | None:
        if value is None or isinstance(value, SafeUnavailableReason):
            return value
        if isinstance(value, str):
            try:
                return SafeUnavailableReason(value)
            except ValueError as exc:
                raise ValueError("invalid safe unavailable reason") from exc
        raise ValueError("unavailable_reason must use the closed public-safe vocabulary")

    @field_validator("id", "description", "evaluation_status")
    @classmethod
    def validate_nonblank(cls, value: str, info) -> str:
        if not value.strip():
            raise ValueError(f"{info.field_name} must not be blank")
        if info.field_name == "description" and ("\n" in value or "\r" in value):
            raise ValueError("variant descriptions must fit on one line")
        return value

    @model_validator(mode="after")
    def validate_availability(self) -> PublicationPageVariant:
        if self.evaluation_status == "not_evaluated":
            if (
                self.verdict is not None
                or self.agrees is not None
                or self.unavailable_reason is None
            ):
                raise ValueError(
                    "not_evaluated variant requires a safe reason and has no verdict or agreement"
                )
        elif self.verdict is None or self.unavailable_reason is not None or self.agrees is None:
            raise ValueError("evaluated variant requires a verdict and agreement value")
        return self


class PublicationPageFinding(PublicationModel):
    """Page representation of one cited finding."""

    id: StrictStr = Field(min_length=1)
    claim: StrictStr = Field(min_length=1)
    base_verdict: PublicVerdict
    compatible_with: list[float | int] | None = None
    variants: list[PublicationPageVariant] = Field(default_factory=list)

    @field_validator("compatible_with")
    @classmethod
    def validate_compatible_values(
        cls, values: list[int | float] | None
    ) -> list[int | float] | None:
        if values is None:
            return None
        for value in values:
            if isinstance(value, bool) or not _is_finite_number(value):
                raise ValueError("compatible_with values must be finite numbers")
        return values

    @field_validator("base_verdict", mode="before")
    @classmethod
    def parse_base_verdict(cls, value: Any) -> PublicVerdict:
        if isinstance(value, PublicVerdict):
            return value
        if isinstance(value, str):
            try:
                return PublicVerdict(value)
            except ValueError as exc:
                raise ValueError("invalid base public verdict") from exc
        raise ValueError("base_verdict must be a public verdict string")

    @model_validator(mode="after")
    def validate_compatible_references(self) -> PublicationPageFinding:
        if self.base_verdict is PublicVerdict.INCONCLUSIVE and self.compatible_with is None:
            raise ValueError(
                "inconclusive finding requires compatible_with, including an empty list"
            )
        if self.base_verdict is not PublicVerdict.INCONCLUSIVE and self.compatible_with is not None:
            raise ValueError("compatible_with is only present for inconclusive findings")
        return self


class RendererFindingCue(PublicationModel):
    """Finding identity and reference-state cue embedded in the Markdown body."""

    id: StrictStr = Field(min_length=1)
    compatible_with_state: CompatibleWithState


class PublicationRendererCues(PublicationModel):
    """Versioned renderer metadata emitted as an HTML comment in index.md."""

    primary_finding: StrictStr = Field(min_length=1)
    findings: list[RendererFindingCue] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_renderer_findings(self) -> PublicationRendererCues:
        ids = [finding.id for finding in self.findings]
        if len(ids) != len(set(ids)):
            raise ValueError("renderer finding IDs must be unique")
        if self.primary_finding not in ids:
            raise ValueError("primary_finding must identify one renderer finding")
        return self


class PublicationHistoryEntry(PublicationModel):
    """One append-only release history row, including safe tombstone projection."""

    published_at: StrictStr
    disclosure_receipt: StrictStr | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")
    run_id: StrictStr | None = None
    manifest_sha256: StrictStr | None = None
    headline_verdict: HeadlineVerdict | None = None
    lock_status: PublicationLockStatus | None = None
    status: PublicationStatus
    change_note: StrictStr | None = None

    @field_validator("headline_verdict", mode="before")
    @classmethod
    def parse_headline_verdict(cls, value: Any) -> HeadlineVerdict | None:
        if value is None or isinstance(value, HeadlineVerdict):
            return value
        if isinstance(value, str):
            try:
                return HeadlineVerdict(value)
            except ValueError as exc:
                raise ValueError("invalid headline verdict") from exc
        raise ValueError("headline_verdict must be a headline verdict string")

    @field_validator("published_at")
    @classmethod
    def validate_published_at(cls, value: str) -> str:
        _require_timezone_timestamp(value, name="published_at")
        return value

    @field_validator("manifest_sha256")
    @classmethod
    def validate_optional_manifest_digest(cls, value: str | None) -> str | None:
        if value is not None and not SHA256_PATTERN.fullmatch(value):
            raise ValueError("manifest_sha256 must be a lowercase 64-character SHA-256 digest")
        return value

    @field_validator("run_id", "change_note")
    @classmethod
    def validate_optional_nonblank(cls, value: str | None, info) -> str | None:
        if value is not None and not value.strip():
            raise ValueError(f"{info.field_name} must not be blank when provided")
        return value

    @model_validator(mode="after")
    def validate_history_release(self) -> PublicationHistoryEntry:
        values = (self.run_id, self.manifest_sha256, self.headline_verdict, self.lock_status)
        if self.has_result_identity and (
            self.status == "retracted" or any(value is None for value in values)
        ):
            raise ValueError("release history requires a complete, publishable result identity")
        return self

    @property
    def has_result_identity(self) -> bool:
        return any(
            field is not None for field in (
                self.run_id, self.manifest_sha256, self.headline_verdict, self.lock_status
            )
        )


class PublicationPage(PublicationModel):
    """Validated `index.md` frontmatter, with a minimal retraction tombstone."""

    publication_format_version: Literal[1]
    slug: StrictStr = Field(min_length=1)
    title: StrictStr = Field(min_length=1)
    question: StrictStr = Field(min_length=1)
    headline_verdict: HeadlineVerdict | None = None
    base_verdict: PublicVerdict | None = None
    robustness_status: RobustnessStatus | None = None
    headline_text: StrictStr | None = None
    status: PublicationStatus
    superseded_by: StrictStr | None = None
    retraction_note: StrictStr | None = None
    change_note: StrictStr | None = None
    tags: list[StrictStr] | None = None
    geographies: StrictStr | None = None
    published_at: StrictStr
    lock_status: PublicationLockStatus | None = None
    provenance_tier: ProvenanceTier | None = None
    reproducibility: ReproducibilityStatus | None = None
    execution_status: Literal["complete", "partial", "failed"] | None = None
    diagnostics_status: Literal[
        "pass", "fail", "incomplete", "not_applicable", "none"
    ] | None = None
    findings_status: Literal["all_evaluated", "some_not_evaluated", "ambiguous"] | None = None
    distribution_status: Literal["full", "withheld", "private"] | None = None
    findings: list[PublicationPageFinding] | None = None
    limitations: list[StrictStr] | None = None
    history: list[PublicationHistoryEntry]

    @field_validator("headline_verdict", mode="before")
    @classmethod
    def parse_headline_verdict(cls, value: Any) -> HeadlineVerdict | None:
        if value is None or isinstance(value, HeadlineVerdict):
            return value
        if isinstance(value, str):
            try:
                return HeadlineVerdict(value)
            except ValueError as exc:
                raise ValueError("invalid headline verdict") from exc
        raise ValueError("headline_verdict must be a headline verdict string")

    @field_validator("base_verdict", mode="before")
    @classmethod
    def parse_base_verdict(cls, value: Any) -> PublicVerdict | None:
        if value is None or isinstance(value, PublicVerdict):
            return value
        if isinstance(value, str):
            try:
                return PublicVerdict(value)
            except ValueError as exc:
                raise ValueError("invalid base verdict") from exc
        raise ValueError("base_verdict must be a public verdict string")

    @field_validator("robustness_status", mode="before")
    @classmethod
    def parse_robustness_status(cls, value: Any) -> RobustnessStatus | None:
        if value is None or isinstance(value, RobustnessStatus):
            return value
        if isinstance(value, str):
            try:
                return RobustnessStatus(value)
            except ValueError as exc:
                raise ValueError("invalid robustness status") from exc
        raise ValueError("robustness_status must be a robustness status string")

    @field_validator("slug", "title", "question")
    @classmethod
    def validate_nonblank_page_identity(cls, value: str, info) -> str:
        if not value.strip():
            raise ValueError(f"{info.field_name} must not be blank")
        return value

    @field_validator("published_at")
    @classmethod
    def validate_page_date(cls, value: str) -> str:
        _require_timezone_timestamp(value, name="published_at")
        return value

    @field_validator("publication_format_version", mode="before")
    @classmethod
    def validate_page_format_version(cls, value: Any) -> int:
        return _publication_format_version(value)

    @model_validator(mode="after")
    def validate_page_state(self) -> PublicationPage:
        if not SLUG_PATTERN.fullmatch(self.slug):
            raise ValueError(f"slug must match {SLUG_PATTERN.pattern!r}")
        if self.superseded_by is not None and not SLUG_PATTERN.fullmatch(self.superseded_by):
            raise ValueError("superseded_by must be a canonical slug")
        if self.status == "superseded":
            if self.superseded_by is None or self.superseded_by == self.slug:
                raise ValueError("superseded page requires a distinct superseded_by slug")
            if self.retraction_note is not None:
                raise ValueError("superseded page cannot set retraction_note")
        elif self.status == "active":
            if self.superseded_by is not None or self.retraction_note is not None:
                raise ValueError("active page cannot set transition-only fields")
        else:
            if self.retraction_note is None or not self.retraction_note.strip():
                raise ValueError("retracted page requires retraction_note")
            if self.superseded_by is not None:
                raise ValueError("retracted page cannot set superseded_by")
            tombstone_fields = (
                self.headline_verdict,
                self.base_verdict,
                self.robustness_status,
                self.headline_text,
                self.lock_status,
                self.provenance_tier,
                self.reproducibility,
                self.execution_status,
                self.diagnostics_status,
                self.findings_status,
                self.distribution_status,
                self.findings,
                self.limitations,
            )
            tombstone_fields += (self.tags, self.geographies)
            if any(value not in (None, [], {}) for value in tombstone_fields):
                raise ValueError("retracted page cannot expose result details")
            if any(entry.has_result_identity for entry in self.history):
                raise ValueError("retracted page cannot expose withdrawn release identities")
        if self.status != "retracted":
            if any(not entry.has_result_identity for entry in self.history):
                raise ValueError("active or superseded page requires complete release history")
            required = {
                "headline_verdict": self.headline_verdict,
                "base_verdict": self.base_verdict,
                "robustness_status": self.robustness_status,
                "headline_text": self.headline_text,
                "tags": self.tags,
                "geographies": self.geographies,
                "lock_status": self.lock_status,
                "provenance_tier": self.provenance_tier,
                "reproducibility": self.reproducibility,
                "execution_status": self.execution_status,
                "diagnostics_status": self.diagnostics_status,
                "findings_status": self.findings_status,
                "distribution_status": self.distribution_status,
                "findings": self.findings,
                "limitations": self.limitations,
            }
            missing = [name for name, value in required.items() if value is None]
            if missing:
                raise ValueError(f"active or superseded page is missing fields: {sorted(missing)}")
            if self.tags is not None and len(self.tags) != len(set(self.tags)):
                raise ValueError("page tags must be unique")
            if self.findings is not None:
                finding_ids = [finding.id for finding in self.findings]
                if len(finding_ids) != len(set(finding_ids)):
                    raise ValueError("page findings must be unique")
        return self


class PublicationProvenanceBundle(PublicationBundleReference):
    """The cited source bundle identity copied into provenance.json."""

    bundle_format_version: StrictStr
    created_at: StrictStr
    spec_hash: StrictStr
    component_hashes: dict[StrictStr, StrictStr]
    lock_status: PublicationLockStatus
    execution_status: Literal["complete", "partial", "failed"]
    diagnostics_status: Literal["pass", "fail", "incomplete", "not_applicable", "none"]
    findings_status: Literal["all_evaluated", "some_not_evaluated", "ambiguous"]
    distribution_status: Literal["full", "withheld", "private"]

    @field_validator("created_at")
    @classmethod
    def validate_created_at(cls, value: str) -> str:
        _require_timezone_timestamp(value, name="created_at")
        return value

    @field_validator("spec_hash")
    @classmethod
    def validate_spec_hash(cls, value: str) -> str:
        if not SHA256_PATTERN.fullmatch(value):
            raise ValueError("spec_hash must be a lowercase 64-character SHA-256 digest")
        return value

    @field_validator("component_hashes")
    @classmethod
    def validate_component_hashes(cls, values: dict[str, str]) -> dict[str, str]:
        if any(
            not name.strip() or not SHA256_PATTERN.fullmatch(digest)
            for name, digest in values.items()
        ):
            raise ValueError("component_hashes must map names to lowercase SHA-256 digests")
        return values


class PublicationProvenance(PublicationModel):
    """Strict provenance.json contract, including the minimal tombstone form."""

    publication_format_version: Literal[1]
    bundle: PublicationProvenanceBundle | None = None
    publish_tool_version: StrictStr | None = None
    published_at: StrictStr | None = None
    source_files: dict[StrictStr, StrictStr] | None = None
    placeholders: list[dict[str, Any]] | None = None
    result_values: list[dict[str, Any]] | None = None
    artifacts: list[dict[str, Any]] | None = None
    permission_decisions: list[dict[str, Any]] | None = None
    backing_notes: list[dict[str, Any]] | None = None
    reproducibility: dict[str, Any] | None = None
    asset_sha256: dict[StrictStr, StrictStr]

    @field_validator("backing_notes")
    @classmethod
    def validate_packaged_backing_notes(
        cls, values: list[dict[str, Any]] | None
    ) -> list[dict[str, Any]] | None:
        if values is None:
            return values
        notes = [PackagedBackingNote.model_validate(item) for item in values]
        validate_backing_notes(notes, None)
        return values

    @field_validator("published_at")
    @classmethod
    def validate_provenance_date(cls, value: str | None) -> str | None:
        if value is not None:
            _require_timezone_timestamp(value, name="published_at")
        return value

    @field_validator("publication_format_version", mode="before")
    @classmethod
    def validate_provenance_format_version(cls, value: Any) -> int:
        return _publication_format_version(value)

    @field_validator("publish_tool_version")
    @classmethod
    def validate_tool_version(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("publish_tool_version must not be blank")
        return value

    @field_validator("source_files", "asset_sha256")
    @classmethod
    def validate_digest_maps(cls, values: dict[str, str] | None, info) -> dict[str, str] | None:
        if values is None:
            return None
        if any(
            not _is_relative_artifact_path(name) or not SHA256_PATTERN.fullmatch(digest)
            for name, digest in values.items()
        ):
            raise ValueError(f"{info.field_name} must map paths to lowercase SHA-256 digests")
        return values

    @model_validator(mode="after")
    def validate_provenance_form(self) -> PublicationProvenance:
        if self.bundle is None:
            allowed_tombstone = {"publication_format_version", "asset_sha256"}
            present = self.model_fields_set
            if present - allowed_tombstone:
                raise ValueError(
                    "retraction provenance may contain only format version and asset_sha256"
                )
            if "index.md" not in self.asset_sha256:
                raise ValueError("retraction provenance asset_sha256 must include index.md")
        else:
            required = {
                "publish_tool_version": self.publish_tool_version,
                "published_at": self.published_at,
                "source_files": self.source_files,
                "placeholders": self.placeholders,
                "result_values": self.result_values,
                "artifacts": self.artifacts,
                "permission_decisions": self.permission_decisions,
                "reproducibility": self.reproducibility,
            }
            missing = [name for name, value in required.items() if value is None]
            if missing:
                raise ValueError(f"provenance is missing fields: {sorted(missing)}")
            if "index.md" not in self.asset_sha256:
                raise ValueError("asset_sha256 must include index.md")
        return self


class PublicationIndexEntry(PublicationModel):
    """One deterministic index entry and its supersession links."""

    slug: StrictStr = Field(min_length=1)
    title: StrictStr = Field(min_length=1)
    question: StrictStr = Field(min_length=1)
    headline_verdict: HeadlineVerdict | None = None
    status: PublicationStatus
    tags: list[StrictStr] = Field(default_factory=list)
    published_at: StrictStr
    superseded_by: StrictStr | None = None
    supersedes: list[StrictStr] = Field(default_factory=list)
    replacement_status: PublicationStatus | None = None

    @field_validator("headline_verdict", mode="before")
    @classmethod
    def parse_index_headline_verdict(cls, value: Any) -> HeadlineVerdict | None:
        if value is None or isinstance(value, HeadlineVerdict):
            return value
        if isinstance(value, str):
            try:
                return HeadlineVerdict(value)
            except ValueError as exc:
                raise ValueError("invalid headline verdict") from exc
        raise ValueError("headline_verdict must be a headline verdict string")

    @field_validator("published_at")
    @classmethod
    def validate_index_date(cls, value: str) -> str:
        _require_timezone_timestamp(value, name="published_at")
        return value

    @model_validator(mode="after")
    def validate_index_links(self) -> PublicationIndexEntry:
        if not SLUG_PATTERN.fullmatch(self.slug):
            raise ValueError("slug must be canonical")
        if self.superseded_by is not None and not SLUG_PATTERN.fullmatch(self.superseded_by):
            raise ValueError("superseded_by must be canonical")
        if any(not SLUG_PATTERN.fullmatch(slug) for slug in self.supersedes):
            raise ValueError("supersedes entries must be canonical slugs")
        if len(self.supersedes) != len(set(self.supersedes)):
            raise ValueError("supersedes entries must be unique")
        if self.status == "retracted" and self.headline_verdict is not None:
            raise ValueError("retracted index entries cannot show a headline verdict")
        if self.status != "retracted" and self.headline_verdict is None:
            raise ValueError("active and superseded index entries require a headline verdict")
        if self.status == "superseded" and self.superseded_by is None:
            raise ValueError("superseded index entries require superseded_by")
        if self.replacement_status is not None and self.superseded_by is None:
            raise ValueError("replacement_status requires superseded_by")
        return self


def _require_timezone_timestamp(value: str, *, name: str) -> None:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{name} must be an ISO-8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{name} must include a timezone")


def _publication_format_version(value: Any) -> int:
    if isinstance(value, bool) or value != 1:
        raise ValueError("publication_format_version must be integer 1")
    return 1


def _is_relative_artifact_path(value: str) -> bool:
    path = PurePosixPath(value)
    windows_path = PureWindowsPath(value)
    return (
        bool(value)
        and "\\" not in value
        and path.as_posix() == value
        and not path.is_absolute()
        and not windows_path.is_absolute()
        and not windows_path.drive
        and all(part not in {"", ".", ".."} for part in path.parts)
    )


def _is_finite_number(value: int | float) -> bool:
    return isinstance(value, int) or math.isfinite(value)


class PublicationSource(PublicationModel):
    """Validated ``publication.yaml`` metadata, independent of filesystem I/O."""

    publication_format_version: Literal[1]
    slug: StrictStr = Field(min_length=1)
    title: StrictStr = Field(min_length=1)
    question: StrictStr = Field(min_length=1)
    status: PublicationStatus
    superseded_by: StrictStr | None = None
    retraction_note: StrictStr | None = None
    tags: list[StrictStr] = Field(default_factory=list)
    geographies: StrictStr | None = None
    bundle: PublicationBundleReference | None = None
    findings: list[StrictStr] = Field(default_factory=list)
    primary_finding: StrictStr | None = None
    headline_text: StrictStr | None = None
    variant_descriptions: dict[StrictStr, StrictStr] = Field(default_factory=dict)
    figures: list[PublicationFigure] = Field(default_factory=list)
    backing_notes: list[BackingNote] = Field(default_factory=list)
    change_note: StrictStr | None = None

    @field_validator("slug", "title", "question", "geographies")
    @classmethod
    def validate_nonblank(cls, value: str | None, info) -> str | None:
        if value is not None and not value.strip():
            raise ValueError(f"{info.field_name} must not be blank")
        return value

    @field_validator("publication_format_version", mode="before")
    @classmethod
    def validate_source_format_version(cls, value: Any) -> int:
        return _publication_format_version(value)

    @field_validator("slug", "superseded_by")
    @classmethod
    def validate_slug(cls, value: str | None, info) -> str | None:
        if value is not None and not SLUG_PATTERN.fullmatch(value):
            raise ValueError(f"{info.field_name} must match {SLUG_PATTERN.pattern!r}")
        return value

    @field_validator("retraction_note", "change_note")
    @classmethod
    def validate_optional_note(cls, value: str | None, info) -> str | None:
        if value is not None and not value.strip():
            raise ValueError(f"{info.field_name} must not be blank when provided")
        return value

    @field_validator("headline_text")
    @classmethod
    def validate_authored_headline(cls, value: str | None) -> str | None:
        if value is None:
            return value
        if not value.strip():
            raise ValueError("headline_text must not be blank")
        if value.strip().casefold() in STANDARD_HEADLINE_TEXTS:
            raise ValueError(
                "headline_text must be authored, not a standard verdict sentence"
            )
        return value

    @field_validator("tags")
    @classmethod
    def validate_tags(cls, values: list[str]) -> list[str]:
        if any(not value.strip() for value in values):
            raise ValueError("tags must not contain blank values")
        if len(values) != len(set(values)):
            raise ValueError("tags must be unique")
        return values

    @field_validator("findings")
    @classmethod
    def validate_findings(cls, values: list[str]) -> list[str]:
        if any(not value.strip() for value in values):
            raise ValueError("findings must not contain blank IDs")
        if len(values) != len(set(values)):
            raise ValueError("findings must be unique and retain display order")
        return values

    @field_validator("variant_descriptions")
    @classmethod
    def validate_variant_descriptions(cls, values: dict[str, str]) -> dict[str, str]:
        for variant_id, description in values.items():
            if not variant_id.strip() or not description.strip():
                raise ValueError("variant descriptions require nonblank IDs and text")
            if "\n" in description or "\r" in description:
                raise ValueError("variant descriptions must fit on one line")
        return values

    @model_validator(mode="after")
    def validate_source(self) -> PublicationSource:
        if not SLUG_PATTERN.fullmatch(self.slug):
            raise ValueError(f"slug must match {SLUG_PATTERN.pattern!r}")

        figure_keys = [(figure.kind, figure.finding) for figure in self.figures]
        if len(figure_keys) != len(set(figure_keys)):
            raise ValueError("figure requests must be unique")
        uncited_figures = sorted({figure.finding for figure in self.figures} - set(self.findings))
        if uncited_figures:
            raise ValueError(
                f"figure findings must be cited by this publication: {uncited_figures}"
            )

        validate_backing_notes(self.backing_notes, set(self.findings))

        if self.status in {"active", "superseded"}:
            if self.headline_text is None:
                raise ValueError(
                    "active or superseded publication requires an authored headline_text"
                )

        if self.status == "active":
            if self.geographies is None:
                raise ValueError("active publication requires geographies")
            if self.superseded_by is not None or self.retraction_note is not None:
                raise ValueError("active publication cannot set superseded_by or retraction_note")
            self._validate_results_release()
        elif self.status == "superseded":
            if self.geographies is None:
                raise ValueError("superseded publication requires geographies")
            if self.superseded_by is None:
                raise ValueError("superseded publication requires superseded_by")
            if self.superseded_by == self.slug:
                raise ValueError("superseded_by must identify a different publication slug")
            if self.retraction_note is not None:
                raise ValueError("superseded publication cannot set retraction_note")
            self._validate_results_release()
        else:
            if self.retraction_note is None:
                raise ValueError("retracted publication requires retraction_note")
            if self.superseded_by is not None:
                raise ValueError("retracted publication cannot set superseded_by")
            if self.bundle is None and (
                self.findings or self.primary_finding is not None or self.figures
            ):
                raise ValueError(
                    "a retraction without a bundle cannot select findings or figures"
                )
            if self.primary_finding is not None and self.primary_finding not in self.findings:
                raise ValueError("primary_finding must be included in findings")
        return self

    def _validate_results_release(self) -> None:
        if self.bundle is None:
            raise ValueError(f"{self.status} publication requires a bundle reference")
        if not self.findings:
            raise ValueError(f"{self.status} publication requires at least one cited finding")
        if self.primary_finding is None or self.primary_finding not in self.findings:
            raise ValueError("primary_finding must be included in findings")


__all__ = [
    "BackingNote",
    "BackingNoteAsset",
    "BackingNoteInvestigation",
    "BackingNoteReplayInput",
    "BackingNoteResultReference",
    "BandVerdict",
    "CompatibleWithState",
    "FigureKind",
    "HeadlineVerdict",
    "PackagedBackingNote",
    "PreliminaryInvestigation",
    "PublicationHistoryEntry",
    "PublicationIndexEntry",
    "PublicationLockStatus",
    "PublicationPage",
    "PublicationPageFinding",
    "PublicationPageVariant",
    "PublicationProvenance",
    "PublicationProvenanceBundle",
    "PublicationBundleReference",
    "PublicationFigure",
    "PublicationForest",
    "PublicationForestRow",
    "PublicationRendererCues",
    "PublicationSource",
    "PublicationStatus",
    "PublicVerdict",
    "ReproducibilityStatus",
    "SafeUnavailableReason",
    "ProvenanceTier",
    "RendererFindingCue",
]
