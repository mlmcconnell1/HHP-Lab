"""Screen sheltered-count comparisons for problems specific to sheltered PIT counts.

Rules for a pair whose `sheltered_disposition` is accepted, using the area's
`sheltered_count` and year-round `shelter_beds` at both endpoints:

- Excess occupancy: sheltered / beds > 1.10 at either endpoint.
  Caution flag `sheltered_exceeds_year_round_beds`; the pair stays accepted.
- Repeated count: equal sheltered counts with a first count of at least 50.
  Held with `sheltered_count_repeated`.
- Unexplained jump: |sheltered change| > max(40% of first count, 300) and
  |sheltered change - bed change| > max(30% of first count, 300).
  Held with `sheltered_change_review_required`.

A curation entry for the pair replaces the screen decision. Its flags are added
to the pair's sheltered flags; its reason and evidence replace the sheltered reason.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

SHELTERED_CURATION_PATH = "recipes/site-inputs/augmented-msa/sheltered-count-curation.json"
EXCESS_OCCUPANCY_RATIO = 1.10
REPEATED_COUNT_MINIMUM = 50
JUMP_SHARE = 0.40
JUMP_BED_GAP_SHARE = 0.30
JUMP_MINIMUM = 300
EXCESS_FLAG = "sheltered_exceeds_year_round_beds"
REPEATED_FLAG = "sheltered_count_repeated"
JUMP_FLAG = "sheltered_change_review_required"
CURATION_FIELDS = (
    "area_id",
    "first_year",
    "last_year",
    "sheltered_disposition",
    "flags",
    "reason",
    "evidence",
)
CURATED_DISPOSITIONS = frozenset({"accepted", "held"})


def read_sheltered_curation(path: Path | str) -> pd.DataFrame:
    """Read reviewed sheltered-count decisions; a missing file means no decisions."""
    path = Path(path)
    if not path.exists():
        return pd.DataFrame(columns=list(CURATION_FIELDS))
    pairs = json.loads(path.read_text())["pairs"]
    frame = pd.DataFrame(pairs, columns=list(CURATION_FIELDS))
    bad = frame.loc[~frame["sheltered_disposition"].isin(CURATED_DISPOSITIONS)]
    if not bad.empty:
        raise ValueError(
            f"{path} has sheltered_disposition values outside {sorted(CURATED_DISPOSITIONS)}: "
            f"{bad[['area_id', 'first_year', 'last_year']].to_dict('records')}."
        )
    missing = frame.loc[frame["reason"].fillna("").eq("") | frame["evidence"].fillna("").eq("")]
    if not missing.empty:
        raise ValueError(
            f"{path} entries need a reason and evidence: "
            f"{missing[['area_id', 'first_year', 'last_year']].to_dict('records')}."
        )
    if frame.duplicated(["area_id", "first_year", "last_year"]).any():
        raise ValueError(f"{path} lists a pair more than once; keep one decision per pair.")
    return frame.astype({"first_year": int, "last_year": int})


def _add_flags(value: object, *flags: str) -> str:
    existing = {
        flag for flag in str(value if pd.notna(value) else "").split("|") if flag
    }
    return "|".join(sorted(existing | {flag for flag in flags if flag}))


def apply_sheltered_screen(
    pair_ledger: pd.DataFrame,
    endpoints: pd.DataFrame,
    curation: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Apply the sheltered screen and reviewed decisions to `sheltered_*` columns."""
    ledger = pair_ledger.copy()
    counts = endpoints.set_index(["area_id", "year"])[["sheltered_count", "shelter_beds"]]
    decisions = {}
    if curation is not None and not curation.empty:
        decisions = {
            (str(row.area_id), int(row.first_year), int(row.last_year)): row
            for row in curation.itertuples(index=False)
        }
    keys = set(
        zip(ledger["area_id"].astype(str), ledger["first_year"], ledger["last_year"], strict=True)
    )
    unknown = sorted(set(decisions) - keys)
    if unknown:
        raise ValueError(f"Sheltered curation names pairs absent from the ledger: {unknown}.")
    for index, row in ledger.iterrows():
        key = (str(row["area_id"]), int(row["first_year"]), int(row["last_year"]))
        if row["sheltered_disposition"] != "accepted" and key not in decisions:
            continue
        first = counts.loc[(key[0], key[1])] if (key[0], key[1]) in counts.index else None
        last = counts.loc[(key[0], key[2])] if (key[0], key[2]) in counts.index else None
        complete = (
            first is not None
            and last is not None
            and all(
                pd.notna(value)
                for value in (
                    first["sheltered_count"],
                    last["sheltered_count"],
                    first["shelter_beds"],
                    last["shelter_beds"],
                )
            )
        )
        flags = row["sheltered_flags"]
        disposition, reason = row["sheltered_disposition"], row["sheltered_reason"]
        if complete and row["sheltered_disposition"] == "accepted":
            first_count = float(first["sheltered_count"])
            last_count = float(last["sheltered_count"])
            first_beds, last_beds = float(first["shelter_beds"]), float(last["shelter_beds"])
            ratios = [
                count / beds
                for count, beds in ((first_count, first_beds), (last_count, last_beds))
                if beds > 0
            ]
            if any(ratio > EXCESS_OCCUPANCY_RATIO for ratio in ratios):
                flags = _add_flags(flags, EXCESS_FLAG)
            change = last_count - first_count
            bed_change = last_beds - first_beds
            if first_count == last_count and first_count >= REPEATED_COUNT_MINIMUM:
                disposition = "held"
                flags = _add_flags(flags, REPEATED_FLAG)
                reason = (
                    "The sheltered count is identical at both endpoints, which suggests a "
                    "carried-forward value; a dated local count is needed to accept it."
                )
            elif abs(change) > max(JUMP_SHARE * first_count, JUMP_MINIMUM) and abs(
                change - bed_change
            ) > max(JUMP_BED_GAP_SHARE * first_count, JUMP_MINIMUM):
                disposition = "held"
                flags = _add_flags(flags, JUMP_FLAG)
                reason = (
                    "The sheltered count changes far more than year-round beds; local "
                    "evidence must explain the change before the pair is used."
                )
        decision = decisions.get(key)
        if decision is not None:
            if decision.sheltered_disposition == "accepted" and not complete:
                raise ValueError(
                    f"Sheltered curation accepts {key}, but its sheltered counts or beds "
                    "are incomplete; hold the pair instead."
                )
            disposition = decision.sheltered_disposition
            flags = _add_flags(
                str(flags).replace(JUMP_FLAG, "").replace(REPEATED_FLAG, ""),
                *str(decision.flags or "").split("|"),
            )
            reason = f"{decision.reason} Evidence: {decision.evidence}"
        ledger.at[index, "sheltered_disposition"] = disposition
        ledger.at[index, "sheltered_flags"] = flags
        ledger.at[index, "sheltered_reason"] = reason
    return ledger
