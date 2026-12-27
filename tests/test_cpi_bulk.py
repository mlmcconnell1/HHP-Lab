"""BLS CPI annual extraction truth table.

| series availability | annual observation | status |
|---------------------|--------------------|--------|
| absent metadata | any | missing_series |
| outside metadata years | any | outside_coverage |
| in range, annual period present, no flag | value | observed |
| in range, annual period present, flag present | preserved value/raw value | flagged |
| in range, other periods present | null | missing_period |
| in range, no periods present | null | missing_year |
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from hhplab.sources.bls.cpi.bulk import CPI_BULK_COLUMNS, read_cpi_bulk

NATIONAL = "CUUR0000SA0"
LOCAL = "CUUSS11ASEHA"
MISSING_LOCAL = "CUUSA104SEHA"
SERIES_HEADER = (
    "series_id", "area_code", "item_code", "seasonal", "periodicity_code", "base_code",
    "base_period", "series_title", "footnote_codes", "begin_year", "begin_period",
    "end_year", "end_period",
)
ITEM_HEADER = ("item_code", "item_name", "display_level", "selectable", "sort_sequence")
DATA_HEADER = ("series_id", "year", "period", "value", "footnote_codes")
SERIES_ROWS = {
    NATIONAL: (
        NATIONAL, "0000", "SA0", "U", "R", "S", "1982-84=100",
        "All items in U.S. city average, not seasonally adjusted", "series-note", "2015", "M01",
        "2023", "M12",
    ),
    LOCAL: (
        LOCAL, "S11A", "SEHA", "U", "S", "S", "1982-84=100",
        "Rent of primary residence in Boston-Cambridge-Newton, not seasonally adjusted",
        "", "2015", "S01", "2023", "S03",
    ),
}
ITEM_ROWS = (
    ("SA0", "All items", "0", "T", "1"),
    ("SEHA", "Rent of primary residence", "2", "T", "138"),
)
ANNUAL_VALUES = {
    (NATIONAL, 2015): 100.0,
    (NATIONAL, 2016): 101.0,
    (LOCAL, 2015): 200.0,
    (LOCAL, 2016): 210.0,
}


def _write_tsv(path: Path, header: tuple[str, ...], rows) -> Path:
    path.write_text(
        "\t".join(header) + "\n"
        + "".join("\t".join(map(str, row)) + "\n" for row in rows),
        encoding="utf-8",
    )
    return path


def _base_inputs(tmp_path, *, series_rows=None, item_rows=None, data_rows=None):
    if series_rows is None:
        series_rows = tuple(SERIES_ROWS.values())
    if item_rows is None:
        item_rows = ITEM_ROWS
    if data_rows is None:
        data_rows = tuple(
            (series_id, year, "M13" if series_id == NATIONAL else "S03", value, "")
            for (series_id, year), value in ANNUAL_VALUES.items()
        )
    return (
        _write_tsv(tmp_path / "cu.data.0.Current", DATA_HEADER, data_rows),
        _write_tsv(tmp_path / "cu.series", SERIES_HEADER, series_rows),
        _write_tsv(tmp_path / "cu.item", ITEM_HEADER, item_rows),
    )


def test_reads_one_unadjusted_annual_observation_per_series_and_year(tmp_path):
    data_path, series_path, item_path = _base_inputs(tmp_path)

    frame = read_cpi_bulk(
        data_path=data_path,
        series_path=series_path,
        item_path=item_path,
        series_ids=(NATIONAL, LOCAL),
        start_year=2015,
        end_year=2016,
    )

    assert tuple(frame.columns) == CPI_BULK_COLUMNS
    assert frame[["series_id", "year", "period", "value", "status"]].to_dict(
        orient="records"
    ) == [
        {"series_id": NATIONAL, "year": 2015, "period": "M13", "value": 100.0,
         "status": "observed"},
        {"series_id": NATIONAL, "year": 2016, "period": "M13", "value": 101.0,
         "status": "observed"},
        {"series_id": LOCAL, "year": 2015, "period": "S03", "value": 200.0,
         "status": "observed"},
        {"series_id": LOCAL, "year": 2016, "period": "S03", "value": 210.0,
         "status": "observed"},
    ]
    assert set(frame["source_id"]) == {"bls/cpi_u_all_items", "bls/cpi_u_local_rent"}
    assert set(frame["seasonal_adjustment"]) == {"not_seasonally_adjusted"}
    assert set(frame["units"]) == {"1982-84=100"}
    assert frame.loc[frame["series_id"] == NATIONAL, "series_footnote_codes"].unique().tolist() == [
        "series-note"
    ]
    assert frame.loc[frame["series_id"] == LOCAL, "item_name"].unique().tolist() == [
        "Rent of primary residence"
    ]


@pytest.mark.parametrize(
    ("raw_value", "footnote_codes", "expected_value", "expected_status"),
    [
        pytest.param("123.4", "A", 123.4, "flagged", id="numeric-flag"),
        pytest.param("-", "X", None, "flagged", id="suppressed-flag"),
    ],
)
def test_flagged_annual_observations_preserve_raw_value_and_footnotes(
    tmp_path, raw_value, footnote_codes, expected_value, expected_status,
):
    data_path, series_path, item_path = _base_inputs(
        tmp_path,
        series_rows=(SERIES_ROWS[NATIONAL],),
        item_rows=(ITEM_ROWS[0],),
        data_rows=((NATIONAL, 2015, "M13", raw_value, footnote_codes),),
    )

    frame = read_cpi_bulk(
        data_path=data_path,
        series_path=series_path,
        item_path=item_path,
        series_ids=(NATIONAL,),
        start_year=2015,
        end_year=2015,
    )

    assert frame.loc[0, "value"] == expected_value
    assert frame.loc[0, "value_raw"] == raw_value
    assert frame.loc[0, "footnote_codes"] == footnote_codes
    assert frame.loc[0, "status"] == expected_status


def test_missing_period_year_series_and_outside_coverage_are_explicit(tmp_path):
    data_path, series_path, item_path = _base_inputs(
        tmp_path,
        series_rows=(SERIES_ROWS[NATIONAL],),
        item_rows=(ITEM_ROWS[0],),
        data_rows=(
            (NATIONAL, 2015, "M13", "100.0", ""),
            (NATIONAL, 2016, "M01", "101.0", ""),
        ),
    )

    frame = read_cpi_bulk(
        data_path=data_path,
        series_path=series_path,
        item_path=item_path,
        series_ids=(NATIONAL, MISSING_LOCAL),
        start_year=2014,
        end_year=2017,
    )
    actual = frame.set_index(["series_id", "year"])

    assert actual.loc[(NATIONAL, 2014), "status"] == "outside_coverage"
    assert actual.loc[(NATIONAL, 2015), "status"] == "observed"
    assert actual.loc[(NATIONAL, 2016), "status"] == "missing_period"
    assert actual.loc[(NATIONAL, 2017), "status"] == "missing_year"
    assert pd.isna(actual.loc[(NATIONAL, 2016), "value"])
    assert set(actual.loc[MISSING_LOCAL, "status"]) == {"missing_series"}


@pytest.mark.parametrize("duplicate_kind", ["data", "series", "item"])
def test_duplicate_series_item_or_observation_keys_are_rejected(tmp_path, duplicate_kind):
    series_rows = (SERIES_ROWS[NATIONAL],)
    item_rows = (ITEM_ROWS[0],)
    data_rows = ((NATIONAL, 2015, "M13", "100.0", ""),)
    if duplicate_kind == "data":
        data_rows += ((NATIONAL, 2015, "M13", "101.0", ""),)
    elif duplicate_kind == "series":
        series_rows += (SERIES_ROWS[NATIONAL],)
    else:
        item_rows += (ITEM_ROWS[0],)
    data_path, series_path, item_path = _base_inputs(
        tmp_path, series_rows=series_rows, item_rows=item_rows, data_rows=data_rows,
    )

    with pytest.raises(ValueError, match="duplicate keys"):
        read_cpi_bulk(
            data_path=data_path,
            series_path=series_path,
            item_path=item_path,
            series_ids=(NATIONAL,),
            start_year=2015,
            end_year=2015,
        )


@pytest.mark.parametrize(
    ("series_id", "metadata_row", "message"),
    [
        pytest.param(
            NATIONAL,
            (NATIONAL, "0000", "SA0", "S", "R", "S", "1982-84=100", "All items", "",
             "2015", "M01", "2023", "M12"),
            "seasonally adjusted",
            id="seasonally-adjusted",
        ),
        pytest.param(
            LOCAL,
            (LOCAL, "S11A", "SEHB", "U", "S", "S", "1982-84=100", "Lodging", "",
             "2015", "S01", "2023", "S02"),
            "expected 'SEHA'",
            id="wrong-item",
        ),
    ],
)
def test_wrong_item_and_seasonal_adjustment_are_rejected(
    tmp_path, series_id, metadata_row, message,
):
    data_path, series_path, item_path = _base_inputs(
        tmp_path,
        series_rows=(metadata_row,),
        item_rows=ITEM_ROWS,
        data_rows=(),
    )

    with pytest.raises(ValueError, match=message):
        read_cpi_bulk(
            data_path=data_path,
            series_path=series_path,
            item_path=item_path,
            series_ids=(series_id,),
            start_year=2015,
            end_year=2015,
        )


@pytest.mark.parametrize(
    ("series_rows", "item_rows", "message"),
    [
        pytest.param(
            ((*SERIES_ROWS[NATIONAL][:10], "M1", "2023", "M12"),), ITEM_ROWS,
            "inconsistent begin_period", id="untrimmed-period-width",
        ),
        pytest.param(
            ((*SERIES_ROWS[NATIONAL][:9], "15", "M01", "2023", "M12"),), ITEM_ROWS,
            "invalid begin_year", id="short-year",
        ),
        pytest.param(
            (SERIES_ROWS[NATIONAL][:7] + ("",) + SERIES_ROWS[NATIONAL][8:],), ITEM_ROWS,
            "missing required series_title", id="missing-title",
        ),
        pytest.param(
            (SERIES_ROWS[NATIONAL][:6] + ("",) + SERIES_ROWS[NATIONAL][7:],), ITEM_ROWS,
            "missing required base_period", id="missing-base-period",
        ),
        pytest.param(
            (SERIES_ROWS[NATIONAL],),
            (("SA0", "", "0", "T", "1"),),
            "empty name for 'SA0'", id="missing-item-name",
        ),
    ],
)
def test_requested_product_requires_item_name_series_title_and_base_period(
    tmp_path, series_rows, item_rows, message,
):
    data_path, series_path, item_path = _base_inputs(
        tmp_path,
        series_rows=series_rows,
        item_rows=item_rows,
        data_rows=(),
    )

    with pytest.raises(ValueError, match=message):
        read_cpi_bulk(
            data_path=data_path,
            series_path=series_path,
            item_path=item_path,
            series_ids=(NATIONAL,),
            start_year=2015,
            end_year=2015,
        )


def test_series_metadata_within_year_rejects_reversed_period_range(tmp_path):
    reversed_coverage = (*SERIES_ROWS[NATIONAL][:10], "M13", "2015", "M01")
    data_path, series_path, item_path = _base_inputs(
        tmp_path,
        series_rows=(reversed_coverage,),
        item_rows=(ITEM_ROWS[0],),
        data_rows=(),
    )

    with pytest.raises(ValueError, match="reversed period coverage"):
        read_cpi_bulk(
            data_path=data_path,
            series_path=series_path,
            item_path=item_path,
            series_ids=(NATIONAL,),
            start_year=2015,
            end_year=2015,
        )


def test_data_without_requested_series_metadata_is_an_inconsistency(tmp_path):
    data_path, series_path, item_path = _base_inputs(
        tmp_path,
        series_rows=(),
        item_rows=(ITEM_ROWS[0],),
        data_rows=((NATIONAL, 2015, "M13", "100.0", ""),),
    )

    with pytest.raises(ValueError, match="without series metadata"):
        read_cpi_bulk(
            data_path=data_path,
            series_path=series_path,
            item_path=item_path,
            series_ids=(NATIONAL,),
            start_year=2015,
            end_year=2015,
        )


@pytest.mark.parametrize(
    ("series_ids", "start_year", "end_year", "message"),
    [
        pytest.param((NATIONAL, NATIONAL), 2015, 2015, "duplicates", id="duplicate-request"),
        pytest.param(("CUSR0000SA0",), 2015, 2015, "Unsupported BLS CPI series", id="sa-series"),
        pytest.param((NATIONAL,), 2016, 2015, "start_year <= end_year", id="reversed-years"),
    ],
)
def test_request_rejects_duplicate_unsupported_or_reversed_inputs(
    tmp_path, series_ids, start_year, end_year, message,
):
    data_path, series_path, item_path = _base_inputs(tmp_path)

    with pytest.raises(ValueError, match=message):
        read_cpi_bulk(
            data_path=data_path,
            series_path=series_path,
            item_path=item_path,
            series_ids=series_ids,
            start_year=start_year,
            end_year=end_year,
        )


@pytest.mark.parametrize(
    ("row", "message"),
    [
        pytest.param(
            (NATIONAL, "2015.5", "M13", "100.0", ""), "non-integral year",
            id="fractional-year",
        ),
        pytest.param(
            (NATIONAL, "2015", "M13", "0.0", ""), "nonpositive or nonfinite",
            id="nonpositive-value",
        ),
        pytest.param(
            (LOCAL, "2015", "M13", "100.0", ""), "non-semiannual period",
            id="local-monthly-period",
        ),
    ],
)
def test_nonintegral_year_nonpositive_value_and_inconsistent_period_are_rejected(
    tmp_path, row, message,
):
    series_id = row[0]
    series_row = SERIES_ROWS[series_id]
    item_row = next(item for item in ITEM_ROWS if item[0] == series_row[2])
    data_path, series_path, item_path = _base_inputs(
        tmp_path,
        series_rows=(series_row,),
        item_rows=(item_row,),
        data_rows=(row,),
    )

    with pytest.raises(ValueError, match=message):
        read_cpi_bulk(
            data_path=data_path,
            series_path=series_path,
            item_path=item_path,
            series_ids=(series_id,),
            start_year=2015,
            end_year=2015,
        )
