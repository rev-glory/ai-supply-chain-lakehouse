from datetime import UTC, datetime, timedelta

import pytest

from ingestion.osv_client import parse_modified_csv, select_changed

WATERMARK = datetime(2026, 11, 20, 10, 0, 0, tzinfo=UTC)
CUTOFF = WATERMARK - timedelta(days=1)

def test_z_and_plus_zero_offset_give_equal_datetimes():
    z_rows = parse_modified_csv(["2026-11-10T09:00:00Z,OSV-2026-1"])
    offset_rows = parse_modified_csv(["2026-11-10T09:00:00+00:00,OSV-2026-1"])

    assert z_rows[0][0] == offset_rows[0][0]
    assert z_rows[0][0] == datetime(2026, 11, 10, 9, 0, tzinfo=UTC)


def test_output_sorted_by_instant_not_by_string():
    # 09:00+05:30 is 03:30 UTC, which is earlier than 04:00 UTC.
    # A plain string sort would put "09:00..." before "04:00...", which is wrong.
    lines = [
        "2026-11-10T04:00:00Z,OSV-LATER",
        "2026-11-10T09:00:00+05:30,OSV-EARLIER",
    ]

    rows = parse_modified_csv(lines)

    assert [advisory_id for _, advisory_id in rows] == ["OSV-EARLIER", "OSV-LATER"]


def test_blank_and_whitespace_lines_are_skipped():
    lines = [
        "",
        "2026-11-10T09:00:00Z,OSV-1",
        "   ",
        "2026-11-11T09:00:00Z,OSV-2",
        "\t",
    ]

    rows = parse_modified_csv(lines)

    assert len(rows) == 2


def test_malformed_row_without_comma_raises_with_line_number():
    lines = [
        "2026-11-10T09:00:00Z,OSV-1",
        "2026-11-11T09:00:00Z OSV-2",
    ]

    with pytest.raises(ValueError, match="line 2"):
        parse_modified_csv(lines)


def test_malformed_timestamp_raises_with_line_number():
    lines = [
        "2026-11-10T09:00:00Z,OSV-1",
        "not-a-timestamp,OSV-2",
    ]

    with pytest.raises(ValueError, match="line 2"):
        parse_modified_csv(lines)


def test_row_exactly_at_cutoff_is_kept():
    rows = [(CUTOFF, "OSV-BOUNDARY")]

    kept = select_changed(rows, WATERMARK, overlap_days=1)

    assert kept == [(CUTOFF, "OSV-BOUNDARY")]


def test_row_one_second_before_cutoff_is_dropped():
    rows = [(CUTOFF - timedelta(seconds=1), "OSV-TOO-OLD")]

    kept = select_changed(rows, WATERMARK, overlap_days=1)

    assert kept == []


def test_none_watermark_keeps_every_row():
    rows = [
        (datetime(2020, 1, 1, tzinfo=UTC), "OSV-A"),
        (datetime(2026, 11, 20, tzinfo=UTC), "OSV-B"),
    ]

    kept = select_changed(rows, None)

    assert kept == rows

def test_old_row_before_kept_row_does_not_stop_filter():
    old = (CUTOFF - timedelta(days=5), "OSV-OLD")
    kept = (WATERMARK, "OSV-NEW")

    result = select_changed([old, kept], WATERMARK, overlap_days=1)

    assert result == [kept]
