from datetime import UTC, datetime, timedelta, timezone

import pytest

from oss_pulse.utils.paths import (
    gharchive_filename,
    gharchive_url,
    hour_range,
    parse_hour,
    to_utc_hour,
)


def test_hour_is_not_zero_padded() -> None:
    assert gharchive_filename(datetime(2026, 12, 1, 5, tzinfo=UTC)) == "2026-12-01-5.json.gz"


def test_midnight_is_hour_zero() -> None:
    assert gharchive_filename(datetime(2026, 12, 1, 0, tzinfo=UTC)) == "2026-12-01-0.json.gz"


def test_two_digit_hour() -> None:
    assert gharchive_filename(datetime(2026, 12, 1, 23, tzinfo=UTC)) == "2026-12-01-23.json.gz"


def test_url() -> None:
    assert (
        gharchive_url(datetime(2026, 1, 2, 7, tzinfo=UTC))
        == "https://data.gharchive.org/2026-01-02-7.json.gz"
    )


def test_to_utc_hour_truncates_and_converts() -> None:
    paris = timezone(timedelta(hours=1))
    assert to_utc_hour(datetime(2026, 12, 1, 6, 42, 13, tzinfo=paris)) == datetime(
        2026, 12, 1, 5, tzinfo=UTC
    )


def test_naive_datetime_is_treated_as_utc() -> None:
    assert to_utc_hour(datetime(2026, 12, 1, 5, 30)) == datetime(2026, 12, 1, 5, tzinfo=UTC)


@pytest.mark.parametrize("value", ["2026-12-01T05", "2026-12-01T05:59:59Z", "2026-12-01 05:00"])
def test_parse_hour(value: str) -> None:
    assert parse_hour(value) == datetime(2026, 12, 1, 5, tzinfo=UTC)


def test_hour_range_is_inclusive_and_crosses_midnight() -> None:
    hours = list(hour_range(datetime(2026, 12, 1, 22), datetime(2026, 12, 2, 1)))
    assert [gharchive_filename(h) for h in hours] == [
        "2026-12-01-22.json.gz",
        "2026-12-01-23.json.gz",
        "2026-12-02-0.json.gz",
        "2026-12-02-1.json.gz",
    ]


def test_hour_range_single_hour() -> None:
    assert len(list(hour_range(datetime(2026, 12, 1, 5), datetime(2026, 12, 1, 5)))) == 1


def test_hour_range_rejects_reversed_bounds() -> None:
    with pytest.raises(ValueError, match="after end"):
        list(hour_range(datetime(2026, 12, 1, 6), datetime(2026, 12, 1, 5)))
