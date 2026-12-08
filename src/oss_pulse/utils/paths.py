"""GH Archive hour naming.

Source pattern: https://data.gharchive.org/YYYY-MM-DD-H.json.gz
The hour is 0-23 and NOT zero-padded (AGENTS.md §4).
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

GHARCHIVE_BASE_URL = "https://data.gharchive.org"


def to_utc_hour(value: datetime) -> datetime:
    """Truncate to the hour, in UTC. Naive datetimes are assumed to be UTC."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def parse_hour(value: str) -> datetime:
    """Parse an ISO hour such as '2026-12-01T05' or '2026-12-01T05:00:00Z'."""
    return to_utc_hour(datetime.fromisoformat(value))


def gharchive_filename(hour: datetime) -> str:
    h = to_utc_hour(hour)
    return f"{h:%Y-%m-%d}-{h.hour}.json.gz"


def gharchive_url(hour: datetime) -> str:
    return f"{GHARCHIVE_BASE_URL}/{gharchive_filename(hour)}"


def hour_range(start: datetime, end: datetime) -> Iterator[datetime]:
    """Yield every hour from start to end, both inclusive."""
    current, last = to_utc_hour(start), to_utc_hour(end)
    if current > last:
        raise ValueError(f"start {current.isoformat()} is after end {last.isoformat()}")
    while current <= last:
        yield current
        current += timedelta(hours=1)
