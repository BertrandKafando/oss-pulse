"""Download hourly GH Archive files into the landing UC volume (idempotent).

- Files already present are skipped.
- Each file is written to `_<name>.partial`, size-checked, then renamed; Auto Loader
  only matches `*.json.gz`, so it never sees a partial file.
- A 404 means GH Archive has not published that hour yet: logged, not an error.
  The default window (`--lookback-hours`, 24) re-checks the last day on every run,
  so hours missed by a failed or paused run are caught up (existing files cost only
  an existence check). Older gaps: run once with --start/--end.
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal

import requests
from requests.adapters import HTTPAdapter
from urllib3.exceptions import HTTPError as Urllib3HTTPError
from urllib3.util.retry import Retry

from oss_pulse.utils.config import add_settings_args, settings_from_args
from oss_pulse.utils.log import get_logger
from oss_pulse.utils.paths import gharchive_filename, gharchive_url, hour_range, parse_hour

log = get_logger(__name__)

Status = Literal["downloaded", "skipped", "missing", "failed"]
CHUNK_SIZE = 1024 * 1024
HTTP_TIMEOUT_SECONDS = 120
DEFAULT_LOOKBACK_HOURS = 24


@dataclass(frozen=True)
class DownloadResult:
    hour: datetime
    status: Status
    bytes_written: int = 0
    error: str | None = None


def partial_name(filename: str) -> str:
    return f"_{filename}.partial"


def default_window(now: datetime, lookback_hours: int) -> tuple[datetime, datetime]:
    """Last `lookback_hours` complete hours before `now` (the current hour is never ready)."""
    if lookback_hours < 1:
        raise ValueError("lookback_hours must be >= 1")
    end = now.astimezone(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
    return end - timedelta(hours=lookback_hours - 1), end


def make_session() -> requests.Session:
    retry = Retry(
        total=4,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def download_hour(hour: datetime, dest_dir: Path, session: requests.Session) -> DownloadResult:
    filename = gharchive_filename(hour)
    target = dest_dir / filename
    if target.exists():
        return DownloadResult(hour, "skipped")

    partial = dest_dir / partial_name(filename)
    try:
        with session.get(gharchive_url(hour), stream=True, timeout=HTTP_TIMEOUT_SECONDS) as resp:
            if resp.status_code == 404:  # noqa: PLR2004
                return DownloadResult(hour, "missing")
            resp.raise_for_status()
            expected = resp.headers.get("Content-Length")
            written = 0
            with partial.open("wb") as fh:
                # Read the raw stream: iter_content() would decode a Content-Encoding
                # (gzip) and store JSON under a .json.gz name / break the size check.
                while chunk := resp.raw.read(CHUNK_SIZE, decode_content=False):
                    fh.write(chunk)
                    written += len(chunk)
        if expected is not None and int(expected) != written:
            raise OSError(f"truncated download: {written} of {expected} bytes")
        os.replace(partial, target)
        return DownloadResult(hour, "downloaded", bytes_written=written)
    # raw.read() raises urllib3 errors (e.g. ProtocolError on a cut connection) directly.
    except (requests.RequestException, Urllib3HTTPError, OSError) as exc:
        partial.unlink(missing_ok=True)
        return DownloadResult(hour, "failed", error=str(exc))


def download_hours(
    hours: Iterable[datetime], dest_dir: Path, session: requests.Session
) -> list[DownloadResult]:
    dest_dir.mkdir(parents=True, exist_ok=True)
    results = []
    for hour in hours:
        result = download_hour(hour, dest_dir, session)
        log.info("%s %s %s", gharchive_filename(hour), result.status, result.error or "")
        results.append(result)
    return results


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    add_settings_args(parser)
    parser.add_argument("--start", type=parse_hour, help="first hour, ISO e.g. 2026-12-01T05")
    parser.add_argument("--end", type=parse_hour, help="last hour (inclusive)")
    parser.add_argument("--lookback-hours", type=int, default=DEFAULT_LOOKBACK_HOURS)
    parser.add_argument(
        "--dest-dir", type=Path, help="override the volume path (e.g. local staging in CI)"
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    settings = settings_from_args(args)
    if (args.start is None) != (args.end is None):
        raise SystemExit("--start and --end must be given together")
    if args.start is None:
        start, end = default_window(datetime.now(UTC), args.lookback_hours)
    else:
        start, end = args.start, args.end
    dest_dir = args.dest_dir or Path(settings.landing_volume_path)

    log.info("env=%s window=%s..%s dest=%s", settings.env, start, end, dest_dir)
    results = download_hours(hour_range(start, end), dest_dir, make_session())

    counts = {s: sum(r.status == s for r in results) for s in ("downloaded", "skipped", "missing")}
    failed = [r for r in results if r.status == "failed"]
    log.info("summary %s failed=%d", counts, len(failed))
    if failed:
        # Raise (not return 1): python_wheel_task ignores the entry point's return value.
        hours = ", ".join(gharchive_filename(r.hour) for r in failed)
        raise RuntimeError(f"{len(failed)} download(s) failed: {hours}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
