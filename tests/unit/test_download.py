from __future__ import annotations

import gzip
import io
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import requests
from urllib3.response import HTTPResponse

from oss_pulse.ingestion import download
from oss_pulse.ingestion.download import (
    default_window,
    download_hour,
    download_hours,
    partial_name,
)

HOUR = datetime(2026, 12, 1, 5, tzinfo=UTC)
FILENAME = "2026-12-01-5.json.gz"


class FakeResponse:
    """Response whose `raw` is a real urllib3 HTTPResponse, as with requests stream=True."""

    def __init__(
        self,
        status: int,
        body: bytes = b"",
        content_length: int | None = None,
        content_encoding: str | None = None,
    ) -> None:
        self.status_code = status
        length = len(body) if content_length is None else content_length
        self.headers = {"Content-Length": str(length)} if status == 200 else {}
        if content_encoding:
            self.headers["Content-Encoding"] = content_encoding
        self._body = body
        self.reset()

    def reset(self) -> FakeResponse:
        self.raw = HTTPResponse(
            body=io.BytesIO(self._body),
            headers=self.headers,
            status=self.status_code,
            preload_content=False,
        )
        return self

    def __enter__(self) -> FakeResponse:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


class FakeSession:
    def __init__(self, response: FakeResponse) -> None:
        self.response = response
        self.urls: list[str] = []

    def get(self, url: str, **_: Any) -> FakeResponse:
        self.urls.append(url)
        return self.response.reset()  # fresh stream per request


def test_downloads_new_file(tmp_path: Path) -> None:
    session = FakeSession(FakeResponse(200, b"gzipped-bytes"))
    result = download_hour(HOUR, tmp_path, session)  # type: ignore[arg-type]
    assert result.status == "downloaded"
    assert result.bytes_written == len(b"gzipped-bytes")
    assert (tmp_path / FILENAME).read_bytes() == b"gzipped-bytes"
    assert session.urls == [f"https://data.gharchive.org/{FILENAME}"]
    assert not (tmp_path / partial_name(FILENAME)).exists()


def test_existing_file_is_skipped_without_http_call(tmp_path: Path) -> None:
    (tmp_path / FILENAME).write_bytes(b"already here")
    session = FakeSession(FakeResponse(200, b"new"))
    result = download_hour(HOUR, tmp_path, session)  # type: ignore[arg-type]
    assert result.status == "skipped"
    assert session.urls == []
    assert (tmp_path / FILENAME).read_bytes() == b"already here"


def test_not_yet_published_hour_is_missing(tmp_path: Path) -> None:
    result = download_hour(HOUR, tmp_path, FakeSession(FakeResponse(404)))  # type: ignore[arg-type]
    assert result.status == "missing"
    assert list(tmp_path.iterdir()) == []


def test_truncated_download_fails_and_leaves_no_file(tmp_path: Path) -> None:
    session = FakeSession(FakeResponse(200, b"short", content_length=999))
    result = download_hour(HOUR, tmp_path, session)  # type: ignore[arg-type]
    assert result.status == "failed"
    # urllib3 (IncompleteRead) or our size check, whichever detects it first
    assert any(s in (result.error or "") for s in ("IncompleteRead", "truncated"))
    assert list(tmp_path.iterdir()) == []


def test_server_error_fails(tmp_path: Path) -> None:
    result = download_hour(HOUR, tmp_path, FakeSession(FakeResponse(500)))  # type: ignore[arg-type]
    assert result.status == "failed"
    assert list(tmp_path.iterdir()) == []


def test_rerun_is_idempotent(tmp_path: Path) -> None:
    session = FakeSession(FakeResponse(200, b"data"))
    first = download_hours([HOUR], tmp_path, session)  # type: ignore[arg-type]
    second = download_hours([HOUR], tmp_path, session)  # type: ignore[arg-type]
    assert [r.status for r in first + second] == ["downloaded", "skipped"]
    assert sorted(p.name for p in tmp_path.iterdir()) == [FILENAME]


def test_partial_files_do_not_match_autoloader_glob() -> None:
    assert not partial_name(FILENAME).endswith(".json.gz")


def test_default_window_excludes_current_hour() -> None:
    start, end = default_window(datetime(2026, 12, 1, 10, 15, tzinfo=UTC), lookback_hours=3)
    assert (start, end) == (
        datetime(2026, 12, 1, 7, tzinfo=UTC),
        datetime(2026, 12, 1, 9, tzinfo=UTC),
    )


def test_default_window_rejects_zero_lookback() -> None:
    with pytest.raises(ValueError):
        default_window(datetime(2026, 12, 1, 10, tzinfo=UTC), lookback_hours=0)


def test_main_raises_when_a_download_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(download, "make_session", lambda: FakeSession(FakeResponse(500)))
    argv = ["--env", "dev", "--catalog", "workspace", "--dest-dir", str(tmp_path)]
    argv += ["--start", "2026-12-01T05", "--end", "2026-12-01T05"]
    with pytest.raises(RuntimeError, match="1 download"):
        download.main(argv)


def test_main_succeeds_with_explicit_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(download, "make_session", lambda: FakeSession(FakeResponse(200, b"x")))
    argv = ["--env", "dev", "--catalog", "workspace", "--dest-dir", str(tmp_path)]
    argv += ["--start", "2026-12-01T22", "--end", "2026-12-02T01"]
    assert download.main(argv) == 0
    assert len(list(tmp_path.glob("*.json.gz"))) == 4


def test_content_encoding_gzip_keeps_compressed_bytes(tmp_path: Path) -> None:
    # A server/CDN adding Content-Encoding: gzip must not make us store decoded JSON.
    compressed = gzip.compress(b'{"id": "1"}\n' * 50)
    session = FakeSession(FakeResponse(200, compressed, content_encoding="gzip"))
    result = download_hour(HOUR, tmp_path, session)  # type: ignore[arg-type]
    assert result.status == "downloaded"
    assert (tmp_path / FILENAME).read_bytes() == compressed


def test_default_lookback_covers_a_day() -> None:
    assert download.parse_args(["--env", "dev", "--catalog", "c"]).lookback_hours == 24
