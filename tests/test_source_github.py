"""GitHubReleasesSource, alone and routed, against canned responses. No test here touches the network.

The source takes the function that performs its HTTP requests as an argument, and these tests pass one that answers
from memory: a rate limit, a server error and a dropped connection cannot be produced on demand any other way.
"""

import hashlib
import http.client
import io
import json
import logging
import urllib.error
from contextlib import contextmanager
from email.message import Message

import pytest
from conftest import make_catalog

from nfl_lake.bronze.batch.source import (
    FetchResult,
    GitHubReleasesSource,
    ReleaseRoutedSource,
    SourceError,
    UpstreamFile,
)
from nfl_lake.cli import open_source
from nfl_lake.platform.store import LakeStore

SAMPLE_UPDATED_AT = "2026-11-21T16:46:06Z"
SAMPLE_PARQUET_BYTES = b"PAR1 bytes"
SAMPLE_FILE = UpstreamFile(
    release_tag="pbp",
    filename="a.parquet",
    size_bytes=len(SAMPLE_PARQUET_BYTES),
    upstream_updated_at=SAMPLE_UPDATED_AT,
    sha256=None,
    download_url="https://github.com/o/r/releases/download/pbp/a.parquet",
)


def make_release_payload(release_tag, *filenames, digest="sha256:" + "ab" * 32):
    return {
        "tag_name": release_tag,
        "assets": [
            {
                "name": filename,
                "size": 10,
                "updated_at": SAMPLE_UPDATED_AT,
                "digest": digest,
                "browser_download_url": f"https://github.com/o/r/releases/download/{release_tag}/{filename}",
            }
            for filename in filenames
        ],
    }


def make_http_error(http_status, headers=None):
    response_headers = Message()
    for header_name, header_value in (headers or {}).items():
        response_headers[header_name] = header_value
    return urllib.error.HTTPError("https://api.github.com/x", http_status, "error", response_headers, None)


def canned_opener(respond):
    """An `open_url` that answers every request with respond(attempt_number, request), counting from 1, and the
    list it records each request in."""
    recorded_requests = []

    def open_url(request, timeout):
        recorded_requests.append(request)
        return respond(len(recorded_requests), request)

    return open_url, recorded_requests


class IncompleteReadResponse(io.BytesIO):
    def read(self, *args):
        raise http.client.IncompleteRead(b"")


class NetworkGoneResponse(io.BytesIO):
    """The network drops mid-file and the socket raises a plain OSError, as Windows does for 'network is unreachable'."""

    def read(self, *args):
        raise OSError(10051, "A socket operation was attempted to an unreachable network")


class ResponseWithHeaders(io.BytesIO):
    """A response body carrying HTTP headers (e.g. Content-Length or ETag)."""

    def __init__(self, body: bytes, headers: dict[str, str]):
        super().__init__(body)
        self.headers = headers


class ResponseWithLength(ResponseWithHeaders):
    """A body that comes with a Content-Length header, as a real download does."""

    def __init__(self, body: bytes, content_length: int):
        super().__init__(body, {"Content-Length": str(content_length)})


def raise_connection_refused():
    raise urllib.error.URLError("connection refused")


def test_listing_pages_through_every_release_and_reads_the_checksum():
    release_pages = {
        1: [make_release_payload(f"r{index}", "a.parquet") for index in range(100)],
        2: [
            make_release_payload("pbp", "play_by_play_2026.parquet"),
            make_release_payload("old", "b.parquet", digest=None),
        ],
    }
    open_url, requests = canned_opener(
        lambda page_number, request: io.BytesIO(json.dumps(release_pages[page_number]).encode())
    )

    listing = GitHubReleasesSource("o/r", token="t0ken", open_url=open_url).list_files()

    assert len(listing) == 102 and len(requests) == 2
    assert listing["pbp"]["play_by_play_2026.parquet"] == UpstreamFile(
        release_tag="pbp",
        filename="play_by_play_2026.parquet",
        size_bytes=10,
        upstream_updated_at=SAMPLE_UPDATED_AT,
        sha256="ab" * 32,
        download_url="https://github.com/o/r/releases/download/pbp/play_by_play_2026.parquet",
    )
    assert listing["old"]["b.parquet"].sha256 is None
    assert "/repos/o/r/releases" in requests[0].full_url
    assert requests[0].get_header("Authorization") == "Bearer t0ken"


def test_listing_caches_etags_and_reuses_cached_pages_on_304(tmp_path):
    listing_cache_path = tmp_path / "manifest" / "listing_cache.json"
    release_page = [make_release_payload("pbp", "play_by_play_2026.parquet")]

    def respond(attempt_number, request):
        if request.get_header("If-none-match") == '"etag-page-1"':
            raise make_http_error(304)
        return ResponseWithHeaders(json.dumps(release_page).encode(), {"ETag": '"etag-page-1"'})

    open_url, requests = canned_opener(respond)

    source = GitHubReleasesSource("o/r", listing_cache_path=listing_cache_path, open_url=open_url)
    first_listing = source.list_files()
    assert listing_cache_path.is_file()
    assert requests[0].get_header("If-none-match") is None

    second_listing = source.list_files()
    assert requests[1].get_header("If-none-match") == '"etag-page-1"'
    assert second_listing == first_listing

    dry_cache_path = tmp_path / "dry" / "listing_cache.json"
    dry_source = GitHubReleasesSource("o/r", listing_cache_path=dry_cache_path, write_cache=False, open_url=open_url)
    assert dry_source.list_files() == first_listing and not dry_cache_path.exists()

    listing_cache_path.write_text(
        json.dumps({requests[0].full_url: {"etag": '"etag-page-1"', "releases": [{"assets": []}]}})
    )
    assert source.list_files() == first_listing and requests[-1].get_header("If-none-match") is None
    unwritable_cache_path = listing_cache_path / "listing_cache.json"
    unwritable_source = GitHubReleasesSource("o/r", listing_cache_path=unwritable_cache_path, open_url=open_url)
    assert unwritable_source.list_files() == first_listing


def test_two_repositories_keep_each_others_pages_in_the_listing_cache(tmp_path):
    listing_cache_path = tmp_path / "manifest" / "listing_cache.json"
    release_pages = {
        "nflverse/nflverse-data": [make_release_payload("pbp", "play_by_play_2026.parquet")],
        "ffverse/ffopportunity": [make_release_payload("latest-data", "ep_weekly_2026.parquet")],
    }

    def respond(attempt_number, request):
        repo = next(repo for repo in release_pages if f"/repos/{repo}/releases" in request.full_url)
        if request.get_header("If-none-match") == f'"etag-{repo}"':
            raise make_http_error(304)
        return ResponseWithHeaders(json.dumps(release_pages[repo]).encode(), {"ETag": f'"etag-{repo}"'})

    open_url, requests = canned_opener(respond)
    source = ReleaseRoutedSource(
        [GitHubReleasesSource(repo, listing_cache_path=listing_cache_path, open_url=open_url) for repo in release_pages]
    )

    first_listing = source.list_files()
    second_listing = source.list_files()

    assert sorted(first_listing) == ["latest-data", "pbp"] and second_listing == first_listing
    assert [request.get_header("If-none-match") for request in requests[2:]] == [
        '"etag-nflverse/nflverse-data"',
        '"etag-ffverse/ffopportunity"',
    ]


def test_rate_limit_is_final():
    def raise_rate_limited(attempt_number, request):
        raise make_http_error(403, {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "1795300000"})

    open_url, requests = canned_opener(raise_rate_limited)
    with pytest.raises(SourceError):
        GitHubReleasesSource("o/r", backoff_seconds=0, open_url=open_url).list_files()
    assert len(requests) == 1


@pytest.mark.parametrize(
    "first_response",
    [
        raise_connection_refused,
        IncompleteReadResponse,
        NetworkGoneResponse,
        lambda: io.BytesIO(SAMPLE_PARQUET_BYTES[:4]),
        lambda: ResponseWithLength(SAMPLE_PARQUET_BYTES[:4], content_length=10),
    ],
    ids=[
        "connection refused",
        "incomplete read",
        "network gone mid-file",
        "body ends early",
        "shorter than its length",
    ],
)
def test_download_is_retried_and_sends_no_token(tmp_path, first_response):
    open_url, requests = canned_opener(
        lambda attempt_number, request: first_response() if attempt_number == 1 else io.BytesIO(SAMPLE_PARQUET_BYTES)
    )
    source = GitHubReleasesSource("o/r", token="t0ken", backoff_seconds=0, open_url=open_url)

    fetched = source.fetch(SAMPLE_FILE, tmp_path / "a.parquet")

    assert fetched == FetchResult(
        size_bytes=len(SAMPLE_PARQUET_BYTES), sha256=hashlib.sha256(SAMPLE_PARQUET_BYTES).hexdigest()
    )
    assert (tmp_path / "a.parquet").read_bytes() == SAMPLE_PARQUET_BYTES and len(requests) == 2
    assert all(request.get_header("Authorization") is None for request in requests)


def test_complete_download_of_another_size_than_listed_is_left_to_the_run(tmp_path):
    open_url, requests = canned_opener(lambda attempt_number, request: ResponseWithLength(b"PAR1", 4))

    fetched = GitHubReleasesSource("o/r", backoff_seconds=0, open_url=open_url).fetch(
        SAMPLE_FILE, tmp_path / "a.parquet"
    )

    assert fetched == FetchResult(size_bytes=4, sha256=hashlib.sha256(b"PAR1").hexdigest())
    assert (tmp_path / "a.parquet").read_bytes() == b"PAR1" and len(requests) == 1


def test_download_to_a_path_that_cannot_be_opened_is_not_retried(tmp_path):
    open_url, requests = canned_opener(lambda attempt_number, request: io.BytesIO(SAMPLE_PARQUET_BYTES))
    (tmp_path / "a.parquet").mkdir()

    with pytest.raises(SourceError):
        GitHubReleasesSource("o/r", backoff_seconds=0, open_url=open_url).fetch(SAMPLE_FILE, tmp_path / "a.parquet")
    assert len(requests) == 1


def test_download_to_a_folder_that_cannot_be_written_makes_no_request(tmp_path):
    open_url, requests = canned_opener(lambda attempt_number, request: io.BytesIO(SAMPLE_PARQUET_BYTES))

    with pytest.raises(SourceError):
        GitHubReleasesSource("o/r", backoff_seconds=0, open_url=open_url).fetch(
            SAMPLE_FILE, tmp_path / "no_such_folder" / "a.parquet"
        )
    assert requests == []


@pytest.mark.parametrize(
    "body",
    [b"<html>sign in to the network</html>", b'[{"tag_name": "pbp", "assets": [{"na', b'{"message": "not a list"}'],
    ids=["a web page", "cut short", "another shape"],
)
def test_listing_reply_that_is_not_a_release_listing_is_tried_again_and_then_refused(body):
    open_url, requests = canned_opener(lambda attempt_number, request: io.BytesIO(body))
    with pytest.raises(SourceError):
        GitHubReleasesSource("o/r", max_attempts=2, backoff_seconds=0, open_url=open_url).list_files()
    assert len(requests) == 2


def test_cli_reads_each_catalog_repo_with_a_token_cleaned_of_its_line_break(monkeypatch, tmp_path):
    catalog = make_catalog(
        pbp={"release": "pbp", "file_pattern": "a.parquet", "key": ["play_id"]},
        expected={
            "repo": "ffverse/ffopportunity",
            "release": "latest-data",
            "file_pattern": "b.parquet",
            "key": ["id"],
        },
    )
    lake = LakeStore(tmp_path / "lake")
    monkeypatch.delenv("NFL_LAKE_SOURCE_DIR", raising=False)
    monkeypatch.setenv("GITHUB_TOKEN", "t0ken\n")

    source = open_source(catalog, lake)

    assert isinstance(source, ReleaseRoutedSource)
    assert [(github.repo, github.token) for github in source.sources] == [
        ("example/repo", "t0ken"),
        ("ffverse/ffopportunity", "t0ken"),
    ]

    monkeypatch.setenv("GITHUB_TOKEN", "s3cret\nvalue")
    with pytest.raises(ValueError) as refusal:
        open_source(catalog, lake)
    assert "s3cret" not in str(refusal.value)


@pytest.mark.parametrize(
    "http_status, expected_attempts",
    [(503, 2), (404, 1)],
    ids=["server error: every attempt", "not found: one"],
)
def test_download_gives_up(tmp_path, http_status, expected_attempts):
    def raise_error(attempt_number, request):
        raise make_http_error(http_status)

    open_url, requests = canned_opener(raise_error)
    with pytest.raises(SourceError):
        GitHubReleasesSource("o/r", max_attempts=2, backoff_seconds=0, open_url=open_url).fetch(
            SAMPLE_FILE, tmp_path / "a.parquet"
        )
    assert len(requests) == expected_attempts


class _MemoryLogHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@contextmanager
def _capture_lake_logs(level: int):
    lake_logger = logging.getLogger("nfl_lake")
    handler = _MemoryLogHandler()
    previous_level = lake_logger.level
    lake_logger.addHandler(handler)
    lake_logger.setLevel(level)
    try:
        yield handler.records
    finally:
        lake_logger.removeHandler(handler)
        lake_logger.setLevel(previous_level)


def test_transient_retry_logs_warning_and_listing_logs_etag_debug(tmp_path):
    listing_cache_path = tmp_path / "manifest" / "listing_cache.json"
    release_page = [make_release_payload("pbp", "play_by_play_2026.parquet")]

    def respond_listing(attempt_number, request):
        if request.get_header("If-none-match") == '"etag-page-1"':
            raise make_http_error(304)
        return ResponseWithHeaders(json.dumps(release_page).encode(), {"ETag": '"etag-page-1"'})

    listing_open_url, _ = canned_opener(respond_listing)
    source = GitHubReleasesSource("o/r", listing_cache_path=listing_cache_path, open_url=listing_open_url)
    with _capture_lake_logs(logging.DEBUG) as debug_records:
        source.list_files()
        source.list_files()
    debug_messages = [record.getMessage() for record in debug_records if record.levelno == logging.DEBUG]
    assert any('"etag-page-1"' in message for message in debug_messages)
    assert any("304" in message for message in debug_messages)

    def fail_first_fetch(attempt_number, request):
        if attempt_number == 1:
            raise make_http_error(503)
        return io.BytesIO(SAMPLE_PARQUET_BYTES)

    fetch_open_url, _ = canned_opener(fail_first_fetch)
    with _capture_lake_logs(logging.INFO) as warn_records:
        GitHubReleasesSource("o/r", backoff_seconds=0, open_url=fetch_open_url).fetch(
            SAMPLE_FILE, tmp_path / "a.parquet"
        )
    warnings = [record.getMessage() for record in warn_records if record.levelno == logging.WARNING]
    assert len(warnings) == 1 and "a.parquet" in warnings[0] and "1/3" in warnings[0]
