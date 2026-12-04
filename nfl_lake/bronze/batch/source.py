"""Where upstream files come from.

`GitHubReleasesSource` reads the public releases of one GitHub repository, and `ReleaseRoutedSource` reads several
as one. `LocalFolderSource` reads a folder laid out as `<release>/<file>`; the tests use it, and it also works as an
offline mirror.
"""

from __future__ import annotations

import contextlib
import hashlib
import http.client
import json
import logging
import os
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple, Protocol, TypeVar

from nfl_lake.platform.store import compute_file_sha256, format_utc_iso

logger = logging.getLogger("nfl_lake")
USER_AGENT = "nfl-lake-ingest"
DOWNLOAD_CHUNK_BYTES = 1 << 20
ResultT = TypeVar("ResultT")


class SourceError(RuntimeError):
    """The upstream could not be listed, or a file could not be fetched intact."""


class _Transient(Exception):
    """A failure of the network or the server, which another attempt may get past."""


class _NotModified(Exception):
    """Raised when a conditional request with `If-None-Match` returns HTTP 304."""


_NOT_A_LISTING = (ValueError, LookupError, TypeError, AttributeError)


@contextlib.contextmanager
def _network() -> Iterator[None]:
    """Wrap code that only talks to the network: any OS or HTTP error raised inside is transient.

    A failure is classed by where it happens, not by its type. A dropped network can surface as a plain OSError
    or a PermissionError, which by type alone would look like a problem with the local file.
    """
    try:
        yield
    except (OSError, http.client.HTTPException) as error:
        raise _Transient(str(error) or type(error).__name__) from error


ReleaseTag = str
Filename = str


@dataclass(frozen=True)
class UpstreamFile:
    release_tag: str
    filename: str
    size_bytes: int
    upstream_updated_at: str
    sha256: str | None
    download_url: str


class FetchResult(NamedTuple):
    size_bytes: int
    sha256: str


UpstreamListing = dict[ReleaseTag, dict[Filename, UpstreamFile]]


class UpstreamSource(Protocol):
    listing_lag_seconds: float

    def list_files(self) -> UpstreamListing: ...

    def fetch(self, upstream_file: UpstreamFile, dest_path: Path) -> FetchResult: ...


def _format_rate_limit_reset(reset_epoch: str | None) -> str:
    if not reset_epoch:
        return "later"
    try:
        return datetime.fromtimestamp(int(reset_epoch), UTC).strftime("%H:%M UTC")
    except ValueError, OverflowError, OSError:
        return "later"


def _parse_content_length(raw_length: str | None, fallback_bytes: int) -> int:
    if raw_length is None:
        return fallback_bytes
    try:
        parsed_length = int(raw_length)
    except ValueError:
        return fallback_bytes
    return parsed_length if parsed_length > 0 else fallback_bytes


def _slim_release_payload(release_payload: dict) -> dict:
    return {
        "tag_name": release_payload["tag_name"],
        "assets": [
            {
                "name": asset_payload["name"],
                "size": int(asset_payload["size"]),
                "updated_at": asset_payload["updated_at"],
                "digest": asset_payload.get("digest"),
                "browser_download_url": asset_payload["browser_download_url"],
            }
            for asset_payload in release_payload.get("assets", [])
        ],
    }


def _parse_release_files(release_tag: str, release_payload: dict) -> dict[str, UpstreamFile]:
    files_by_name: dict[str, UpstreamFile] = {}
    for asset_payload in release_payload.get("assets", []):
        raw_digest = asset_payload.get("digest") or ""
        files_by_name[asset_payload["name"]] = UpstreamFile(
            release_tag=release_tag,
            filename=asset_payload["name"],
            size_bytes=int(asset_payload["size"]),
            upstream_updated_at=asset_payload["updated_at"],
            sha256=raw_digest.split(":", 1)[1] if raw_digest.startswith("sha256:") else None,
            download_url=asset_payload["browser_download_url"],
        )
    return files_by_name


class GitHubReleasesSource:
    """All releases of one GitHub repository: one API call per 100 releases, with optional ETag caching."""

    # On 23 Nov 2026 the listing still described the previous schedules file over a minute after it was replaced.
    listing_lag_seconds = 60.0

    def __init__(
        self,
        repo: str,
        token: str | None = None,
        max_attempts: int = 3,
        backoff_seconds: float = 2.0,
        listing_cache_path: Path | None = None,
        write_cache: bool = True,
        open_url: Callable = urllib.request.urlopen,
    ):
        self._open_url = open_url
        self.repo = repo
        self.token = token
        self.max_attempts = max_attempts
        self.backoff_seconds = backoff_seconds
        self.listing_cache_path = Path(listing_cache_path) if listing_cache_path is not None else None
        self.write_cache = write_cache

    def _api_headers(self, etag: str | None = None) -> dict[str, str]:
        headers = {"Accept": "application/vnd.github+json", "User-Agent": USER_AGENT}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if etag:
            headers["If-None-Match"] = etag
        return headers

    def _load_listing_cache(self) -> dict[str, dict]:
        """Release pages by URL, each {"etag": ..., "releases": [...]}."""
        if self.listing_cache_path is None:
            return {}
        try:
            cache = json.loads(self.listing_cache_path.read_text(encoding="utf-8"))
            for cached_page in cache.values():
                if not isinstance(cached_page["etag"], str) or not isinstance(cached_page["releases"], list):
                    raise TypeError
                for release_payload in cached_page["releases"]:
                    _parse_release_files(release_payload["tag_name"], release_payload)
        except (OSError, *_NOT_A_LISTING):
            return {}
        return cache

    def _is_own_page(self, page_url: str) -> bool:
        return page_url.startswith(f"https://api.github.com/repos/{self.repo}/releases?")

    def _save_listing_cache(self, own_pages: dict[str, dict], cached_pages: dict[str, dict]) -> None:
        """Write this repository's pages, keeping the pages of the other repositories that share the file."""
        if self.listing_cache_path is None or not self.write_cache:
            return
        cache = {url: page for url, page in cached_pages.items() if not self._is_own_page(url)} | own_pages
        with contextlib.suppress(OSError):
            self.listing_cache_path.parent.mkdir(parents=True, exist_ok=True)
            temp_path = self.listing_cache_path.with_suffix(".json.tmp")
            temp_path.write_text(json.dumps(cache, sort_keys=True), encoding="utf-8")
            os.replace(temp_path, self.listing_cache_path)

    def _retry_transient_errors(self, operation: str, action: Callable[[], ResultT]) -> ResultT:
        """Run `action` up to `max_attempts` times.

        Server errors and failed connections are retried. Rate limits, other statuses below 500 and local disk
        errors are not.
        """
        last_error: Exception | None = None
        for attempt_number in range(1, self.max_attempts + 1):
            try:
                return action()
            except _Transient as error:
                last_error = error
                if attempt_number < self.max_attempts:
                    delay_seconds = self.backoff_seconds * attempt_number
                    logger.warning(
                        "%s failed (attempt %d/%d): %s; retrying in %.1fs",
                        operation,
                        attempt_number,
                        self.max_attempts,
                        error,
                        delay_seconds,
                    )
                    time.sleep(delay_seconds)
        raise SourceError(f"failed after {self.max_attempts} attempts while {operation}: {last_error}") from last_error

    def _open_request(self, request: urllib.request.Request, operation: str, *, allow_not_modified: bool = False):
        """Perform one HTTP request. A rate limit or any status below 500 is final, so it becomes a SourceError here."""
        with _network():
            try:
                return self._open_url(request, timeout=120)
            except urllib.error.HTTPError as http_error:
                headers = http_error.headers or {}
                http_code = http_error.code
                if http_error.fp is not None:
                    http_error.close()
                if allow_not_modified and http_code == 304:
                    raise _NotModified from http_error
                if http_code in (403, 429) and headers.get("X-RateLimit-Remaining") == "0":
                    reset_time_utc = _format_rate_limit_reset(headers.get("X-RateLimit-Reset"))
                    raise SourceError(
                        f"GitHub API rate limit reached while {operation}. "
                        f"Retry after {reset_time_utc}, or set GITHUB_TOKEN."
                    ) from http_error
                if http_code < 500:
                    raise SourceError(f"HTTP {http_code} while {operation}") from http_error
                raise _Transient(f"HTTP {http_code} while {operation}") from http_error

    def list_files(self) -> UpstreamListing:
        operation = f"listing {self.repo} releases"
        cached_pages = self._load_listing_cache()
        updated_cache: dict[str, dict] = {}
        listing: UpstreamListing = {}
        page = 1
        while True:
            page_url = f"https://api.github.com/repos/{self.repo}/releases?per_page=100&page={page}"
            cached_page = cached_pages.get(page_url)
            cached_etag = cached_page["etag"] if cached_page else None
            headers = self._api_headers(etag=cached_etag)

            def read_release_page(
                page_number: int = page,
                page_url: str = page_url,
                headers: dict[str, str] = headers,
                cached_page: dict | None = cached_page,
                cached_etag: str | None = cached_etag,
            ) -> tuple[list[dict], str | None]:
                logger.debug(
                    "listing %s page %d (If-None-Match=%s)",
                    self.repo,
                    page_number,
                    cached_etag or "none",
                )
                page_request = urllib.request.Request(page_url, headers=headers)
                try:
                    with self._open_request(
                        page_request, operation, allow_not_modified=cached_etag is not None
                    ) as response:
                        try:
                            with _network():
                                payload = json.load(response)
                            if not isinstance(payload, list):
                                raise TypeError("expected a list of releases")
                            releases = [_slim_release_payload(release_payload) for release_payload in payload]
                        except _NOT_A_LISTING as error:
                            raise _Transient(f"the reply is not a release listing ({type(error).__name__})") from error
                        response_etag = getattr(response, "headers", {}).get("ETag")
                        logger.debug(
                            "listed %s page %d: %d release(s) (ETag=%s)",
                            self.repo,
                            page_number,
                            len(releases),
                            response_etag or "none",
                        )
                        return releases, response_etag
                except _NotModified:
                    assert cached_page is not None
                    logger.debug(
                        "listed %s page %d: 304 Not Modified (ETag=%s, %d cached release(s))",
                        self.repo,
                        page_number,
                        cached_etag,
                        len(cached_page["releases"]),
                    )
                    return cached_page["releases"], cached_etag

            release_page, response_etag = self._retry_transient_errors(operation, read_release_page)
            if response_etag:
                updated_cache[page_url] = {"etag": response_etag, "releases": release_page}
            for release_payload in release_page:
                release_tag = release_payload["tag_name"]
                listing.setdefault(release_tag, {}).update(_parse_release_files(release_tag, release_payload))
            if len(release_page) < 100:
                own_cached_pages = {url: page for url, page in cached_pages.items() if self._is_own_page(url)}
                if updated_cache != own_cached_pages and updated_cache:
                    self._save_listing_cache(updated_cache, cached_pages)
                logger.debug(
                    "listed %s: %d release(s), %d file(s)",
                    self.repo,
                    len(listing),
                    sum(len(files) for files in listing.values()),
                )
                return listing
            page += 1

    def fetch(self, upstream_file: UpstreamFile, dest_path: Path) -> FetchResult:
        dest_path = Path(dest_path)
        if not dest_path.parent.is_dir():
            raise SourceError(f"cannot write {dest_path}: folder {dest_path.parent} does not exist")
        # No token here: the download is public and redirects to another host.
        request = urllib.request.Request(upstream_file.download_url, headers={"User-Agent": USER_AGENT})
        operation = f"downloading {upstream_file.filename}"

        def download_once() -> FetchResult:
            hasher = hashlib.sha256()
            with self._open_request(request, operation) as response, open(dest_path, "wb") as output_file:
                declared_length = getattr(response, "headers", {}).get("Content-Length")
                received_bytes = 0
                while True:
                    with _network():
                        chunk = response.read(DOWNLOAD_CHUNK_BYTES)
                    if not chunk:
                        break
                    output_file.write(chunk)
                    hasher.update(chunk)
                    received_bytes += len(chunk)
            expected_bytes = _parse_content_length(declared_length, upstream_file.size_bytes)
            if received_bytes < expected_bytes:  # http.client returns a body that ended early without raising
                raise _Transient(f"body ended after {received_bytes} of {expected_bytes} bytes")
            return FetchResult(size_bytes=received_bytes, sha256=hasher.hexdigest())

        try:
            return self._retry_transient_errors(operation, download_once)
        except OSError as error:
            with contextlib.suppress(OSError):
                dest_path.unlink()
            raise SourceError(f"cannot write {dest_path}: {error}") from error
        except SourceError:
            with contextlib.suppress(OSError):
                dest_path.unlink()
            raise


class ReleaseRoutedSource:
    """Several upstreams read as one, routing each release tag to the source that listed it.

    A release name may be listed by one of them only, since datasets find their files by release name.
    """

    def __init__(self, sources: Sequence[UpstreamSource]):
        self.sources = tuple(sources)
        self.listing_lag_seconds = max((source.listing_lag_seconds for source in self.sources), default=0.0)
        self._source_by_release: dict[str, UpstreamSource] = {}

    def list_files(self) -> UpstreamListing:
        listing: UpstreamListing = {}
        source_by_release: dict[str, UpstreamSource] = {}
        for source in self.sources:
            for release_tag, files_by_name in source.list_files().items():
                if release_tag in listing:
                    raise SourceError(f"two upstream repositories have a release named {release_tag!r}")
                listing[release_tag] = files_by_name
                source_by_release[release_tag] = source
        self._source_by_release = source_by_release
        return listing

    def fetch(self, upstream_file: UpstreamFile, dest_path: Path) -> FetchResult:
        if upstream_file.release_tag not in self._source_by_release:
            raise SourceError(f"release {upstream_file.release_tag!r} is not in the last listing")
        return self._source_by_release[upstream_file.release_tag].fetch(upstream_file, dest_path)


class LocalFolderSource:
    """A folder of `<release>/<file>` used as the upstream."""

    listing_lag_seconds = 0.0

    def __init__(self, root_dir: str | Path):
        self.root_dir = Path(root_dir).resolve()

    def list_files(self) -> UpstreamListing:
        if not self.root_dir.is_dir():
            raise SourceError(f"source folder {self.root_dir} does not exist")
        listing: UpstreamListing = {}
        for release_dir in sorted(path for path in self.root_dir.iterdir() if path.is_dir()):
            files_by_name = listing.setdefault(release_dir.name, {})
            for file_path in sorted(path for path in release_dir.iterdir() if path.is_file()):
                file_stat = file_path.stat()
                upstream_updated_at = format_utc_iso(datetime.fromtimestamp(file_stat.st_mtime, UTC))
                files_by_name[file_path.name] = UpstreamFile(
                    release_tag=release_dir.name,
                    filename=file_path.name,
                    size_bytes=file_stat.st_size,
                    upstream_updated_at=upstream_updated_at,
                    sha256=compute_file_sha256(file_path),
                    download_url=file_path.as_uri(),
                )
        logger.debug(
            "listed %s: %d release(s), %d file(s)",
            self.root_dir,
            len(listing),
            sum(len(files) for files in listing.values()),
        )
        return listing

    def fetch(self, upstream_file: UpstreamFile, dest_path: Path) -> FetchResult:
        src_path = self.root_dir / upstream_file.release_tag / upstream_file.filename
        dest_path = Path(dest_path)
        hasher = hashlib.sha256()
        copied_bytes = 0
        try:
            with open(src_path, "rb") as src_handle, open(dest_path, "wb") as dest_handle:
                while chunk := src_handle.read(DOWNLOAD_CHUNK_BYTES):
                    dest_handle.write(chunk)
                    hasher.update(chunk)
                    copied_bytes += len(chunk)
        except OSError as error:
            with contextlib.suppress(OSError):
                dest_path.unlink()
            raise SourceError(f"cannot copy {src_path} to {dest_path}: {error}") from error
        return FetchResult(size_bytes=copied_bytes, sha256=hasher.hexdigest())
