"""Run a crawler against saved web pages instead of the internet.

A crawler test should not need the agency's website to be up, fast, or
unchanged. This module records what a crawler fetched once, and replays it
in tests:

    python scripts/record_fixtures.py lta.vehicle_parking --settings config/settings.sg.yaml

saves every response under tests/fixtures/recorded/lta.vehicle_parking/ with
a manifest.json and an expected.json listing the URLs the crawler collected.
tests/test_recorded_fixtures.py then finds every such folder and checks the
crawler still produces exactly those URLs from those pages. No Python to write.

For a hand-written test, use the pieces directly:

    from crawlers.testing import offline, run_crawler

    with offline({"https://example.gov.hk/a.html": "<a href='/x.pdf'>X</a>"}):
        records = run_crawler("config/settings.yaml", "example", "page")

The patch sits on requests.Session.request, which every engine reaches
whether it calls get_with_retries, session.get, session.post or requests.get.
A request for a page that was not saved fails loudly rather than silently
going to the network.
"""

from __future__ import annotations

import hashlib
import json
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator, Mapping
from unittest import mock

import requests

FIXED_RUN_DATE = "2026-01-01"
FIXED_STARTED_AT = "2026-01-01T00:00:00+00:00"


class UnexpectedFetch(AssertionError):
    """The crawler asked for a page that is not in the fixtures."""


def body_key(method: str, url: str, data: Any = None, files: Any = None) -> str:
    """Identify a request: GETs by URL; POSTs also by what they send."""
    method = method.upper()
    if method == "GET" or (data is None and files is None):
        return f"{method} {url}"
    payload = json.dumps({"data": data, "files": files}, sort_keys=True, default=str)
    return f"{method} {url} {hashlib.sha256(payload.encode()).hexdigest()[:16]}"


@dataclass
class Saved:
    body: str | bytes
    status: int = 200
    content_type: str = "text/html; charset=utf-8"


def _response(saved: Saved, url: str) -> requests.Response:
    resp = requests.Response()
    resp.status_code = saved.status
    # Bytes as the site sent them, with its own Content-Type, so the engine
    # decodes exactly as it did live. A str body is a hand-written fixture.
    if isinstance(saved.body, bytes):
        resp._content = saved.body
    else:
        resp._content = saved.body.encode("utf-8")
        resp.encoding = "utf-8"
    resp.headers["Content-Type"] = saved.content_type
    resp.url = url
    return resp


@dataclass
class Replay:
    responses: dict[str, Saved]
    fetched: list[str] = field(default_factory=list)

    def handle(self, session, method, url, *args, **kwargs) -> requests.Response:
        params = kwargs.get("params")
        if params:
            url = requests.Request("GET", url, params=params).prepare().url
        key = body_key(method, url, kwargs.get("data"), kwargs.get("files"))
        self.fetched.append(key)
        saved = self.responses.get(key)
        if saved is None:
            raise UnexpectedFetch(
                f"not in the fixtures: {key}\n"
                "Re-record with scripts/record_fixtures.py if the crawler is meant to fetch it."
            )
        return _response(saved, url)


def _normalise(pages: Mapping[str, Any]) -> dict[str, Saved]:
    out: dict[str, Saved] = {}
    for key, value in pages.items():
        if " " not in key:
            key = f"GET {key}"
        if isinstance(value, Saved):
            out[key] = value
        elif isinstance(value, tuple):
            out[key] = Saved(body=value[1], status=value[0])
        else:
            out[key] = Saved(body=str(value))
    return out


@contextmanager
def offline(pages: Mapping[str, Any]) -> Iterator[Replay]:
    """Serve requests from `pages` (url -> body, or (status, body), or Saved).

    Keys are a URL (meaning GET) or a body_key() string for other methods.
    Sleeps are skipped so polite delays do not slow the tests down.
    """
    replay = Replay(_normalise(pages))

    def fake_request(session, method, url, *args, **kwargs):
        return replay.handle(session, method, url, *args, **kwargs)

    with mock.patch.object(requests.Session, "request", fake_request), \
         mock.patch.object(time, "sleep", lambda _s: None):
        yield replay


def load_fixture_dir(folder: Path) -> dict[str, Saved]:
    """Read a folder written by scripts/record_fixtures.py."""
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    out: dict[str, Saved] = {}
    for entry in manifest["responses"]:
        body = (folder / entry["file"]).read_bytes()
        out[entry["key"]] = Saved(body=body, status=entry.get("status", 200),
                                  content_type=entry.get("content_type", "text/html"))
    return out


def run_crawler(settings_path: str | Path, source_id: str, page: str,
                run_date: str = FIXED_RUN_DATE) -> list[dict[str, Any]]:
    """Run one crawler exactly as main.py does and return its records as dicts."""
    from main import _run_one
    from utils.settings import load_settings

    settings = load_settings(settings_path)
    return _run_one(source_id, page, f"{source_id}.{page}", settings, run_date,
                    FIXED_STARTED_AT, debug=False)
