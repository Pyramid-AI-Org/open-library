"""The offline kit itself: replay, unexpected fetches, and record -> replay."""

import json
import time

import pytest
import requests

from crawlers.testing import UnexpectedFetch, body_key, load_fixture_dir, offline
from scripts import record_fixtures

URL = "https://www.example.gov.hk/a.html"


def test_get_and_params_are_served():
    with offline({URL: "<p>a</p>", URL + "?page=2": (404, "gone")}) as replay:
        assert requests.get(URL).text == "<p>a</p>"
        resp = requests.Session().get(URL, params={"page": 2})
        assert resp.status_code == 404 and resp.text == "gone"
    assert replay.fetched == [f"GET {URL}", f"GET {URL}?page=2"]


def test_posts_are_told_apart_by_what_they_send():
    one = body_key("POST", URL, files=[("limit", (None, "1000"))])
    two = body_key("POST", URL, files=[("limit", (None, "10"))])
    assert one != two
    with offline({one: "all of them", two: "page one"}):
        assert requests.post(URL, files=[("limit", (None, "1000"))]).text == "all of them"


def test_an_unsaved_page_fails_loudly_instead_of_going_online():
    with offline({}):
        with pytest.raises(UnexpectedFetch, match="not in the fixtures: GET https://elsewhere"):
            requests.get("https://elsewhere.example/x")


def test_sleeps_are_skipped_and_restored():
    real = time.sleep
    with offline({}):
        start = time.monotonic()
        time.sleep(5)
        assert time.monotonic() - start < 1
    assert time.sleep is real


def test_record_then_replay_round_trip(tmp_path, monkeypatch):
    """Record a real engine against a fake site, then replay it offline."""
    site = {
        "GET https://www.example.gov.hk/rules/index.html":
            '<main><a href="/rules/a.pdf">Rule A</a><a href="/rules/more.html">More</a></main>',
        "GET https://www.example.gov.hk/rules/more.html":
            '<main><a href="/rules/b.pdf">Rule B</a></main>',
    }

    def fake_network(session, method, url, *args, **kwargs):
        resp = requests.Response()
        key = f"{method.upper()} {url}"
        resp.status_code = 200 if key in site else 404
        resp._content = site.get(key, "").encode()
        resp.headers["Content-Type"] = "text/html"
        resp.url = url
        return resp

    settings = tmp_path / "settings.yaml"
    settings.write_text(json.dumps({
        "http": {"user_agent": "test", "timeout_seconds": 5, "max_retries": 0},
        "crawlers": {"ex": {
            "label": "Example",
            "base_url": "https://www.example.gov.hk",
            "pages": {"rules": {
                "engine": "spider",
                "start_urls": ["https://www.example.gov.hk/rules/index.html"],
                "allowed_path_prefixes": ["/rules/"],
                "max_depth": 1,
            }},
        }},
    }), encoding="utf-8")

    monkeypatch.setattr(requests.Session, "request", fake_network)
    monkeypatch.setattr(record_fixtures, "ROOT", tmp_path)
    folder = record_fixtures.record("ex.rules", "settings.yaml", tmp_path / "recorded")

    expected = json.loads((folder / "expected.json").read_text())
    urls = {r["url"] for r in expected["records"]}
    assert {"https://www.example.gov.hk/rules/a.pdf", "https://www.example.gov.hk/rules/b.pdf"} <= urls

    monkeypatch.undo()  # back to the real requests, now with no network allowed
    from crawlers.testing import run_crawler

    with offline(load_fixture_dir(folder)):
        replayed = run_crawler(settings, "ex", "rules")
    assert {(r["url"], r["name"]) for r in replayed} == {(r["url"], r["name"]) for r in expected["records"]}


def test_the_module_template_runs_offline():
    from crawlers.base import RunContext
    from crawlers.template import Crawler

    start = "https://www.example.gov.hk/guides/index.html"
    ctx = RunContext(
        run_date_utc="2026-01-01", started_at_utc="2026-01-01T00:00:00+00:00",
        settings={"http": {"user_agent": "test", "max_retries": 0},
                  "crawlers": {"ex": {"pages": {"template": {"start_url": start}}}}},
        source_id="ex", source_label="Example",
    )
    page = ('<a href="/files/Code of Practice.pdf">Code of Practice 2026</a>'
            '<a href="/files/Code of Practice.pdf">duplicate</a>'
            '<a href="/about.html">About</a><a href="mailto:x@y">mail</a>')
    with offline({start: page}) as replay:
        records = Crawler().crawl(ctx)
    assert replay.fetched == [f"GET {start}"]
    assert [(r.url, r.name, r.source) for r in records] == [
        ("https://www.example.gov.hk/files/Code%20of%20Practice.pdf", "Code of Practice 2026", "ex.template"),
    ]
    assert records[0].meta["discovered_from"] == start
