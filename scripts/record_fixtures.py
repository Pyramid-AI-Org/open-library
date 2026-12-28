"""Record what a crawler fetches, so its test can replay it offline.

    python scripts/record_fixtures.py lta.vehicle_parking --settings config/settings.sg.yaml
    python scripts/record_fixtures.py hkie.apsec

Runs the crawler once against the live site and writes, under
tests/fixtures/recorded/<source>.<page>/:

  manifest.json   every request, the file holding its response, and its SHA-256
  expected.json   the (url, name) pairs the crawler produced
  NNN.html ...    the responses themselves

tests/test_recorded_fixtures.py picks the folder up automatically. Commit it
with the source. Re-record when the site changes on purpose; the test failing
when nothing was re-recorded is the point.

Only text responses are saved. A binary response (a PDF the crawler opened)
is stored as an empty body with its status and type, which is enough for any
engine that only checks that the file is there.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
from datetime import date
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from crawlers.testing import body_key, run_crawler  # noqa: E402

FIXTURES = ROOT / "tests" / "fixtures" / "recorded"
TEXT_TYPES = ("text/", "json", "xml", "javascript", "x-component")
LARGE_BYTES = 2_000_000

EXTENSIONS = {"json": ".json", "xml": ".xml", "x-component": ".txt", "javascript": ".js"}


def _extension(content_type: str) -> str:
    for marker, ext in EXTENSIONS.items():
        if marker in content_type:
            return ext
    return ".html"


def record(crawler: str, settings: str, out_root: Path = FIXTURES) -> Path:
    if "." not in crawler:
        raise SystemExit("name the crawler as <source>.<page>, e.g. lta.vehicle_parking")
    source_id, page = crawler.split(".", 1)
    folder = out_root / crawler
    captured: list[tuple[str, requests.Response]] = []
    real_request = requests.Session.request

    def recording_request(session, method, url, *args, **kwargs):
        resp = real_request(session, method, url, *args, **kwargs)
        params = kwargs.get("params")
        full_url = requests.Request("GET", url, params=params).prepare().url if params else url
        captured.append((body_key(method, full_url, kwargs.get("data"), kwargs.get("files")), resp))
        return resp

    requests.Session.request = recording_request  # type: ignore[method-assign]
    try:
        records = run_crawler(ROOT / settings, source_id, page)
    finally:
        requests.Session.request = real_request  # type: ignore[method-assign]

    if folder.exists():
        shutil.rmtree(folder)
    folder.mkdir(parents=True)

    manifest = {"crawler": crawler, "settings": settings,
                "captured_on": date.today().isoformat(), "responses": []}
    seen: set[str] = set()
    total = 0
    for i, (key, resp) in enumerate(captured, 1):
        if key in seen:
            continue
        seen.add(key)
        ctype = resp.headers.get("Content-Type", "")
        body = resp.content if any(t in ctype for t in TEXT_TYPES) else b""
        name = f"{i:03d}{_extension(ctype)}"
        (folder / name).write_bytes(body)
        total += len(body)
        manifest["responses"].append({
            "key": key, "file": name, "status": resp.status_code, "content_type": ctype,
            "sha256": hashlib.sha256(body).hexdigest(),
        })

    expected = sorted({(r["url"], r["name"]) for r in records}, key=lambda p: (p[0], p[1] or ""))
    (folder / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    (folder / "expected.json").write_text(
        json.dumps({"crawler": crawler, "records": [{"url": u, "name": n} for u, n in expected]},
                   indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    print(f"{crawler}: {len(manifest['responses'])} responses, {len(expected)} records, "
          f"{total / 1000:.0f} kB -> {folder.relative_to(ROOT) if folder.is_relative_to(ROOT) else folder}")
    if total > LARGE_BYTES:
        print("warning: over 2 MB of fixtures. Consider a smaller page budget for the test, "
              "or a hand-written test with trimmed pages.")
    if not records:
        print("warning: the crawler produced no records; the test would only prove that.")
    return folder


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Record a crawler's responses for offline tests.")
    ap.add_argument("crawler", help="<source>.<page>, e.g. lta.vehicle_parking")
    ap.add_argument("--settings", default="config/settings.yaml",
                    help="settings file, relative to the repository root")
    args = ap.parse_args(argv)
    record(args.crawler, args.settings)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
