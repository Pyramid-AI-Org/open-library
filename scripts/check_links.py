"""Check that a sample of collected URLs open and are what they claim to be.

    python scripts/check_links.py out/latest/urls.jsonl --sample 10

For each sampled record it asks the server for the URL (HEAD, falling back to
a streamed GET that reads no body when HEAD is refused) and checks:

  * the final response is HTTP 200 after redirects;
  * a document's Content-Type fits its extension - a ".pdf" that comes back
    as text/html is usually an error page or a login wall, not a PDF;
  * a page comes back as HTML.

The sample is spread across crawlers so one large crawler cannot crowd out the
rest. Requests are spaced out and carry the project User-Agent. Exits 1 when
any sampled URL fails.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

DEFAULT_USER_AGENT = "OpenLibraryCrawler/0.1 (+https://github.com/Pyramid-AI-Org/open-library)"

# Content types each extension may come back as. Servers are loose about
# Office files, so the generic binary types are accepted for those.
_BINARY = ("application/octet-stream", "binary/octet-stream", "application/force-download",
           "application/download", "application/x-download")
EXPECTED_TYPES: dict[str, tuple[str, ...]] = {
    ".pdf": ("application/pdf", "application/x-pdf") + _BINARY,
    ".doc": ("application/msword", "application/vnd.ms-word") + _BINARY,
    ".docx": ("application/vnd.openxmlformats-officedocument.wordprocessingml",
              "application/zip") + _BINARY,
    ".xls": ("application/vnd.ms-excel", "application/excel") + _BINARY,
    ".xlsx": ("application/vnd.openxmlformats-officedocument.spreadsheetml",
              "application/zip") + _BINARY,
    ".ppt": ("application/vnd.ms-powerpoint", "application/mspowerpoint") + _BINARY,
    ".pptx": ("application/vnd.openxmlformats-officedocument.presentationml",
              "application/zip") + _BINARY,
    ".zip": ("application/zip", "application/x-zip-compressed") + _BINARY,
    ".dwg": ("image/vnd.dwg", "application/acad", "application/dwg") + _BINARY,
}
PAGE_TYPES = ("text/html", "application/xhtml+xml")

# Hosts whose links work for a person but cannot be checked by a script.
# Their URLs are reported as skipped, never as failures. Add a host here only
# with the reason, after checking the link in a browser.
UNCHECKABLE_HOSTS: dict[str, str] = {
    "www.elegislation.gov.hk": "shows a browser-check page before the PDF",
    "sso.agc.gov.sg": "refuses all automated requests (HTTP 403)",
}


@dataclass
class Probe:
    status: int | None
    content_type: str
    final_url: str
    error: str | None = None


Prober = Callable[[str], Probe]


def extension(url: str) -> str:
    last = urlsplit(url).path.rsplit("/", 1)[-1].lower()
    return "." + last.rsplit(".", 1)[-1] if "." in last else ""


def verdict(url: str, probe: Probe) -> str | None:
    """None when the URL is fine, otherwise what is wrong with it."""
    if probe.error:
        return probe.error
    if probe.status != 200:
        return f"HTTP {probe.status}"
    ctype = probe.content_type.split(";")[0].strip().lower()
    ext = extension(url)
    if ext in EXPECTED_TYPES:
        if not ctype.startswith(EXPECTED_TYPES[ext]):
            return f"{ext} served as {ctype or 'no content type'}"
    elif ext in ("", ".html", ".htm", ".aspx", ".jsp", ".php", ".asp"):
        if ctype and not ctype.startswith(PAGE_TYPES):
            return f"page served as {ctype}"
    return None


def make_prober(user_agent: str, timeout: float, delay: float) -> Prober:
    import requests

    session = requests.Session()
    session.headers["User-Agent"] = user_agent
    last = [0.0]

    def probe(url: str) -> Probe:
        wait = last[0] + delay - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        try:
            resp = session.head(url, allow_redirects=True, timeout=timeout)
            if resp.status_code in (403, 405, 501) or not resp.headers.get("Content-Type"):
                # Many servers refuse HEAD. Stream a GET and close it unread.
                resp = session.get(url, allow_redirects=True, timeout=timeout, stream=True)
                resp.close()
            return Probe(resp.status_code, resp.headers.get("Content-Type", ""), resp.url)
        except requests.RequestException as e:
            return Probe(None, "", url, error=type(e).__name__)
        finally:
            last[0] = time.monotonic()

    return probe


def sample_records(records: list[dict[str, Any]], size: int, seed: int = 0) -> list[dict[str, Any]]:
    """Up to `size` records, taken round-robin across crawlers, documents first."""
    rng = random.Random(seed)
    by_source: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for rec in records:
        by_source[str(rec.get("source"))].append(rec)
    for recs in by_source.values():
        rng.shuffle(recs)
        recs.sort(key=lambda r: extension(r["url"]) not in EXPECTED_TYPES)
    picked: list[dict[str, Any]] = []
    while len(picked) < size and any(by_source.values()):
        for source in sorted(by_source):
            if by_source[source] and len(picked) < size:
                picked.append(by_source[source].pop(0))
    return picked


def check(records: list[dict[str, Any]], probe: Prober,
          size: int) -> tuple[list[tuple[str, str, str]], list[str]]:
    """Return (failures as (source, url, problem), skipped hosts with reasons)."""
    failures = []
    skipped: dict[str, int] = defaultdict(int)
    checkable = [r for r in records if (urlsplit(r["url"]).hostname or "") not in UNCHECKABLE_HOSTS]
    for rec in records:
        host = urlsplit(rec["url"]).hostname or ""
        if host in UNCHECKABLE_HOSTS:
            skipped[host] += 1
    for rec in sample_records(checkable, size):
        problem = verdict(rec["url"], probe(rec["url"]))
        if problem:
            failures.append((str(rec.get("source")), rec["url"], problem))
    notes = [f"skipped {n} URL(s) on {h}: {UNCHECKABLE_HOSTS[h]}" for h, n in sorted(skipped.items())]
    return failures, notes


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Check a sample of collected URLs open correctly.")
    ap.add_argument("path", type=Path, help="urls.jsonl")
    ap.add_argument("--sample", type=int, default=10, help="URLs to check (default 10)")
    ap.add_argument("--delay", type=float, default=0.5)
    ap.add_argument("--timeout", type=float, default=30)
    ap.add_argument("--user-agent", default=DEFAULT_USER_AGENT)
    args = ap.parse_args(argv)

    if not args.path.is_file():
        print(f"{args.path}: file not found")
        return 1
    records = [json.loads(line) for line in args.path.open(encoding="utf-8") if line.strip()]
    probe = make_prober(args.user_agent, args.timeout, args.delay)
    failures, notes = check(records, probe, args.sample)
    for note in notes:
        print(note)
    for source, url, problem in failures:
        print(f"{source}: {problem}: {url}")
    checkable = sum(1 for r in records if (urlsplit(r["url"]).hostname or "") not in UNCHECKABLE_HOSTS)
    print(f"{min(args.sample, checkable)} URL(s) checked, {len(failures)} failed.")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
