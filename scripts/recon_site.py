"""Survey a website before writing a scope for it.

    python scripts/recon_site.py https://www.bca.gov.sg/
    python scripts/recon_site.py https://www.lta.gov.sg/content/ltagov/en.html --sample 3
    python scripts/recon_site.py https://www.example.gov.hk/ --json recon.json

This is Phase 1 of onboarding-pattern.md. It answers the two questions the rest
of the work depends on - how are the pages enumerated, and are the documents in
the HTML the server returns - and prints:

  * robots.txt: whether it exists, whether it lets us in, which sitemaps it names
  * the sitemap: how many pages, and whether its lastmod dates mean anything
  * the platform (Isomer, AEM, Sitecore, Sitefinity, WordPress, Drupal, Next.js)
    and the asset path where that platform keeps its files
  * every page grouped into sections by path, with a document count from a
    sample of pages in each section
  * which engine to start with, and sections that are probably out of scope

It is polite on purpose: it stops if robots.txt disallows the start URL, sends
the project's User-Agent, waits between requests, and fetches at most
--max-fetches pages in total. The report is a starting point for scope.yaml,
not a substitute for reading the site.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable
from urllib.parse import urljoin, urlsplit, urlunsplit
from urllib.robotparser import RobotFileParser

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from crawlers.common.isomer import parse_sitemap  # noqa: E402
from crawlers.common.spider import DEFAULT_DOCUMENT_EXTENSIONS  # noqa: E402
from utils.html_links import extract_links  # noqa: E402

DEFAULT_USER_AGENT = "OpenLibraryCrawler/0.1 (+https://github.com/Pyramid-AI-Org/open-library)"

PAGE_EXTENSIONS = ("", ".html", ".htm", ".aspx", ".jsp", ".php", ".asp")

# Where each platform keeps uploaded files. Nothing in a site's navigation
# points into these, so one prefix separates documents from page chrome.
PLATFORMS: list[tuple[str, list[str], str | None]] = [
    # (name, markers in the HTML or headers, asset path prefix)
    ("Isomer", ["isomer", "isomerpages", "isomer-user-content"], None),
    ("Adobe AEM", ["/content/dam/", "/etc.clientlibs/", "/etc/designs/"], "/content/dam/"),
    ("Sitecore", ["/-/media/", "sitecore"], "/-/media/"),
    ("Sitefinity", ["/docs/default-source/", "sitefinity", "telerik"], "/docs/default-source/"),
    ("WordPress", ["/wp-content/", "/wp-includes/"], "/wp-content/uploads/"),
    ("Drupal", ["/sites/default/files/", "drupal"], "/sites/default/files/"),
    ("Next.js", ["__next_data__", "/_next/static/", "self.__next_f"], None),
]

# Path words that usually mean "not regulatory material". A hint for the
# reviewer, never a decision: some agencies file circulars under /news/.
LIKELY_OUT_OF_SCOPE = (
    "news", "newsroom", "press", "media", "events", "event", "careers", "career",
    "jobs", "whats", "tender", "tenders", "procurement", "speeches", "speech", "gallery",
    "videos", "video", "photos", "search", "sitemap", "login", "feedback",
    "contact", "contact-us", "privacy", "terms", "disclaimer", "accessibility",
)


@dataclass
class Fetched:
    url: str
    status: int | None
    text: str = ""
    headers: dict[str, str] = field(default_factory=dict)
    error: str | None = None


Fetcher = Callable[[str], Fetched]


def make_fetcher(user_agent: str, delay_seconds: float, timeout_seconds: float) -> Fetcher:
    import requests

    session = requests.Session()
    session.headers["User-Agent"] = user_agent
    last = [0.0]

    def fetch(url: str) -> Fetched:
        wait = last[0] + delay_seconds - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        try:
            resp = session.get(url, timeout=timeout_seconds)
            return Fetched(url=resp.url, status=resp.status_code, text=resp.text,
                           headers={k.lower(): v for k, v in resp.headers.items()})
        except requests.RequestException as e:
            return Fetched(url=url, status=None, error=type(e).__name__)
        finally:
            last[0] = time.monotonic()

    return fetch


# ---------------------------------------------------------------------------
# Pure analysis (tested offline)
# ---------------------------------------------------------------------------


def path_ext(url: str) -> str:
    path = urlsplit(url).path
    last = path.rsplit("/", 1)[-1]
    return ("." + last.rsplit(".", 1)[-1].lower()) if "." in last else ""


def is_document(url: str) -> bool:
    return path_ext(url) in DEFAULT_DOCUMENT_EXTENSIONS


def is_page(url: str) -> bool:
    return path_ext(url) in PAGE_EXTENSIONS


def clean(url: str) -> str:
    parts = urlsplit(url)
    return urlunsplit((parts.scheme, parts.netloc.lower(), parts.path or "/", parts.query, ""))


_META_REFRESH_RE = re.compile(
    r"<meta[^>]+http-equiv=[\"']?refresh[\"']?[^>]*content=[\"']?\s*\d+\s*;\s*url=([^\"'>\s]+)",
    re.IGNORECASE,
)


def meta_refresh_target(html: str, base_url: str) -> str | None:
    """Where an HTML <meta http-equiv="refresh"> sends the browser, if anywhere."""
    m = _META_REFRESH_RE.search(html[:5000])
    return urljoin(base_url, m.group(1).strip()) if m else None


def fingerprint(html: str, headers: dict[str, str] | None = None) -> list[str]:
    """Platforms whose markers appear in a page or its response headers."""
    haystack = html.lower() + " " + " ".join(
        f"{k}: {v}" for k, v in (headers or {}).items()
    ).lower()
    return [name for name, markers, _ in PLATFORMS if any(m in haystack for m in markers)]


def asset_prefixes(urls: Iterable[str]) -> Counter:
    """Known platform asset paths that the given document URLs sit under."""
    found: Counter = Counter()
    for url in urls:
        path = urlsplit(url).path.lower()
        for name, _, prefix in PLATFORMS:
            if prefix and prefix in path:
                found[prefix] += 1
    return found


def section_of(url: str, base_path: str, depth: int) -> str:
    """The first `depth` path segments below base_path, e.g. /en/codes/."""
    path = urlsplit(url).path
    if base_path != "/" and path.startswith(base_path):
        rest = path[len(base_path):]
        prefix = base_path
    else:
        rest = path
        prefix = "/"
    segments = [s for s in rest.split("/") if s]
    # Drop a trailing file name so /a/b.html groups with /a/c.html.
    if segments and "." in segments[-1]:
        segments = segments[:-1]
    return prefix + "".join(s + "/" for s in segments[:depth])


def looks_out_of_scope(section: str) -> bool:
    words = {w for seg in section.strip("/").split("/") for w in re.split(r"[-_.]", seg.lower())}
    segs = {seg.lower() for seg in section.strip("/").split("/")}
    return bool((words | segs) & set(LIKELY_OUT_OF_SCOPE))


def lastmod_is_useful(lastmods: list[str | None]) -> tuple[bool, str]:
    present = [m for m in lastmods if m]
    if not present:
        return False, "no lastmod dates"
    if len(present) < len(lastmods) / 2:
        return False, f"only {len(present)} of {len(lastmods)} entries have lastmod"
    days = Counter(m[:10] for m in present)
    day, count = days.most_common(1)[0]
    if count / len(present) >= 0.9 and len(present) >= 10:
        return False, f"{count} of {len(present)} entries share lastmod {day}; do not use it as a date"
    return True, f"{len(days)} distinct dates, {min(days)} to {max(days)}"


def suggest_engine(*, sitemap_pages: int, platforms: list[str], documents_sampled: int,
                   pages_sampled: int) -> list[str]:
    notes: list[str] = []
    if "Isomer" in platforms:
        notes.append("Isomer site: start with the `sitemap` engine; collection listings "
                     "usually ship every item in the page payload (`collection_listing`).")
    elif sitemap_pages:
        notes.append("Usable sitemap: start with the `sitemap` engine.")
    else:
        notes.append("No usable sitemap: use the `spider` engine with an allowlist, "
                     "a depth limit and a page budget.")
    if "Next.js" in platforms and documents_sampled == 0:
        notes.append("Next.js and no document links in the HTML: the data is probably in "
                     "the page payload or an API; look at `flight_payload`, "
                     "`server_action` or `api_index`.")
    elif pages_sampled and documents_sampled == 0:
        notes.append("Pages but no documents in the sampled HTML. Treat this as a defect, "
                     "not a finding: the links are probably rendered by JavaScript.")
    return notes


# ---------------------------------------------------------------------------
# Survey
# ---------------------------------------------------------------------------


@dataclass
class Section:
    path: str
    pages: int
    sampled: int = 0
    documents: int = 0
    document_hosts: list[str] = field(default_factory=list)
    likely_out_of_scope: bool = False
    disallowed: int = 0


@dataclass
class Report:
    start_url: str
    robots: dict[str, Any]
    sitemap: dict[str, Any]
    platforms: list[str]
    asset_prefixes: dict[str, int]
    sections: list[Section]
    fetches: int
    suggestions: list[str]
    stopped: str | None = None
    notes: list[str] = field(default_factory=list)
    moved_to: str | None = None


def survey(start_url: str, fetch: Fetcher, *, max_redirects: int = 3, **kwargs: Any) -> Report:
    """Survey start_url, moving to another host if the start page sends us there.

    Some agencies keep their real site on a second host and point the obvious
    address at it with an HTML refresh (www.bca.gov.sg -> www1.bca.gov.sg).
    robots.txt and the sitemap of the first host then describe the wrong site.
    """
    notes: list[str] = []
    spent = 0
    budget = kwargs.pop("max_fetches", 60)
    for _ in range(max_redirects + 1):
        report = _survey_once(start_url, fetch, max_fetches=budget - spent, **kwargs)
        spent += report.fetches
        report.fetches = spent
        report.notes = notes + report.notes
        if not report.moved_to:
            return report
        notes.append(f"{start_url} redirects to {report.moved_to}; surveyed that instead.")
        start_url = report.moved_to
        report.moved_to = None
    report.notes.append("Too many redirects between hosts; stopped following them.")
    return report


def _survey_once(start_url: str, fetch: Fetcher, *, user_agent: str = DEFAULT_USER_AGENT,
                 depth: int = 1, sample: int = 2, max_fetches: int = 60,
                 max_sitemaps: int = 20) -> Report:
    start = urlsplit(start_url)
    origin = f"{start.scheme}://{start.netloc}"
    host = start.hostname or ""
    base_path = start.path if start.path.endswith("/") else start.path.rsplit("/", 1)[0] + "/"
    fetches = 0

    def get(url: str) -> Fetched:
        nonlocal fetches
        fetches += 1
        return fetch(url)

    def budget_left() -> bool:
        return fetches < max_fetches

    # robots.txt
    robots_resp = get(origin + "/robots.txt")
    robots: dict[str, Any] = {"status": robots_resp.status, "sitemaps": [], "allowed": True}
    rp: RobotFileParser | None = None
    if robots_resp.status == 200:
        rp = RobotFileParser()
        rp.parse(robots_resp.text.splitlines())
        robots["allowed"] = rp.can_fetch(user_agent, start_url)
        robots["crawl_delay"] = rp.crawl_delay(user_agent)
        robots["sitemaps"] = rp.site_maps() or []
    elif robots_resp.status in (401, 403):
        # Treated as "disallow all" by the robots.txt standard (RFC 9309).
        robots["allowed"] = False

    empty = Report(start_url, robots, {}, [], {}, [], fetches, [])
    if not robots["allowed"]:
        empty.stopped = "robots.txt does not allow this URL; stopping without fetching it."
        return empty

    # Start page first: if it sends us to another host, survey that one instead.
    home = get(start_url)
    target = meta_refresh_target(home.text, home.url) if home.status == 200 else None
    for candidate in (home.url, target):
        if candidate and (urlsplit(candidate).hostname or "") != host:
            return Report(start_url, robots, {}, [], {}, [], fetches, [], moved_to=candidate)

    # Sitemap: whatever robots.txt names, and the conventional location too.
    # robots.txt sometimes names only a sub-site's map.
    queue = list(dict.fromkeys(list(robots["sitemaps"]) + [origin + "/sitemap.xml"]))
    seen_maps: set[str] = set()
    entries = []
    while queue and len(seen_maps) < max_sitemaps and budget_left():
        url = queue.pop(0)
        if url in seen_maps:
            continue
        seen_maps.add(url)
        resp = get(url)
        if resp.status != 200:
            continue
        found, nested = parse_sitemap(resp.text)
        entries.extend(found)
        queue.extend(nested)
    site_entries = [e for e in entries if (urlsplit(e.url).hostname or "") == host]
    useful, lastmod_note = lastmod_is_useful([e.lastmod for e in site_entries])
    sitemap = {
        "files_read": len(seen_maps),
        "pages": sum(1 for e in site_entries if is_page(e.url)),
        "documents": sum(1 for e in site_entries if is_document(e.url)),
        "other_hosts": len(entries) - len(site_entries),
        "lastmod_useful": useful,
        "lastmod_note": lastmod_note if site_entries else "",
    }

    # Start page: fingerprint, and the fallback page list when there is no sitemap.
    platforms = fingerprint(home.text, home.headers) if home.status == 200 else []

    page_urls: list[str] = sorted({clean(e.url) for e in site_entries if is_page(e.url)})
    if not page_urls and home.status == 200:
        links = [clean(link.href) for link in extract_links(home.text, home.url)]
        page_urls = sorted({u for u in links
                            if urlsplit(u).hostname == host and is_page(u)
                            and urlsplit(u).path.startswith(base_path)})
    if base_path != "/":
        page_urls = [u for u in page_urls if urlsplit(u).path.startswith(base_path)]

    # AEM and friends pair a page with a folder: /en.html sits over /en/...
    # Group below that folder when most pages are under it.
    group_base = base_path
    last = start.path.rsplit("/", 1)[-1]
    if "." in last:
        stem_dir = base_path + last.rsplit(".", 1)[0] + "/"
        under = sum(1 for u in page_urls if urlsplit(u).path.startswith(stem_dir))
        if page_urls and under > len(page_urls) / 2:
            group_base = stem_dir

    grouped: dict[str, list[str]] = defaultdict(list)
    for url in page_urls:
        grouped[section_of(url, group_base, depth)].append(url)

    # Sample each section, largest first, until the fetch budget runs out.
    sections: list[Section] = []
    all_docs: set[str] = set()
    docs_total = sampled_total = 0
    for path in sorted(grouped, key=lambda p: (-len(grouped[p]), p)):
        urls = grouped[path]
        sec = Section(path=path, pages=len(urls), likely_out_of_scope=looks_out_of_scope(path))
        section_docs: set[str] = set()
        allowed_urls = [u for u in urls if rp is None or rp.can_fetch(user_agent, u)]
        if len(allowed_urls) < len(urls):
            sec.disallowed = len(urls) - len(allowed_urls)
        for url in allowed_urls[:sample]:
            if not budget_left():
                break
            resp = get(url)
            if resp.status != 200:
                continue
            sec.sampled += 1
            for p in fingerprint(resp.text, resp.headers):
                if p not in platforms:
                    platforms.append(p)
            section_docs |= {clean(link.href) for link in extract_links(resp.text, resp.url)
                             if is_document(link.href)}
        # Distinct documents: the same file linked from two pages counts once.
        sec.documents = len(section_docs)
        all_docs |= section_docs
        hosts = Counter(urlsplit(d).hostname for d in section_docs)
        sec.document_hosts = [h for h, _ in hosts.most_common() if h]
        docs_total += sec.documents
        sampled_total += sec.sampled
        sections.append(sec)

    return Report(
        start_url=start_url,
        robots=robots,
        sitemap=sitemap,
        platforms=platforms,
        asset_prefixes=dict(asset_prefixes(all_docs)),
        sections=sections,
        fetches=fetches,
        suggestions=suggest_engine(sitemap_pages=sitemap["pages"], platforms=platforms,
                                   documents_sampled=docs_total, pages_sampled=sampled_total),
    )


def render(report: Report) -> str:
    out: list[str] = [f"Recon: {report.start_url}", ""]
    out += [f"note: {n}" for n in report.notes]
    r = report.robots
    if r.get("status") == 200:
        out.append(f"robots.txt: found; start URL {'allowed' if r['allowed'] else 'DISALLOWED'}"
                   + (f"; crawl-delay {r['crawl_delay']}s" if r.get("crawl_delay") else "")
                   + f"; {len(r['sitemaps'])} sitemap(s) named")
    else:
        out.append(f"robots.txt: not found (HTTP {r.get('status')})")
    if report.stopped:
        out += ["", report.stopped]
        return "\n".join(out)

    s = report.sitemap
    if s["pages"] or s["documents"]:
        out.append(f"sitemap: {s['pages']} pages, {s['documents']} documents "
                   f"from {s['files_read']} file(s); lastmod: {s['lastmod_note']}")
    else:
        out.append("sitemap: none usable")
    out.append(f"platform: {', '.join(report.platforms) or 'not recognised'}")
    if report.asset_prefixes:
        out.append("asset paths: " + ", ".join(
            f"{p} ({n})" for p, n in sorted(report.asset_prefixes.items(), key=lambda x: -x[1])))
    out.append("")

    if report.sections:
        width = max(len(sec.path) for sec in report.sections)
        out.append(f"{'section':<{width}}  pages  sampled  docs  note")
        for sec in report.sections:
            note = []
            if sec.likely_out_of_scope:
                note.append("probably out of scope")
            if sec.disallowed:
                note.append(f"{sec.disallowed} disallowed by robots.txt")
            other = [h for h in sec.document_hosts if h != urlsplit(report.start_url).hostname]
            if other:
                note.append("docs on " + ", ".join(other[:3]))
            out.append(f"{sec.path:<{width}}  {sec.pages:>5}  {sec.sampled:>7}  "
                       f"{sec.documents:>4}  {'; '.join(note)}")
    else:
        out.append("No pages found under the start URL.")
    out.append("")
    out += [f"- {line}" for line in report.suggestions]
    out.append(f"\n{report.fetches} requests made. Document counts are from sampled pages only.")
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Survey a website before writing its scope.")
    ap.add_argument("url", help="Start URL: a site root or the section to survey")
    ap.add_argument("--depth", type=int, default=1,
                    help="Path segments below the start URL that make a section (default 1)")
    ap.add_argument("--sample", type=int, default=2, help="Pages to fetch per section (default 2)")
    ap.add_argument("--max-fetches", type=int, default=60,
                    help="Hard limit on requests in total (default 60)")
    ap.add_argument("--delay", type=float, default=0.5, help="Seconds between requests (default 0.5)")
    ap.add_argument("--timeout", type=float, default=30)
    ap.add_argument("--user-agent", default=DEFAULT_USER_AGENT)
    ap.add_argument("--json", type=Path, help="Also write the report as JSON here")
    args = ap.parse_args(argv)

    if urlsplit(args.url).scheme not in ("http", "https"):
        print("start URL must begin with http:// or https://")
        return 2

    fetch = make_fetcher(args.user_agent, args.delay, args.timeout)
    report = survey(args.url, fetch, user_agent=args.user_agent, depth=args.depth,
                    sample=args.sample, max_fetches=args.max_fetches)
    print(render(report))
    if args.json:
        args.json.write_text(json.dumps(asdict(report), indent=2) + "\n", encoding="utf-8")
    return 1 if report.stopped else 0


if __name__ == "__main__":
    raise SystemExit(main())
