"""recon_site.py against a fake website: no network."""

from scripts.recon_site import (
    Fetched,
    fingerprint,
    lastmod_is_useful,
    looks_out_of_scope,
    meta_refresh_target,
    render,
    section_of,
    survey,
)


def fake_site(pages: dict[str, str | tuple[int, str]]):
    """A fetcher over a dict of url -> body (or (status, body)). Records calls."""
    calls: list[str] = []

    def fetch(url: str) -> Fetched:
        calls.append(url)
        value = pages.get(url, (404, ""))
        status, body = value if isinstance(value, tuple) else (200, value)
        return Fetched(url=url, status=status, text=body)

    return fetch, calls


def sitemap(*urls: str, lastmod: str | None = None) -> str:
    rows = "".join(
        f"<url><loc>{u}</loc>{f'<lastmod>{lastmod}</lastmod>' if lastmod else ''}</url>"
        for u in urls
    )
    return f'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">{rows}</urlset>'


def page(*hrefs: str, extra: str = "") -> str:
    return "<html><body>" + extra + "".join(f'<a href="{h}">x</a>' for h in hrefs) + "</body></html>"


SITE = "https://www.example.gov.hk"


def test_sitemap_site_is_grouped_and_sampled():
    fetch, calls = fake_site({
        f"{SITE}/robots.txt": f"User-agent: *\nDisallow: /search\nSitemap: {SITE}/map.xml\n",
        f"{SITE}/map.xml": sitemap(
            f"{SITE}/codes/a.html", f"{SITE}/codes/b.html", f"{SITE}/codes/c.html",
            f"{SITE}/news/1.html", f"{SITE}/search/x.html", f"{SITE}/codes/file.pdf",
        ),
        f"{SITE}/": page("/codes/a.html"),
        f"{SITE}/codes/a.html": page("/-/media/one.pdf", "/-/media/two.docx", "/codes/b.html"),
        f"{SITE}/codes/b.html": page("/-/media/one.pdf"),
        f"{SITE}/news/1.html": page("https://other.org/x.pdf"),
    })
    report = survey(f"{SITE}/", fetch, sample=2)

    assert report.robots["allowed"] is True
    assert report.sitemap["pages"] == 5 and report.sitemap["documents"] == 1
    assert "Sitecore" in report.platforms
    assert report.asset_prefixes == {"/-/media/": 2}
    by_path = {s.path: s for s in report.sections}
    assert by_path["/codes/"].pages == 3
    assert by_path["/codes/"].sampled == 2
    assert by_path["/codes/"].documents == 2  # one.pdf is on both pages
    assert by_path["/news/"].likely_out_of_scope
    assert by_path["/news/"].document_hosts == ["other.org"]
    # robots.txt is honoured page by page, not only for the start URL.
    assert f"{SITE}/search/x.html" not in calls
    assert by_path["/search/"].disallowed == 1
    assert "Usable sitemap" in report.suggestions[0]
    assert "docs on other.org" in render(report)


def test_robots_disallow_stops_before_fetching_the_start_url():
    fetch, calls = fake_site({f"{SITE}/robots.txt": "User-agent: *\nDisallow: /\n"})
    report = survey(f"{SITE}/codes/", fetch)
    assert report.stopped and "robots.txt" in report.stopped
    assert calls == [f"{SITE}/robots.txt"]


def test_robots_403_means_keep_out():
    fetch, calls = fake_site({f"{SITE}/robots.txt": (403, "")})
    assert survey(f"{SITE}/", fetch).stopped
    assert calls == [f"{SITE}/robots.txt"]


def test_no_sitemap_falls_back_to_start_page_links_and_suggests_spider():
    start = f"{SITE}/content/site/en.html"
    fetch, _ = fake_site({
        start: page("/content/site/en/rules/a.html", "/content/site/en/rules/b.html",
                    "/content/site/en/forms.html", "https://elsewhere.org/x.html",
                    extra='<script src="/etc.clientlibs/x.js"></script>'),
        f"{SITE}/content/site/en/rules/a.html": page("/content/dam/site/rule.pdf"),
    })
    report = survey(start, fetch)
    assert report.sitemap["pages"] == 0
    assert "Adobe AEM" in report.platforms
    paths = {s.path: s.pages for s in report.sections}
    # The page-over-folder pairing: grouped below /en/, not /content/site/.
    assert paths == {"/content/site/en/rules/": 2, "/content/site/en/": 1}
    assert "spider" in report.suggestions[0]


def test_meta_refresh_to_another_host_is_followed_and_noted():
    real = "https://www1.example.gov.sg"
    fetch, calls = fake_site({
        "https://www.example.gov.sg/": '<meta http-equiv="Refresh" content="0; url=https://www1.example.gov.sg" />',
        f"{real}/robots.txt": f"Sitemap: {real}/sitemap.xml\n",
        f"{real}/sitemap.xml": sitemap(f"{real}/rules/a"),
        real: page(extra="isomer-user-content"),
        f"{real}/rules/a": page("https://isomer-user-content.by.gov.sg/1/x.pdf"),
    })
    report = survey("https://www.example.gov.sg/", fetch)
    assert report.start_url == real
    assert "redirects to" in report.notes[0]
    assert "Isomer" in report.platforms
    assert report.sections[0].documents == 1
    assert report.fetches == len(calls)


def test_fetch_budget_is_a_hard_limit():
    urls = [f"{SITE}/s{i}/p.html" for i in range(50)]
    fetch, calls = fake_site({f"{SITE}/sitemap.xml": sitemap(*urls), f"{SITE}/": page()})
    survey(f"{SITE}/", fetch, max_fetches=10)
    assert len(calls) == 10


def test_pages_without_documents_are_called_out():
    fetch, _ = fake_site({
        f"{SITE}/sitemap.xml": sitemap(f"{SITE}/a/1.html"),
        f"{SITE}/": page(extra='<script id="__NEXT_DATA__"></script>'),
        f"{SITE}/a/1.html": page("/a/2.html"),
    })
    report = survey(f"{SITE}/", fetch)
    assert any("flight_payload" in s for s in report.suggestions)


def test_helpers():
    assert fingerprint("", {"x-powered-by": "Sitefinity"}) == ["Sitefinity"]
    assert fingerprint("<html>plain</html>") == []
    assert section_of(f"{SITE}/en/codes/a/b.html", "/en/", 1) == "/en/codes/"
    assert section_of(f"{SITE}/en/codes/a/b.html", "/en/", 2) == "/en/codes/a/"
    assert section_of(f"{SITE}/other/x.html", "/en/", 1) == "/other/"
    assert looks_out_of_scope("/en/press-releases/")
    assert not looks_out_of_scope("/en/practice-notes/")
    assert lastmod_is_useful(["2018-01-01"] * 20)[0] is False
    assert lastmod_is_useful([None] * 5)[0] is False
    assert lastmod_is_useful(["2026-01-01", "2026-02-01", "2026-03-01"])[0] is True
    assert meta_refresh_target("<meta http-equiv='refresh' content='0;url=/x'>", SITE + "/") == SITE + "/x"
    assert meta_refresh_target("<p>hi</p>", SITE) is None
