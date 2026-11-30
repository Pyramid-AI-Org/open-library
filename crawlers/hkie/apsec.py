"""Discover the PDF downloads listed by HKIE's APSEC forum index."""

import re
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit

import requests

from crawlers.base import RunContext, UrlRecord, canonicalize_url, clean_text, get_with_retries, normalize_publish_date


class ForumIndex(HTMLParser):
    def __init__(self):
        super().__init__()
        self.items = []
        self.divs = []

    def handle_starttag(self, tag, attrs):
        if tag != "div":
            return
        attrs = dict(attrs)
        classes = (attrs.get("class") or "").split()
        if "libraryItemClass" in classes:
            self.items.append(([], []))
        if "libraryItemClass" in classes or "libraryItemClass" in self.divs:
            self.divs.append(next((name for name in classes if name in {
                "libraryItemClass", "title", "downloadButton"
            }), ""))
            if "downloadButton" in self.divs:
                match = re.fullmatch(r"""\s*window\.open\(\s*(['"])(.*?)\1\s*\)\s*;?\s*""", attrs.get("onclick") or "")
                if match:
                    self.items[-1][1].append(match[2])

    def handle_endtag(self, tag):
        if tag == "div" and self.divs:
            self.divs.pop()

    def handle_data(self, data):
        if "title" in self.divs:
            self.items[-1][0].append(data)


class Crawler:
    name = "apsec"

    def crawl(self, ctx: RunContext) -> list[UrlRecord]:
        page_url = ctx.get_crawler_config(self.name)["page_url"]
        http = ctx.get_http_config()
        with requests.Session() as session:
            session.headers["User-Agent"] = http["user_agent"]
            response = get_with_retries(
                session, page_url,
                timeout_seconds=http["timeout_seconds"],
                max_retries=http["max_retries"],
                backoff_base_seconds=0.5,
                backoff_jitter_seconds=0.25,
            )
        index = ForumIndex()
        index.feed(response.text)
        records = {}
        host = urlsplit(page_url).netloc
        source = f"{ctx.source_id}.{self.name}"
        for title_parts, targets in index.items:
            title = clean_text("".join(title_parts))
            if not re.match(r"Summary of items discussed in APSEC\b", title, re.IGNORECASE):
                continue
            forum_date = normalize_publish_date(re.split(r"\b(?:on|in)\s+", title, flags=re.IGNORECASE)[-1])
            found = False
            for target in targets:
                url = canonicalize_url(
                    urljoin(page_url, target), allowed_host=host, encode_spaces=True
                )
                if not url:
                    continue
                parts = urlsplit(url)
                if (
                    parts.scheme == "https"
                    and parts.path.startswith("/wp-content/uploads/")
                    and parts.path.lower().endswith(".pdf")
                ):
                    found = True
                    records[url] = ctx.make_record(
                        url, title, ctx.started_at_utc, source,
                        meta={"listing_url": page_url, "forum_date": forum_date, "file_ext": "pdf"},
                    )
            if not found:
                raise ValueError(f"No HKIE PDF download found for {title}")
        if not records:
            raise ValueError(f"No APSEC PDF download links found at {page_url}")
        return list(records.values())
