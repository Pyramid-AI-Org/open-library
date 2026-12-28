"""Template for a crawler that genuinely needs its own Python.

Most sources need none: name an engine in the settings instead
(`engine: spider`, `sitemap`, `document_list` ... see crawlers/engines.py) and
stop there. Write a module only when no engine fits - a JavaScript API, an odd
pagination scheme, a listing that needs two requests per item.

To use it:

  1. Copy this file to crawlers/<source_id>/<page>.py (and add an empty
     crawlers/<source_id>/__init__.py if the folder is new).
  2. Rename the class's `name` to <page>, and add the page under
     crawlers.<source_id>.pages in config/settings.yaml with `start_url`.
  3. Replace `_parse` with what the site needs. Keep the rest.
  4. Record a fixture and commit it, so the test runs without the internet:
         python scripts/record_fixtures.py <source_id>.<page>
  5. Check the output:
         python main.py --crawler <source_id>.<page> --out /tmp/ol
         python scripts/validate_records.py /tmp/ol/latest/urls.jsonl

What the kept parts do, so they are not "simplified" away:

  * requests go through get_with_retries with the project User-Agent and the
    configured timeout, so a flaky site is retried and the agency can see
    who is calling;
  * a delay between requests keeps the load on the site negligible;
  * a hard page budget means a site change cannot turn this into an
    unbounded crawl;
  * records come from ctx.make_record, so source_id, source_label and the
    publish date are filled in the same way as every other crawler;
  * the output is sorted, so the daily diff shows real changes only.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Iterable
from urllib.parse import urljoin

import requests

from crawlers.base import (
    RunContext,
    UrlRecord,
    canonicalize_url,
    clean_text,
    get_with_retries,
    infer_name_from_link,
    path_ext,
    sleep_seconds,
)
from utils.html_links import extract_links

DOCUMENT_EXTENSIONS = (".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx", ".zip")


class Crawler:
    name = "template"  # must equal the page key in the settings

    def crawl(self, ctx: RunContext) -> list[UrlRecord]:
        cfg = ctx.get_crawler_config(self.name)
        http = ctx.get_http_config()
        start_url = cfg.get("start_url")
        if not start_url:
            raise ValueError(f"{ctx.source_id}.{self.name}: set start_url in the settings")

        session = requests.Session()
        session.headers["User-Agent"] = http.get("user_agent", "")
        fetch_args: dict[str, Any] = {
            "timeout_seconds": int(http.get("timeout_seconds", 30)),
            "max_retries": int(http.get("max_retries", 3)),
            "backoff_base_seconds": float(cfg.get("backoff_base_seconds", 0.5)),
            "backoff_jitter_seconds": float(cfg.get("backoff_jitter_seconds", 0.25)),
        }
        delay = float(cfg.get("request_delay_seconds", 0.5))
        max_pages = int(cfg.get("max_pages", 50))
        now = datetime.now(timezone.utc).isoformat()

        records: dict[str, UrlRecord] = {}
        queue = [start_url]
        fetched = 0
        while queue and fetched < max_pages:
            url = queue.pop(0)
            if fetched:
                sleep_seconds(delay)
            resp = get_with_retries(session, url, **fetch_args)
            fetched += 1
            for doc_url, title, meta, next_page in self._parse(resp.text, url):
                if next_page:
                    queue.append(next_page)
                    continue
                if doc_url in records:
                    continue
                records[doc_url] = ctx.make_record(
                    url=doc_url,
                    name=title,
                    discovered_at_utc=now,
                    source=f"{ctx.source_id}.{self.name}",
                    meta={"discovered_from": url, **meta},
                )

        return sorted(records.values(), key=lambda r: r.url)

    def _parse(
        self, html: str, page_url: str
    ) -> Iterable[tuple[str | None, str | None, dict[str, Any], str | None]]:
        """Yield (document_url, name, meta, None) or (None, None, {}, next_page_url).

        The example keeps every document link on the page. Replace it with
        what the site needs: a content container, a JSON field, a "Next" link.
        Prefer a name a person could search for - "Download" is not one.
        """
        for link in extract_links(html, page_url):
            url = canonicalize_url(urljoin(page_url, link.href), encode_spaces=True)
            if url and path_ext(url) in DOCUMENT_EXTENSIONS:
                yield url, infer_name_from_link(clean_text(link.text), url), {}, None
