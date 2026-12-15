"""Housing Bureau PHBCS BO Reference List crawler (PAI-1917)."""

from __future__ import annotations

from urllib.parse import urlparse

from crawlers.base import RunContext, UrlRecord
from crawlers.common.spider import SectionSpiderCrawler


class Crawler(SectionSpiderCrawler):
    name = "bo_reference_list"

    def crawl(self, ctx: RunContext) -> list[UrlRecord]:
        records = super().crawl(ctx)
        paths = {urlparse(record.url).path.lower() for record in records}
        if not any(path.startswith("/phbcs/eng/") for path in paths) or not any(
            path.startswith("/phbcs/tc/") for path in paths
        ):
            raise RuntimeError(
                f"[{self.name}] expected both EN (/phbcs/eng/) and TC (/phbcs/tc/) PDF records"
            )
        return records
