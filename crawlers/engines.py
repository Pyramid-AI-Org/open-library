"""Shared crawler engines that a source can use without any Python.

Most sources need nothing but configuration: a page spider, a sitemap reader
or a fixed document list, pointed at the right URLs. Instead of a three-line
module per crawler, a page in ``config/settings*.yaml`` can name its engine:

    crawlers:
      bd:
        pages:
          legislation:
            engine: document_list
            document_hosts: [www.elegislation.gov.hk]
            documents: [...]

The crawler then behaves exactly as a module would that subclasses the engine
and sets ``name`` to the page's key.

A page that has a module, ``crawlers/<source>/<page>.py``, still runs that
module: sites that need custom code keep it. Such a page may also name its
engine as a label for readers; the hygiene check makes sure the label matches
the class the module extends.
"""

from __future__ import annotations

import importlib
import importlib.util
from typing import Any

# engine name -> (module, class). Imported lazily, so checking a name is cheap.
ENGINES: dict[str, tuple[str, str]] = {
    "spider": ("crawlers.common.spider", "SectionSpiderCrawler"),
    "sitemap": ("crawlers.common.sitemap", "SitemapSectionCrawler"),
    "collection_listing": ("crawlers.common.sitemap", "CollectionListingCrawler"),
    "content_pdfs": ("crawlers.common.content_pdfs", "ContentPdfCrawler"),
    "document_list": ("crawlers.common.document_list", "DocumentListCrawler"),
    "json_index": ("crawlers.common.json_index", "JsonIndexSectionCrawler"),
    "api_index": ("crawlers.common.payload", "ApiIndexCrawler"),
    "server_action": ("crawlers.common.payload", "ServerActionCrawler"),
    "flight_payload": ("crawlers.common.payload", "FlightPayloadCrawler"),
}


def engine_class(engine: str) -> type:
    """The class behind an engine name; raises ValueError for an unknown one."""
    try:
        module_name, class_name = ENGINES[engine]
    except KeyError:
        known = ", ".join(sorted(ENGINES))
        raise ValueError(f"unknown engine {engine!r}; use one of: {known}") from None
    return getattr(importlib.import_module(module_name), class_name)


def module_exists(source_id: str, crawler_name: str) -> bool:
    """True when ``crawlers/<source_id>/<crawler_name>.py`` exists."""
    try:
        return importlib.util.find_spec(f"crawlers.{source_id}.{crawler_name}") is not None
    except ModuleNotFoundError:
        return False


def page_engine(settings: dict[str, Any], source_id: str, crawler_name: str) -> str | None:
    """The ``engine`` a page names in settings, or None."""
    source = (settings.get("crawlers") or {}).get(source_id) or {}
    page = (source.get("pages") or {}).get(crawler_name) or {}
    engine = page.get("engine") if isinstance(page, dict) else None
    if engine is None:
        return None
    return str(engine).strip() or None


def load_crawler(settings: dict[str, Any], source_id: str, crawler_name: str) -> Any:
    """A ready-to-run crawler for one page, from its engine or its module."""
    if module_exists(source_id, crawler_name):
        module = importlib.import_module(f"crawlers.{source_id}.{crawler_name}")
        return module.Crawler()
    engine = page_engine(settings, source_id, crawler_name)
    if engine is None:
        raise ValueError(
            f"{source_id}.{crawler_name}: no crawlers/{source_id}/{crawler_name}.py "
            f"and no 'engine' in its settings"
        )
    base = engine_class(engine)
    crawler_cls = type(
        "Crawler",
        (base,),
        {"name": crawler_name, "__module__": __name__},
    )
    return crawler_cls()
