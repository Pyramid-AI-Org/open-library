from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from html.parser import HTMLParser
import re
from urllib.parse import unquote, urljoin, urlparse

import requests

from crawlers.base import RunContext, UrlRecord, clean_text, get_with_retries, sleep_seconds


_clean_text = clean_text
_sleep_seconds = sleep_seconds
_get_with_retries = get_with_retries


def _is_pdf_url(url: str) -> bool:
    path = (urlparse(url).path or "").lower()
    return path.endswith(".pdf")


_YMD_RE = re.compile(r"(?<!\d)((?:19|20)\d{2})[_-](\d{2})[_-](\d{2})(?!\d)")
_YYMMDD_RE = re.compile(r"(?:^|[-_\s])(\d{2})(\d{2})(\d{2})(?=$|[-_\s.(])")


def _circular_year(circular_no: str | None) -> int | None:
    text = _clean_text(circular_no)
    if not text:
        return None
    _, sep, year_text = text.partition("/")
    if not sep or not year_text.isdigit():
        return None
    year = int(year_text)
    return year if 1900 <= year <= 2100 else None


def _valid_iso_date(year: int, month: int, day: int) -> str | None:
    try:
        return date(year, month, day).isoformat()
    except ValueError:
        return None


def _publish_date_from_filename(
    url: str,
    circular_no: str | None = None,
) -> str | None:
    """Extract an exact issue date embedded in a CEDD circular PDF filename.

    CEDD circular numbers use ``serial/year`` (e.g. ``03/2023`` is the 3rd
    circular of 2023, not March 2023), so we must never derive a month from
    the circular number. Many CEDD PDF filenames carry the actual issue date
    as ``YYYY_MM_DD`` (e.g. ``--2023_06_12.pdf``) or ``YYMMDD`` (e.g.
    ``_200630.pdf``, ``-240305``, ``250313_CEDD``). When no date is present in
    the filename, return ``None`` rather than fabricating a day/month.
    """
    path = unquote(urlparse(url).path or "")
    filename = path.rsplit("/", 1)[-1]
    stem = re.sub(r"\.pdf$", "", filename, flags=re.IGNORECASE)
    circ_year = _circular_year(circular_no)

    for match in _YMD_RE.finditer(stem):
        year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
        if circ_year is not None and not (circ_year - 1 <= year <= circ_year + 5):
            continue
        iso = _valid_iso_date(year, month, day)
        if iso:
            return iso

    for match in _YYMMDD_RE.finditer(stem):
        yy, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
        year = 2000 + yy if yy < 80 else 1900 + yy
        if circ_year is not None and not (circ_year <= year <= circ_year + 1):
            continue
        iso = _valid_iso_date(year, month, day)
        if iso:
            return iso

    return None


@dataclass(frozen=True)
class _Row:
    circular_no: str | None
    title: str | None
    href: str | None


class _CeddTechnicalCircularsParser(HTMLParser):
    """Parse CEDD technical circulars table.

    Expected table shape:
      Circular No. | Title
    """

    def __init__(self) -> None:
        super().__init__()
        self.rows: list[_Row] = []

        self._in_table = False
        self._table_depth = 0

        self._in_tr = False
        self._in_th = False
        self._td_index = -1

        self._current_circular_parts: list[str] = []
        self._current_title_parts: list[str] = []
        self._current_href: str | None = None

        self._in_a = False
        self._accessibility_depth = 0

    @staticmethod
    def _attrs_to_dict(attrs: list[tuple[str, str | None]]) -> dict[str, str]:
        out: dict[str, str] = {}
        for k, v in attrs:
            if v is None:
                continue
            out[k.lower()] = v
        return out

    @staticmethod
    def _class_set(attrs_map: dict[str, str]) -> set[str]:
        return {c.strip() for c in attrs_map.get("class", "").split() if c.strip()}

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        attrs_map = self._attrs_to_dict(attrs)

        if not self._in_table and t == "table":
            classes = self._class_set(attrs_map)
            if "colortable" in {c.lower() for c in classes} and "tendertbl" in {
                c.lower() for c in classes
            }:
                self._in_table = True
                self._table_depth = 1
                return

        if self._in_table:
            self._table_depth += 1
        else:
            return

        if t == "tr":
            self._in_tr = True
            self._in_th = False
            self._td_index = -1
            self._current_circular_parts = []
            self._current_title_parts = []
            self._current_href = None
            self._in_a = False
            self._accessibility_depth = 0
            return

        if not self._in_tr:
            return

        if t == "th":
            self._in_th = True
            return

        if t == "td":
            self._td_index += 1
            return

        if t == "a" and not self._in_th and self._td_index == 1:
            self._in_a = True
            if self._current_href is None:
                href = attrs_map.get("href")
                if href:
                    self._current_href = href
            return

        if t == "span" and self._in_a:
            classes = self._class_set(attrs_map)
            if "accessibility" in {c.lower() for c in classes}:
                self._accessibility_depth += 1

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()

        if not self._in_table:
            return

        self._table_depth -= 1
        if self._table_depth == 0:
            self._in_table = False
            self._in_tr = False
            self._in_th = False
            self._in_a = False
            self._accessibility_depth = 0
            return

        if not self._in_tr:
            return

        if t == "span" and self._in_a and self._accessibility_depth > 0:
            self._accessibility_depth -= 1
            return

        if t == "a" and self._in_a:
            self._in_a = False
            self._accessibility_depth = 0
            return

        if t == "th":
            self._in_th = False
            return

        if t == "tr":
            self._in_tr = False
            if self._current_href:
                circular_no = _clean_text("".join(self._current_circular_parts)) or None
                title = _clean_text("".join(self._current_title_parts)) or None
                self.rows.append(
                    _Row(
                        circular_no=circular_no,
                        title=title,
                        href=self._current_href,
                    )
                )

            self._td_index = -1
            self._in_a = False
            self._accessibility_depth = 0

    def handle_data(self, data: str) -> None:
        if not self._in_table or not self._in_tr or self._in_th:
            return

        if self._td_index == 0:
            self._current_circular_parts.append(data)
            return

        if self._td_index == 1 and self._in_a and self._accessibility_depth == 0:
            self._current_title_parts.append(data)


class Crawler:
    """Crawl CEDD Technical Circulars listing page and emit PDF records."""

    name = "cedd_technical_circulars"

    def crawl(self, ctx: RunContext) -> list[UrlRecord]:
        cfg = ctx.get_crawler_config(self.name)

        base_url = str(cfg.get("base_url", "https://www.cedd.gov.hk")).rstrip("/")
        page_url = str(
            cfg.get(
                "page_url",
                f"{base_url}/eng/publications/technical-circulars/index.html",
            )
        ).strip()

        max_total_records = int(cfg.get("max_total_records", 50000))
        backoff_base_seconds = float(cfg.get("backoff_base_seconds", 0.5))
        backoff_jitter_seconds = float(cfg.get("backoff_jitter_seconds", 0.25))

        http_cfg = ctx.get_http_config()
        timeout_seconds = int(http_cfg.get("timeout_seconds", 30))
        user_agent = str(http_cfg.get("user_agent", "")).strip()
        max_retries = int(http_cfg.get("max_retries", 3))

        session = requests.Session()
        if user_agent:
            session.headers.update({"User-Agent": user_agent})

        if ctx.debug:
            print(f"[{self.name}] Fetch -> {page_url}")

        resp = _get_with_retries(
            session,
            page_url,
            timeout_seconds=timeout_seconds,
            max_retries=max_retries,
            backoff_base_seconds=backoff_base_seconds,
            backoff_jitter_seconds=backoff_jitter_seconds,
        )

        parser = _CeddTechnicalCircularsParser()
        parser.feed(resp.text)

        out: list[UrlRecord] = []
        seen: set[str] = set()

        for row in parser.rows:
            if not row.href:
                continue

            abs_url = urljoin(page_url, row.href)
            if not abs_url.startswith(base_url + "/"):
                continue
            if not _is_pdf_url(abs_url):
                continue
            if abs_url in seen:
                continue
            seen.add(abs_url)

            publish_date = _publish_date_from_filename(abs_url, row.circular_no)
            meta: dict[str, object] = {
                "discovered_from": page_url,
            }
            if row.circular_no:
                meta["circular_no"] = row.circular_no

            out.append(
                ctx.make_record(
                    url=abs_url,
                    name=row.title,
                    discovered_at_utc=ctx.started_at_utc,
                    publish_date=publish_date,
                    source=self.name,
                    meta=meta,
                )
            )

            if len(out) >= max_total_records:
                break

        out.sort(key=lambda r: (r.url, r.publish_date or "", r.name or ""))
        return out
