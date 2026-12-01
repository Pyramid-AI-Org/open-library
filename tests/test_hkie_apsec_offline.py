from types import SimpleNamespace

import pytest

from crawlers.base import RunContext
from crawlers.hkie.apsec import Crawler
from utils.settings import load_settings

INDEX = "https://www.hkie-st.org/library/summary-of-items-discussed-in-apsec/"
TITLE = "Summary of Items Discussed in APSEC Discussion Forum 2-2019 on 22 Mar 2019"
PDF = "/wp-content/uploads/2022/07/apsec.pdf"


def run_crawler(monkeypatch, html):
    monkeypatch.setattr("crawlers.hkie.apsec.get_with_retries", lambda *a, **k: SimpleNamespace(text=html))
    settings = load_settings("config/settings.yaml")
    assert settings["crawlers"]["hkie"]["schedule"] == {"enabled": True, "interval_days": 1}
    context = RunContext("2026-11-30", "2026-11-30T02:00:00Z", settings, "hkie", "HKIE Structural Division")
    return Crawler().crawl(context)


def row(target):
    return f"""
      <div class="libraryItemClass">
        <div class="title"><strong>{TITLE}</strong></div>
        <div class="downloadButton">
          <div onclick="window.open('{target}')">DOWNLOAD</div>
        </div>
      </div>
    """


def test_download_buttons_emit_deduplicated_hkie_pdf_records(monkeypatch):
    html = f"""
      <div onclick="window.open('/wp-content/uploads/2022/07/unrelated.pdf')"></div>
      {row(PDF)}
      {row(PDF + '#page=2')}
    """
    record, = run_crawler(monkeypatch, html)
    assert record.url == "https://www.hkie-st.org" + PDF
    assert record.source == "hkie.apsec"
    assert record.source_id == "hkie"
    assert record.name == TITLE
    assert record.meta == {"forum_date": "2019-03-22", "listing_url": INDEX, "file_ext": "pdf"}


def test_rejects_a_partial_index_instead_of_removing_previous_records(monkeypatch):
    with pytest.raises(ValueError, match="No HKIE PDF download"):
        run_crawler(monkeypatch, row(PDF) + row("https://example.com" + PDF))


def test_rejects_an_empty_index(monkeypatch):
    with pytest.raises(ValueError, match="No APSEC PDF download"):
        run_crawler(monkeypatch, "<main>Temporarily unavailable</main>")
