"""PAI-1917: Housing Bureau PHBCS BO Reference List (EN & TC) crawler contract."""

from __future__ import annotations

from copy import deepcopy
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from crawlers.common import spider
from main import _get_all_crawlers_from_settings, _merge_records_for_latest, _run_one

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures/ha"
SETTINGS = yaml.safe_load((ROOT / "config/settings.yaml").read_text(encoding="utf-8"))

EN_INDEX = "https://www.hb.gov.hk/phbcs/eng/index.html"
TC_INDEX = "https://www.hb.gov.hk/phbcs/tc/index.html"
EN_PDF = "https://www.hb.gov.hk/phbcs/eng/list_ph.pdf"
TC_PDF = "https://www.hb.gov.hk/phbcs/tc/list_ph.pdf"


@pytest.fixture
def phbcs_pages(monkeypatch):
    pages = {
        EN_INDEX: (FIXTURES / "phbcs-en.html").read_text(encoding="utf-8"),
        TC_INDEX: (FIXTURES / "phbcs-tc.html").read_text(encoding="utf-8"),
    }

    def get(_session, url, **_kwargs):
        if url not in pages:
            raise RuntimeError(f"Unexpected fetch: {url}")
        return SimpleNamespace(text=pages[url], headers={"Content-Type": "text/html"})

    monkeypatch.setattr(spider, "get_with_retries", get)
    monkeypatch.setattr(spider, "sleep_seconds", lambda _: None)
    return pages


def run_bo(settings=None):
    settings = settings or deepcopy(SETTINGS)
    definitions = _get_all_crawlers_from_settings(settings)
    assert ("ha", "bo_reference_list", "ha.bo_reference_list") in definitions
    return _run_one(
        "ha",
        "bo_reference_list",
        "ha.bo_reference_list",
        settings,
        "2026-12-15",
        "2026-12-15T02:00:00Z",
        False,
    )


def test_discovers_en_and_tc_phbcs_reference_list_pdfs(phbcs_pages):
    records = run_bo()
    assert [r["url"] for r in records] == [EN_PDF, TC_PDF]
    assert records == run_bo()

    by_url = {r["url"]: r for r in records}
    assert (
        by_url[EN_PDF]["name"]
        == "Housing Bureau (PHBCS) — Reference List of Housing Estates / Courts / Facilities on the Applicability of the Buildings Ordinance"
    )
    assert (
        by_url[TC_PDF]["name"]
        == "房屋局（公營房屋樓宇管制組）— 《建築物條例》是否適用的屋邨／屋苑／設施對照清單"
    )
    for rec in records:
        assert rec["source_id"] == "ha"
        assert rec["source"] == "ha.bo_reference_list"
        assert rec["publish_date"] is None
        assert rec["meta"]["record_kind"] == "document"
        assert rec["meta"]["file_ext"] == "pdf"
        assert rec["meta"]["crawl_depth"] == 0
    assert by_url[EN_PDF]["meta"]["discovered_from"] == EN_INDEX
    assert by_url[TC_PDF]["meta"]["discovered_from"] == TC_INDEX


def test_replacement_pdf_filename_is_discovered_dynamically(phbcs_pages):
    phbcs_pages[EN_INDEX] = phbcs_pages[EN_INDEX].replace(
        "list_ph.pdf", "list_ph_2027.pdf"
    )
    phbcs_pages[TC_INDEX] = phbcs_pages[TC_INDEX].replace(
        "list_ph.pdf", "list_ph_2027.pdf"
    )
    old = [
        {"source": "ha.bo_reference_list", "url": EN_PDF},
        {"source": "ha.bo_reference_list", "url": TC_PDF},
    ]
    new = run_bo()
    assert [r["url"] for r in new] == [
        "https://www.hb.gov.hk/phbcs/eng/list_ph_2027.pdf",
        "https://www.hb.gov.hk/phbcs/tc/list_ph_2027.pdf",
    ]
    assert all(r["name"].startswith("Housing Bureau (PHBCS) — ") for r in new)

    merged = _merge_records_for_latest(
        {"ha.bo_reference_list": {r["url"]: r for r in old}},
        {"ha.bo_reference_list": new},
    )
    assert {r["url"] for r in merged} == {r["url"] for r in new}


@pytest.mark.parametrize(
    "suffix",
    [
        '<a href="https://evil.test/list_ph.pdf">Wrong host</a>',
        '<a href="http://www.hb.gov.hk/phbcs/eng/insecure.pdf">HTTP PDF</a>',
        '<a href="/icu/eng/list_hecf_icu.pdf">Old ICU path</a>',
        '<a href="/phbcs/eng/archive.zip">Archive</a>',
        '<a href="/phbcs/eng/form.docx">DOCX</a>',
        '<a href="https://www.housingauthority.gov.hk/common/pdf/other.pdf">Other host</a>',
    ],
)
def test_rejects_disallowed_hosts_schemes_paths_and_extensions(phbcs_pages, suffix):
    phbcs_pages[EN_INDEX] += suffix
    assert [r["url"] for r in run_bo()] == [EN_PDF, TC_PDF]


def test_raises_when_either_language_page_fails_or_drops_its_pdf(phbcs_pages):
    # Missing TC page fetch fails loudly instead of publishing an EN-only snapshot.
    del phbcs_pages[TC_INDEX]
    with pytest.raises(RuntimeError):
        run_bo()


def test_raises_when_one_language_has_two_pdfs_and_the_other_has_none(phbcs_pages):
    phbcs_pages[EN_INDEX] += '<a href="extra.pdf">Extra EN PDF</a>'
    phbcs_pages[TC_INDEX] = (
        "<!doctype html><html><head><title>TC</title></head><body></body></html>"
    )
    with pytest.raises(RuntimeError, match="both EN .* and TC"):
        run_bo()


def test_raises_when_tc_only_has_two_pdfs_and_en_has_none(phbcs_pages):
    phbcs_pages[TC_INDEX] += '<a href="extra.pdf">Extra TC PDF</a>'
    phbcs_pages[EN_INDEX] = (
        "<!doctype html><html><head><title>EN</title></head><body></body></html>"
    )
    with pytest.raises(RuntimeError, match="both EN .* and TC"):
        run_bo()


def test_decodes_utf8_tc_page_when_server_omits_charset_header(monkeypatch):
    en_html = (FIXTURES / "phbcs-en.html").read_text(encoding="utf-8")
    tc_html = (FIXTURES / "phbcs-tc.html").read_text(encoding="utf-8")
    raw_by_url = {
        EN_INDEX: en_html.encode("utf-8"),
        TC_INDEX: tc_html.encode("utf-8"),
    }

    def get(_session, url, **_kwargs):
        raw = raw_by_url[url]
        return SimpleNamespace(
            content=raw,
            encoding="ISO-8859-1",
            text=raw.decode("latin-1"),
            headers={"Content-Type": "text/html"},
        )

    monkeypatch.setattr(spider, "get_with_retries", get)
    monkeypatch.setattr(spider, "sleep_seconds", lambda _: None)
    records = {r["url"]: r for r in run_bo()}
    assert records[TC_PDF]["meta"]["discovered_from_title"] == "首頁"
