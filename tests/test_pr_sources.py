"""Which pages a pull request changes, how it is labelled, and the label workflow's safety."""

from pathlib import Path

import pytest
import yaml

from scripts.check_links import Probe, UNCHECKABLE_HOSTS, check, sample_records, verdict
from scripts.pr_sources import CODE, DECLARATIVE, Page, changed_pages, classify

ROOT = Path(__file__).resolve().parent.parent
HK = "config/settings.yaml"


@pytest.mark.parametrize(
    "files, label",
    [
        (["config/settings.yaml"], DECLARATIVE),
        (["sources/sg-bca/scope.yaml", "README.md"], DECLARATIVE),
        (["tests/fixtures/recorded/x.y/001.html"], DECLARATIVE),
        (["config/settings.yaml", "crawlers/bd/thing.py"], CODE),
        (["tests/test_x.py"], CODE),
        ([".github/workflows/ci.yml"], CODE),
        (["crawlers/requirements.txt"], CODE),
        (["README.md", "docs/index.html"], None),
        ([], None),
    ],
)
def test_classify(files, label):
    assert classify(files) == label


def settings(**pages):
    return {HK: {"crawlers": {"bd": {"label": "BD", "pages": pages},
                              "fsd": {"label": "FSD", "pages": {"a": {"engine": "spider"}}}}}}


def test_new_and_changed_pages_are_found():
    base = settings(old={"engine": "spider", "start_urls": ["x"]}, same={"engine": "spider"})
    head = settings(old={"engine": "spider", "start_urls": ["y"]}, same={"engine": "spider"},
                    new={"engine": "sitemap"})
    pages, notes = changed_pages(base, head, [HK])
    assert pages == [Page(HK, "bd", "new"), Page(HK, "bd", "old")]
    assert notes == []


def test_a_shared_source_setting_marks_every_page():
    base = settings(a={}, b={})
    head = settings(a={}, b={})
    head[HK]["crawlers"]["bd"]["base_url"] = "https://new.example"
    pages, _ = changed_pages(base, head, [HK])
    assert [p.page for p in pages] == ["a", "b"]


def test_modules_and_scopes_map_to_pages():
    same = settings(a={}, b={})
    pages, _ = changed_pages(same, same, ["crawlers/bd/a.py"])
    assert [p.name for p in pages] == ["bd.a"]
    # A deleted module counts: the page now runs on its engine.
    pages, _ = changed_pages(same, same, ["crawlers/bd/gone.py"])
    assert pages == []  # no settings entry, so nothing to run
    pages, _ = changed_pages(same, same, ["sources/hk-bd/scope.yaml"])
    assert [p.name for p in pages] == ["bd.a", "bd.b"]


def test_engine_changes_and_disabled_pages_are_noted_not_run():
    same = settings(a={"schedule": {"enabled": False}}, b={})
    pages, notes = changed_pages(same, same, ["crawlers/common/spider.py", "sources/hk-bd/scope.yaml"])
    assert [p.name for p in pages] == ["bd.b"]
    assert any("shared engine code" in n for n in notes)
    assert any("bd.a: disabled" in n for n in notes)


def test_the_real_settings_have_no_changes_against_themselves():
    head = {rel: yaml.safe_load((ROOT / rel).read_text()) for rel in
            ("config/settings.yaml", "config/settings.sg.yaml")}
    assert changed_pages(head, head, []) == ([], [])


def test_the_label_workflow_never_runs_pull_request_code():
    text = (ROOT / ".github/workflows/pr-label.yml").read_text()
    flow = yaml.safe_load(text)
    assert list(flow[True]) == ["pull_request_target"]
    steps = flow["jobs"]["label"]["steps"]
    checkouts = [s for s in steps if str(s.get("uses", "")).startswith("actions/checkout")]
    assert len(checkouts) == 1
    assert checkouts[0]["with"]["ref"] == "${{ github.event.pull_request.base.sha }}"
    assert "pull_request.head" not in text and "head_ref" not in text


def test_the_source_workflow_is_read_only():
    flow = yaml.safe_load((ROOT / ".github/workflows/pr-sources.yml").read_text())
    assert list(flow[True]) == ["pull_request"]
    assert flow["permissions"] == {"contents": "read"}


# --- check_links -------------------------------------------------------------

@pytest.mark.parametrize(
    "url, probe, problem",
    [
        ("https://a.gov.hk/x.pdf", Probe(200, "application/pdf", ""), None),
        ("https://a.gov.hk/x.PDF", Probe(200, "application/octet-stream", ""), None),
        ("https://a.gov.hk/x.docx", Probe(200, "application/vnd.openxmlformats-officedocument.wordprocessingml.document", ""), None),
        ("https://a.gov.hk/page.html", Probe(200, "text/html; charset=utf-8", ""), None),
        ("https://a.gov.hk/x.pdf", Probe(200, "text/html", ""), ".pdf served as text/html"),
        ("https://a.gov.hk/x.pdf", Probe(404, "text/html", ""), "HTTP 404"),
        ("https://a.gov.hk/page", Probe(200, "application/pdf", ""), "page served as application/pdf"),
        ("https://a.gov.hk/x.pdf", Probe(None, "", "", error="ConnectTimeout"), "ConnectTimeout"),
    ],
)
def test_verdict(url, probe, problem):
    assert verdict(url, probe) == problem


def test_sample_spreads_across_crawlers_and_prefers_documents():
    recs = [{"source": "big", "url": f"https://a.gov.hk/{i}.pdf"} for i in range(50)]
    recs += [{"source": "small", "url": "https://a.gov.hk/page"},
             {"source": "small", "url": "https://a.gov.hk/s.pdf"}]
    picked = sample_records(recs, 4)
    assert len(picked) == 4
    assert {r["source"] for r in picked} == {"big", "small"}
    assert picked[0]["url"].endswith(".pdf") and any(r["url"].endswith("s.pdf") for r in picked)


def test_uncheckable_hosts_are_skipped_not_failed():
    host = next(iter(UNCHECKABLE_HOSTS))
    recs = [{"source": "x", "url": f"https://{host}/cap1.pdf"},
            {"source": "x", "url": "https://a.gov.hk/ok.pdf"}]
    seen = []

    def probe(url):
        seen.append(url)
        return Probe(200, "application/pdf", url)

    failures, notes = check(recs, probe, 10)
    assert failures == [] and seen == ["https://a.gov.hk/ok.pdf"]
    assert notes and host in notes[0]
