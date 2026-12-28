"""verify_coverage.py against a small spec and deliberately broken runs."""

from pathlib import Path

import pytest
import yaml

from scripts.verify_coverage import check_scope, expected_total, main, scope_rows

ROOT = Path(__file__).resolve().parent.parent
BASE = "https://www.example.gov.sg"

SCOPE = {
    "status": "approved",
    "source_id": "ex",
    "base_url": BASE,
    "asset_hosts": {"documents": ["www.example.gov.sg"], "external_references": ["sso.agc.gov.sg"]},
    "crawlers": [
        {"name": "codes", "expected": {"pages": 2, "documents": 8, "measured": True},
         "excludes": [{"pattern": "^/codes/enforcement/", "reason": "case records"}]},
        {"name": "circulars", "expected": {"records": 4, "measured": True}},
    ],
    "out_of_scope": [{"path": "/newsroom/", "reason": "press"}],
    "acceptance": [
        "Total records >= 12.",
        'The "Approved Document" appears by name.',
        "Spot-check 10 document URLs return HTTP 200.",
    ],
}

SETTINGS = {"crawlers": {"ex": {"pages": {"codes": {}, "circulars": {}}}}}


def rec(row, path, name=None, host=BASE):
    return {"url": host + path, "name": name or f"Document {path}", "source": f"ex.{row}",
            "source_id": "ex", "meta": {}}


def good_run():
    out = [rec("codes", f"/codes/{i}.pdf") for i in range(9)]
    out.append(rec("codes", "/codes/ad.pdf", name="Approved Document 2026"))
    out += [rec("circulars", f"/circulars/{i}.pdf") for i in range(4)]
    return out


def check(records, scope=SCOPE, settings=SETTINGS):
    return check_scope(Path("sources/sg-ex/scope.yaml"), scope, records, settings)


def test_a_good_run_passes():
    res = check(good_run())
    assert res.errors == [] and res.warnings == []
    assert res.manual == ["Spot-check 10 document URLs return HTTP 200."]


@pytest.mark.parametrize(
    "breakage, expected",
    [
        (lambda r: [x for x in r if x["source"] != "ex.circulars"], "circulars: collected nothing"),
        (lambda r: r[:3] + r[-5:], "codes: 4 records, expected about 10"),
        (lambda r: r + [rec("codes", "/codes/enforcement/x.pdf")], "match exclude"),
        (lambda r: r + [rec("codes", "/Newsroom/2026.pdf")], "out_of_scope /newsroom/"),
        (lambda r: r + [rec("codes", "/x.pdf", host="https://www.facebook.com")], "hosts the spec does not list"),
        (lambda r: [x for x in r if "Approved" not in x["name"]], "not found by name: 'Approved Document'"),
        (lambda r: r[:9], "acceptance needs >= 12"),
    ],
)
def test_planted_defects_fail(breakage, expected):
    res = check(breakage(good_run()))
    assert any(expected in e for e in res.errors), res.errors


@pytest.mark.parametrize(
    "breakage, expected",
    [
        (lambda r: r + [rec("codes", "/codes/dl.pdf", name="Download")], "unsearchable names"),
        (lambda r: r + [rec("circulars", "/codes/0.pdf")], "more than one row"),
    ],
)
def test_softer_problems_warn(breakage, expected):
    res = check(breakage(good_run()))
    assert res.errors == []
    assert any(expected in w for w in res.warnings), res.warnings


def test_somewhat_low_count_warns():
    scope = {**SCOPE, "acceptance": []}
    res = check(good_run()[3:], scope=scope)  # codes: 7 of about 10
    assert res.errors == []
    assert any("codes: 7 records, expected about 10" in w for w in res.warnings)


def test_unapproved_spec_warns():
    res = check(good_run(), scope={**SCOPE, "status": "review"})
    assert any("not 'approved'" in w for w in res.warnings)


def test_www_and_bare_host_are_the_same_site():
    res = check(good_run() + [rec("codes", "/codes/z.pdf", host="https://example.gov.sg")])
    assert res.errors == []


def test_unmeasured_expectation_only_warns():
    scope = {**SCOPE, "crawlers": [
        {"name": "codes", "expected": {"documents": 100, "measured": False}},
        SCOPE["crawlers"][1],
    ]}
    res = check(good_run(), scope=scope)
    assert res.errors == []
    assert any("estimate" in w for w in res.warnings)


def test_disabled_rows_and_sources_are_skipped():
    off = {"crawlers": {"ex": {"pages": {"codes": {}, "circulars": {"schedule": {"enabled": False}}}}}}
    res = check([r for r in good_run() if r["source"] == "ex.codes"], settings=off)
    assert not any("circulars" in e for e in res.errors)
    assert any("circulars: disabled" in n for n in res.notes)

    res = check([], settings={"crawlers": {"ex": {"schedule": {"enabled": False}}}})
    assert res.errors == [] and "disabled" in res.notes[0]


def test_dict_layout_with_min_records_and_acceptance_urls():
    scope = {
        "status": "approved", "source_id": "ex", "parent_url": BASE + "/res/",
        "acceptance_urls": [BASE + "/codes/ad.pdf", BASE + "/missing.pdf"],
        "crawlers": {
            "codes": {"min_records": 20, "document_hosts": ["www.example.gov.sg"],
                      "exclude_path_patterns": ["^/codes/0"]},
            "circulars": {},
        },
    }
    res = check(good_run(), scope=scope)
    joined = " | ".join(res.errors)
    assert "below min_records 20" in joined
    assert "match exclude '^/codes/0'" in joined
    assert "1 acceptance URL(s) missing" in joined and "missing.pdf" in joined


def test_expected_total():
    assert expected_total({"records": 7, "documents": 99}) == 7
    assert expected_total({"pages": 2, "documents": 3, "external_references": 1, "items": 50}) == 6
    assert expected_total({}) == 0


@pytest.mark.parametrize("path", sorted((ROOT / "sources").glob("*/scope.yaml")), ids=lambda p: p.parent.name)
def test_every_real_scope_can_be_checked(path):
    scope = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert scope_rows(scope), "no crawler rows"
    check_scope(path, scope, [], {"crawlers": {scope["source_id"]: {"pages": {}}}})


def test_cli(tmp_path):
    import json

    urls = tmp_path / "urls.jsonl"
    urls.write_text("".join(json.dumps(r) + "\n" for r in good_run()), encoding="utf-8")
    scope = tmp_path / "scope.yaml"
    scope.write_text(yaml.safe_dump(SCOPE), encoding="utf-8")
    settings = tmp_path / "settings.yaml"
    settings.write_text(yaml.safe_dump(SETTINGS), encoding="utf-8")
    assert main([str(urls), str(scope), "--settings", str(settings)]) == 0

    urls.write_text("".join(json.dumps(r) + "\n" for r in good_run()[:5]), encoding="utf-8")
    assert main([str(urls), str(scope), "--settings", str(settings)]) == 1
    assert main([str(tmp_path / "nope.jsonl"), str(scope), "--settings", str(settings)]) == 1
