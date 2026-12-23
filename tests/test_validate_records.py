import json

import pytest

from scripts.validate_records import main, validate

SETTINGS = {
    "crawlers": {
        "bd": {"pages": {"codes": {"page_url": "https://www.bd.gov.hk/en/codes.html"}}},
        "hkie": {"pages": {"apsec": {"page_url": "https://www.hkie-st.org/library/"}}},
        "wshc": {"document_hosts": ["www.tal.sg"], "pages": {"x": {"engine": "spider"}}},
    }
}


def record(**overrides):
    rec = {
        "url": "https://www.bd.gov.hk/doc/a.pdf",
        "name": "A",
        "discovered_at_utc": "2026-12-23T01:02:03.456789+00:00",
        "publish_date": "2026-12-01",
        "source": "bd.codes",
        "source_id": "bd",
        "meta": {"discovered_from": "https://www.bd.gov.hk/en/codes.html"},
    }
    rec.update(overrides)
    return rec


def run(tmp_path, *records, raw_lines=()):
    path = tmp_path / "urls.jsonl"
    lines = [json.dumps(r) for r in records] + list(raw_lines)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    n, counts, printed = validate(path, SETTINGS)
    errors = sum(c for (level, _), c in counts.items() if level == "error")
    warnings = sum(c for (level, _), c in counts.items() if level == "warning")
    return errors, warnings, "\n".join(printed)


def test_good_record_passes(tmp_path):
    assert run(tmp_path, record())[:2] == (0, 0)


@pytest.mark.parametrize(
    "rec",
    [
        record(name=None),
        record(publish_date=None),
        record(discovered_at_utc="2026-12-23"),
        record(url="https://www.hkie-st.org/x.pdf", source="hkie.apsec", source_id="hkie"),
        record(url="https://www.tal.sg/x.pdf", source="wshc.x", source_id="wshc"),
        record(url="https://sub.bd.gov.hk/x.pdf"),
        # A statutory body's paper that an agency page links to.
        record(url="https://www.cic.hk/files/x.pdf"),
    ],
)
def test_shapes_seen_in_live_data_pass(tmp_path, rec):
    errors, _, out = run(tmp_path, rec)
    assert errors == 0, out


@pytest.mark.parametrize(
    "rec, expected",
    [
        ({k: v for k, v in record().items() if k != "meta"}, "missing field"),
        (record(ticket="X-1"), "unexpected field"),
        (record(url=42), "url has the wrong type"),
        (record(meta=[]), "meta has the wrong type"),
        (record(source=" "), "source is empty"),
        (record(publish_date="01/12/2026"), "publish_date is not"),
        (record(publish_date="2026-02-30"), "publish_date is not"),
        (record(discovered_at_utc="yesterday"), "discovered_at_utc is not"),
        (record(url="ftp://www.bd.gov.hk/a.pdf"), "not an http(s) link"),
        (record(url="/doc/a.pdf"), "not an http(s) link"),
        (record(url=" https://www.bd.gov.hk/a.pdf"), "whitespace"),
        (record(source_id="nope"), "not in the settings"),
        (record(url="https://example.com/a.pdf", meta={}), "not linked from an official page"),
        (
            record(url="https://example.com/a.pdf", meta={"discovered_from": "https://example.org/"}),
            "not linked from an official page",
        ),
        # Lookalike: ends in gov.hk text but is not under .gov.hk.
        (record(url="https://evilgov.hk/a.pdf", meta={}), "not linked from an official page"),
    ],
)
def test_bad_records_fail(tmp_path, rec, expected):
    errors, _, out = run(tmp_path, rec)
    assert errors >= 1
    assert expected in out


def test_duplicate_source_url_fails(tmp_path):
    errors, _, out = run(tmp_path, record(), record())
    assert errors == 1 and "duplicate" in out


def test_same_url_under_two_sources_is_fine(tmp_path):
    errors, _, _ = run(tmp_path, record(), record(source="bd.other"))
    assert errors == 0


def test_broken_json_line_fails(tmp_path):
    errors, _, out = run(tmp_path, record(), raw_lines=['{"url": '])
    assert errors == 1 and "not valid JSON" in out


def test_space_in_url_is_only_a_warning(tmp_path):
    errors, warnings, _ = run(tmp_path, record(url="https://www.bd.gov.hk/a b.pdf"))
    assert (errors, warnings) == (0, 1)


def test_cli_exit_codes(tmp_path):
    settings = tmp_path / "settings.yaml"
    settings.write_text(json.dumps(SETTINGS), encoding="utf-8")
    good = tmp_path / "good.jsonl"
    good.write_text(json.dumps(record()) + "\n", encoding="utf-8")
    bad = tmp_path / "bad.jsonl"
    bad.write_text(json.dumps(record(publish_date="soon")) + "\n", encoding="utf-8")
    empty = tmp_path / "empty.jsonl"
    empty.write_text("", encoding="utf-8")
    assert main([str(good), "--settings", str(settings)]) == 0
    assert main([str(bad), "--settings", str(settings)]) == 1
    assert main([str(empty), "--settings", str(settings)]) == 1
    assert main([str(tmp_path / "missing.jsonl"), "--settings", str(settings)]) == 1
