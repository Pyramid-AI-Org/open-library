"""The PR hygiene check: blocklisted terms, credentials and config shape.

Terms and keys are made up and assembled at runtime, so this file never
contains anything the check itself would flag.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

import check_hygiene as hygiene  # noqa: E402

BLOCKED = {hygiene.term_hash(t) for t in ("zorblax", "quux corp", "zzq-#")}


def problems(text: str) -> list[str]:
    return [reason for _line, reason in hygiene.scan_text(text, BLOCKED)]


@pytest.mark.parametrize(
    "text",
    [
        "Prepared for Zorblax.",  # single word, any case
        "see zorblax-notes.md",  # part of a hyphenated name
        "Requested by Quux  Corp last week",  # two-word phrase
        "# ZZQ-1234: add the new source",  # ID family
    ],
)
def test_blocklisted_terms_are_found(text):
    assert problems(text) == ["blocklisted term"]


@pytest.mark.parametrize(
    "text",
    [
        "Zorblaxian is a different word",
        "quux and corp are fine apart",
        "ZZQ-ABC is not an ID; ABC-1234 is another family",
        "Cap 123I Buildings (Ventilating Systems) Regulations",
    ],
)
def test_similar_text_is_not_flagged(text):
    assert problems(text) == []


@pytest.mark.parametrize(
    "secret, kind",
    [
        ("AKIA" + "Q" * 16, "AWS access key"),
        ("ghp_" + "a1" * 18, "GitHub token"),
        ("xoxb-" + "1234567890-abcdef", "Slack token"),
        ("-" * 5 + "BEGIN RSA PRIVATE KEY" + "-" * 5, "private key"),
        ('api_key = "' + "Zx9" * 8 + '"', "hard-coded credential"),
    ],
)
def test_credentials_are_found(secret, kind):
    assert problems(f"value: {secret}") == [f"possible {kind}"]


def test_ordinary_config_values_are_not_credentials():
    assert problems('token_budget: 500\npassword_reset_url: "https://www.gov.hk/reset"') == []


def test_the_repository_passes():
    files = hygiene.tracked_files()
    assert hygiene.check_content(hygiene.ROOT, files, hygiene.load_blocklist()) == []
    assert hygiene.check_config() == []


def test_a_scope_file_must_match_a_configured_source(tmp_path):
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "settings.yaml").write_text(
        "crawlers:\n  abc:\n    label: ABC\n    pages: {x: {}}\n"
    )
    (tmp_path / "config" / "settings.sg.yaml").write_text(
        "crawlers:\n  def:\n    label: DEF\n    pages: {x: {}}\n"
    )
    scope = (
        "spec_version: 1\nsource_id: {sid}\njurisdiction: HK\n"
        "label: X\nstatus: review\ncrawlers: []\n"
    )
    (tmp_path / "sources" / "hk-abc").mkdir(parents=True)
    (tmp_path / "sources" / "hk-abc" / "scope.yaml").write_text(scope.format(sid="abc"))
    assert hygiene.check_config(tmp_path) == []

    (tmp_path / "sources" / "hk-abc" / "scope.yaml").write_text(scope.format(sid="nope"))
    assert hygiene.check_config(tmp_path) == [
        "sources/hk-abc/scope.yaml: source_id 'nope' is not in config/settings.yaml"
    ]


def test_a_source_without_pages_is_rejected(tmp_path):
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "settings.yaml").write_text("crawlers:\n  abc:\n    label: ABC\n")
    assert hygiene.check_config(tmp_path) == [
        "config/settings.yaml: crawlers.abc needs a non-empty 'pages' mapping"
    ]
