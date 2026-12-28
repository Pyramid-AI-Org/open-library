"""The PR hygiene check: blocklisted terms, credentials and config shape.

Terms and keys are made up and assembled at runtime, so this file never
contains anything the check itself would flag.
"""

from __future__ import annotations

import subprocess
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
        "branch zzq-1234-add-new-source",  # ID inside a longer name
        "ZZQ_1234 and more",  # underscore
        "see ZZQ 1234",  # space
        "see zzq1234",  # no separator
        "see zzq-1234/1235",  # slash
        "the zorblax-quux-corp-team",  # phrase inside a hyphenated run
        "via quux-corp",  # phrase written with a hyphen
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
        "zzqx-1234 and xzzq 1234 are other families",
        "zzq is fine without a number; so is zzq-abc",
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
        "crawlers:\n  abc:\n    label: ABC\n    pages: {x: {engine: spider}}\n"
    )
    (tmp_path / "config" / "settings.sg.yaml").write_text(
        "crawlers:\n  def:\n    label: DEF\n    pages: {x: {engine: spider}}\n"
    )
    scope = (
        "spec_version: 1\nsource_id: {sid}\njurisdiction: HK\n"
        "label: X\nstatus: review\ncrawlers: [{{name: x}}]\n"
    )
    (tmp_path / "sources" / "hk-abc").mkdir(parents=True)
    (tmp_path / "sources" / "hk-abc" / "scope.yaml").write_text(scope.format(sid="abc"))
    assert hygiene.check_config(tmp_path) == []

    (tmp_path / "sources" / "hk-abc" / "scope.yaml").write_text(scope.format(sid="nope"))
    assert hygiene.check_config(tmp_path) == [
        "sources/hk-abc/scope.yaml: source_id 'nope' is not in config/settings.yaml"
    ]


@pytest.mark.parametrize(
    "body, error",
    [
        ("status: draft\ncrawlers: [{name: x}]", "status must be one of review, approved, blocked"),
        ("status: review\ncrawlers: []", "'crawlers' needs rows, each with a name"),
        ("status: review\ncrawlers: [{intent: x}]", "'crawlers' needs rows, each with a name"),
        ("status: review\ncrawlers: [{name: x}, {name: y}]",
         "crawler row 'y' has no page in config/settings.yaml under abc"),
        ("status: approved\ncrawlers: {x: {}, y: {}}",
         "crawler row 'y' has no page in config/settings.yaml under abc"),
    ],
)
def test_scope_rows_and_status_are_checked(tmp_path, body, error):
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "settings.yaml").write_text(
        "crawlers:\n  abc:\n    label: ABC\n    pages: {x: {engine: spider}}\n"
    )
    (tmp_path / "sources" / "hk-abc").mkdir(parents=True)
    (tmp_path / "sources" / "hk-abc" / "scope.yaml").write_text(
        "spec_version: 1\nsource_id: abc\njurisdiction: HK\nlabel: X\n" + body + "\n"
    )
    assert hygiene.check_config(tmp_path) == [f"sources/hk-abc/scope.yaml: {error}"]


def test_a_blocked_scope_may_name_rows_that_are_not_configured(tmp_path):
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "settings.yaml").write_text(
        "crawlers:\n  abc:\n    label: ABC\n    pages: {x: {engine: spider}}\n"
    )
    (tmp_path / "sources" / "hk-abc").mkdir(parents=True)
    (tmp_path / "sources" / "hk-abc" / "scope.yaml").write_text(
        "spec_version: 1\nsource_id: abc\njurisdiction: HK\nlabel: X\n"
        "status: blocked\ncrawlers: [{name: later}]\n"
    )
    assert hygiene.check_config(tmp_path) == []


def test_a_source_without_pages_is_rejected(tmp_path):
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "settings.yaml").write_text("crawlers:\n  abc:\n    label: ABC\n")
    assert hygiene.check_config(tmp_path) == [
        "config/settings.yaml: crawlers.abc needs a non-empty 'pages' mapping"
    ]


def test_pr_title_description_and_branch_are_checked():
    env = {
        "PR_TITLE": "Add zorblax source",
        "PR_BODY": "Clean text\nrefs ZZQ-77",
        "PR_HEAD_REF": "zzq-77-new-source",
    }
    assert hygiene.check_pr(env, BLOCKED) == [
        "PR title, line 1: blocklisted term",
        "PR description, line 2: blocklisted term",
        "branch name, line 1: blocklisted term",
    ]
    assert hygiene.check_pr({"PR_TITLE": "Add a new source"}, BLOCKED) == []


def test_commit_messages_in_the_pr_range_are_checked(tmp_path):
    def git(*args):
        return subprocess.run(
            ["git", *args], cwd=tmp_path, check=True, capture_output=True, text=True
        ).stdout.strip()

    git("init", "-q")
    git("config", "user.email", "t@example.com")
    git("config", "user.name", "t")
    git("commit", "-q", "--allow-empty", "-m", "zzq-1 before the PR, not checked")
    base = git("rev-parse", "HEAD")
    git("commit", "-q", "--allow-empty", "-m", "Clean subject\n\nBody mentions Quux Corp")
    git("commit", "-q", "--allow-empty", "-m", "Another clean commit")
    head = git("rev-parse", "HEAD")

    errors = hygiene.check_pr({"PR_BASE_SHA": base, "PR_HEAD_SHA": head}, BLOCKED, tmp_path)
    assert len(errors) == 1
    assert errors[0].startswith("commit ") and errors[0].endswith(
        " message, line 3: blocklisted term"
    )


def _settings(tmp_path, pages_yaml):
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "settings.yaml").write_text(
        "crawlers:\n  abc:\n    label: ABC\n    pages:\n" + pages_yaml
    )


def test_a_page_needs_an_engine_or_a_module(tmp_path):
    _settings(tmp_path, "      plain: {start_urls: [x]}\n      listed: {engine: document_list}\n")
    assert hygiene.check_config(tmp_path) == [
        "config/settings.yaml: crawlers.abc.pages.plain needs an 'engine' or crawlers/abc/plain.py"
    ]


def test_an_unknown_engine_is_rejected(tmp_path):
    _settings(tmp_path, "      listed: {engine: spidr}\n")
    (error,) = hygiene.check_config(tmp_path)
    assert "unknown engine 'spidr'" in error


def test_an_engine_label_must_match_the_module(tmp_path):
    _settings(tmp_path, "      walk: {engine: sitemap}\n")
    (tmp_path / "crawlers" / "abc").mkdir(parents=True)
    (tmp_path / "crawlers" / "abc" / "walk.py").write_text(
        "from crawlers.common.spider import SectionSpiderCrawler\n\n\n"
        "class Crawler(SectionSpiderCrawler):\n    name = 'walk'\n"
    )
    (error,) = hygiene.check_config(tmp_path)
    assert "does not match crawlers/abc/walk.py, which extends SectionSpiderCrawler" in error
