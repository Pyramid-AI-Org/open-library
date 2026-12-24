"""Replay every recorded crawler offline and check it still finds the same URLs.

Each folder under tests/fixtures/recorded/ was written by
scripts/record_fixtures.py. Adding a source with a recorded fixture adds a
test here, with no Python to write.
"""

import json
from pathlib import Path

import pytest

from crawlers.testing import load_fixture_dir, offline, run_crawler

ROOT = Path(__file__).resolve().parent.parent
FOLDERS = sorted(p.parent for p in (ROOT / "tests/fixtures/recorded").glob("*/manifest.json"))


@pytest.mark.parametrize("folder", FOLDERS, ids=lambda p: p.name)
def test_recorded_crawler_reproduces_its_records(folder):
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    expected = json.loads((folder / "expected.json").read_text(encoding="utf-8"))
    source_id, page = manifest["crawler"].split(".", 1)

    with offline(load_fixture_dir(folder)):
        records = run_crawler(ROOT / manifest["settings"], source_id, page)

    got = sorted({(r["url"], r["name"]) for r in records}, key=lambda p: (p[0], p[1] or ""))
    want = [(r["url"], r["name"]) for r in expected["records"]]
    missing = [u for u in want if u not in got]
    extra = [u for u in got if u not in want]
    assert not missing and not extra, (
        f"{manifest['crawler']}: {len(missing)} missing, {len(extra)} unexpected.\n"
        f"missing: {missing[:5]}\nunexpected: {extra[:5]}\n"
        "If the site changed on purpose, re-record with scripts/record_fixtures.py."
    )
