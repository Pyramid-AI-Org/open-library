"""Find the sources a pull request changes and check them against the live sites.

    python scripts/pr_sources.py --base origin/main            # list what changed
    python scripts/pr_sources.py --base origin/main --run      # and check it live

A page counts as changed when its settings block is new or different, when
its source's shared settings changed, when its crawler module changed, or when
its source's scope.yaml changed. Changes to the shared engines are not run
here - they affect every source, and the offline tests cover them.

With --run, each changed page (up to --max-pages) is crawled live into a
scratch folder and then:

  1. validate_records.py  every record has the right shape and an official host
  2. check_links.py       a sample of the URLs open, as the type they claim
  3. verify_coverage.py   when every row of a source with a scope.yaml ran,
                          the result matches the scope

A summary goes to stdout and, in GitHub Actions, to the job summary.
Exits 1 when any check fails.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parent.parent
SETTINGS_FILES = ("config/settings.yaml", "config/settings.sg.yaml")
SCOPE_RE = re.compile(r"^sources/(?P<jur>[a-z]+)-(?P<sid>[a-z0-9_]+)/scope\.yaml$")
MODULE_RE = re.compile(r"^crawlers/(?P<sid>[a-z0-9_]+)/(?P<page>[a-z0-9_]+)\.py$")


@dataclass(frozen=True, order=True)
class Page:
    settings: str
    source_id: str
    page: str

    @property
    def name(self) -> str:
        return f"{self.source_id}.{self.page}"


DECLARATIVE = "low-risk/declarative"
CODE = "crawler-code"


def classify(files: list[str]) -> str | None:
    """The label for a PR that touches these files.

    Any Python, workflow or dependency change is code and needs a careful
    review. A PR that only touches settings, scope specs, recorded fixtures
    and docs is declarative. Docs alone get no label.
    """
    if any(f.endswith(".py") or f.startswith(".github/") or f == "crawlers/requirements.txt"
           for f in files):
        return CODE
    if any(f.startswith(("config/", "sources/", "tests/fixtures/")) for f in files):
        return DECLARATIVE
    return None


def git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=ROOT, check=True, capture_output=True,
                          text=True).stdout


def changed_files(base: str) -> list[str]:
    return [f for f in git("diff", "--name-only", f"{base}...HEAD").splitlines() if f]


def load_yaml_at(base: str, path: str) -> dict[str, Any]:
    try:
        return yaml.safe_load(git("show", f"{base}:{path}")) or {}
    except subprocess.CalledProcessError:
        return {}  # file is new in this PR


def _enabled(source: dict[str, Any], page: dict[str, Any] | None) -> bool:
    if (source.get("schedule") or {}).get("enabled") is False:
        return False
    return not (isinstance(page, dict) and (page.get("schedule") or {}).get("enabled") is False)


def changed_pages(base_settings: dict[str, dict[str, Any]], head_settings: dict[str, dict[str, Any]],
                  files: list[str]) -> tuple[list[Page], list[str]]:
    """Pages to check, and notes about what was left out and why."""
    pages: set[Page] = set()
    notes: list[str] = []
    where: dict[str, str] = {}  # source_id -> settings file

    for rel, head in head_settings.items():
        old_sources = (base_settings.get(rel) or {}).get("crawlers") or {}
        for sid, source in (head.get("crawlers") or {}).items():
            if not isinstance(source, dict):
                continue
            where[sid] = rel
            old = old_sources.get(sid) if isinstance(old_sources.get(sid), dict) else {}
            shared_now = {k: v for k, v in source.items() if k != "pages"}
            shared_old = {k: v for k, v in old.items() if k != "pages"}
            old_pages = old.get("pages") or {}
            for page, cfg in (source.get("pages") or {}).items():
                if shared_now != shared_old or old_pages.get(page) != cfg:
                    pages.add(Page(rel, sid, page))

    for f in files:
        # Before MODULE_RE: crawlers/common/spider.py would otherwise read as
        # source "common", page "spider".
        if f.startswith(("crawlers/common/", "crawlers/engines.py", "crawlers/base.py")):
            note = "shared engine code changed: not run live here (it affects every source)"
            if note not in notes:
                notes.append(note)
        elif m := MODULE_RE.match(f):
            # A deleted module counts too: the page now runs on its engine.
            if m["sid"] in where:
                pages.add(Page(where[m["sid"]], m["sid"], m["page"]))
        elif m := SCOPE_RE.match(f):
            sid = m["sid"]
            if sid in where:
                for page in (head_settings[where[sid]]["crawlers"][sid].get("pages") or {}):
                    pages.add(Page(where[sid], sid, page))

    kept = []
    for p in sorted(pages):
        source = head_settings[p.settings]["crawlers"][p.source_id]
        page_cfg = (source.get("pages") or {}).get(p.page)
        if page_cfg is None:
            continue  # module without a settings entry; the hygiene check reports it
        if not _enabled(source, page_cfg):
            notes.append(f"{p.name}: disabled in settings, not run")
            continue
        kept.append(p)
    return kept, notes


def _run(cmd: list[str], workdir: Path | None = None) -> tuple[int, str]:
    proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    log = (proc.stdout + proc.stderr).strip()
    if workdir is not None:
        log = log.replace(str(workdir) + os.sep, "")
    return proc.returncode, log


def run_checks(pages: list[Page], head_settings: dict[str, dict[str, Any]], workdir: Path,
               sample: int) -> tuple[bool, list[str]]:
    py = sys.executable
    lines: list[str] = []
    ok = True
    outputs: dict[str, list[Path]] = {}

    for p in pages:
        out = workdir / p.name
        code, log = _run([py, "main.py", "--crawler", p.name, "--settings", p.settings,
                          "--out", str(out)])
        urls = out / "latest" / "urls.jsonl"
        crawl_failed = code != 0 or "ERROR" in log or "COLLAPSED" in log
        rows = sum(1 for _ in urls.open()) if urls.exists() else 0
        if crawl_failed or rows == 0:
            ok = False
            last = log.splitlines()[-3:] if log else []
            lines.append(f"### ❌ {p.name}: crawl failed or found nothing\n```\n" + "\n".join(last) + "\n```")
            continue
        outputs.setdefault(p.source_id, []).append(urls)
        results = []
        for label, cmd in (
            ("records", [py, "scripts/validate_records.py", str(urls), "--settings", p.settings]),
            ("links", [py, "scripts/check_links.py", str(urls), "--sample", str(sample)]),
        ):
            code, log = _run(cmd, workdir)
            results.append((label, code, log))
        passed = all(code == 0 for _, code, _ in results)
        ok = ok and passed
        lines.append(f"### {'✅' if passed else '❌'} {p.name}: {rows} records")
        for label, code, log in results:
            summary = log.splitlines()[-1] if log else ""
            lines.append(f"- {label}: {summary}")
            if code != 0:
                lines.append("```\n" + "\n".join(log.splitlines()[-12:]) + "\n```")

    # Coverage needs every enabled row of the source, or it reports the
    # missing ones as empty.
    for sid, files in outputs.items():
        rel = next(p.settings for p in pages if p.source_id == sid)
        scope = next(iter(sorted((ROOT / "sources").glob(f"*-{sid}/scope.yaml"))), None)
        if scope is None:
            continue
        source = head_settings[rel]["crawlers"][sid]
        enabled = {name for name, cfg in (source.get("pages") or {}).items() if _enabled(source, cfg)}
        ran = {p.page for p in pages if p.source_id == sid}
        if not enabled <= ran:
            lines.append(f"- {sid}: coverage not checked (only {len(ran)} of {len(enabled)} rows ran)")
            continue
        combined = workdir / f"{sid}.combined.jsonl"
        combined.write_text("".join(f.read_text(encoding="utf-8") for f in files), encoding="utf-8")
        code, log = _run([py, "scripts/verify_coverage.py", str(combined), str(scope.relative_to(ROOT)),
                          "--settings", rel], workdir)
        ok = ok and code == 0
        lines.append(f"### {'✅' if code == 0 else '❌'} {sid}: coverage against {scope.relative_to(ROOT)}")
        lines.append("```\n" + log + "\n```")
    return ok, lines


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Check the sources a pull request changes.")
    ap.add_argument("--base", help="git ref the PR is merging into")
    ap.add_argument("--label", action="store_true",
                    help="read changed file names on stdin and print the PR label")
    ap.add_argument("--run", action="store_true", help="crawl and check the changed pages live")
    ap.add_argument("--max-pages", type=int, default=6, help="most pages to crawl (default 6)")
    ap.add_argument("--sample", type=int, default=5, help="URLs per page to open (default 5)")
    args = ap.parse_args(argv)

    if args.label:
        print(classify([line.strip() for line in sys.stdin if line.strip()]) or "")
        return 0
    if not args.base:
        ap.error("--base is required unless --label is given")
    files = changed_files(args.base)
    head = {rel: yaml.safe_load((ROOT / rel).read_text(encoding="utf-8")) or {}
            for rel in SETTINGS_FILES if (ROOT / rel).exists()}
    base = {rel: load_yaml_at(args.base, rel) for rel in SETTINGS_FILES}
    pages, notes = changed_pages(base, head, files)

    report = ["## Changed sources", ""]
    if not pages:
        report.append("No crawler pages changed; nothing to check live.")
    else:
        report.append("Pages: " + ", ".join(f"`{p.name}`" for p in pages))
    if len(pages) > args.max_pages:
        notes.append(f"{len(pages)} pages changed; checking the first {args.max_pages} only")
        pages = pages[: args.max_pages]
    report += [f"- note: {n}" for n in notes]

    ok = True
    if args.run and pages:
        with tempfile.TemporaryDirectory() as tmp:
            ok, lines = run_checks(pages, head, Path(tmp), args.sample)
        report += [""] + lines

    text = "\n".join(report)
    print(text)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write(text + "\n")
    if not args.run:
        print(json.dumps([p.name for p in pages]))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
