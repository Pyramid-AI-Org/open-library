"""Compare a crawl's output with the scope.yaml it was built from.

    python scripts/verify_coverage.py data/latest/urls.jsonl
    python scripts/verify_coverage.py data/sg/latest/urls.jsonl --settings config/settings.sg.yaml
    python scripts/verify_coverage.py out/latest/urls.jsonl sources/sg-bca/scope.yaml

This is Phase 4 of onboarding-pattern.md. With no scope files named it checks
every sources/*/scope.yaml whose source is in the settings file. For each one
it asks whether the run and the spec agree:

  errors (exit 1)
    * a crawler row collected nothing
    * a row is far below its measured `expected` count, or below `min_records`
    * a record matches a row's `excludes` or sits under an `out_of_scope` path
    * a record is on a host the spec does not list (when the spec lists hosts)
    * a named acceptance document or URL is missing, or the total is below the
      spec's "Total records >= N"
  warnings
    * a row is somewhat below its expected count
    * the spec is not approved yet
    * records with names nobody could search for ("Download", "here")
    * the same URL collected by two rows of one source

Rows whose source or page is disabled in the settings are skipped and said so.
Acceptance lines the script cannot check mechanically are listed as manual.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from crawlers.common.isomer import is_weak_label  # noqa: E402
from utils.settings import load_settings  # noqa: E402

# A measured row returning less than this share of its expected count fails;
# less than WARN_RATIO warns. Sites retire material, so this is deliberately
# loose: it catches a collapse, not ordinary churn.
FAIL_RATIO = 0.5
WARN_RATIO = 0.8

SHOW = 5  # examples printed per problem


@dataclass
class Result:
    source_id: str
    scope_path: str
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    manual: list[str] = field(default_factory=list)


def _bare(host: str) -> str:
    """www.mom.gov.sg and mom.gov.sg are the same site."""
    host = host.lower()
    return host[4:] if host.startswith("www.") else host


def _host(url: str | None) -> str:
    return _bare(urlsplit(url).hostname or "") if isinstance(url, str) else ""


def _path(url: str | None) -> str:
    return urlsplit(url).path if isinstance(url, str) else ""


def _examples(urls: list[str]) -> str:
    shown = ", ".join(urls[:SHOW])
    return shown + (f" (+{len(urls) - SHOW} more)" if len(urls) > SHOW else "")


def scope_rows(scope: dict[str, Any]) -> list[dict[str, Any]]:
    """Crawler rows as a list, whichever of the two layouts the spec uses."""
    rows = scope.get("crawlers") or []
    if isinstance(rows, dict):
        return [{"name": name, **(cfg or {})} for name, cfg in rows.items()]
    return [r for r in rows if isinstance(r, dict) and r.get("name")]


def expected_total(expected: dict[str, Any]) -> int:
    if isinstance(expected.get("records"), int):
        return expected["records"]
    return sum(
        v for k in ("pages", "documents", "external_references")
        if isinstance(v := expected.get(k), int)
    )


def allowed_hosts(scope: dict[str, Any]) -> set[str] | None:
    """Hosts the spec permits, or None when the spec does not list any."""
    hosts: set[str] = set()
    listed = False
    asset = scope.get("asset_hosts")
    if isinstance(asset, dict):
        for key in ("documents", "external_references"):
            values = asset.get(key) or []
            listed = listed or bool(values)
            hosts.update(_bare(str(h)) for h in values)
    for key in ("base_url", "parent_url"):
        if scope.get(key):
            hosts.add(_host(scope[key]))
    for row in scope_rows(scope):
        for key in ("allowed_hosts", "document_hosts"):
            values = row.get(key) or []
            listed = listed or bool(values)
            hosts.update(_bare(str(h)) for h in values)
        for key in ("start_urls", "listing_urls"):
            hosts.update(_host(u) for u in row.get(key) or [] if isinstance(u, str))
    hosts.discard("")
    return hosts if listed else None


def is_disabled(settings: dict[str, Any], source_id: str, row: str | None = None) -> bool:
    source = (settings.get("crawlers") or {}).get(source_id)
    if not isinstance(source, dict):
        return True
    if (source.get("schedule") or {}).get("enabled") is False:
        return True
    if row is not None:
        page = (source.get("pages") or {}).get(row)
        if not isinstance(page, dict) or (page.get("schedule") or {}).get("enabled") is False:
            return True
    return False


_TOTAL_RE = re.compile(r"total records\s*>=\s*([\d,]+)", re.IGNORECASE)
_QUOTED_RE = re.compile(r'"([^"]{4,})"')


def check_scope(scope_path: Path, scope: dict[str, Any], records: list[dict[str, Any]],
                settings: dict[str, Any]) -> Result:
    sid = str(scope.get("source_id") or "")
    res = Result(source_id=sid, scope_path=str(scope_path))

    status = scope.get("status")
    if status == "blocked":
        res.notes.append("spec status is 'blocked'; nothing to verify")
        return res
    if is_disabled(settings, sid):
        res.notes.append("source is disabled or absent in the settings; skipped")
        return res
    if status != "approved":
        res.warnings.append(f"spec status is {status!r}, not 'approved'")

    mine = [r for r in records if r.get("source_id") == sid]
    by_row: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in mine:
        src = str(r.get("source") or "")
        by_row[src.split(".", 1)[1] if src.startswith(sid + ".") else src].append(r)

    # Rows: present, and roughly the size the survey measured.
    for row in scope_rows(scope):
        name = row["name"]
        if is_disabled(settings, sid, name):
            res.notes.append(f"{name}: disabled or missing in the settings; skipped")
            continue
        got = len(by_row.get(name, []))
        expected = row.get("expected") if isinstance(row.get("expected"), dict) else {}
        want = expected_total(expected)
        measured = expected.get("measured") is True
        if got == 0:
            res.errors.append(f"{name}: collected nothing")
            continue
        if isinstance(row.get("min_records"), int) and got < row["min_records"]:
            res.errors.append(f"{name}: {got} records, below min_records {row['min_records']}")
        if want:
            ratio = got / want
            msg = f"{name}: {got} records, expected about {want}"
            if ratio < FAIL_RATIO and measured:
                res.errors.append(msg)
            elif ratio < WARN_RATIO:
                res.warnings.append(msg + ("" if measured else " (estimate, not measured)"))

        # Row-level exclusions.
        patterns = [e.get("pattern") if isinstance(e, dict) else e
                    for e in (row.get("excludes") or [])]
        patterns += list(row.get("exclude_path_patterns") or [])
        for pattern in filter(None, patterns):
            rx = re.compile(pattern)
            hits = [r["url"] for r in by_row.get(name, []) if rx.search(_path(r["url"]))]
            if hits:
                res.errors.append(f"{name}: {len(hits)} record(s) match exclude {pattern!r}: "
                                  + _examples(hits))

    # Out-of-scope sections, on the agency's own host.
    base_host = _host(scope.get("base_url") or scope.get("parent_url"))
    for entry in scope.get("out_of_scope") or []:
        if not isinstance(entry, dict) or not entry.get("path"):
            continue
        prefix = str(entry["path"]).lower()
        hits = [r["url"] for r in mine
                if _host(r["url"]) == base_host and _path(r["url"]).lower().startswith(prefix)]
        if hits:
            res.errors.append(f"{len(hits)} record(s) under out_of_scope {entry['path']}: "
                              + _examples(hits))

    # Hosts.
    hosts = allowed_hosts(scope)
    if hosts is None:
        res.notes.append("spec lists no hosts; host check skipped")
    else:
        stray = [r["url"] for r in mine if _host(r["url"]) not in hosts]
        if stray:
            res.errors.append(f"{len(stray)} record(s) on hosts the spec does not list: "
                              + _examples(sorted(stray)))

    # Names someone could search for.
    weak = [f"{r.get('name')!r} {r['url']}" for r in mine
            if r.get("name") is not None and is_weak_label(str(r["name"]))]
    if weak:
        res.warnings.append(f"{len(weak)} record(s) with unsearchable names: " + _examples(weak))

    # The same URL from two rows usually means two rows overlap.
    seen = Counter(r["url"] for r in mine)
    twice = sorted(u for u, n in seen.items() if n > 1)
    if twice:
        res.warnings.append(f"{len(twice)} URL(s) collected by more than one row: "
                            + _examples(twice))

    # Acceptance.
    urls = {r["url"] for r in mine}
    missing_urls = [u for u in scope.get("acceptance_urls") or [] if u not in urls]
    if missing_urls:
        res.errors.append(f"{len(missing_urls)} acceptance URL(s) missing: "
                          + _examples(missing_urls))
    names = [str(r.get("name") or "").lower() for r in mine]
    for line in scope.get("acceptance") or []:
        line = str(line)
        total = _TOTAL_RE.search(line)
        quoted = _QUOTED_RE.findall(line) if "appear" in line.lower() else []
        if total:
            need = int(total.group(1).replace(",", ""))
            if len(mine) < need:
                res.errors.append(f"{len(mine)} records in total; acceptance needs >= {need}")
        elif quoted:
            for phrase in quoted:
                if not any(phrase.lower() in n for n in names):
                    res.errors.append(f"acceptance document not found by name: {phrase!r}")
        else:
            res.manual.append(line)
    return res


def find_scopes(settings: dict[str, Any]) -> list[Path]:
    wanted = set((settings.get("crawlers") or {}).keys())
    found = []
    for path in sorted((ROOT / "sources").glob("*/scope.yaml")):
        scope = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        if scope.get("source_id") in wanted:
            found.append(path)
    return found


def load_records(path: Path) -> list[dict[str, Any]]:
    out = []
    with path.open(encoding="utf-8") as f:
        for line in f:
            if line.strip():
                rec = json.loads(line)
                if isinstance(rec, dict) and isinstance(rec.get("url"), str):
                    out.append(rec)
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Compare a crawl's output with its scope.yaml.")
    ap.add_argument("urls", type=Path, help="urls.jsonl from a run")
    ap.add_argument("scopes", type=Path, nargs="*",
                    help="scope.yaml files (default: every one whose source is in the settings)")
    ap.add_argument("--settings", default=str(ROOT / "config" / "settings.yaml"))
    ap.add_argument("--manual", action="store_true",
                    help="also list acceptance lines that need a person to check")
    args = ap.parse_args(argv)

    if not args.urls.is_file():
        print(f"{args.urls}: file not found")
        return 1
    settings = load_settings(args.settings)
    records = load_records(args.urls)
    scopes = args.scopes or find_scopes(settings)
    if not scopes:
        print("no scope.yaml files to check")
        return 1

    failed = 0
    for path in scopes:
        scope = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        res = check_scope(path, scope, records, settings)
        verdict = "FAIL" if res.errors else ("ok, with warnings" if res.warnings else "ok")
        print(f"{res.source_id} ({path.parent.name}): {verdict}")
        for msg in res.errors:
            print(f"  error: {msg}")
        for msg in res.warnings:
            print(f"  warning: {msg}")
        for msg in res.notes:
            print(f"  note: {msg}")
        if args.manual:
            for msg in res.manual:
                print(f"  manual: {msg}")
        failed += bool(res.errors)

    print(f"\n{len(scopes)} source(s) checked, {failed} failed.")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
