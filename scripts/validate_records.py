"""Check a urls.jsonl file before anyone trusts it.

    python scripts/validate_records.py data/latest/urls.jsonl
    python scripts/validate_records.py data/sg/latest/urls.jsonl --settings config/settings.sg.yaml

Each line must be one record with exactly the fields main.py writes, a usable
http(s) URL, and no repeat of the same (source, url) pair. The URL's host must
be a government domain or a host named somewhere in that source's settings
(page_url, base_url, document_hosts and so on). A document on another host is
accepted only when meta.discovered_from shows an official page linked to it:
agencies do point to papers held by statutory bodies, and those count. A
crawler that wanders off to an unrelated site fails.

Exits 1 if any record fails. Warnings (such as unencoded spaces in a URL,
which browsers cope with) are printed but do not fail the run.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from utils.settings import load_settings  # noqa: E402

FIELDS = {
    "url": (str,),
    "name": (str, type(None)),
    "discovered_at_utc": (str,),
    "publish_date": (str, type(None)),
    "source": (str,),
    "source_id": (str,),
    "meta": (dict,),
}

GOVERNMENT_SUFFIXES = (".gov.hk", ".gov.sg")

# How many examples of each problem to print before summarising the rest.
SHOW_PER_PROBLEM = 5

_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")


def _is_date(value: str) -> bool:
    if not _DATE.fullmatch(value):
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def _is_timestamp(value: str) -> bool:
    if _is_date(value):
        return True
    try:
        datetime.fromisoformat(value)
    except ValueError:
        return False
    return "T" in value


def _hosts_in(node: Any, key: str = "") -> Iterable[str]:
    """Every host a source's settings mention, however they are nested."""
    if isinstance(node, dict):
        for k, v in node.items():
            yield from _hosts_in(v, str(k))
    elif isinstance(node, list):
        for v in node:
            yield from _hosts_in(v, key)
    elif isinstance(node, str):
        if node.startswith(("http://", "https://")):
            host = urlsplit(node).hostname
            if host:
                yield host.lower()
        elif key.endswith("hosts") and "." in node and "/" not in node:
            yield node.strip().lower()


def known_hosts(settings: dict[str, Any]) -> dict[str, set[str]]:
    sources = settings.get("crawlers") or {}
    return {sid: set(_hosts_in(cfg)) for sid, cfg in sources.items()}


def host_allowed(host: str, allowed: set[str]) -> bool:
    if host.endswith(GOVERNMENT_SUFFIXES):
        return True
    return any(host == h or host.endswith("." + h) for h in allowed)


def check_record(rec: Any, hosts_by_source: dict[str, set[str]]) -> tuple[list[str], list[str]]:
    errors: list[str] = []
    warnings: list[str] = []
    if not isinstance(rec, dict):
        return ["not a JSON object"], warnings

    missing = sorted(set(FIELDS) - set(rec))
    extra = sorted(set(rec) - set(FIELDS))
    if missing:
        errors.append(f"missing field(s): {', '.join(missing)}")
    if extra:
        errors.append(f"unexpected field(s): {', '.join(extra)}")
    for field, types in FIELDS.items():
        if field in rec and not isinstance(rec[field], types):
            errors.append(f"{field} has the wrong type ({type(rec[field]).__name__})")
    if errors:
        return errors, warnings

    for field in ("source", "source_id"):
        if not rec[field].strip():
            errors.append(f"{field} is empty")

    if not _is_timestamp(rec["discovered_at_utc"]):
        errors.append(f"discovered_at_utc is not an ISO date or time: {rec['discovered_at_utc']!r}")
    if rec["publish_date"] is not None and not _is_date(rec["publish_date"]):
        errors.append(f"publish_date is not YYYY-MM-DD: {rec['publish_date']!r}")

    url = rec["url"]
    parts = urlsplit(url)
    if url != url.strip():
        errors.append("url has leading or trailing whitespace")
    elif parts.scheme not in ("http", "https") or not parts.hostname:
        errors.append(f"url is not an http(s) link: {url!r}")
    else:
        if " " in url:
            warnings.append("url contains an unencoded space")
        source_id = rec["source_id"]
        if source_id not in hosts_by_source:
            errors.append(f"source_id {source_id!r} is not in the settings")
        else:
            allowed = hosts_by_source[source_id]
            if not host_allowed(parts.hostname.lower(), allowed):
                origin = rec["meta"].get("discovered_from")
                origin_host = urlsplit(origin).hostname if isinstance(origin, str) else None
                if not (origin_host and host_allowed(origin_host.lower(), allowed)):
                    errors.append(
                        f"host {parts.hostname} is not a government domain, not named "
                        f"in the {source_id!r} settings, and not linked from an official page"
                    )
    return errors, warnings


def validate(path: Path, settings: dict[str, Any]) -> tuple[int, Counter, list[str]]:
    """Return (records, problem counts, printable lines)."""
    hosts_by_source = known_hosts(settings)
    seen: set[tuple[str, str]] = set()
    counts: Counter = Counter()
    shown: Counter = Counter()
    lines: list[str] = []
    n = 0

    def report(level: str, lineno: int, msg: str) -> None:
        kind = re.sub(r"[:(].*", "", msg).strip()
        counts[(level, kind)] += 1
        if shown[(level, kind)] < SHOW_PER_PROBLEM:
            shown[(level, kind)] += 1
            lines.append(f"{path}:{lineno}: {level}: {msg}")

    with path.open(encoding="utf-8") as f:
        for lineno, raw in enumerate(f, 1):
            if not raw.strip():
                continue
            n += 1
            try:
                rec = json.loads(raw)
            except json.JSONDecodeError as e:
                report("error", lineno, f"not valid JSON ({e.msg})")
                continue
            errors, warnings = check_record(rec, hosts_by_source)
            if not errors:
                key = (rec["source"], rec["url"])
                if key in seen:
                    errors.append(f"duplicate url for source {rec['source']}: {rec['url']}")
                seen.add(key)
            for msg in errors:
                report("error", lineno, msg)
            for msg in warnings:
                report("warning", lineno, msg)
    return n, counts, lines


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("path", type=Path, help="urls.jsonl to check")
    ap.add_argument("--settings", default=str(ROOT / "config" / "settings.yaml"))
    args = ap.parse_args(argv)
    if not args.path.is_file():
        print(f"{args.path}: file not found")
        return 1

    n, counts, lines = validate(args.path, load_settings(args.settings))
    for line in lines:
        print(line)
    for (level, kind), count in sorted(counts.items()):
        if count > SHOW_PER_PROBLEM:
            print(f"... {count} {level}s in total: {kind}")

    errors = sum(c for (level, _), c in counts.items() if level == "error")
    warnings = sum(c for (level, _), c in counts.items() if level == "warning")
    print(f"{args.path}: {n} records, {errors} errors, {warnings} warnings")
    if n == 0:
        print("no records found")
        return 1
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
