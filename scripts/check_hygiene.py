"""Repository hygiene check, run on every pull request.

Fails when a tracked file contains:

* a term from ``scripts/hygiene_blocklist.txt`` (names that must not appear in
  this public repository; the list stores SHA-256 hashes so that it does not
  publish the names it protects),
* something that looks like a credential, or
* a ``config/settings*.yaml`` or ``sources/*/scope.yaml`` file that does not
  parse or lacks the keys the crawlers rely on.

Usage::

    python scripts/check_hygiene.py              # check the repository
    python scripts/check_hygiene.py --hash TERM  # print the blocklist line for TERM

To block a word or phrase, add the line ``--hash`` prints. To block an
identifier family such as ``ABC-123``, hash the prefix followed by ``-#``
(``--hash "abc-#"``). Matching ignores case.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
BLOCKLIST = ROOT / "scripts" / "hygiene_blocklist.txt"

# Third-party bundles we do not edit.
SKIP_PREFIXES = ("docs/vendor/",)

# Words, including hyphenated compounds such as "some-name" and "abc-123".
_WORD = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
_ID = re.compile(r"^([a-z]+)-\d+$")

SECRET_PATTERNS: dict[str, re.Pattern[str]] = {
    "private key": re.compile(r"-{5}BEGIN [A-Z ]*PRIVATE KEY-{5}"),
    "AWS access key": re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    "GitHub token": re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{40,})\b"),
    "Slack token": re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}"),
    "Google API key": re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b"),
    "API secret key": re.compile(r"\bsk-(?:ant-|proj-)?[A-Za-z0-9_-]{32,}"),
    "Azure storage key": re.compile(r"AccountKey=[A-Za-z0-9+/=]{40,}"),
    "hard-coded credential": re.compile(
        r"""(?i)\b(?:api[_-]?key|secret|token|password|passwd)\b\s*[:=]\s*["'][A-Za-z0-9/+_=-]{20,}["']"""
    ),
}

SCOPE_KEYS = ("spec_version", "source_id", "jurisdiction", "label", "status", "crawlers")
SETTINGS_FOR = {"HK": "config/settings.yaml", "SG": "config/settings.sg.yaml"}


def term_hash(term: str) -> str:
    return hashlib.sha256(term.strip().lower().encode("utf-8")).hexdigest()


def load_blocklist(path: Path = BLOCKLIST) -> set[str]:
    hashes: set[str] = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line:
            hashes.add(line.lower())
    return hashes


def _candidates(line: str):
    """Every word, hyphen part, two-word phrase and ID family on a line."""
    words = _WORD.findall(line.lower())
    for i, word in enumerate(words):
        yield word
        if "-" in word:
            yield from word.split("-")
            m = _ID.match(word)
            if m:
                yield f"{m.group(1)}-#"
        if i + 1 < len(words):
            yield f"{word} {words[i + 1]}"


def scan_text(text: str, blocked: set[str]) -> list[tuple[int, str]]:
    """Return (line number, reason) for each problem in ``text``."""
    problems: list[tuple[int, str]] = []
    for number, line in enumerate(text.splitlines(), start=1):
        if any(term_hash(c) in blocked for c in _candidates(line)):
            problems.append((number, "blocklisted term"))
        for name, pattern in SECRET_PATTERNS.items():
            if pattern.search(line):
                problems.append((number, f"possible {name}"))
    return problems


def tracked_files(root: Path = ROOT) -> list[str]:
    out = subprocess.run(
        ["git", "ls-files", "-z"], cwd=root, check=True, capture_output=True
    ).stdout.decode("utf-8")
    return [f for f in out.split("\0") if f and not f.startswith(SKIP_PREFIXES)]


def check_content(root: Path, files: list[str], blocked: set[str]) -> list[str]:
    errors: list[str] = []
    for rel in files:
        if rel == "scripts/hygiene_blocklist.txt":
            continue
        try:
            text = (root / rel).read_text(encoding="utf-8")
        except (UnicodeDecodeError, FileNotFoundError, IsADirectoryError):
            continue  # binary or removed in the working tree
        for number, reason in scan_text(text, blocked):
            errors.append(f"{rel}:{number}: {reason}")
    return errors


def check_config(root: Path = ROOT) -> list[str]:
    errors: list[str] = []
    settings: dict[str, dict] = {}
    for path in sorted(root.glob("config/settings*.yaml")):
        rel = path.relative_to(root).as_posix()
        try:
            data = yaml.safe_load(path.read_text(encoding="utf-8"))
        except yaml.YAMLError as exc:
            errors.append(f"{rel}: does not parse: {exc}")
            continue
        crawlers = data.get("crawlers") if isinstance(data, dict) else None
        if not isinstance(crawlers, dict) or not crawlers:
            errors.append(f"{rel}: needs a non-empty 'crawlers' mapping")
            continue
        settings[rel] = crawlers
        for source_id, source in crawlers.items():
            if not isinstance(source, dict):
                errors.append(f"{rel}: crawlers.{source_id} must be a mapping")
                continue
            if not isinstance(source.get("label"), str) or not source["label"].strip():
                errors.append(f"{rel}: crawlers.{source_id} needs a 'label'")
            if not isinstance(source.get("pages"), dict) or not source["pages"]:
                errors.append(f"{rel}: crawlers.{source_id} needs a non-empty 'pages' mapping")

    for path in sorted(root.glob("sources/*/scope.yaml")):
        rel = path.relative_to(root).as_posix()
        try:
            scope = yaml.safe_load(path.read_text(encoding="utf-8"))
        except yaml.YAMLError as exc:
            errors.append(f"{rel}: does not parse: {exc}")
            continue
        if not isinstance(scope, dict):
            errors.append(f"{rel}: must be a mapping")
            continue
        missing = [k for k in SCOPE_KEYS if k not in scope]
        if missing:
            errors.append(f"{rel}: missing {', '.join(missing)}")
            continue
        jurisdiction = scope["jurisdiction"]
        if jurisdiction not in SETTINGS_FOR:
            errors.append(f"{rel}: jurisdiction must be one of {', '.join(SETTINGS_FOR)}")
            continue
        folder = path.parent.name
        if not folder.startswith(f"{jurisdiction.lower()}-"):
            errors.append(f"{rel}: folder should start with '{jurisdiction.lower()}-'")
        crawlers = settings.get(SETTINGS_FOR[jurisdiction], {})
        if scope["source_id"] not in crawlers:
            errors.append(
                f"{rel}: source_id '{scope['source_id']}' is not in {SETTINGS_FOR[jurisdiction]}"
            )
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--hash", metavar="TERM", help="print the blocklist line for TERM and exit")
    args = parser.parse_args(argv)

    if args.hash:
        print(term_hash(args.hash))
        return 0

    blocked = load_blocklist()
    errors = check_content(ROOT, tracked_files(), blocked) + check_config()
    for error in errors:
        print(f"::error::{error}" if "GITHUB_ACTIONS" in os.environ else error)
    if errors:
        print(f"\nHygiene check failed: {len(errors)} problem(s).", file=sys.stderr)
        return 1
    print("Hygiene check passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
