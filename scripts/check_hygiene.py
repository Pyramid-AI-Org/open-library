"""Repository hygiene check, run on every pull request.

Fails when a tracked file contains:

* a term from ``scripts/hygiene_blocklist.txt`` (names that must not appear in
  this public repository; the list stores SHA-256 hashes so that it does not
  publish the names it protects),
* something that looks like a credential, or
* a ``config/settings*.yaml`` or ``sources/*/scope.yaml`` file that does not
  parse or lacks the keys the crawlers rely on.

With ``--pr`` it checks the pull request's title, description, branch name
and commit messages instead, which are just as public as the files. CI passes
them in environment variables.

Usage::

    python scripts/check_hygiene.py              # check the repository
    python scripts/check_hygiene.py --pr         # check PR_TITLE, PR_BODY, PR_HEAD_REF
                                                 # and commits PR_BASE_SHA..PR_HEAD_SHA
    python scripts/check_hygiene.py --hash TERM  # print the blocklist line for TERM

To block a word or phrase, add the line ``--hash`` prints. To block an
identifier family such as ``ABC-123``, hash the prefix followed by ``-#``
(``--hash "abc-#"``); that also catches ``ABC_123``, ``ABC 123`` and
``ABC123``. Matching ignores case.
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import os
import re
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from crawlers.engines import ENGINES  # noqa: E402
BLOCKLIST = ROOT / "scripts" / "hygiene_blocklist.txt"

# Third-party bundles we do not edit.
SKIP_PREFIXES = ("docs/vendor/",)

# Words, including hyphenated compounds such as "some-name" and "abc-123".
_WORD = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
# An ID written without a separator, such as "abc123".
_JOINED_ID = re.compile(r"^([a-z]+)\d+$")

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
SCOPE_STATUSES = ("review", "approved", "blocked")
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


def _id_family(prefix: str, number: str):
    """``abc-#`` when ``prefix`` is letters and ``number`` is digits."""
    if prefix.isalpha() and number.isdigit():
        yield f"{prefix}-#"


def _candidates(line: str):
    """Every word, hyphenated run, two-word phrase and ID family on a line.

    Underscores, dots, slashes and spaces all split words, so ``abc_123``,
    ``abc 123`` and ``abc-123`` reach the same ``abc-#`` family.
    """
    words = _WORD.findall(line.lower())
    for i, word in enumerate(words):
        yield word
        parts = word.split("-")
        # Every run of hyphen parts, so "x-y" is found inside "a-x-y-b", and
        # also with a space, so "x-y" matches a blocked "x y".
        for start in range(len(parts)):
            for end in range(start + 1, len(parts) + 1):
                if end - start < len(parts):
                    yield "-".join(parts[start:end])
                if end - start > 1:
                    yield " ".join(parts[start:end])
        for j, part in enumerate(parts):
            m = _JOINED_ID.match(part)
            if m:
                yield f"{m.group(1)}-#"
            if j + 1 < len(parts):
                yield from _id_family(part, parts[j + 1])
        if i + 1 < len(words):
            following = words[i + 1]
            yield f"{word} {following}"
            yield from _id_family(parts[-1], following.split("-")[0])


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


def pr_texts(env: dict[str, str], root: Path = ROOT) -> list[tuple[str, str]]:
    """(label, text) for the PR title, description, branch and commit messages."""
    texts = [
        ("PR title", env.get("PR_TITLE", "")),
        ("PR description", env.get("PR_BODY", "")),
        ("branch name", env.get("PR_HEAD_REF", "")),
    ]
    base, head = env.get("PR_BASE_SHA"), env.get("PR_HEAD_SHA")
    if base and head:
        log = subprocess.run(
            ["git", "log", "--format=%h%x00%B%x1e", f"{base}..{head}"],
            cwd=root, check=True, capture_output=True, text=True,
        ).stdout
        for entry in log.split("\x1e"):
            sha, _, message = entry.strip().partition("\x00")
            if sha:
                texts.append((f"commit {sha} message", message))
    return texts


def check_pr(env: dict[str, str], blocked: set[str], root: Path = ROOT) -> list[str]:
    errors: list[str] = []
    for label, text in pr_texts(env, root):
        for number, reason in scan_text(text, blocked):
            errors.append(f"{label}, line {number}: {reason}")
    return errors


def _module_base(path: Path) -> str | None:
    """The base class name of ``Crawler`` in a crawler module, if simple."""
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"))
    except (OSError, SyntaxError):
        return None
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == "Crawler" and len(node.bases) == 1:
            base = node.bases[0]
            return base.id if isinstance(base, ast.Name) else None
    return None


def _check_pages(root: Path, rel: str, source_id: str, pages: dict) -> list[str]:
    """Each page needs a crawler module or a known ``engine``, and they must agree."""
    errors: list[str] = []
    engine_classes = {cls for _module, cls in ENGINES.values()}
    for page, cfg in pages.items():
        where = f"{rel}: crawlers.{source_id}.pages.{page}"
        module = root / "crawlers" / source_id / f"{page}.py"
        engine = cfg.get("engine") if isinstance(cfg, dict) else None
        if engine is not None and engine not in ENGINES:
            errors.append(
                f"{where}: unknown engine {engine!r}; use one of: {', '.join(sorted(ENGINES))}"
            )
            continue
        if not module.is_file():
            if engine is None:
                errors.append(f"{where} needs an 'engine' or crawlers/{source_id}/{page}.py")
            continue
        base = _module_base(module)
        if engine is not None and base in engine_classes and base != ENGINES[engine][1]:
            errors.append(
                f"{where}: engine {engine!r} does not match crawlers/{source_id}/{page}.py, "
                f"which extends {base}"
            )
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
                continue
            errors.extend(_check_pages(root, rel, source_id, source["pages"]))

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
            continue
        if scope.get("status") not in SCOPE_STATUSES:
            errors.append(f"{rel}: status must be one of {', '.join(SCOPE_STATUSES)}")
        rows = scope.get("crawlers")
        if isinstance(rows, dict):
            names = list(rows)
        elif isinstance(rows, list):
            names = [r.get("name") for r in rows if isinstance(r, dict)]
        else:
            names = []
        if not names or not all(isinstance(n, str) and n for n in names):
            errors.append(f"{rel}: 'crawlers' needs rows, each with a name")
            continue
        if scope.get("status") != "blocked":
            pages = (crawlers[scope["source_id"]] or {}).get("pages") or {}
            for name in names:
                if name not in pages:
                    errors.append(
                        f"{rel}: crawler row '{name}' has no page in "
                        f"{SETTINGS_FOR[jurisdiction]} under {scope['source_id']}"
                    )
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--hash", metavar="TERM", help="print the blocklist line for TERM and exit")
    parser.add_argument(
        "--pr", action="store_true", help="check the PR text and commit messages from the environment"
    )
    args = parser.parse_args(argv)

    if args.hash:
        print(term_hash(args.hash))
        return 0

    blocked = load_blocklist()
    if args.pr:
        errors = check_pr(dict(os.environ), blocked)
    else:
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
