"""Declarative crawlers: a settings page can name a shared engine instead of a module."""

from __future__ import annotations

import ast
import importlib
from pathlib import Path

import pytest
import yaml

from crawlers.engines import ENGINES, engine_class, load_crawler

ROOT = Path(__file__).resolve().parent.parent
SETTINGS_FILES = ("config/settings.yaml", "config/settings.sg.yaml")


def settings_with(page_cfg: dict, page: str = "notices") -> dict:
    return {"crawlers": {"zz_example": {"label": "Example", "pages": {page: page_cfg}}}}


def test_a_page_with_an_engine_needs_no_module():
    crawler = load_crawler(settings_with({"engine": "document_list"}), "zz_example", "notices")
    assert isinstance(crawler, engine_class("document_list"))
    assert crawler.name == "notices"


def test_an_unknown_engine_is_rejected_with_the_known_names():
    with pytest.raises(ValueError, match="unknown engine 'spidr'.*spider"):
        load_crawler(settings_with({"engine": "spidr"}), "zz_example", "notices")


def test_a_page_with_neither_engine_nor_module_is_rejected():
    with pytest.raises(ValueError, match="no 'engine'"):
        load_crawler(settings_with({}), "zz_example", "notices")


def test_a_module_still_wins_over_an_engine_label():
    settings = yaml.safe_load((ROOT / "config/settings.sg.yaml").read_text(encoding="utf-8"))
    crawler = load_crawler(settings, "wshc", "codes_and_guidelines")
    assert type(crawler).__module__ == "crawlers.wshc.codes_and_guidelines"


def test_every_engine_name_resolves_to_a_class_with_crawl():
    for engine in ENGINES:
        assert callable(getattr(engine_class(engine), "crawl"))


@pytest.mark.parametrize("settings_file", SETTINGS_FILES)
def test_every_configured_page_loads(settings_file):
    settings = yaml.safe_load((ROOT / settings_file).read_text(encoding="utf-8"))
    for source_id, source in settings["crawlers"].items():
        for page in source.get("pages") or {}:
            crawler = load_crawler(settings, source_id, page)
            assert callable(crawler.crawl), f"{source_id}.{page}"


def _thin_wrappers():
    """Modules that only subclass an engine and set ``name``."""
    by_class = {cls: engine for engine, (_mod, cls) in ENGINES.items()}
    for path in sorted(ROOT.glob("crawlers/*/*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        classes = [n for n in tree.body if isinstance(n, ast.ClassDef)]
        others = [
            n for n in tree.body
            if not isinstance(n, (ast.ClassDef, ast.Import, ast.ImportFrom, ast.Expr))
        ]
        if len(classes) != 1 or others or classes[0].name != "Crawler":
            continue
        cls = classes[0]
        body = [n for n in cls.body if not isinstance(n, ast.Expr)]
        if (
            len(cls.bases) == 1
            and isinstance(cls.bases[0], ast.Name)
            and cls.bases[0].id in by_class
            and all(isinstance(n, ast.Assign) for n in body)
        ):
            yield path, by_class[cls.bases[0].id]


@pytest.mark.parametrize("path, engine", list(_thin_wrappers()), ids=lambda v: str(v)[-50:])
def test_an_engine_page_matches_the_module_it_could_replace(path, engine):
    """So any thin module can be swapped for an engine line without changing behaviour."""
    source_id, page = path.parent.name, path.stem
    module = importlib.import_module(f"crawlers.{source_id}.{page}").Crawler
    if module.name != page:
        pytest.skip("name differs from the page key; keep the module")
    built = type(load_crawler(settings_with({"engine": engine}, page), "zz_example", page))
    assert built.__mro__[1:] == module.__mro__[1:]
    assert built.name == module.name
