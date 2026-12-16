<!-- focus: Housing Authority Resources scope -->
<!-- use-when: maintaining the recurring HA Resources source -->

# Housing Authority Resources

`scope.yaml` records the approved scope (option B): 27 PDF/Word documents from the
2026-10-23 survey, including four already indexed. The 24 sanitized test pages
cover the hub and 23 section pages. Initial acceptance URLs are test evidence,
not a fixed production download list. New links/sections are discovered within
the configured host, path, depth and crawl budgets. Failed/incomplete crawls
raise, keeping the previous source snapshot and failing the workflow's HA check.

## Editions and boundaries

BIM versions 2–4 are marked previous versions by the publisher. The 2022
Specification Library files are excluded by initial-scope policy in favour of
2026 for new contracts; this does not retire older project requirements.
Seminar PDFs remain included. Only HA-hosted PDF/DOC/DOCX files on configured
asset paths are eligible, including the measured asbestos-path exception.
HTML, Chinese mirrors, external publishers and CAD/media/model archives are out.

A new edition enters the feed as a new URL; a removed link drops out of the feed
on the next crawl. The feed does not say which edition replaced which.

## Checking a change

1. Run `python -m pytest tests/test_ha_resources_offline.py tests/test_ha_bo_reference_list_offline.py -q`.
2. Run `python main.py --crawler ha --out ./local-data` and verify the summary,
   all 27 unique URLs and the four initial acceptance URLs in `scope.yaml`.

Disabling `schedule.enabled` stops crawling only: prior feed records are carried
forward.

## Files

- `scope.yaml`: approved scope, measured counts, exclusions and acceptance URLs.
