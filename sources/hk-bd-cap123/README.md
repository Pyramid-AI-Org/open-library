<!-- focus: Cap 123 Buildings Ordinance and Minor Works crawl inventory -->
<!-- use-when: operating or extending the Cap 123 / Minor Works sources -->

# Cap 123 and Minor Works

Adds the Buildings Ordinance family and the Buildings Department Minor Works
Control System pages that were missing from Open Library.

## Crawl inventory

### Legislation — `bd.buildings_ordinance` (18 PDFs)

Bounded list on `www.elegislation.gov.hk`: Cap 123 principal plus Cap 123A–Q.

| Cap | Title | Note |
| --- | --- | --- |
| 123 | Buildings Ordinance | — |
| 123A | Administration | — |
| 123B | Construction (regs) | — |
| 123C | Demolition Works | — |
| 123D | Lifts (historical) | — |
| 123E | Escalators (historical) | — |
| 123F | Planning | ~45 MB |
| 123G–M | streets, refuse, drainage, ventilating, oil, appeal, energy | — |
| 123N | Minor Works | — |
| 123O–Q | Minor Works fees, Inspection and Repair, Construction | — |

The elegislation HTML index tabs (`?tab=s`, `?tab=m`) and HTML statute views are
JS shells: after the client-check handshake they still contain no ordinance
text. They are **not** in the crawl list. The verified PDF downloads are the
corpus. Cap 123D/E remain published on the site as historical lift/escalator
regs.

elegislation serves a client-check gate. The crawler only registers URLs;
whatever downloads them must complete the handshake.

### Minor Works pages — `bd.minor_works`

Section spider over `/en/building-works/minor-works/` plus `/en/resources/legal-matters/`.

Start URLs cover the family indexes:

- Minor Works home, introduction, procedures, designated exempted works
- **Minor Works Items** (per-item pages such as item 1.17)
- Types of Minor Works (updated more often than the rest)
- Guidelines / pamphlets
- Legal matters index

CoP MBIS/MWIS, MWGG and MWTG are already collected by the existing BD codes
crawlers (`codes_design_manuals_*`). This section fills the gap in the Minor
Works HTML pages and re-discovers pamphlet / types-table PDFs for delta checks.

BD `schedule.interval_days` is `1`, so the nightly `crawl.yml` keeps these
sources in `data/latest/urls.jsonl`.

## Checking a change

1. Run `python -m pytest tests/test_cap123_inventory.py -q`.
2. Run `python main.py --crawler bd.buildings_ordinance --out ./local-data`, then
   `bd.minor_works`, and confirm the URLs in `local-data/latest/urls.jsonl`.
