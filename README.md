# Open Library

**An open catalogue of Hong Kong and Singapore government documents.**

Government departments and regulators publish thousands of ordinances, codes
of practice, circulars, guidelines and forms, spread across dozens of websites
that change all the time. Open Library crawls those official websites every
day and keeps one up-to-date list of where each document lives: its link,
title, publisher and date.

- **Browse it:** <https://open-library.pyramid-ai.com/> (Hong Kong) and
  <https://open-library.pyramid-ai.com/sg/> (Singapore)
- **Use it:** one JSON line per document, free to reuse under CC BY 4.0
- **Improve it:** suggest a missing regulator, report an outdated document or
  add a crawler. See [CONTRIBUTING.md](CONTRIBUTING.md).

As of December 2026 the catalogue lists about 85,000 Hong Kong records from 26
sources and 11,000 Singapore records from 17 sources.

Open Library records **where** documents are. It does not copy, store or
process the documents themselves; they stay on the publishers' websites under
the publishers' own terms.

## Use the data

The latest catalogue is published on the `data` branch:

| Collection | File |
| --- | --- |
| Hong Kong | <https://raw.githubusercontent.com/Pyramid-AI-Org/open-library/data/data/latest/urls.jsonl> |
| Singapore | <https://raw.githubusercontent.com/Pyramid-AI-Org/open-library/data/data/sg/latest/urls.jsonl> |

Each line is one record:

```json
{"url": "https://www.elegislation.gov.hk/hk/cap102!en.pdf",
 "name": "Waterworks Ordinance (Cap 102)",
 "source": "wsd.legislation", "source_id": "wsd",
 "publish_date": null, "discovered_at_utc": "2026-12-21T02:13:10+00:00",
 "meta": {"file_ext": "pdf", "record_kind": "document"}}
```

| Field | Meaning |
| --- | --- |
| `url` | Where the document or page lives on the publisher's website |
| `name` | Its title |
| `source_id` | The publishing department or agency, e.g. `bd`, `fsd`, `bca` |
| `source` | The crawler that found it, `<source_id>.<crawler>` |
| `publish_date` | Publication date when the publisher states one, else `null` |
| `discovered_at_utc` | When the crawl that found it ran |
| `meta` | Crawler-specific extras, such as the page it was found on |

```bash
curl -sL https://raw.githubusercontent.com/Pyramid-AI-Org/open-library/data/data/latest/urls.jsonl \
  | head -n 3
```

Daily changes and monthly snapshots are kept too; see
[How data is stored](#how-data-is-stored). The files update once a day, so
please poll them no more than every few minutes; the `ETag` header tells you
whether anything changed.

## Run it yourself

```bash
git clone https://github.com/Pyramid-AI-Org/open-library.git
cd open-library
python3 -m venv .venv
source .venv/bin/activate
pip install -r crawlers/requirements.txt pytest

python -m pytest tests -q                    # offline tests, no network needed

# Crawl one source into ./local-data (this does contact the live website)
python main.py --crawler bd.buildings_ordinance --out ./local-data
python main.py --crawler sla --settings config/settings.sg.yaml --out ./local-data
```

The results are in `local-data/latest/urls.jsonl`. Crawler modules are named
by dotted path under `crawlers/` (`devb.devb_press_releases`), and a bare
source id (`sla`) runs every crawler of that source. Running `main.py`
without `--crawler` runs every source that is due, as the daily job does.

## How it works

- Sources are configured in [config/settings.yaml](config/settings.yaml)
  (Hong Kong) and [config/settings.sg.yaml](config/settings.sg.yaml)
  (Singapore). Most name a shared engine with `engine:` (a page spider, a
  sitemap reader, a fixed document list and others; see
  [crawlers/ENGINES.md](crawlers/ENGINES.md)); a few have their own module
  under `crawlers/<source>/`.
- [sources/](sources/) holds a reviewable `scope.yaml` for each newer source:
  what it collects, what it leaves out and why. Some sources also have notes,
  for example [the department legislation list](sources/hk-legislation/README.md)
  and [the licensing guides](sources/hk-licensing/README.md). How new
  jurisdictions are onboarded is in [onboarding-pattern.md](onboarding-pattern.md).
- GitHub Actions runs the crawl every day and commits the results to the
  `data` branch. The viewer in [docs/](docs/) reads them straight from there,
  with no backend.

## How data is stored

- Latest run output is written to `data/latest/urls.jsonl` on the `data` branch.
- Scheduler state is written to `data/latest/crawler_state.json` and tracks the last successful run date per crawler.
- Before each new run, the previous `data/latest/urls.jsonl` is archived using the v2 strategy:
  - `data/archive_v2/YYYY/MM/base.jsonl` (month base)
  - `data/archive_v2/YYYY/MM/base.meta.json`
  - `data/archive_v2/YYYY/MM/days/DD/added.jsonl`
  - `data/archive_v2/YYYY/MM/days/DD/removed.jsonl`
  - `data/archive_v2/YYYY/MM/days/DD/meta.json`
- Legacy archives are still kept and readable during migration:
  - `data/archive/YYYY/MM/DD/urls.jsonl`

Archive v2 policy summary:

- `latest/urls.jsonl` remains the canonical full snapshot for the latest run.
- A daily workflow run may skip sources that are not due; their prior records are carried forward so `latest/urls.jsonl` stays a full merged snapshot.
- Each month has a base snapshot and per-day deltas (`added`/`removed`) keyed by `(source, url)`.
- On `archive_policy.mid_month_refresh_day` (default `15`), the active month's base is refreshed and that same month's day deltas are rewritten against the refreshed base.
- Previous months are immutable; only the active month is rewritten during mid-month refresh.
- A snapshot is archived by the run after the one that crawled it, so a day folder's date is its archive date. Day `meta.json` records the crawl's own run date as `crawl_date`, and `archive/index.json` labels each entry by that crawl date (keeping the folder date as `archived_on`). Archives written before `crawl_date` existed are labelled by their records' most common `discovered_at_utc` day.
- The first archive of a month moves the whole snapshot into the month base and writes an empty delta for that day. The index reports that day's size as the base size, not 0 B.

## Scheduling

- The GitHub Actions workflow still runs once per day.
- Crawl cadence is configured in `config/settings.yaml` at the source level under `crawlers.<source>.schedule`.
- The schedule currently supports:
  - `enabled`: whether the entire source is eligible to run
  - `interval_days`: minimum days between successful runs for every page under that source
- Source-level schedule settings are inherited by all pages under that source.
- A manual `--crawler ...` run bypasses schedule filtering and acts as an operator override.

## GitHub Actions

Workflow: [.github/workflows/crawl.yml](.github/workflows/crawl.yml)

- Runs daily at 02:00 UTC
- Can be manually triggered and scoped to a single crawler via `workflow_dispatch`
- Commits generated outputs from `data/latest`, `data/archive`, and `data/archive_v2`

On pull requests:

- [ci.yml](.github/workflows/ci.yml) runs the hygiene check and the offline tests.
- [pr-label.yml](.github/workflows/pr-label.yml) labels the PR
  `low-risk/declarative` or `crawler-code`.
- [pr-sources.yml](.github/workflows/pr-sources.yml) crawls the sources the PR
  changes and checks the records, a sample of links, and the scope file.

## Viewer

The static viewer in [docs/](docs/) is deployed with GitHub Pages at
<https://open-library.pyramid-ai.com/> (Singapore at `/sg/`).

- It fetches `data/latest/urls.jsonl` directly from the `data` branch.
- It filters by source and website domain, and supports search, sorting and
  pagination.
- It can browse archives through `data/archive/index.json`, including both
  legacy full archives and v2 base-and-delta entries.

## Singapore library

The Singapore collection lives alongside Hong Kong in the same codebase but is
kept fully separate end to end:

- Config: [config/settings.sg.yaml](config/settings.sg.yaml) (15 sources, 62 crawler rows).
- Data: `data/sg/` on the `data` branch — its own `latest/`, `crawler_state.json` and `archive_v2/`.
- Workflow: [.github/workflows/crawl-sg.yml](.github/workflows/crawl-sg.yml), daily at 03:00 UTC.
- Viewer: [docs/sg/](docs/sg/) — deployed at `/sg/` on the Pages site.
- Scope specs: [sources/](sources/) — one reviewable `scope.yaml` per source, per the
  pattern in [onboarding-pattern.md](onboarding-pattern.md).

| Hong Kong department | Singapore agency | source | Records | Documents | Status |
| --- | --- | --- | ---: | ---: | --- |
| Legislative Council | Parliament of Singapore | `parliament` | 3,562 | 3,559 | Harvested — order papers, bills and proceedings back to 1955 |
| Government Telephone Directory | Singapore Government Directory | `sgdi` | 1,119 | 0 | Harvested — directory pages by design |
| Buildings Department | Building and Construction Authority | `bca` | 1,010 | 837 | Harvested |
| Planning Department | Urban Redevelopment Authority | `ura` | 738 | 409 | Harvested |
| Labour Department | Ministry of Manpower | `mom` | 694 | 413 | Harvested |
| Fire Services Department | Singapore Civil Defence Force | `scdf` | 641 | 580 | Harvested |
| Hong Kong Herbarium | National Parks Board | `nparks` | 481 | 199 | Harvested |
| EPD | National Environment Agency | `nea` | 479 | 338 | Harvested |
| Lands Department | Singapore Land Authority | `sla` | 365 | 343 | Harvested |
| DSD + WSD | PUB, National Water Agency | `pub` | 121 | 85 | Partial — 2 rows are JS listings; CORENET is the better route |
| HyD + TD | Land Transport Authority | `lta` | 106 | 93 | Harvested |
| ArchSD | JTC Corporation | `jtc` | 72 | 47 | Harvested |
| EMSD | Energy Market Authority | `ema` | 4 | 0 | Blocked — Imperva bot challenge answers every endpoint |
| ArchSD | Housing & Development Board | `hdb` | 0 | 0 | Blocked — 403 across the whole domain |
| DEVB | Ministry of National Development | `mnd` | 0 | 0 | Disabled — robots.txt bot challenge |
| CEDD | split across LTA / JTC / PUB | — | — | — | Covered by the three sources above |

### Singapore - construction sources beyond the department mapping

Five sources added 25-26 August 2026. The first four are live; the fifth is
built but disabled, and the reason matters more than the row count.

| Source | source | Records | Documents | Status |
| --- | --- | ---: | ---: | --- |
| Workplace Safety and Health Council | `wshc` | 1,069 | ~535 | Harvested - Approved Codes of Practice, WSH Guidelines, advisories, alerts |
| Civil Aviation Authority | `caas` | 120 | 34 | Harvested - obstacle height control, aerodrome safeguarding |
| IMDA (buildings subset) | `imda` | 24 | 20 | Harvested - COPIF and internal telecom wiring |
| CORENET X | `corenet` | 18 | 9 | Harvested - CORENET X Code of Practice and submission process |
| Singapore Statutes Online | `sso` | 0 | 0 | **Disabled** - the site refuses this crawler by user agent (403 for us, 200 for a browser) and its robots.txt also returns 403. Rows are verified and ready for the day AGC permits collection; we do not disguise the crawler to get past a block. See [sources/sg-sso/scope.yaml](sources/sg-sso/scope.yaml) |

Two notes on scope, both recorded in the scope specs rather than left implicit:

- **WSHC** excludes 864 collateral items (posters, slides, pictograms, banners)
  and 268 newsletters, on the same judgement that keeps press releases out of
  the Hong Kong set. The 535 kept are the standards and the guidance beneath
  them.
- **CORENET X** turned out to be smaller than its page titles suggest. Its
  "codes and regulations" page is a directory of links to seven agencies -
  BCA, URA, SCDF, PUB, NParks, NEA, LTA - each already a first-class source
  here. The unique material is the Code of Practice, not a codes library.

Totals as of the 24 August 2026 run: **9,392 records, 6,903 documents**.
EMA and HDB are recorded as blocked rather than worked around; both were
reachable during the 21 August survey, so the nightly run retries them.

### Pausing and scoping the Singapore run

The nightly run has a kill switch. Set the repository variable
`SG_CRAWL_PAUSED` to `true` and the 03:00 UTC job stops before a runner
starts, so no requests are made:

```bash
gh variable set SG_CRAWL_PAUSED --body true    # pause
gh variable set SG_CRAWL_PAUSED --body false   # resume
```

Manual dispatch still works while paused, which is what makes it safe to
pause during an investigation. Scope a dispatch with the `crawler` input:
a bare source id (`sla`) runs all of that source's rows, a dotted name
(`sla.circulars`) runs one row, and an empty value runs all fifteen
sources. Batching a first run source by source, rather than letting one
job hit fifteen agencies at once, keeps our footprint small on sites that
are quick to challenge automated traffic.

To stop a run already in flight: `gh run cancel <run-id>`, or disable the
workflow entirely with `gh workflow disable crawl-sg.yml`. To retire a
single source without touching the workflow, set
`crawlers.<source>.schedule.enabled: false` in `config/settings.sg.yaml` —
its existing records are carried forward rather than dropped.

Run Singapore sources locally with:

```bash
python main.py --settings config/settings.sg.yaml --out ./local-data
python main.py --crawler sla --settings config/settings.sg.yaml --out ./local-data           # one source
python main.py --crawler sla.circulars --settings config/settings.sg.yaml --out ./local-data # one row
```

## Contributing

Suggestions, fixes and new sources are welcome, including from people who do
not write code. Start with [CONTRIBUTING.md](CONTRIBUTING.md). Every pull
request runs the offline tests and a hygiene check.

To report a security problem, or if you run a website we crawl and want us to
slow down or stop, see [SECURITY.md](SECURITY.md). The crawlers identify
themselves, respect `robots.txt` and never get around a block.

## Licence

- **Code:** [Apache License 2.0](LICENSE)
- **Catalogue data:** [CC BY 4.0](LICENSE-DATA). Please credit "Open Library
  by Pyramid AI".
- **Linked documents:** not covered by either licence; they belong to their
  publishers.

See [NOTICE](NOTICE) for details.
