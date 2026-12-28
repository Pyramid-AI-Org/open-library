<!-- focus: HKSAR ordinances, subsidiary legislation and ordinance guidance crawl inventory -->
<!-- use-when: operating or extending the department legislation sources -->

# HKSAR department legislation

The ordinances and subsidiary legislation that Open Library's Hong Kong
departments administer, taken from a register of each department's ordinances,
plus the department guidance documents for those ordinances. Cap 123 has its own
list in `bd.buildings_ordinance` (see [hk-bd-cap123](../hk-bd-cap123/README.md)).

Each chapter is crawled in English (`cap<N>!en.pdf`) and Traditional Chinese
(`cap<N>!zh-Hant-HK.pdf`) from `www.elegislation.gov.hk`. Every URL returned a
PDF through the client-check handshake on 2026-11-23. The crawler only
registers URLs; whatever downloads them must complete the handshake.

## Crawl inventory

### Tier 1: the register (222 chapters)

The register lists 239 rows: 237 distinct chapters, with Caps 502 and 572 under
both BD and FSD. Its 15 Cap 123 rows are already in `bd.buildings_ordinance`.
Probing suffixes A–BZ for each principal found no in-force subsidiary chapter
missing from the register, except Cap 132 (Tier 3).

| Source label | Chapters | Chapters crawled |
| --- | --- | --- |
| `bd.legislation` | 121 (and the Chinese Cap 123) | 1 |
| `fsd.fire_safety_legislation` | 502, 572, 636 (enforced jointly by BD and FSD) | 3 |
| `fsd.legislation` | 95 family, 132 principal, 295 family | 14 |
| `emsd.legislation` | 51, 406, 449, 598, 610, 618 families | 26 |
| `labour.legislation` | 56, 57, 59, 282, 360, 469, 509, 608 families | 53 |
| `epd.legislation` | 311, 354, 358, 400, 403, 466, 499, 603 families | 123 |
| `wsd.legislation` | 102, 102A | 2 |

### Tier 2: related chapters and guidance pages

| Source label | Chapters |
| --- | --- |
| `emsd.legislation` | 470, 470A, 624 |
| `epd.legislation` | 595, 595A, 595B, 640, 611, 611A |

Guidance pages added to the document sweeps: FSD `fs_buildings_commercial_premises_ordinance`,
`fs_industrial_building`, `cert`, `accep_eq`, `timber_store`, `open_kitchen` and
`es.hkfsd.gov.hk/dg/en/`; EMSD `other_regulatory_services/cooling_towers`.
FSD pages need the trailing slash: their links are relative to it.

### Tier 3: other departments, Chinese editions, remaining guidance

| Source label | Chapters | Chapters crawled |
| --- | --- | --- |
| `had.legislation` | 344 Building Management, 626 Property Management Services, 349 Hotel and Guesthouse, 7 Landlord and Tenant | 12 |
| `fehd.legislation` | 172 Places of Public Entertainment, Cap 132 subsidiary legislation | 61 |
| `devb.legislation` | 583, 587, 652 construction industry ordinances | 7 |
| `pland.legislation` | 131 Town Planning | 4 |
| `lands.legislation` | 28 Land (Miscellaneous Provisions) | 2 |
| `emsd.legislation` | 211 Aerial Ropeways | 3 |
| `epd.legislation` | 312 Aircraft Noise | 2 |

Cap 7 is administered by the Rating and Valuation Department, which has no
Open Library entry, so it sits with HAD's property-management ordinances. Cap 132 subsidiaries were
probed to suffix DZ.

All 322 chapters also have their Chinese edition in the same list: 645
e-Legislation PDFs in total. The Chinese Cap 123 principal is in
`bd.legislation`, because `bd.buildings_ordinance` is pinned to the Cap 123
list; both labels belong to BD.

`emsd.ordinance_guidance` lists 22 EMSD documents its sweep cannot reach: the
14 regulatory regime leaflets (links written by JavaScript) and the earlier
wiring code editions (outside the content element). Earlier editions are titled
"superseded" so that downstream users can tell them from the current edition.

Further pages added to the sweeps: BD `resources/legal-matters`, FSD
`mini_storages` and `scaffolded_buildings`, EMSD `DCS_in_HK/guidelines_forms`.

The sweeps' signed-duplicate rule now requires a digit before `se`/`ov`
(`APP070se.pdf`). The earlier rule also dropped any file ending in "se" or "ov",
such as Labour's `FCO_Leaflet_Japanese.pdf` and `noise.pdf`. Across all 13
sweeps the change recovers 21 documents and still excludes BD's 243 signed
duplicates.

## Refresh

A consumer can check these PDFs for changes like any other file. A `HEAD`,
after the client-check handshake, returns the PDF's ETag and no body. A matching
stored ETag means the download can be skipped. A different ETag means the PDF
should be downloaded again; compare its SHA-256 to tell whether the content
actually changed. The site ignores `If-None-Match`, so compare the ETag itself.
A URL with no stored ETag has to be downloaded once to record one.

## Checking a change

1. Run `python -m pytest tests/test_legislation_inventory.py -q`.
2. Run `python main.py --crawler <source> --out ./local-data` for each affected
   source (`bd`, `emsd`, `fsd`, `labour`, `epd`, `wsd`, `devb`, `fehd`, `had`,
   `lands`, `pland`) and confirm the URLs in `local-data/latest/urls.jsonl`.
