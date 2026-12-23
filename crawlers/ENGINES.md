# Crawler engines

A page in `config/settings.yaml` or `config/settings.sg.yaml` names one of
these engines with `engine:` and needs no Python. Settings under the source
apply to every page; settings under the page override them. The list of
engines is in [engines.py](engines.py).

Start with the engine `scripts/recon_site.py` suggests. Each section below
gives a real configured page to copy from.

| Engine | Use when | Real example |
| --- | --- | --- |
| [`spider`](#spider) | No usable sitemap; follow links inside a section | `dsd.sewage_services_charging_scheme` |
| [`sitemap`](#sitemap) | The site has a sitemap; take every page under some paths | `bca.safety_and_standards` (SG) |
| [`collection_listing`](#collection_listing) | An Isomer listing (circulars) ships all items in the page | `sla.circulars` (SG) |
| [`content_pdfs`](#content_pdfs) | A fixed set of pages; record the documents on each | `bd.codes_and_references_sections` |
| [`document_list`](#document_list) | A reviewed, fixed list of PDFs with titles | `bd.legislation` |
| [`json_index`](#json_index) | A JSON index names the pages to visit | `wshc.codes_and_guidelines` (SG) |
| [`api_index`](#api_index) | The collection comes from a JSON API | `ema.circulars` (SG) |
| [`server_action`](#server_action) | A Next.js page loads its list through a server action | `parliament.bills_introduced` (SG) |
| [`flight_payload`](#flight_payload) | A Next.js page carries the whole list in its payload | `parliament.order_paper` (SG) |

Pacing settings for the network engines: `request_delay_seconds`,
`request_jitter_seconds`, `backoff_base_seconds` and `backoff_jitter_seconds`,
usually set once on the source. Keep the delay at 0.5 seconds or more for a
new source. The User-Agent, timeout and retry count come from the top-level
`http:` block and are the same for every source.

## spider

Starts from `start_urls`, follows links whose path starts with one of
`allowed_path_prefixes`, and records the documents it finds. It is bounded
three ways at once: `max_depth`, `max_pages` and the path allowlist.

```yaml
sewage_services_charging_scheme:
  engine: spider
  start_urls:
    - https://www.dsd.gov.hk/EN/SewageServicesChargingScheme/index.html
  allowed_path_prefixes: [/EN/SewageServicesChargingScheme]
  document_path_prefixes: [/uploads/page/SewageServicesChargingScheme/]
  document_extensions: [.pdf, .doc, .docx, .xls, .xlsx]
  max_depth: 3
  max_pages: 40
  emit_page_records: true        # also record the HTML pages themselves
```

Also: `allowed_hosts`, `document_hosts`, `external_document_hosts`,
`exclude_path_patterns`, `exclude_document_urls`, `content_element_id` (only
read links inside this element), `page_title_source`, `strip_document_query`,
`min_records`, `fail_on_truncation`.

## sitemap

Reads `sitemap_url` (following nested sitemaps), keeps the pages under
`path_prefixes`, and records the documents on each.

```yaml
bca:                              # source-level, shared by its pages
  sitemap_url: https://www1.bca.gov.sg/sitemap.xml
  content_element_id: main-content
  document_hosts: [www1.bca.gov.sg, isomer-user-content.by.gov.sg]
  pages:
    safety_and_standards:
      engine: sitemap
      path_prefixes: [/safety-and-standards/]
      exclude_path_patterns: ["^/safety-and-standards/enforcement-actions/"]
      max_pages: 200
```

Also: `document_path_prefixes`, `external_document_hosts`,
`document_extensions`, `strip_document_query`, `emit_page_records`,
`read_collection_payload`, `read_payload_documents`, `max_child_sitemaps`.

## collection_listing

For an Isomer collection page, which ships every item in its response even
when it shows ten per page.

```yaml
circulars:
  engine: collection_listing
  listing_urls: [https://www.sla.gov.sg/news/circulars/]
  emit_page_records: true
```

Also: `include_url_patterns`, `exclude_url_patterns`.

## content_pdfs

Visits each of `page_urls` and records the documents linked inside the
content element. No link following.

```yaml
codes_and_references_sections:
  engine: content_pdfs
  page_urls:
    - https://www.bd.gov.hk/en/resources/codes-and-references/pv-panel/index.html
    - https://www.bd.gov.hk/en/resources/codes-and-references/legal-matters/index.html
```

Also: `content_element_id`, `doc_extensions`, `url_prefix`,
`exclude_url_patterns`.

## document_list

No crawling: records a reviewed list of PDFs, each with its title. Hosts must
be listed in `document_hosts`.

```yaml
legislation:
  engine: document_list
  document_hosts: [www.elegislation.gov.hk]
  documents:
    - url: https://www.elegislation.gov.hk/hk/cap123!en.pdf
      title: Cap. 123 Buildings Ordinance
      publish_date: null         # optional
```

## json_index

Reads `index_url` (a JSON list), filters it by category, and visits the pages
it names, like `sitemap` does.

```yaml
codes_and_guidelines:
  engine: json_index
  index_url: https://www.tal.sg/wshc/api/tal/Resources/GetJsonWshcResourceList
  url_field: url
  date_field: date
  category_field: resourceChildTypeName
  include_categories: [Codes of Practice, WSH Guidelines]
  path_prefixes: [/wshc/resources/]
  max_pages: 300
```

Also: `exclude_categories`, and the `sitemap` settings.

## api_index

Calls each of `endpoints` (relative to `base_url`) and finds the records in
the JSON, whatever its shape.

```yaml
circulars:
  engine: api_index
  base_url: https://www.ema.gov.sg
  endpoints: [/graphql/execute.json/corporate/circularsPageList-query]
  found_on: https://www.ema.gov.sg/regulations-licences/regulatory-publications
```

Also: `url_field`, `url_template`, `title_fields`, `date_fields`,
`file_field`, `extra_file_fields`, `tolerate_statuses`.

## server_action

Replays a Next.js server action with a large page size, so one request
returns the whole list. `action_id` is a build hash: capture it from the
browser, and expect to update it when the site is rebuilt (the crawler fails
loudly when it goes stale).

See `parliament.bills_introduced` in `config/settings.sg.yaml`. Settings:
`action_id`, `form_fields`, `limit_field`, `offset_field`, `page_size`,
`filter_count`, and a `record:` block (`url_field`, `title_fields`,
`date_fields`).

## flight_payload

One GET; the list is read from the page's Next.js payload under
`payload_key`.

```yaml
order_paper:
  engine: flight_payload
  start_url: https://www.parliament.gov.sg/parliamentary-business/order-paper
  payload_key: initData
  label: Order Paper
  record:
    url_field: fileUrl
    title_fields: [fileTitle, filename_download]
    date_fields: [date]
```

## When no engine fits

Copy [template.py](template.py) to `crawlers/<source>/<page>.py` and follow
the steps at its top. A module with the same name as a page always wins over
the page's `engine:`; if both are present, the hygiene check requires them to
agree.
