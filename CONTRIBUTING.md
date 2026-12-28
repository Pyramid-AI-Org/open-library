# Contributing to Open Library

Open Library is a public catalogue of Hong Kong and Singapore government
documents. Its crawlers visit official websites and record where each document
lives: its URL, title and a little metadata. Contributions of new sources, fixes
for broken crawlers and corrections to the catalogue are all welcome.

You do not need to write code to help. If a regulator, circular or code of
practice is missing, or a listed document is out of date, open an issue with
the form for it.

## What belongs here

**In scope**

- Crawlers for **public** government, statutory and regulatory websites in
  Hong Kong and Singapore.
- Lists of public document URLs (PDF, Word, Excel and web pages) with their
  titles and dates.
- Scope files (`sources/*/scope.yaml`) that explain what a source collects
  and why.
- Fixes to the crawlers, the tests, the viewer in `docs/` and the
  documentation.

**Out of scope**

- **Processing the documents.** Downloading, OCR, text extraction, chunking,
  embedding and search all happen outside this repository. Crawlers here
  record URLs and metadata only.
- **Anything that is not freely public:** pages behind a login, paywall or
  licence, proprietary standards, and private or personal files.
- **Getting around a block.** If a site answers with a bot challenge, a
  CAPTCHA or a `403`, or its `robots.txt` disallows the pages, the source is
  disabled and the reason is recorded. See [SECURITY.md](SECURITY.md).
- **Client or customer attribution.** Do not say who asked for a source or
  who uses it. Describe a source by what it is ("Cap 123 Buildings Ordinance
  PDFs"), not by who wanted it.
- **Internal references.** Do not mention private repositories, internal
  ticket numbers or internal services. CI checks for these; see
  [The hygiene check](#the-hygiene-check).

## Adding a source

Most sources need **no Python at all**: a scope file, a few lines of settings
and a recorded test. Each step has a script.

1. **Survey the site.**

   ```bash
   python scripts/recon_site.py https://www.example.gov.hk/en/
   ```

   It checks `robots.txt` (and stops if the site disallows us), reads the
   sitemap, recognises the platform, groups the pages into sections with a
   document count for each, flags sections that are probably out of scope,
   and suggests an engine.

2. **Write a scope file** at `sources/<hk|sg>-<source>/scope.yaml`, following
   the existing ones and [onboarding-pattern.md](onboarding-pattern.md). It
   says what will be collected, what is left out and why, and the counts the
   survey measured. A maintainer reviews the scope and sets
   `status: approved`.

3. **Configure the crawler** under `crawlers.<source>.pages` in
   [config/settings.yaml](config/settings.yaml) (Hong Kong) or
   [config/settings.sg.yaml](config/settings.sg.yaml) (Singapore), naming a
   shared engine:

   ```yaml
   example:
     label: "Example Department"
     pages:
       codes_of_practice:              # one page per scope row
         engine: spider
         start_urls: ["https://www.example.gov.hk/en/codes/index.html"]
         allowed_path_prefixes: ["/en/codes/"]
         max_depth: 2
   ```

   The engines are `spider`, `sitemap`, `collection_listing`, `content_pdfs`,
   `document_list`, `json_index`, `api_index`, `server_action` and
   `flight_payload`. [crawlers/ENGINES.md](crawlers/ENGINES.md) says when to
   use each one and gives a real configured page to copy.
   Only when no engine fits, copy [crawlers/template.py](crawlers/template.py)
   to `crawlers/<source>/<page>.py` and follow the steps in it.

4. **Run it and check the output.**

   ```bash
   python main.py --crawler example.codes_of_practice --out ./local-data
   python scripts/validate_records.py local-data/latest/urls.jsonl
   python scripts/verify_coverage.py local-data/latest/urls.jsonl sources/hk-example/scope.yaml
   python scripts/check_links.py local-data/latest/urls.jsonl
   ```

   `validate_records.py` checks every record's fields and that each URL is
   on a government domain, a host named in the settings, or linked from an
   official page. `verify_coverage.py` compares the run with the scope file.
   `check_links.py` opens a sample of the URLs and checks that a `.pdf` is
   really a PDF. (Add `--settings config/settings.sg.yaml` to the first three
   commands for a Singapore source.)

5. **Record an offline test.**

   ```bash
   python scripts/record_fixtures.py example.codes_of_practice
   ```

   This saves the pages the crawler read under `tests/fixtures/recorded/`,
   and `pytest` then replays them on every run with no network. Commit the
   folder. A hand-written test can use the same replay pieces from
   [crawlers/testing.py](crawlers/testing.py).

## Running the tests

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r crawlers/requirements.txt pytest

python -m pytest tests -q              # every offline test
python scripts/check_hygiene.py        # the check CI runs on each PR
```

The tests never touch the network. To try a crawler against the live site:

```bash
python main.py --crawler <source>.<crawler> --out ./local-data
```

The URLs it found are in `local-data/latest/urls.jsonl`. Git already ignores
`local-data/`.

## The hygiene check

Every pull request runs `scripts/check_hygiene.py`. It fails when the files,
the PR title, the description, the branch name or a commit message contain:

- a term from the blocklist (client names, internal ticket IDs, private
  repository or service names), which is stored as hashes so the list does
  not reveal them;
- something that looks like a password, token or key;
- a settings or scope file that does not parse or misses required keys, a
  page with neither an `engine` nor a module, an unknown engine name, or a
  scope row with no matching page in the settings.

If it flags something, remove or reword it. Never commit secrets: CI does not
need any.

## Pull requests

Each pull request is labelled automatically:

- **`low-risk/declarative`**: only settings, scope files, recorded fixtures
  or docs changed.
- **`crawler-code`**: Python, a workflow or a dependency changed. These get a
  closer review.

When a pull request changes a source, the **Check changed sources** job
crawls the changed pages live and runs the record, link and coverage checks
above. Its report is in the job summary. It is not a required check, because
government sites sometimes block cloud servers, but a reviewer will read it.

- Keep each PR to one source or one fix.
- Describe what changed and how you checked it. The PR template lists what
  reviewers look for.
- CI must pass, and a maintainer must approve, before merging.

## How the catalogue is used

The daily crawl publishes the catalogue to the `data` branch as
`data/latest/urls.jsonl` (Singapore: `data/sg/latest/urls.jsonl`), and the
viewer at <https://open-library.pyramid-ai.com/> displays it.

Anyone may use the catalogue under its licence. Each downstream user decides
for itself which sources to take in and how. Adding a source here does not
add it to anyone else's system, and removing one does not delete anything
they already hold.

## Licence

By contributing, you agree that your contribution is licensed under the
licences in [NOTICE](NOTICE): the Apache License 2.0 for code and CC BY 4.0
for catalogue data.
