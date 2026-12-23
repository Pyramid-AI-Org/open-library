## What this changes

<!-- One or two sentences. Which source or crawler, and why. -->

## Type of change

- [ ] New source or new pages for an existing source
- [ ] Fix to a crawler or to the catalogue
- [ ] Tests, CI or tooling
- [ ] Documentation or the viewer in `docs/`

## How I checked it

<!-- For a source change, paste the command and how many URLs it found. -->

- [ ] `python -m pytest tests -q` passes
- [ ] `python scripts/check_hygiene.py` passes
- [ ] For a source change: ran `python main.py --crawler <source>.<crawler> --out ./local-data`, then `scripts/validate_records.py` and `scripts/verify_coverage.py` on `local-data/latest/urls.jsonl`

## Checklist

- [ ] Every new URL is a public page or document on an official government or regulatory website: no login, paywall or personal data.
- [ ] Nothing gets around a block: no disguised user agent, proxy, CAPTCHA solving or replayed cookies. See [SECURITY.md](https://github.com/Pyramid-AI-Org/open-library/blob/main/SECURITY.md).
- [ ] A new source has a `sources/<hk|sg>-<source>/scope.yaml` and an offline test (`scripts/record_fixtures.py`).
- [ ] No client names, internal ticket numbers, private repository names or secrets in the code, the PR text or the commit messages.
