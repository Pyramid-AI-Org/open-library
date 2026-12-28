# Security policy

## Reporting a vulnerability

Please report security problems privately, not in a public issue or pull
request.

Use GitHub's private reporting form:
<https://github.com/Pyramid-AI-Org/open-library/security/advisories/new>
(the **Security** tab, then **Report a vulnerability**). Only the maintainers
can see the report.

Please include what you found, where (file, workflow or URL), how to reproduce
it, and what an attacker could do with it. We aim to acknowledge a report
within 5 working days and will keep you updated until it is fixed. With your
permission, we will credit you when the fix is published.

Things worth reporting include:

- a way to run code or read secrets through the GitHub Actions workflows,
  for example from a pull request opened from a fork;
- a credential, token or private data committed to the repository or the
  `data` branch;
- a way to make the viewer in `docs/` run script from crawled data;
- a crawler that could be made to fetch from or send data to somewhere it
  should not.

There is no paid bug bounty.

## Supported versions

Only the `main` branch and the catalogue currently published on the `data`
branch are supported. Fixes are not back-ported.

## How the repository protects itself

- CI runs pull requests with a read-only token and no repository secrets, so
  code from a fork cannot reach credentials. The one workflow that uses
  `pull_request_target`, `pr-label.yml`, needs it only to add a label: it
  checks out the base branch, reads the list of changed file names, and never
  runs code from the pull request. A test fails if that changes.
- Every pull request runs `scripts/check_hygiene.py`, which fails on
  credential-like strings and blocklisted internal terms.
- The `data` branch is written by the crawl workflows, which run on a daily
  schedule or when a maintainer starts them.

## Crawling ethics

The crawlers read public government websites, so they must behave as a polite,
honest visitor. Every crawler in this repository follows these rules, and new
ones must too:

- **Identify ourselves.** Every request carries the user agent
  `OpenLibraryCrawler/0.1 (+https://github.com/Pyramid-AI-Org/open-library)`,
  set in `config/settings*.yaml`. Never disguise a crawler as a browser or
  another client.
- **Respect `robots.txt`.** A source's `robots.txt` is checked when the
  source is scoped, and pages it disallows are not added. The crawlers do not
  yet re-check it on every run, so a site that tightens its rules must be
  reviewed again.
- **Never get around a block.** If a site answers with a bot challenge, a
  CAPTCHA, a login or a `403`, the source is disabled and the reason is
  recorded in its settings or scope file. Rotating user agents or IP
  addresses, using proxies to hide where requests come from, solving
  challenges and replaying session cookies are not allowed.
- **Go gently.** Crawlers wait between requests (`request_delay_seconds`,
  0.5 seconds by default, plus jitter), retry a few times with back-off, and
  stop at their page budget. The crawl runs once a day.
- **Public material only.** Nothing behind a login, paywall or licence, and
  no personal data.

If you run a website we crawl and want us to slow down or stop, open an issue
or use the private reporting form above, and we will act on it.
