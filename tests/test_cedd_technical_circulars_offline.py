"""Offline tests for the CEDD Technical Circulars crawler.

CEDD circular numbers use serial/year (for example 03/2023 is the 3rd circular
of 2023, not March 2023). Publication dates must come from actual dates embedded
in the PDF filename, or remain None when no issue date is present.
"""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import yaml

import crawlers.cedd.cedd_technical_circulars as cedd_tc
from crawlers.base import RunContext

PAGE_URL = "https://www.cedd.gov.hk/eng/publications/technical-circulars/index.html"

SAMPLE_HTML = """<!DOCTYPE html>
<html><body>
<table class="colortable tendertbl">
  <tr><th>Circular No.</th><th>Title</th></tr>
  <tr>
    <td>03/2023</td>
    <td><a href="/filemanager/technicalcirculars/eng/upload/1048/CEDD%20TC%202023_03%20(clean)--2023_06_12.pdf">Technical Audits on Works Contracts</a></td>
  </tr>
  <tr>
    <td>05/2020</td>
    <td><a href="/filemanager/technicalcirculars/eng/upload/1034/CEDD%20TC%202020_05_200630.pdf">Crisis Management</a></td>
  </tr>
  <tr>
    <td>04/2021</td>
    <td><a href="/filemanager/technicalcirculars/eng/upload/1040/CEDD%20TC%202021_04_211119%20ALL.pdf">Restrictions on Hand-dug Caissons</a></td>
  </tr>
  <tr>
    <td>02/2024</td>
    <td><a href="/filemanager/technicalcirculars/eng/upload/1050/CEDD%20TC%202024_02%20with%20appendices-240305%20Clean.pdf">Simplified Tendering</a></td>
  </tr>
  <tr>
    <td>02/2025</td>
    <td><a href="/filemanager/technicalcirculars/eng/upload/1051/250313_CEDD%20TC%2002_2025.pdf">Digital Map Procedures</a></td>
  </tr>
  <tr>
    <td>07/2022</td>
    <td><a href="/filemanager/technicalcirculars/eng/upload/1045/CEDD%20TC%202022_07%20fr%202022_10_12.pdf">Environmental Consultants</a></td>
  </tr>
  <tr>
    <td>02/2022</td>
    <td><a href="/filemanager/technicalcirculars/eng/upload/1042/CEDD%20TC%202022_02%20fr%202020_06.pdf">Reporting of Incidents on CEDD Works Sites</a></td>
  </tr>
  <tr>
    <td>26/2004</td>
    <td><a href="/filemanager/technicalcirculars/eng/upload/2/tc_26_04.pdf">Contingency Plan and Risk Assessment</a></td>
  </tr>
  <tr>
    <td>01/2025</td>
    <td><a href="/filemanager/technicalcirculars/eng/upload/1046/CEDD%20TC%202025_01%20(Clean).pdf">Review of Technical Circulars</a></td>
  </tr>
</table>
</body></html>
"""


def test_cedd_technical_circulars_publish_dates(monkeypatch) -> None:
    settings = yaml.safe_load(
        (Path(__file__).resolve().parents[1] / "config" / "settings.yaml").read_text(
            encoding="utf-8"
        )
    )
    ctx = RunContext(
        settings=settings,
        started_at_utc="2026-12-30T00:00:00+00:00",
        run_date_utc="2026-12-30",
        source_id="cedd",
        source_label="Civil Engineering and Development Department",
    )

    monkeypatch.setattr(
        cedd_tc,
        "_get_with_retries",
        lambda *_args, **_kwargs: SimpleNamespace(text=SAMPLE_HTML),
    )

    records = cedd_tc.Crawler().crawl(ctx)
    by_circular = {r.meta["circular_no"]: r for r in records}

    assert set(by_circular) == {
        "03/2023",
        "05/2020",
        "04/2021",
        "02/2024",
        "02/2025",
        "07/2022",
        "02/2022",
        "26/2004",
        "01/2025",
    }

    # Exact dates embedded in filenames are preserved accurately.
    assert by_circular["03/2023"].publish_date == "2023-06-12"
    assert by_circular["05/2020"].publish_date == "2020-06-30"
    assert by_circular["04/2021"].publish_date == "2021-11-19"
    assert by_circular["02/2024"].publish_date == "2024-03-05"
    assert by_circular["02/2025"].publish_date == "2025-03-13"
    assert by_circular["07/2022"].publish_date == "2022-10-12"

    # Circulars without an issue date in the filename must remain None,
    # never fabricating a month from the serial number (e.g. 02/2022 != Feb 1).
    assert by_circular["02/2022"].publish_date is None
    assert by_circular["26/2004"].publish_date is None
    assert by_circular["01/2025"].publish_date is None
