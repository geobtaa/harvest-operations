"""Check the home page and its list of harvesters."""

import asyncio
from pathlib import Path
import re
from types import SimpleNamespace

import pandas as pd
import pytest

from dashboard import harvester_list
from dashboard.harvest_task_dashboard import HarvestTaskDashboardJob
from dashboard.retrospective_page import link_check_actions
from routers import home
from routers.jobs import HARVESTER_REGISTRY, load_job_config
from tests.page_helpers import get


@pytest.fixture
def job(tmp_path) -> HarvestTaskDashboardJob:
    """A dashboard with its own reports and harvest records."""

    def report(source, name, rows):
        folder = tmp_path / source
        folder.mkdir(exist_ok=True)
        pd.DataFrame(rows).to_csv(folder / name, index=False)

    old = [{"Code": "a", "Harvest Run": "error"}]
    report("arcgis", "2026-06-01_arcgis_report.csv", old)
    runs = [("a", "success"), ("b", "error"), ("TOTAL", "success: 1; error: 1")]
    report(
        "arcgis",
        "2026-06-10_arcgis_report.csv",
        [{"Code": code, "Harvest Run": run} for code, run in runs],
    )
    report("ckan", "2026-06-03_ckan_report.csv", [{"Code": "a", "Harvest Run": "success"}])
    report(
        "standalone",
        "2026-06-06_standalone_websites_report.csv",
        [{"Run Date": "2026-06-06", "Sites Checked": 102, "Broken Links": 13}],
    )
    pd.DataFrame(
        [
            ("harvest_99-1400", "py_hdx", "2026-06-30"),
            ("harvest_20d-0003", "py_ogm_aardvark", "2025-12-31"),
            ("harvest_20d-0006", "py_ogm_aardvark", "2026-07-05"),
            ("harvest_17d-01", "", ""),
        ],
        columns=["ID", "Harvest Workflow", "Last Harvested"],
    ).to_csv(tmp_path / "harvest-records.csv", index=False)
    return HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(tmp_path / "harvest-records.csv"),
            "arcgis_reports_dir": str(tmp_path / "arcgis"),
            "socrata_reports_dir": str(tmp_path / "socrata"),
            "ckan_reports_dir": str(tmp_path / "ckan"),
            "standalone_websites_reports_dir": str(tmp_path / "standalone"),
        }
    )


def test_harvester_list_shows_last_runs_and_results(job) -> None:
    groups = harvester_list.build_harvester_list(job)
    rows = {row["label"]: row for group in groups.values() for row in group}

    def last_run(label):
        return rows[label]["last_run"], rows[label]["result"]

    assert last_run("ArcGIS Hub") == ("Jun 10, 2026", "1 of 2 sites had errors")
    assert rows["ArcGIS Hub"]["warning"] == "1 failed"
    assert rows["CKAN"]["warning"] == ""
    assert last_run("CKAN") == ("Jun 3, 2026", "1 of 1 sites harvested")
    assert last_run("Standalone Websites") == ("Jun 6, 2026", "13 of 102 links broken")
    assert last_run("HDX") == ("Jun 30, 2026", "")
    assert rows["HDX"]["record_url"] == (
        "https://geomg.lib.umn.edu/admin/documents/harvest_99-1400/edit"
    )
    # The latest of several sources, and none where nothing is recorded.
    assert last_run("OpenGeoMetadata Aardvark") == ("Jul 5, 2026", "")
    assert rows["OpenGeoMetadata Aardvark"]["note"] == "latest of 2 sources"
    for label in ("Socrata", "Oregon Digital Maps", "PASDA Metadata Directory", "Chicago Luna"):
        assert last_run(label) == ("", "")


def test_link_check_reports_name_the_broken_links(job, monkeypatch) -> None:
    folder = job.standalone_websites_reports_dir
    pd.DataFrame(
        [["2026-07-01", 40, 1]], columns=["Run Date", "Sites Checked", "Broken Links"]
    ).to_csv(folder / "2026-07-01_standalone_websites_report.csv", index=False)
    pd.DataFrame(
        [["a", "Slow site", "https://slow.example.org", "HTTP 500"]],
        columns=["ID", "Title", "Identifier", "Reason"],
    ).to_csv(folder / "2026-07-01_standalone_websites_broken_links.csv", index=False)
    monkeypatch.setattr(home, "HarvestTaskDashboardJob", lambda config: job)

    def last_result():
        return harvester_list.last_run_from_report(job, "standalone-websites")["result"]

    status, _, html = get("/standalone-website-reports")

    assert status == 200
    assert html.index("Jul 1, 2026") < html.index("Slow site") < html.index("Jun 6, 2026")
    assert "(HTTP 500)" in html
    assert last_result() == "1 of 40 links broken"
    # A link that a person marked as working is no longer counted.
    broken_links = folder / "2026-07-01_standalone_websites_broken_links.csv"
    pd.read_csv(broken_links).assign(Reviewed="Works 2026-07-02").to_csv(broken_links, index=False)
    assert last_result() == "40 of 40 links work"
    assert "Broken Links: 0" in link_check_actions(job)[0]["details"]
    assert "Checked by hand: Works 2026-07-02" in get("/standalone-website-reports")[2]
    # Older reports have only the counts.
    assert html.count("did not save the names") == 1


def test_harvester_list_works_without_harvest_records(job) -> None:
    job.harvest_records_path.unlink()
    groups = harvester_list.build_harvester_list(job)

    assert groups["Regular"][0]["last_run"] == "Jun 10, 2026"


def test_home_page_has_each_section_and_task() -> None:
    status, _, html = get("/")

    assert status == 200
    for section in ("triage", "report", "harvest", "curate"):
        assert f'<section id="{section}"' in html
    tasks = re.findall(r'data-task="([^"]+)"', html)
    assert tasks == ["source-csvs", "triage", "reports", "lists"]
    for task in tasks:
        assert load_job_config(f"harvest-task-{task}")["type"] in HARVESTER_REGISTRY
    for source in ("arcgis", "ckan", "socrata"):
        assert f"/curation/{source}" in html


def test_harvester_list_page_shows_every_harvester() -> None:
    home_html = get("/")[2]
    harvesters_html = get("/harvesters")[2]

    assert 'href="/harvesters"' in home_html
    for group in harvester_list.HARVESTERS.values():
        for harvester in group:
            assert f'href="{harvester["url"]}"' in home_html
            assert f'href="{harvester["url"]}"' in harvesters_html


def test_old_home_addresses_open_the_home_page() -> None:
    for address in ("/static/task-dashboard.html", "/static/index.html"):
        assert get(address)[1]["location"] == "/"


def test_missing_local_file_is_explained(monkeypatch) -> None:
    def missing(*_, **__):
        raise FileNotFoundError(2, "No such file", "inputs/harvest-records.csv")

    monkeypatch.setattr(HarvestTaskDashboardJob, "render_dashboard_view", missing)
    address = "/jobs/harvest-task-dashboard/view"

    status, _, body = get(address)
    assert status == 404
    assert "harvest-records.csv is not on this computer" in body
    assert "<h1>File not found</h1>" in get(address, accept="text/html")[2]


def test_pages_link_back_to_the_home_page() -> None:
    static = Path("static")
    for page in static.glob("*.html"):
        assert re.search(r'href="/"', page.read_text(encoding="utf-8")), page.name


def test_missing_file_message_keeps_a_harvesters_own_words() -> None:
    request = SimpleNamespace(headers={})
    response = asyncio.run(home.missing_file(request, FileNotFoundError("Run step 1 first.")))
    assert b"Run step 1 first." in response.body


def test_retrospective_report_links_open_the_saved_copy() -> None:
    status, headers, _ = get("/harvest-operations/2026-12-28/workflows/py-arcgis-hub/")

    assert status == 307
    assert headers["location"] == "/reports/2026-12-28_harvest-task-dashboard-py-arcgis-hub.html"
