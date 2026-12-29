"""Check the home page and its list of harvesters."""

import asyncio
from pathlib import Path
import re
from types import SimpleNamespace

import pandas as pd
import pytest

from dashboard import harvester_list
from dashboard.harvest_task_dashboard import HarvestTaskDashboardJob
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
        assert f"/static/{source}-curation-pipeline.html" in html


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
