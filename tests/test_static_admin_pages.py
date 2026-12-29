"""Check the harvester pages, which are all built from one template."""

import asyncio
from pathlib import Path
import re

import pytest

from dashboard.harvest_task_dashboard import FREQUENT_HARVESTERS
from main import app
from routers import jobs
from routers.harvester_pages import OLD_PAGES, format_text


ROOT = Path(__file__).resolve().parents[1]
HARVESTER_PAGES = sorted(
    path.stem for path in (ROOT / "config").glob("*.yaml") if "\npage:\n" in path.read_text("utf-8")
)
DASHBOARD_HTML = (ROOT / "static" / "task-dashboard.html").read_text(encoding="utf-8")
# The dashboard page loads this list from the server.
FREQUENT_PAGES = {harvester["static_page"]["url"] for harvester in FREQUENT_HARVESTERS}


def get(address: str) -> tuple[int, dict, str]:
    """Ask the app for one page, without starting a server."""
    sent = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        sent.append(message)

    scope = {
        "type": "http",
        "method": "GET",
        "path": address,
        "root_path": "",
        "query_string": b"",
        "headers": [],
    }
    asyncio.run(app(scope, receive, send))
    headers = {name.decode(): value.decode() for name, value in sent[0]["headers"]}
    body = b"".join(message.get("body", b"") for message in sent[1:])
    return sent[0]["status"], headers, body.decode()


def page(job_id: str) -> str:
    status, _, html = get(f"/harvesters/{job_id}")
    assert status == 200
    return html


@pytest.mark.parametrize("job_id", HARVESTER_PAGES)
def test_each_harvester_page_runs_its_own_job(job_id) -> None:
    html = page(job_id)

    assert f'data-stream="/jobs/{job_id}/stream"' in html
    assert 'id="run-button"' in html
    assert jobs.load_job_config(job_id)["type"] in jobs.HARVESTER_REGISTRY
    # Every option the page sends must be one that the harvester accepts.
    names = set(re.findall(r'<(?:input|select)[^>]* name="([^"]+)"', html))
    assert names <= jobs.HARVEST_OPTIONS.get(jobs.load_job_config(job_id)["type"], set())
    # No setting was left out or left unformatted.
    assert "`" not in html
    assert "](" not in html
    assert "<li></li>" not in html


def test_dashboard_links_open_existing_pages() -> None:
    links = set(re.findall(r'href="(/(?:static|harvesters)/[^"#?]+)', DASHBOARD_HTML))
    links |= FREQUENT_PAGES

    assert [link for link in sorted(links) if get(link)[0] != 200] == []
    assert {f"/harvesters/{job_id}" for job_id in HARVESTER_PAGES} <= links


def test_old_page_addresses_open_the_new_pages() -> None:
    assert OLD_PAGES["pasda-metadata"] == "pasda"
    for old_name, job_id in OLD_PAGES.items():
        _, headers, _ = get(f"/static/{old_name}.html")
        assert headers["location"] == f"/harvesters/{job_id}"
        assert job_id in HARVESTER_PAGES


def test_jobs_without_a_page_are_not_found() -> None:
    assert get("/harvesters/harvest-task-triage")[0] == 404
    assert get("/harvesters/missing")[0] == 404


def test_page_text_is_escaped_and_formatted() -> None:
    assert format_text("Open `a_b.csv` & [this](https://example.org/x) **now** <b>") == (
        'Open <code>a_b.csv</code> &amp; <a href="https://example.org/x">this</a> '
        "<strong>now</strong> &lt;b&gt;"
    )


def test_ogm_pages_offer_their_repositories() -> None:
    aardvark = page("ogm-aardvark")
    for repository in jobs.load_ogm_repo_options():
        assert f'<option value="{repository["repository"]}"' in aardvark
    assert 'value="edu.utexas" selected' in aardvark
    assert 'name="preserve_source_metadata"' in aardvark
    assert "local_json" not in aardvark

    wisconsin = page("ogmWisc")
    assert 'name="github_repo" value="edu.wisc"' in wisconsin
    assert "preserve_source_metadata" not in wisconsin


def test_pages_keep_their_extra_steps() -> None:
    assert 'data-stream="/run-hdx-download-stream"' in page("hdx")
    assert re.search(r'name="date_added_on_or_after" type="date" required', page("umedia"))
    assert 'name="test_run"' in page("arcgis")
    assert "/static/pasda-s3.js" in page("pasda")
    assert 'id="pasda-s3-workflow"' in page("pasda")


def test_arcgis_page_links_to_guide_and_reports() -> None:
    html = page("arcgis")
    guide_markdown = (ROOT / "static" / "arcgis.md").read_text(encoding="utf-8")

    assert "github.com/geobtaa/harvest-operations/blob/main/static/arcgis.md" in html
    assert "/jobs/harvest-task-dashboard/reports/py_arcgis_hub" in html
    assert "## Quick start" in guide_markdown
    assert "## Troubleshooting" in guide_markdown
    assert "Updating the registries alone does not create a" in guide_markdown
    assert "dashboard history entry" in guide_markdown
