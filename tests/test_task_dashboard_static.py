import re
from pathlib import Path

import yaml
from starlette.routing import Match

from main import app
from routers.jobs import HARVESTER_REGISTRY, load_job_config


ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "static"


def test_static_index_opens_the_harvest_task_dashboard() -> None:
    html = (STATIC / "index.html").read_text(encoding="utf-8")

    assert "url=/static/task-dashboard.html" in html
    assert 'window.location.replace("/static/task-dashboard.html")' in html


def test_every_address_the_pages_call_exists() -> None:
    called = {}
    for path in sorted([*STATIC.glob("*.html"), *STATIC.glob("*.js")]):
        text = path.read_text(encoding="utf-8")
        for address in re.findall(
            r"""["'`](/(?:jobs|run-|portal-review|collection-priorities)[^"'`?#\s]*)""", text
        ):
            # Parts filled in by the page, such as ${source}, can be any value.
            called.setdefault(re.sub(r"\$\{[^}]*\}", "x", address), path.name)

    # Harvester pages take their links and first steps from the settings files.
    for path in sorted((ROOT / "config").glob("*.yaml")):
        page = yaml.safe_load(path.read_text(encoding="utf-8")).get("page", {})
        addresses = [link["url"] for link in page.get("links", [])]
        addresses.append(page.get("prepare", {}).get("stream", ""))
        called.update({a: path.name for a in addresses if a.startswith("/")})

    def exists(address):
        scope = {"type": "http", "method": "GET", "path": address, "root_path": ""}
        return any(route.matches(scope)[0] != Match.NONE for route in app.routes)

    assert "/run-hdx-download-stream" in called
    assert len(called) > 20
    assert {address: page for address, page in called.items() if not exists(address)} == {}


def test_task_dashboard_runs_each_step_in_order() -> None:
    html = (STATIC / "task-dashboard.html").read_text(encoding="utf-8")

    for task in ("source-csvs", "triage", "reports", "lists"):
        assert f"runDashboardTask('{task}'" in html
        assert load_job_config(f"harvest-task-{task}")["type"] in HARVESTER_REGISTRY
        assert f'data-task-status="{task}"' in html
    steps = [
        "workflow-step-downloads",
        "workflow-step-inputs",
        "workflow-step-triage",
        "workflow-step-open-triage",
        "secondary-tools",
    ]
    positions = [html.index(f'id="{step}"') for step in steps]
    assert positions == sorted(positions)
    assert "loadCollectionFocus();" in html
    assert "loadFrequentHarvesters()" in html
