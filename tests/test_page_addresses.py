import re
from pathlib import Path

import yaml
from starlette.routing import Match

from main import app
from tests.page_helpers import get


ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "static"


def test_browsers_check_for_new_styles_and_scripts() -> None:
    status, headers, _ = get("/static/dashboard.css")
    assert (status, headers["cache-control"]) == (200, "no-cache")


def test_every_address_the_pages_call_exists() -> None:
    called = {}
    for path in sorted([*STATIC.glob("*.html"), *STATIC.glob("*.js"), *(ROOT / "templates").rglob("*.html")]):
        # Parts filled in by a template, such as {{ job_id }}, can be any value.
        text = re.sub(r"\{\{.*?\}\}", "x", path.read_text(encoding="utf-8"))
        for address in re.findall(
            r"""["'`](/(?:jobs|run-|arcgis-portal-check|collection-priorities|collection-cycles|curation/)[^"'`?#\s]*)""", text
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
