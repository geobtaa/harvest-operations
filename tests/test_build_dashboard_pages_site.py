from datetime import date
from pathlib import Path
import json

from dashboard.build_pages_site import build_pages_site, render_collection_cycles_page


def test_build_pages_site_publishes_current_reports_and_workflow_histories(tmp_path: Path) -> None:
    reports_dir = tmp_path / "reports"
    output_dir = tmp_path / "site"
    reports_dir.mkdir()

    report_files = {
        "harvest-task-dashboard-institutions.html": "<html><body>institutions</body></html>",
        "harvest-task-dashboard-map-collections.html": "<html><body>maps</body></html>",
        "harvest-task-dashboard-standalone-websites.html": "<html><body>standalone</body></html>",
        "harvest-task-dashboard-review.html": "<html><body>triage</body></html>",
        "harvest-task-dashboard-todo.html": "<html><body>todo</body></html>",
        "harvest-task-dashboard-retrospective.html": "<html><body>retrospective</body></html>",
        "2026-03-30_harvest-task-dashboard-py-arcgis-hub.html": (
            "<html><head><title>ArcGIS Hubs Harvest Report - 2026-03-30</title></head>"
            "<body>arcgis-2026-03-30</body></html>"
        ),
        "2026-04-01_harvest-task-dashboard-py-arcgis-hub.html": (
            "<html><head><title>ArcGIS Hubs Harvest Report - 2026-04-01</title></head>"
            "<body>arcgis-2026-04-01</body></html>"
        ),
        "2026-04-04_harvest-task-dashboard-py-arcgis-hub.html": (
            "<html><head><title>ArcGIS Hubs Harvest Report - 2026-04-01</title></head>"
            "<body><span>Harvest report date</span><strong>2026-04-01</strong>"
            "arcgis-2026-04-01-refreshed</body></html>"
        ),
        "2026-04-01_harvest-task-dashboard-py-ckan.html": (
            "<html><head><title>CKAN Harvest Report - 2026-04-01</title></head>"
            "<body>ckan-2026-04-01</body></html>"
        ),
    }
    for filename, contents in report_files.items():
        reports_dir.joinpath(filename).write_text(contents, encoding="utf-8")

    build_pages_site(reports_dir, output_dir, collection_cycles_path=None)

    index_html = output_dir.joinpath("index.html").read_text(encoding="utf-8")
    arcgis_reports_html = output_dir.joinpath("workflows/py-arcgis-hub/index.html").read_text(
        encoding="utf-8"
    )

    assert 'href="latest/institutions/"' in index_html
    assert 'href="latest/map-collections/"' in index_html
    assert 'href="latest/standalone-websites/"' in index_html
    assert 'href="latest/triage/"' in index_html
    assert 'href="latest/to-do/"' in index_html
    assert 'href="latest/retrospective/"' in index_html
    assert 'href="workflows/py-arcgis-hub/"' in index_html
    assert 'href="workflows/py-ckan/"' in index_html
    assert "Browse the archive" not in index_html
    assert "Published Report Dates" not in index_html

    assert output_dir.joinpath("latest/retrospective/index.html").read_text(encoding="utf-8") == (
        "<html><body>retrospective</body></html>"
    )
    assert output_dir.joinpath("latest/institutions/index.html").read_text(encoding="utf-8") == (
        "<html><body>institutions</body></html>"
    )
    assert "March 30, 2026" in arcgis_reports_html
    assert 'href="../../2026-04-01/workflows/py-arcgis-hub/"' in arcgis_reports_html
    assert arcgis_reports_html.count("April 1, 2026") == 1
    assert output_dir.joinpath("2026-04-01/workflows/py-arcgis-hub/index.html").read_text(
        encoding="utf-8"
    ).endswith("arcgis-2026-04-01-refreshed</body></html>")
    assert not output_dir.joinpath("archive/index.html").exists()
    assert not output_dir.joinpath("2026-04-01/retrospective/index.html").exists()


def test_build_pages_site_requires_dashboard_html(tmp_path: Path) -> None:
    reports_dir = tmp_path / "reports"
    output_dir = tmp_path / "site"
    reports_dir.mkdir()
    reports_dir.joinpath("README.txt").write_text("not a report", encoding="utf-8")

    try:
        build_pages_site(reports_dir, output_dir, collection_cycles_path=None)
    except ValueError as exc:
        assert "No dashboard HTML files" in str(exc)
    else:
        raise AssertionError("Expected ValueError when no dashboard reports are present")


def test_build_pages_site_publishes_current_collection_cycle(tmp_path: Path) -> None:
    reports_dir = tmp_path / "reports"
    output_dir = tmp_path / "site"
    reports_dir.mkdir()
    reports_dir.joinpath("harvest-task-dashboard-review.html").write_text(
        "<html><body>triage</body></html>", encoding="utf-8"
    )
    cycle_path = tmp_path / "collection_cycles.json"
    cycle_path.write_text(
        json.dumps(
            {"cycles": [{
                "title": "Collection Cycles — Q3–Q4 2026",
                "start": "2026-07-01",
                "end": "2026-12-31",
                "last_updated": "October 5, 2026",
                "introduction": "A shared view of current priorities.",
                "focus_areas": [
                    {
                        "title": "Map collection health",
                        "period": "August–December 2026",
                        "goal": "Improve access.",
                        "status": "active",
                        "items": ["Evaluate existing maps."],
                        "outcome": "Stronger collections.",
                    },
                    {
                        "title": "Urban Base Layers",
                        "period": "July–December 2026",
                        "goal": "Fill geographic gaps.",
                        "workstreams": [
                            {
                                "title": "Cohort 3",
                                "period": "October–December 2026",
                                "status": "complete",
                                "items": ["Archive datasets."],
                            },
                            {
                                "title": "Partner response",
                                "status": "waiting",
                                "items": ["Follow up with the partner."],
                            }
                        ],
                    },
                ],
            }]}
        ),
        encoding="utf-8",
    )

    build_pages_site(reports_dir, output_dir, cycle_path)

    index_html = output_dir.joinpath("index.html").read_text(encoding="utf-8")
    priorities_html = output_dir.joinpath("priorities/index.html").read_text(encoding="utf-8")

    assert 'href="priorities/#cycle-2026-07-01"' in index_html
    assert "Map collection health" in index_html
    assert "Current: Q3–Q4 2026" in priorities_html
    assert "A shared view of current priorities." in priorities_html
    assert "July-December 2026" in priorities_html
    assert "updated October 5, 2026" in priorities_html
    assert "Evaluate existing maps." in priorities_html
    assert "Cohort 3" in priorities_html
    assert "Archive datasets." in priorities_html
    assert 'class="pill pill--active">Active</span>' in index_html
    assert 'class="pill pill--active">Active</span>' in priorities_html
    assert 'class="pill pill--complete">Complete</span>' in priorities_html
    assert 'class="pill pill--waiting">Waiting</span>' in priorities_html
    assert 'href="../"' in priorities_html
    assert 'src="static/BTAA-Geospatial-logo.png"' in index_html
    assert 'src="../static/BTAA-Geospatial-logo.png"' in priorities_html
    assert output_dir.joinpath("static/BTAA-Geospatial-logo.png").is_file()


def test_the_newest_cycles_come_first_and_past_ones_are_folded() -> None:
    areas = [{"title": "Maps", "status": "active", "items": ["✓ Review.", "Fix."]}]
    cycles = [
        {"title": f"Collection Cycles — {name}", "start": start, "end": end, "focus_areas": areas}
        for name, start, end in [
            ("A", "2026-01-01", "2026-06-30"),
            ("B", "2026-07-01", "2026-12-31"),
            ("C", "2027-01-01", "2027-03-31"),
        ]
    ]
    html = render_collection_cycles_page(cycles, today=date(2026, 9, 1))

    places = [html.index(text) for text in ("Next: C", "Current: B", "<details", "Past: A")]
    assert places == sorted(places)
    assert '<li class="done">Review.</li>' in html
    assert "<li>Fix.</li>" in html
