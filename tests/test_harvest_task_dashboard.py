import os
from pathlib import Path

import pandas as pd
import pytest

from dashboard.harvest_task_dashboard import (
    HARVEST_WORKFLOW_STATIC_PAGES,
    HarvestTaskDashboardJob,
)


def test_harvest_task_dashboard_links_ckan_workflow_to_static_page() -> None:
    assert HARVEST_WORKFLOW_STATIC_PAGES["py_ckan"] == {
        "label": "CKAN Harvester",
        "url": "/static/ckan.html",
    }


def test_review_due_issue_template_is_available() -> None:
    template = Path(".github/ISSUE_TEMPLATE/review-due.md").read_text(encoding="utf-8")

    assert 'title: "[Review due] "' in template
    assert "## Review Summary" in template
    assert "## Harvest Record Details" in template


def test_harvest_task_dashboard_lists_frequent_harvesters(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    arcgis_reports_dir = tmp_path / "reports" / "arcgis"
    socrata_reports_dir = tmp_path / "reports" / "socrata"
    ckan_reports_dir = tmp_path / "reports" / "ckan"
    standalone_reports_dir = tmp_path / "reports" / "standalone-websites"
    for reports_dir, filename in (
        (arcgis_reports_dir, "2026-06-01_arcgis_report.csv"),
        (socrata_reports_dir, "2026-06-02_socrata_report.csv"),
        (ckan_reports_dir, "2026-06-03_ckan_report.csv"),
    ):
        reports_dir.mkdir(parents=True)
        reports_dir.joinpath(filename).write_text("Code\nTOTAL\n", encoding="utf-8")
    standalone_reports_dir.mkdir(parents=True)
    standalone_reports_dir.joinpath(
        "2026-06-06_standalone_websites_report.csv"
    ).write_text(
        "Run Date,Sites Checked,Broken Links\n2026-06-06,102,13\n",
        encoding="utf-8",
    )

    hdx_output_path = tmp_path / "outputs" / "hdx_primary.csv"
    pasda_registry_path = tmp_path / "registry" / "pasda_metadata_registry.csv"
    hdx_output_path.parent.mkdir()
    pasda_registry_path.parent.mkdir()
    hdx_output_path.write_text("ID\n", encoding="utf-8")
    pasda_registry_path.write_text("ID\n", encoding="utf-8")
    os.utime(hdx_output_path, (0, pd.Timestamp("2026-06-04 10:30").timestamp()))
    os.utime(pasda_registry_path, (0, pd.Timestamp("2026-06-05 11:45").timestamp()))
    harvest_records_path = tmp_path / "harvest-records.csv"
    pd.DataFrame(
        [
            {
                "Title": "Harvest record for Humanitarian Data Exchange",
                "ID": "harvest_99-1400",
                "Code": "99-1400",
                "Harvest Workflow": "py_hdx",
                "Last Harvested": "2026-06-30",
            },
            {
                "Title": "Harvest record for PASDA Geospatial Data Archive",
                "ID": "harvest_08a-04",
                "Identifier": "08a-04",
                "Harvest Workflow": "py_pasda_metadata_directory",
                "Last Harvested": "2026-07-05",
            },
        ]
    ).to_csv(harvest_records_path, index=False)

    harvesters = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "arcgis_reports_dir": str(arcgis_reports_dir),
            "socrata_reports_dir": str(socrata_reports_dir),
            "ckan_reports_dir": str(ckan_reports_dir),
            "standalone_websites_reports_dir": str(standalone_reports_dir),
        }
    ).build_frequent_harvesters()["harvesters"]

    assert [harvester["workflow"] for harvester in harvesters] == [
        "py_arcgis_hub",
        "py_socrata",
        "py_hdx",
        "py_ckan",
        "standalone-websites",
        "pasda-metadata",
    ]
    assert [harvester["last_run"] for harvester in harvesters] == [
        "2026-06-01",
        "2026-06-02",
        "2026-06-30",
        "2026-06-03",
        "2026-06-06",
        "2026-07-05",
    ]
    assert [harvester["group"] for harvester in harvesters] == [
        "Batch tasks",
        "Batch tasks",
        "Single-site tasks",
        "Batch tasks",
        "Batch tasks",
        "Single-site tasks",
    ]
    assert harvesters[2]["harvest_record_url"] == (
        "https://geomg.lib.umn.edu/admin/documents/harvest_99-1400/edit"
    )
    assert harvesters[-1]["harvest_record_url"] == (
        "https://geomg.lib.umn.edu/admin/documents/harvest_08a-04/edit"
    )
    assert harvesters[-1]["static_page_url"] == "/static/pasda-metadata.html"
    assert harvesters[-2]["static_page_url"] == "/static/standalone-websites.html"


def test_harvest_task_dashboard_lists_and_renders_historical_workflow_reports(
    tmp_path: Path,
) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    reports_dir = tmp_path / "arcgis-reports"
    reports_dir.mkdir()
    pd.DataFrame(
        [
            {
                "ID": "harvest_example",
                "Title": "Example Catalog",
                "Harvest Workflow": "py_arcgis_hub",
                "Code": "01a-01",
                "Identifier": "example-01",
            }
        ]
    ).to_csv(harvest_records_path, index=False)
    pd.DataFrame(columns=["ID", "Harvest Workflow", "Name"]).to_csv(
        websites_path, index=False
    )
    pd.DataFrame(
        [
            {
                "Code": "01a-01",
                "Identifier": "example-01",
                "Harvest Run": "success",
                "Total Records Found": "7",
                "New Records": "2",
                "Unpublished Records": "1",
            }
        ]
    ).to_csv(reports_dir / "2026-05-01_arcgis_report.csv", index=False)
    pd.DataFrame(
        [
            {
                "Code": "01a-01",
                "Identifier": "example-01",
                "Harvest Run": "success",
                "Total Records Found": "11",
                "New Records": "3",
                "Unpublished Records": "2",
            }
        ]
    ).to_csv(reports_dir / "2026-06-01_arcgis_report.csv", index=False)

    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "arcgis_reports_dir": str(reports_dir),
            "dedicated_workflow_views": ["py_arcgis_hub"],
            "output_dashboard_html": str(tmp_path / "harvest-task-dashboard.html"),
            "today": "2026-07-01",
        }
    )

    archive_html = job.render_workflow_report_archive("py_arcgis_hub")
    historical_report_html = job.render_dashboard_view(
        workflow="py_arcgis_hub",
        report_date="2026-05-01",
    )

    assert "ArcGIS Hubs Harvest Report Reports" in archive_html
    assert archive_html.index("2026-06-01") < archive_html.index("2026-05-01")
    assert "workflow=py_arcgis_hub&amp;report_date=2026-05-01" in archive_html
    assert "ArcGIS Hubs Harvest Report - 2026-05-01" in historical_report_html
    assert ">7</td>" in historical_report_html
    dedicated_outputs = job._write_dedicated_workflow_dashboards(
        job._load_csv(harvest_records_path)
    )
    assert Path(dedicated_outputs["py_arcgis_hub"]).name == (
        "2026-06-01_harvest-task-dashboard-py-arcgis-hub.html"
    )


@pytest.mark.parametrize("workflow", ["py_arcgis_hub", "py_socrata", "py_ckan"])
def test_dated_report_membership_survives_registry_changes(
    tmp_path: Path, workflow: str,
) -> None:
    report_path = tmp_path / "2026-05-01_report.csv"
    pd.DataFrame([
        {"Code": "01a-01", "Title": "Original portal", "Identifier": "01a-01",
         "Harvest Run": "success", "Total Records Found": "7"},
        {"Code": "02a-01", "Title": "Removed portal", "Identifier": "02a-01",
         "Harvest Run": "error", "Harvest Message": "Historical failure",
         "Total Records Found": "0"},
        {"Code": "TOTAL", "Total Records Found": "7"},
    ]).to_csv(report_path, index=False)
    records = pd.DataFrame([
        {"ID": "harvest_01a-01", "Code": "01a-01", "Title": "Original portal"},
        {"ID": "harvest_18a-01", "Code": "18a-01", "Title": "New USC portal"},
    ])
    job = HarvestTaskDashboardJob({})
    html = job._render_combined_workflow_html(
        records, workflow, historical_report_path=report_path,
    )
    assert "Original portal" in html
    assert "Removed portal" in html
    assert "Historical failure" in html
    assert "New USC portal" not in html
    assert "2 records" in html
    assert ">7</td>" in html

    empty_html = job._render_combined_workflow_html(
        records.iloc[:0], workflow, historical_report_path=report_path,
    )
    assert "Original portal" in empty_html
    assert "Removed portal" in empty_html
    assert "2 records" in empty_html


def test_harvest_task_dashboard_adds_standalone_link_checks_to_retrospective(
    tmp_path: Path,
) -> None:
    reports_dir = tmp_path / "reports" / "standalone-websites"
    reports_dir.mkdir(parents=True)
    reports_dir.joinpath("2026-07-13_standalone_websites_report.csv").write_text(
        "Run Date,Sites Checked,Broken Links\n2026-07-13,102,13\n",
        encoding="utf-8",
    )

    job = HarvestTaskDashboardJob(
        {
            "standalone_websites_reports_dir": str(reports_dir),
            "today": "2026-07-28",
        }
    )

    retrospective_html = job._render_retrospective_html(pd.DataFrame())

    assert "Standalone Website Link Check Report - 2026-07-13" in retrospective_html
    assert "Sites Checked: 102; Broken Links: 13" in retrospective_html
    assert ">Review</span>" in retrospective_html


def test_harvest_task_dashboard_triage_groups_only_unqueued_individual_records(
    tmp_path: Path,
) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    pd.DataFrame(
        [
            {
                "ID": "due-record",
                "Title": "Individual Due Record",
                "Harvest Workflow": "py_pasda",
                "Last Harvested": "2026-01-01",
                "Accrual Periodicity": "Monthly",
                "Admin Note": "Confirm source changes before assigning this task.",
            },
            {
                "ID": "annual-due-record",
                "Title": (
                    "An Exceptionally Long Individual Annual Due Record Title That Needs "
                    "To Be Shortened For A Balanced Triage Table"
                ),
                "Harvest Workflow": "py_pasda",
                "Last Harvested": "2024-01-01",
                "Accrual Periodicity": "Annual",
            },
            {
                "ID": "scheduled-record",
                "Title": "Individual Scheduled Record",
                "Harvest Workflow": "py_hdx",
                "Last Harvested": "2026-04-10",
                "Accrual Periodicity": "Monthly",
            },
            {
                "ID": "unscheduled-record",
                "Title": "Individual Unscheduled Record",
                "Harvest Workflow": "py_isgs",
                "Last Harvested": "2026-01-01",
                "Accrual Periodicity": "Irregular",
            },
            {
                "ID": "review-due-record",
                "Title": "Irregular Review Due Record",
                "Harvest Workflow": "py_isgs",
                "Last Harvested": "2025-04-01",
                "Accrual Periodicity": "Irregular",
                "Tags": "review:1y",
            },
            {
                "ID": "review-upcoming-record",
                "Title": "Irregular Review Upcoming Record",
                "Harvest Workflow": "py_isgs",
                "Last Harvested": "2025-08-01",
                "Accrual Periodicity": "Irregular",
                "Tags": "review:1y",
            },
            {
                "ID": "todo-record",
                "Title": "Queued To Do Record",
                "Harvest Workflow": "py_pasda",
                "Last Harvested": "2026-04-01",
                "Accrual Periodicity": "Monthly",
                "Tags": "queue:pending_updates|due:2026-05-01",
            },
            {
                "ID": "arcgis-record",
                "Title": "ArcGIS Hub Record",
                "Harvest Workflow": "py_arcgis_hub",
                "Last Harvested": "2026-01-01",
                "Accrual Periodicity": "Monthly",
            },
            {
                "ID": "socrata-record",
                "Title": "Socrata Record",
                "Harvest Workflow": "py_socrata",
                "Last Harvested": "2026-01-01",
                "Accrual Periodicity": "Monthly",
            },
            {
                "ID": "ckan-record",
                "Title": "CKAN Record",
                "Harvest Workflow": "py_ckan",
                "Last Harvested": "2026-01-01",
                "Accrual Periodicity": "Monthly",
            },
        ]
    ).to_csv(harvest_records_path, index=False)
    pd.DataFrame(columns=["ID", "Harvest Workflow", "Name"]).to_csv(
        websites_path, index=False
    )
    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "today": "2026-04-15",
        }
    )

    triage_tasks = job._build_task_dataframe(
        job._load_csv(harvest_records_path),
        job._load_csv(websites_path),
        consolidate_workflows=False,
    )
    triage_html = job._render_dashboard_html(
        triage_tasks,
        report_title="Collections Triage",
        section_mode="review",
    )

    assert "Reharvest due (2)" in triage_html
    assert "Reharvest upcoming (1)" in triage_html
    assert "Irregular reviews (3)" in triage_html
    assert "Individual Due Record" in triage_html
    assert "An Exceptionally Long Individual Annual Due Record Title That Needs…" in triage_html
    assert "Individual Scheduled Record" in triage_html
    assert "Individual Unscheduled Record" in triage_html
    assert "<h3>Monthly</h3>" in triage_html
    assert "<h3>Annual</h3>" in triage_html
    assert "<h3>Irregular</h3>" in triage_html
    assert triage_html.index("<h3>Monthly</h3>") < triage_html.index("<h3>Annual</h3>")
    assert '<th class="admin-notes">Admin notes</th>' in triage_html
    assert '<th class="actions">Update Harvest record</th>' in triage_html
    assert "Confirm source changes before assigning this task." in triage_html
    assert "Dashboard tag cheat sheet" in triage_html
    assert "Harvest cycle workload" in triage_html
    assert "3 scheduled reharvest records" in triage_html
    assert "<strong>2</strong> Due now" in triage_html
    assert "<strong>1</strong> Next 30 days" in triage_html
    assert "<strong>0</strong> Current" in triage_html
    assert "--current: #2e7d32;" in triage_html
    assert ".workload-segment--current { background: var(--current); color: #ffffff; }" in triage_html
    assert '<nav class="triage-toc" aria-label="Triage sections">' in triage_html
    assert ".triage-toc strong { margin-right: 0.2rem; font-size: 1.08rem; }" in triage_html
    assert "font-size: 0.94rem; font-weight: 700;" in triage_html
    assert 'href="#triage-harvests">Harvests' in triage_html
    assert 'href="#triage-reviews">Reviews' in triage_html
    assert 'href="#triage-reharvest-due">Reharvest due' in triage_html
    assert 'href="#triage-reharvest-upcoming">Reharvest upcoming' in triage_html
    assert '<header id="triage-harvests" class="triage-area-heading">' in triage_html
    assert "<h2>Harvests (3)</h2>" in triage_html
    assert '<header id="triage-reviews" class="triage-area-heading triage-area-heading--reviews">' in triage_html
    assert "<h2>Reviews (3)</h2>" in triage_html
    assert 'id="triage-reharvest-due"' in triage_html
    assert 'id="triage-irregular-reviews"' in triage_html
    assert triage_html.index('<header id="triage-harvests"') < triage_html.index(
        '<header id="triage-reviews"'
    )
    assert triage_html.index('<header id="triage-harvests"') < triage_html.index(
        '<section class="triage-overview"'
    )
    assert triage_html.index('<section class="triage-overview"') < triage_html.index(
        'id="triage-reharvest-due"'
    )
    assert triage_html.index("Reharvest due (2)") < triage_html.index(
        "Reharvest upcoming (1)"
    )
    assert triage_html.index("Reharvest upcoming (1)") < triage_html.index(
        "Irregular reviews (3)"
    )
    assert "queue:pending_harvest" in triage_html
    assert "harvest_due:YYYY-MM-DD" in triage_html
    assert "review:Ny" in triage_html
    assert 'class="review-flag review-flag--due">Review overdue · 2026-04-01' in triage_html
    assert 'class="review-flag review-flag--upcoming">Next Review · 2026-08-01' in triage_html
    assert "Review as needed" in triage_html
    assert '<span class="status-pill' not in triage_html
    assert ">Update</a>" in triage_html
    assert ".triage-view--review .action-link { border-color: var(--accent); border-radius: 6px; background-color: var(--accent); color: #ffffff; }" in triage_html
    assert 'class="task-name task-name--truncated"' in triage_html
    assert (
        'title="An Exceptionally Long Individual Annual Due Record Title That Needs '
        'To Be Shortened For A Balanced Triage Table"'
    ) in triage_html
    assert "Queued To Do Record" not in triage_html
    assert "ArcGIS Hub Record" not in triage_html
    assert "Socrata Record" not in triage_html
    assert "CKAN Record" not in triage_html


@pytest.mark.parametrize(
    ("dashboard_task", "expected_keys", "unexpected_keys"),
    [
        (
            "source_csvs",
            {"workflow_inputs"},
            {"dashboard_html", "review_dashboard_html", "records_dashboard_html"},
        ),
        (
            "triage",
            {"review_dashboard_html", "todo_dashboard_html", "due_dashboard_html"},
            {"dashboard_html", "records_dashboard_html", "workflow_inputs"},
        ),
        (
            "reports",
            {"dashboard_html", "retrospective_dashboard_html"},
            {"review_dashboard_html", "records_dashboard_html", "workflow_inputs"},
        ),
        (
            "lists",
            {
                "records_dashboard_html",
                "institution_dashboard_html",
                "map_collections_dashboard_html",
                "standalone_dashboard_html",
            },
            {"dashboard_html", "review_dashboard_html", "workflow_inputs"},
        ),
    ],
)
def test_harvest_task_dashboard_runs_only_the_selected_task_group(
    tmp_path: Path,
    dashboard_task: str,
    expected_keys: set[str],
    unexpected_keys: set[str],
) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    pd.DataFrame(
        [
            {
                "ID": "harvest_example",
                "Title": "Harvest record for Example Catalog",
                "Harvest Workflow": "py_arcgis_hub",
                "Identifier": "example-01",
                "Last Harvested": "2026-03-01",
                "Accrual Periodicity": "monthly",
            }
        ]
    ).to_csv(harvest_records_path, index=False)
    pd.DataFrame(columns=["ID", "Harvest Workflow", "Name"]).to_csv(
        websites_path, index=False
    )

    results = HarvestTaskDashboardJob(
        {
            "dashboard_task": dashboard_task,
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "output_tasks_csv": str(tmp_path / "reports/tasks.csv"),
            "output_dashboard_html": str(tmp_path / "reports/dashboard.html"),
            "output_due_dashboard_html": str(tmp_path / "reports/dashboard-due.html"),
            "output_review_dashboard_html": str(tmp_path / "reports/dashboard-review.html"),
            "output_todo_dashboard_html": str(tmp_path / "reports/dashboard-todo.html"),
            "output_retrospective_dashboard_html": str(
                tmp_path / "reports/dashboard-retrospective.html"
            ),
            "output_workflow_dir": str(tmp_path / "workflow-inputs"),
            "today": "2026-04-01",
        }
    ).harvest_pipeline()

    assert results["dashboard_task"] == dashboard_task
    assert expected_keys <= results.keys()
    assert not (unexpected_keys & results.keys())
    for key in expected_keys - {"workflow_inputs"}:
        assert Path(results[key]).is_file()


def test_reports_task_removes_legacy_dated_dashboard_snapshots(tmp_path: Path) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    reports_dir = tmp_path / "reports"
    arcgis_reports_dir = reports_dir / "arcgis"
    arcgis_reports_dir.mkdir(parents=True)

    pd.DataFrame(
        [
            {
                "ID": "harvest_example",
                "Title": "Harvest record for Example Catalog",
                "Harvest Workflow": "py_arcgis_hub",
                "Identifier": "example-01",
                "Last Harvested": "2026-03-01",
                "Accrual Periodicity": "monthly",
            }
        ]
    ).to_csv(harvest_records_path, index=False)
    pd.DataFrame(columns=["ID", "Harvest Workflow", "Name"]).to_csv(
        websites_path, index=False
    )
    pd.DataFrame(
        [
            {
                "Code": "example-01",
                "Total Records Found": "5",
                "New Records": "1",
                "Unpublished Records": "0",
                "Harvest Run": "completed",
                "Harvest Message": "",
            },
            {
                "Code": "TOTAL",
                "Total Records Found": "5",
                "New Records": "1",
                "Unpublished Records": "0",
            },
        ]
    ).to_csv(arcgis_reports_dir / "2026-04-05_arcgis_report.csv", index=False)
    pd.DataFrame(
        [
            {
                "Code": "example-01",
                "Total Records Found": "3",
                "New Records": "0",
                "Unpublished Records": "0",
                "Harvest Run": "completed",
                "Harvest Message": "",
            },
            {
                "Code": "TOTAL",
                "Total Records Found": "3",
                "New Records": "0",
                "Unpublished Records": "0",
            },
        ]
    ).to_csv(arcgis_reports_dir / "2026-03-15_arcgis_report.csv", index=False)

    stale_dashboard = reports_dir / "2026-04-01_harvest-task-dashboard.html"
    stale_public_dashboard = reports_dir / "2026-04-01_harvest-task-dashboard-public.html"
    stale_public_workflow = (
        reports_dir / "2026-04-05_harvest-task-dashboard-py-arcgis-hub-public.html"
    )
    stale_duplicate_workflow = reports_dir / "2026-04-10_harvest-task-dashboard-py-arcgis-hub.html"
    stale_task_csv = reports_dir / "2026-04-01_harvest-task-dashboard.csv"
    retained_workflow = reports_dir / "2026-04-05_harvest-task-dashboard-py-arcgis-hub.html"
    regenerated_workflow = reports_dir / "2026-03-15_harvest-task-dashboard-py-arcgis-hub.html"
    for path in (
        stale_dashboard,
        stale_public_dashboard,
        stale_public_workflow,
        stale_duplicate_workflow,
        stale_task_csv,
        retained_workflow,
    ):
        path.write_text("old", encoding="utf-8")

    results = HarvestTaskDashboardJob(
        {
            "dashboard_task": "reports",
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "output_tasks_csv": str(reports_dir / "harvest-task-dashboard.csv"),
            "output_dashboard_html": str(reports_dir / "harvest-task-dashboard.html"),
            "output_retrospective_dashboard_html": str(
                reports_dir / "harvest-task-dashboard-retrospective.html"
            ),
            "arcgis_reports_dir": str(arcgis_reports_dir),
            "dedicated_workflow_views": ["py_arcgis_hub"],
            "today": "2026-04-10",
        }
    ).harvest_pipeline()

    assert results["removed_legacy_report_count"] == 5
    assert not stale_dashboard.exists()
    assert not stale_public_dashboard.exists()
    assert not stale_public_workflow.exists()
    assert not stale_duplicate_workflow.exists()
    assert not stale_task_csv.exists()
    assert retained_workflow.exists()
    assert retained_workflow.read_text(encoding="utf-8") != "old"
    assert regenerated_workflow.exists()
    assert "ArcGIS Hubs Harvest Report - 2026-03-15" in regenerated_workflow.read_text(
        encoding="utf-8"
    )


def test_workflow_queue_consolidates_ckan_as_monthly_process(tmp_path: Path) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    reports_dir = tmp_path / "reports"
    reports_dir.mkdir()

    pd.DataFrame(
        [
            {
                "ID": "harvest_07c-02",
                "Title": "Harvest record for Ann Arbor Data Catalog",
                "Identifier": "07c-02",
                "Harvest Workflow": "py_ckan",
                "Last Harvested": "",
                "Accrual Periodicity": "Quarterly",
                "Tags": "queue:pending_updates",
            },
            {
                "ID": "harvest_08f-01",
                "Title": "Harvest record for Western Pennsylvania Regional Data Center Open Data",
                "Identifier": "08f-01",
                "Harvest Workflow": "py_ckan",
                "Last Harvested": "2026-03-31",
                "Accrual Periodicity": "Quarterly",
                "Tags": "",
            },
            {
                "ID": "harvest_10c-01",
                "Title": "Harvest record for City of Milwaukee Open Data",
                "Identifier": "10c-01",
                "Harvest Workflow": "py_ckan",
                "Last Harvested": "",
                "Accrual Periodicity": "Quarterly",
                "Tags": "queue:pending_harvest",
            },
        ]
    ).to_csv(harvest_records_path, index=False)
    pd.DataFrame(
        [
            {"ID": "07c-02", "Title": "Ann Arbor Data Catalog", "Harvest Workflow": "py_ckan"},
            {
                "ID": "08f-01",
                "Title": "Western Pennsylvania Regional Data Center Open Data",
                "Harvest Workflow": "py_ckan",
            },
            {"ID": "10c-01", "Title": "Milwaukee Open Data", "Harvest Workflow": "py_ckan"},
        ]
    ).to_csv(websites_path, index=False)
    pd.DataFrame(
        [
            {
                "Code": "TOTAL",
                "Identifier": "",
                "Harvest Run": "success: 3; error: 0",
                "Total Records Found": "42",
            },
        ]
    ).to_csv(reports_dir / "2026-05-29_ckan_report.csv", index=False)

    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "output_workflow_dir": str(tmp_path / "harvest-workflow-inputs"),
            "ckan_reports_dir": str(reports_dir),
            "today": "2026-05-29",
        }
    )

    workflow_queue = job.build_workflow_queue()
    ckan_workflows = [
        workflow
        for workflow in workflow_queue["workflows"]
        if workflow["workflow"] == "py_ckan"
    ]

    assert len(ckan_workflows) == 1
    assert ckan_workflows[0]["label"] == "CKAN Harvester"
    assert ckan_workflows[0]["queue_count"] == 1
    assert ckan_workflows[0]["due_now_count"] == 0
    assert ckan_workflows[0]["next_due_date"] == "2026-06-29"
    assert ckan_workflows[0]["workflow_input_csv"].endswith(
        "harvest-workflow-inputs/py-ckan.csv"
    )


def test_harvest_task_dashboard_generates_outputs_and_workflow_splits(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    code_schema_map_path = tmp_path / "code-schema-map.csv"
    outputs_dir = tmp_path / "outputs"
    outputs_dir.mkdir()

    pd.DataFrame(
        [
            {
                "ID": "task-1",
                "Title": "County Parcels",
                "Harvest Workflow": "py_arcgis_hub",
                "Identifier": "site-1",
                "Code": "27d-01",
                "Subject": "Maps",
                "Last Harvested": "2026-02-15",
                "Accrual Periodicity": "monthly",
                "Created At": "2026-01-01 10:00:00 -0500",
                "Updated At": "2026-03-01 10:00:00 -0500",
            },
            {
                "ID": "task-1b",
                "Title": "Road Centerlines",
                "Harvest Workflow": "py_arcgis_hub",
                "Identifier": "site-3",
                "Code": "27d-01",
                "Subject": "Transportation|Maps",
                "Last Harvested": "2026-02-20",
                "Accrual Periodicity": "monthly",
            },
            {
                "ID": "task-2",
                "Title": "Transit Stops",
                "Harvest Workflow": "py_socrata",
                "Identifier": "site-2",
                "Code": "07a-01",
                "Subject": "Transportation",
                "Last Harvested": "2026-03-23",
                "Accrual Periodicity": "weekly",
            },
            {
                "ID": "task-2b",
                "Title": "Building Permits",
                "Harvest Workflow": "py_socrata",
                "Identifier": "site-4",
                "Code": "99z-01",
                "Subject": "Structures",
                "Last Harvested": "2026-03-28",
                "Accrual Periodicity": "weekly",
            },
            {
                "ID": "task-3",
                "Title": "Geology Index",
                "Harvest Workflow": "py_pasda",
                "Identifier": "",
                "Subject": "Geology",
                "Last Harvested": "2026-01-01",
                "Accrual Periodicity": "irregular",
            },
            {
                "ID": "task-4",
                "Title": "Parcel Fabric",
                "Harvest Workflow": "py_pasda",
                "Identifier": "site-5",
                "Code": "05f-01",
                "Subject": "Imagery|Maps",
                "Last Harvested": "2026-03-29",
                "Accrual Periodicity": "weekly",
            },
        ]
    ).to_csv(harvest_records_path, index=False)

    pd.DataFrame(
        [
            {
                "ID": "site-1",
                "Name": "County GIS Portal",
                "Harvest Workflow": "py_arcgis_hub",
                "URL": "https://example.com/arcgis",
            },
            {
                "ID": "site-2",
                "Name": "City Open Data",
                "Harvest Workflow": "py_socrata",
                "URL": "https://example.com/socrata",
            },
            {
                "ID": "site-3",
                "Name": "Regional GIS Portal",
                "Harvest Workflow": "py_arcgis_hub",
                "URL": "https://example.com/arcgis-2",
            },
            {
                "ID": "site-4",
                "Name": "County Open Data",
                "Harvest Workflow": "py_socrata",
                "URL": "https://example.com/socrata-2",
            },
            {
                "ID": "site-5",
                "Name": "PASDA Site",
                "Harvest Workflow": "py_pasda",
                "URL": "https://example.com/pasda",
            },
        ]
    ).to_csv(websites_path, index=False)

    code_schema_map_path.write_text(
        "code_prefix,Related institution or source\n"
        "05,University of Minnesota\n",
        encoding="utf-8",
    )
    pd.DataFrame(
        [
            {
                "Code": "27d-01",
                "Identifier": "site-1",
                "Harvest Run": "success",
                "Total Records Found": "12",
                "New Records": "3",
                "Unpublished Records": "1",
            },
            {
                "Code": "27d-02",
                "Identifier": "site-3",
                "Harvest Run": "success",
                "Total Records Found": "9",
                "New Records": "0",
                "Unpublished Records": "2",
            },
        ]
    ).to_csv(outputs_dir / "2026-03-29_arcgis_report.csv", index=False)
    pd.DataFrame(
        [
            {
                "Code": "27d-01",
                "Identifier": "site-1",
                "Harvest Run": "success",
                "Total Records Found": "18",
                "New Records": "4",
                "Unpublished Records": "0",
            },
            {
                "Code": "27d-01",
                "Identifier": "site-3",
                "Harvest Run": "error",
                "Harvest Message": "[ArcGIS] Failed site-3 - timeout",
                "Total Records Found": "21",
                "New Records": "5",
                "Unpublished Records": "2",
            },
            {
                "Code": "TOTAL",
                "Identifier": "",
                "Harvest Run": "success: 1; error: 1",
                "Total Records Found": "39",
                "New Records": "9",
                "Unpublished Records": "2",
            },
        ]
    ).to_csv(outputs_dir / "2026-03-30_arcgis_report.csv", index=False)
    pd.DataFrame(
        [
            {
                "Code": "07a-01",
                "Identifier": "site-2",
                "Harvest Run": "success",
                "Total Records Found": "7",
                "New Records": "2",
                "Unpublished Records": "0",
            },
            {
                "Code": "99z-01",
                "Identifier": "site-4",
                "Harvest Run": "success",
                "Total Records Found": "11",
                "New Records": "1",
                "Unpublished Records": "1",
            },
            {
                "Code": "TOTAL",
                "Identifier": "",
                "Harvest Run": "success: 2; error: 0",
                "Total Records Found": "18",
                "New Records": "3",
                "Unpublished Records": "1",
            },
        ]
    ).to_csv(outputs_dir / "2026-03-30_socrata_report.csv", index=False)
    pd.DataFrame(
        [
            {
                "Code": "07c-02",
                "Identifier": "site-6",
                "Harvest Run": "success",
                "Total Records Found": "5",
                "New Records": "2",
                "Unpublished Records": "1",
            },
            {
                "Code": "TOTAL",
                "Identifier": "",
                "Harvest Run": "success: 1; error: 0",
                "Total Records Found": "5",
                "New Records": "2",
                "Unpublished Records": "1",
            },
        ]
    ).to_csv(outputs_dir / "2026-03-30_ckan_report.csv", index=False)

    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "code_schema_map_csv": str(code_schema_map_path),
            "geoportal_api_facet_url": "https://example.com/api/v1/search/facets/b1g_code_s",
            "output_tasks_csv": str(outputs_dir / "harvest-task-dashboard.csv"),
            "output_dashboard_html": str(outputs_dir / "harvest-task-dashboard.html"),
            "output_due_dashboard_html": str(outputs_dir / "harvest-task-dashboard-due.html"),
            "output_retrospective_dashboard_html": str(
                outputs_dir / "harvest-task-dashboard-retrospective.html"
            ),
            "output_workflow_dir": str(outputs_dir / "harvest-workflow-inputs"),
            "arcgis_reports_dir": str(outputs_dir),
            "socrata_reports_dir": str(outputs_dir),
            "ckan_reports_dir": str(outputs_dir),
            "issue_repositories": [
                {
                    "name": "harvest-operations",
                    "issues_new_url": "https://github.com/geobtaa/harvest-operations/issues/new",
                    "template": "harvest-task.md",
                    "labels": ["harvest-task"],
                }
            ],
            "today": "2026-03-30",
        }
    )

    fetch_calls = 0

    def fake_fetch_geoportal_code_counts() -> dict[str, int]:
        nonlocal fetch_calls
        fetch_calls += 1
        return {
            "27d-01": 12,
            "27d-02": 8,
            "05f-01": 3,
        }

    monkeypatch.setattr(job, "_fetch_geoportal_code_counts", fake_fetch_geoportal_code_counts)

    results = job.harvest_pipeline()

    task_df = pd.read_csv(results["task_csv"], dtype=str).fillna("")
    dashboard_html = Path(results["dashboard_html"]).read_text(encoding="utf-8")
    public_dashboard_html = Path(results["public_dashboard_html"]).read_text(encoding="utf-8")
    due_dashboard_html = Path(results["due_dashboard_html"]).read_text(encoding="utf-8")
    public_due_dashboard_html = Path(results["public_due_dashboard_html"]).read_text(
        encoding="utf-8"
    )
    review_dashboard_html = Path(results["review_dashboard_html"]).read_text(encoding="utf-8")
    public_review_dashboard_html = Path(results["public_review_dashboard_html"]).read_text(
        encoding="utf-8"
    )
    todo_dashboard_html = Path(results["todo_dashboard_html"]).read_text(encoding="utf-8")
    public_todo_dashboard_html = Path(results["public_todo_dashboard_html"]).read_text(
        encoding="utf-8"
    )
    records_dashboard_html = Path(results["records_dashboard_html"]).read_text(encoding="utf-8")
    public_records_dashboard_html = Path(results["public_records_dashboard_html"]).read_text(
        encoding="utf-8"
    )
    institution_dashboard_html = Path(results["institution_dashboard_html"]).read_text(
        encoding="utf-8"
    )
    public_institution_dashboard_html = Path(
        results["public_institution_dashboard_html"]
    ).read_text(encoding="utf-8")
    map_collections_dashboard_html = Path(results["map_collections_dashboard_html"]).read_text(
        encoding="utf-8"
    )
    public_map_collections_dashboard_html = Path(
        results["public_map_collections_dashboard_html"]
    ).read_text(encoding="utf-8")
    retrospective_dashboard_html = Path(results["retrospective_dashboard_html"]).read_text(
        encoding="utf-8"
    )
    public_retrospective_dashboard_html = Path(
        results["public_retrospective_dashboard_html"]
    ).read_text(encoding="utf-8")
    dedicated_dashboard_outputs = results["dedicated_dashboard_html"]
    public_dedicated_dashboard_outputs = results["public_dedicated_dashboard_html"]
    arcgis_dashboard_output_html = Path(
        dedicated_dashboard_outputs["py_arcgis_hub"]
    ).read_text(encoding="utf-8")
    socrata_dashboard_output_html = Path(
        dedicated_dashboard_outputs["py_socrata"]
    ).read_text(encoding="utf-8")
    public_arcgis_dashboard_output_html = Path(
        public_dedicated_dashboard_outputs["py_arcgis_hub"]
    ).read_text(encoding="utf-8")
    public_socrata_dashboard_output_html = Path(
        public_dedicated_dashboard_outputs["py_socrata"]
    ).read_text(encoding="utf-8")
    arcgis_dashboard_html = job.render_dashboard_view(workflow="py_arcgis_hub")
    public_arcgis_dashboard_html = job.render_dashboard_view(workflow="py_arcgis_hub", public=True)
    socrata_dashboard_html = job.render_dashboard_view(workflow="py_socrata")
    public_socrata_dashboard_html = job.render_dashboard_view(workflow="py_socrata", public=True)
    records_view_html = job.render_dashboard_view(report_type="records")
    public_records_view_html = job.render_dashboard_view(report_type="records", public=True)
    institution_view_html = job.render_dashboard_view(report_type="institutions")
    public_institution_view_html = job.render_dashboard_view(
        report_type="institutions",
        public=True,
    )
    map_collections_view_html = job.render_dashboard_view(report_type="map-collections")
    public_map_collections_view_html = job.render_dashboard_view(
        report_type="map_collections",
        public=True,
    )
    arcgis_due_dashboard_html = job.render_dashboard_view(
        report_type="due",
        workflow="py_arcgis_hub",
    )
    review_view_html = job.render_dashboard_view(report_type="review")
    todo_view_html = job.render_dashboard_view(report_type="todo")
    arcgis_retrospective_html = job.render_dashboard_view(
        report_type="retrospective",
        workflow="py_arcgis_hub",
    )
    socrata_retrospective_html = job.render_dashboard_view(
        report_type="retrospective",
        workflow="py_socrata",
    )
    workflow_queue = job.build_workflow_queue()

    arcgis_task = task_df.loc[task_df["ID"] == "py_arcgis_hub"].iloc[0]
    socrata_task = task_df.loc[task_df["ID"] == "py_socrata"].iloc[0]
    geology_index = task_df.loc[task_df["ID"] == "task-3"].iloc[0]

    assert len(task_df.loc[task_df["Effective Harvest Workflow"] == "py_arcgis_hub"]) == 1
    assert arcgis_task["Title"] == "Scan ArcGIS Hubs"
    assert arcgis_task["Due Date"] == "2026-03-15"
    assert arcgis_task["Due Status"] == "Due"
    assert arcgis_task["Website Name"] == "2 websites"
    assert arcgis_task["Website Match Count"] == "2"
    assert arcgis_task["Effective Harvest Workflow"] == "py_arcgis_hub"

    assert len(task_df.loc[task_df["Effective Harvest Workflow"] == "py_socrata"]) == 1
    assert socrata_task["Title"] == "Scan Socrata Sites"
    assert socrata_task["Due Date"] == "2026-03-30"
    assert socrata_task["Due Status"] == "Due"
    assert socrata_task["Website Name"] == "2 websites"
    assert socrata_task["Website Match Count"] == "2"

    assert geology_index["Due Date"] == ""
    assert geology_index["Due Status"] == "No Schedule"

    assert "2026-03-30" in dashboard_html
    assert "Scan Socrata Sites" not in dashboard_html
    assert "To be harvested (1)" in dashboard_html
    assert "To be reviewed (1)" in dashboard_html
    assert "Geology Index" in dashboard_html
    assert "py_socrata" not in dashboard_html
    assert "https://geomg.lib.umn.edu/admin/documents?f%5Bb1g_websitePlatform_s%5D%5B%5D=Socrata&amp;f%5Bgbl_resourceClass_sm%5D%5B%5D=Series&amp;rows=20&amp;sort=score+desc" not in dashboard_html
    assert "https://geo.btaa.org/resources/site-5" in dashboard_html
    assert "restricted-login-glyph" in dashboard_html
    assert "🔒" in dashboard_html
    assert "https://github.com/geobtaa/harvest-operations/issues/new" in dashboard_html
    assert "template=harvest-task.md" in dashboard_html
    assert "Create issue" in dashboard_html
    assert "Get Latest Source CSVs" in dashboard_html
    assert "f%5Bb1g_publication_state_s%5D%5B%5D=draft" in dashboard_html
    assert "Workflow Run Queue" in dashboard_html
    assert "Open ArcGIS Harvester" in dashboard_html
    assert "/static/arcgis.html" in dashboard_html
    assert "Open Socrata Harvester" in dashboard_html
    assert "/static/socrata.html" in dashboard_html
    assert "Open PASDA Harvester" in dashboard_html
    assert "within the next month" in dashboard_html
    assert dashboard_html == public_dashboard_html
    assert due_dashboard_html == public_due_dashboard_html
    assert review_dashboard_html == public_review_dashboard_html
    assert todo_dashboard_html == public_todo_dashboard_html
    assert review_dashboard_html == review_view_html
    assert todo_dashboard_html == todo_view_html
    assert "Create issue" in public_dashboard_html
    assert "Get Latest Source CSVs" in public_dashboard_html
    assert "Workflow Run Queue" in public_dashboard_html
    assert "https://geo.btaa.org/resources/site-5" in public_dashboard_html
    assert "https://geo.btaa.org/search?include_filters%5Bb1g_code_s%5D%5B%5D=05f-01" in public_dashboard_html
    assert "https://geo.btaa.org/search?include_filters%5Bb1g_code_s%5D%5B%5D=27d-01" in public_arcgis_dashboard_html
    assert "https://geomg.lib.umn.edu/admin/documents/task-1/edit" in public_arcgis_dashboard_html
    assert "https://geo.btaa.org/resources/site-1" in public_arcgis_dashboard_html
    assert "Reviews due" in dashboard_html
    assert "Harvests due" in dashboard_html
    assert "Harvest Records" in records_dashboard_html
    assert records_dashboard_html == records_view_html
    assert public_records_dashboard_html == public_records_view_html
    assert institution_dashboard_html == institution_view_html
    assert public_institution_dashboard_html == public_institution_view_html
    assert map_collections_dashboard_html == map_collections_view_html
    assert public_map_collections_dashboard_html == public_map_collections_view_html
    assert "Harvest Task Retrospective" in public_retrospective_dashboard_html
    assert "County Parcels" not in records_dashboard_html
    assert "Scan Socrata Sites" not in records_dashboard_html
    assert "py_socrata" not in records_dashboard_html
    assert "Actions" not in records_dashboard_html
    assert "Weekly" in records_dashboard_html
    assert "Irregular" in records_dashboard_html
    assert "Parcel Fabric" in records_dashboard_html
    assert "Geology Index" in records_dashboard_html
    assert "https://geo.btaa.org/search?include_filters%5Bb1g_code_s%5D%5B%5D=05f-01" in records_dashboard_html
    assert "https://geo.btaa.org/search?include_filters%5Bb1g_code_s%5D%5B%5D=05f-01" in public_records_dashboard_html
    assert "https://geo.btaa.org/resources/site-5" in records_dashboard_html
    assert "Create issue" not in records_dashboard_html
    assert "Get Latest Source CSVs" not in records_dashboard_html
    assert records_dashboard_html.index("Parcel Fabric") < records_dashboard_html.index("Geology Index")
    assert "Transit Stops" not in records_dashboard_html
    assert "Building Permits" not in records_dashboard_html
    assert "Harvest Records by Institution" in institution_dashboard_html
    assert "Get Latest Source CSVs" not in institution_dashboard_html
    assert "Table of Contents" in institution_dashboard_html
    assert "Geoportal item counts are loaded from the development metadata API facet." in (
        institution_dashboard_html
    )
    assert "University of Minnesota" in institution_dashboard_html
    assert "Other" in institution_dashboard_html
    assert "Parcel Fabric" in institution_dashboard_html
    assert "County Parcels" in institution_dashboard_html
    assert "Road Centerlines" in institution_dashboard_html
    assert 'href="#university-of-minnesota"' in institution_dashboard_html
    assert 'href="#other"' in institution_dashboard_html
    assert 'id="university-of-minnesota"' in institution_dashboard_html
    assert 'id="other"' in institution_dashboard_html
    assert '<div class="date-line">' not in institution_dashboard_html
    assert "No schedule" not in institution_dashboard_html
    assert "Geoportal items: 12" in institution_dashboard_html
    assert "Geoportal items: 3" in institution_dashboard_html
    assert "Geoportal items: Not available" in institution_dashboard_html
    assert "https://geo.btaa.org/search?include_filters%5Bb1g_code_s%5D%5B%5D=27d-01" in institution_dashboard_html
    assert "https://geomg.lib.umn.edu/admin/documents/task-1/edit" in institution_dashboard_html
    assert "https://geo.btaa.org/search?include_filters%5Bb1g_code_s%5D%5B%5D=05f-01" in public_institution_dashboard_html
    assert "https://geomg.lib.umn.edu/admin/documents/task-1/edit" in public_institution_dashboard_html
    assert institution_dashboard_html.index("Transit Stops") < institution_dashboard_html.index("County Parcels")
    assert institution_dashboard_html.index("County Parcels") < institution_dashboard_html.index("Building Permits")
    assert "Map Collections" in map_collections_dashboard_html
    assert "Get Latest Source CSVs" not in map_collections_dashboard_html
    assert "Subject includes Maps" in map_collections_dashboard_html
    assert "Table of Contents" in map_collections_dashboard_html
    assert "County Parcels" in map_collections_dashboard_html
    assert "Road Centerlines" in map_collections_dashboard_html
    assert "Parcel Fabric" in map_collections_dashboard_html
    assert "Transit Stops" not in map_collections_dashboard_html
    assert "Building Permits" not in map_collections_dashboard_html
    assert "Geology Index" not in map_collections_dashboard_html
    assert "Count by Code:" not in map_collections_dashboard_html
    assert "Periodicity:" not in map_collections_dashboard_html
    assert "Geoportal items: 12" in map_collections_dashboard_html
    assert "Geoportal items: 3" in map_collections_dashboard_html
    assert "https://geomg.lib.umn.edu/admin/documents/task-1/edit" in map_collections_dashboard_html
    assert "https://geo.btaa.org/search?include_filters%5Bb1g_code_s%5D%5B%5D=27d-01" in (
        public_map_collections_dashboard_html
    )
    assert "https://geomg.lib.umn.edu/admin/documents/task-1/edit" in (
        public_map_collections_dashboard_html
    )
    assert fetch_calls == 1
    assert "Harvest Tasks Due Now" in due_dashboard_html
    assert "Collections Triage" in review_dashboard_html
    assert "Harvest Tasks To Do" in todo_dashboard_html
    assert "Get Latest Source CSVs" not in due_dashboard_html
    assert "Reviews due" in due_dashboard_html
    assert "Harvests due" in due_dashboard_html
    assert "Scheduled" not in due_dashboard_html
    assert "No Schedule" not in due_dashboard_html
    assert "Scan Socrata Sites" not in due_dashboard_html
    assert "Parcel Fabric" not in due_dashboard_html
    assert "Geology Index" not in due_dashboard_html
    assert "Geology Index" in review_dashboard_html
    assert "No harvest tasks were found" in todo_dashboard_html
    assert "Harvest Task Retrospective" in retrospective_dashboard_html
    assert "Get Latest Source CSVs" not in retrospective_dashboard_html
    assert "ArcGIS Hubs Harvest Report - 2026-03-30" in retrospective_dashboard_html
    assert "Socrata Harvest Report - 2026-03-30" in retrospective_dashboard_html
    assert "CKAN Harvest Report - 2026-03-30" in retrospective_dashboard_html
    assert ">Harvest</span>" in retrospective_dashboard_html
    assert 'href="/harvest-operations/2026-03-30/workflows/py-arcgis-hub/"' in (
        retrospective_dashboard_html
    )
    assert 'href="/harvest-operations/2026-03-30/workflows/py-socrata/"' in (
        retrospective_dashboard_html
    )
    assert 'href="/harvest-operations/2026-03-30/workflows/py-ckan/"' in (
        retrospective_dashboard_html
    )
    arcgis_retrospective_row = job._build_harvest_report_retrospective_rows("py_arcgis_hub")[0]
    arcgis_record_cell = job._render_retrospective_record_cell(arcgis_retrospective_row)
    assert "Harvest record:" not in arcgis_record_cell
    assert "Identifier:" not in arcgis_record_cell
    assert "Total Records Found: 39; New Records: 9; Unpublished Records: 2" in (
        retrospective_dashboard_html
    )
    assert "Total Records Found: 18; New Records: 3; Unpublished Records: 1" in (
        retrospective_dashboard_html
    )
    assert public_retrospective_dashboard_html == retrospective_dashboard_html
    assert "/reports/2026-03-30_harvest-task-dashboard-py-arcgis-hub.html" not in (
        public_retrospective_dashboard_html
    )
    assert "Scan ArcGIS Hubs" not in dashboard_html
    assert "py_arcgis_hub" not in dashboard_html
    assert "Scan ArcGIS Hubs" not in due_dashboard_html
    assert "Scan Socrata Sites" not in due_dashboard_html
    assert "py_arcgis_hub" not in retrospective_dashboard_html
    assert "py_socrata" not in retrospective_dashboard_html
    assert "py_ckan" not in retrospective_dashboard_html

    assert set(dedicated_dashboard_outputs) == {"py_arcgis_hub", "py_socrata"}
    assert set(public_dedicated_dashboard_outputs) == {"py_arcgis_hub", "py_socrata"}
    assert Path(dedicated_dashboard_outputs["py_arcgis_hub"]).name == (
        "2026-03-30_harvest-task-dashboard-py-arcgis-hub.html"
    )
    assert Path(dedicated_dashboard_outputs["py_socrata"]).name == (
        "2026-03-30_harvest-task-dashboard-py-socrata.html"
    )
    assert Path(results["records_dashboard_html"]).name == "harvest-task-dashboard-records.html"
    assert Path(results["review_dashboard_html"]).name == "harvest-task-dashboard-review.html"
    assert Path(results["todo_dashboard_html"]).name == "harvest-task-dashboard-todo.html"
    assert Path(results["public_records_dashboard_html"]).name == "harvest-task-dashboard-records.html"
    assert Path(results["institution_dashboard_html"]).name == (
        "harvest-task-dashboard-institutions.html"
    )
    assert Path(results["public_institution_dashboard_html"]).name == (
        "harvest-task-dashboard-institutions.html"
    )
    assert Path(results["map_collections_dashboard_html"]).name == (
        "harvest-task-dashboard-map-collections.html"
    )
    assert Path(results["public_map_collections_dashboard_html"]).name == (
        "harvest-task-dashboard-map-collections.html"
    )
    assert Path(public_dedicated_dashboard_outputs["py_arcgis_hub"]).name == (
        "2026-03-30_harvest-task-dashboard-py-arcgis-hub.html"
    )
    assert Path(public_dedicated_dashboard_outputs["py_socrata"]).name == (
        "2026-03-30_harvest-task-dashboard-py-socrata.html"
    )
    assert arcgis_dashboard_output_html == arcgis_dashboard_html
    assert public_arcgis_dashboard_output_html == public_arcgis_dashboard_html
    assert socrata_dashboard_output_html == socrata_dashboard_html
    assert public_socrata_dashboard_output_html == public_socrata_dashboard_html
    assert "ArcGIS Hubs Harvest Report - 2026-03-30" in arcgis_dashboard_html
    assert "Get Latest Source CSVs" not in arcgis_dashboard_html
    assert "Harvest report date" in arcgis_dashboard_html
    assert '<strong class="status-value">2026-03-30</strong>' in arcgis_dashboard_html
    assert "ArcGIS Hub Harvest Results" in arcgis_dashboard_html
    assert "Last Harvested" not in arcgis_dashboard_html
    assert "Total Records Found" in arcgis_dashboard_html
    assert "New Records" in arcgis_dashboard_html
    assert "Unpublished Records" in arcgis_dashboard_html
    assert "Harvest Run" in arcgis_dashboard_html
    assert 'class="report-error"' in arcgis_dashboard_html
    assert '<span class="run-pill run-pill--error">Not reached</span>' in arcgis_dashboard_html
    assert "[ArcGIS] Failed site-3 - timeout" in arcgis_dashboard_html
    assert "[ArcGIS] Fetched" not in arcgis_dashboard_html
    assert "Endpoint" not in arcgis_dashboard_html
    assert "18" in arcgis_dashboard_html
    assert "21" in arcgis_dashboard_html
    assert "<th scope=\"row\">Total</th>" in arcgis_dashboard_html
    assert '<td class="number-cell" data-label="Total Records Found">39</td>' in (
        arcgis_dashboard_html
    )
    assert '<td class="number-cell" data-label="New Records">9</td>' in arcgis_dashboard_html
    assert '<td class="number-cell" data-label="Unpublished Records">2</td>' in (
        arcgis_dashboard_html
    )
    assert "County Parcels" in arcgis_dashboard_html
    assert "Road Centerlines" in arcgis_dashboard_html
    assert "Scan Socrata Sites" not in arcgis_dashboard_html
    assert "https://example.com/arcgis" not in arcgis_dashboard_html
    assert "Socrata Harvest Report - 2026-03-30" in socrata_dashboard_html
    assert "Socrata Harvest Results" in socrata_dashboard_html
    assert "Transit Stops" in socrata_dashboard_html
    assert "Building Permits" in socrata_dashboard_html
    assert '<td class="number-cell" data-label="Total Records Found">18</td>' in (
        socrata_dashboard_html
    )
    assert '<td class="number-cell" data-label="New Records">3</td>' in socrata_dashboard_html
    assert '<td class="number-cell" data-label="Unpublished Records">1</td>' in (
        socrata_dashboard_html
    )
    assert "County Parcels" not in socrata_dashboard_html

    assert arcgis_due_dashboard_html == arcgis_dashboard_html
    assert arcgis_retrospective_html == arcgis_dashboard_html
    assert socrata_retrospective_html == socrata_dashboard_html

    assert workflow_queue["harvest_queue_count"] == 3
    assert workflow_queue["harvest_due_count"] == 2
    assert workflow_queue["review_due_count"] == 0
    assert workflow_queue["queue_end_date"] == "2026-04-30"
    assert [workflow["workflow"] for workflow in workflow_queue["workflows"]] == [
        "py_arcgis_hub",
        "py_socrata",
        "py_pasda",
    ]
    assert workflow_queue["workflows"][0]["static_page_url"] == "/static/arcgis.html"
    assert workflow_queue["workflows"][0]["queue_count"] == 1
    assert workflow_queue["workflows"][0]["due_now_count"] == 1
    assert workflow_queue["workflows"][0]["workflow_input_csv"].endswith(
        "harvest-workflow-inputs/py-arcgis-hub.csv"
    )
    assert workflow_queue["workflows"][1]["static_page_url"] == "/static/socrata.html"
    assert workflow_queue["workflows"][2]["static_page_url"] == "/static/pasda-metadata.html"
    assert workflow_queue["workflows"][2]["next_due_date"] == "2026-04-05"
    assert workflow_queue["workflows"][2]["due_now_count"] == 0
    assert workflow_queue["source_downloads"][0]["url"].endswith(
        "f%5Bgbl_resourceClass_sm%5D%5B%5D=Series"
    )
    assert workflow_queue["source_downloads"][1]["url"].endswith(
        "f%5Bgbl_resourceClass_sm%5D%5B%5D=Websites"
    )

    workflow_inputs = results["workflow_inputs"]
    assert set(workflow_inputs) == {"py_arcgis_hub", "py_pasda", "py_socrata"}
    assert Path(workflow_inputs["py_arcgis_hub"]).exists()
    assert Path(workflow_inputs["py_pasda"]).exists()
    assert Path(workflow_inputs["py_socrata"]).exists()
    assert Path(workflow_inputs["py_arcgis_hub"]).parent.name == "harvest-workflow-inputs"
    assert Path(workflow_inputs["py_arcgis_hub"]).name == "py-arcgis-hub.csv"

    arcgis_workflow_df = pd.read_csv(workflow_inputs["py_arcgis_hub"], dtype=str).fillna("")
    pasda_workflow_df = pd.read_csv(workflow_inputs["py_pasda"], dtype=str).fillna("")
    socrata_workflow_df = pd.read_csv(workflow_inputs["py_socrata"], dtype=str).fillna("")

    assert set(arcgis_workflow_df["ID"]) == {"task-1", "task-1b"}
    assert set(pasda_workflow_df["ID"]) == {"task-3", "task-4"}
    assert set(socrata_workflow_df["ID"]) == {"task-2", "task-2b"}
    assert "Identifier" in arcgis_workflow_df.columns
    assert "Name" not in arcgis_workflow_df.columns
    assert "Created At" not in arcgis_workflow_df.columns
    assert "Updated At" not in arcgis_workflow_df.columns
    assert "Created At" not in pasda_workflow_df.columns
    assert "Updated At" not in socrata_workflow_df.columns


def test_harvest_task_dashboard_generates_standalone_websites_report(tmp_path: Path) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    code_schema_map_path = tmp_path / "code-schema-map.csv"
    outputs_dir = tmp_path / "outputs"

    pd.DataFrame(columns=["ID", "Title", "Harvest Workflow"]).to_csv(
        harvest_records_path, index=False
    )
    pd.DataFrame(
        [
            {
                "ID": "05b-27003",
                "Title": "Anoka County GIS Data Downloads",
                "Code": "w00_01",
                "Harvest Workflow": "",
            },
            {
                "ID": "11b-39003",
                "Title": "Allen County GIS Data Download Page",
                "Code": "w00_01",
                "Harvest Workflow": "",
            },
            {
                "ID": "1000f-0004",
                "Title": "Diversity Data Kids",
                "Code": "w00_01",
                "Harvest Workflow": "",
            },
            {
                "ID": "05b-27004",
                "Title": "Harvested Website",
                "Code": "05b-01",
                "Harvest Workflow": "py_arcgis_hub",
            },
        ]
    ).to_csv(websites_path, index=False)

    code_schema_map_path.write_text(
        "code_prefix,Related institution or source\n"
        "05,University of Minnesota\n"
        "11,The Ohio State University\n",
        encoding="utf-8",
    )

    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "code_schema_map_csv": str(code_schema_map_path),
            "output_tasks_csv": str(outputs_dir / "harvest-task-dashboard.csv"),
            "output_dashboard_html": str(outputs_dir / "harvest-task-dashboard.html"),
            "output_due_dashboard_html": str(outputs_dir / "harvest-task-dashboard-due.html"),
            "output_retrospective_dashboard_html": str(
                outputs_dir / "harvest-task-dashboard-retrospective.html"
            ),
            "output_workflow_dir": str(outputs_dir / "harvest-workflow-inputs"),
            "issue_repositories": [
                {
                    "name": "harvest-operations",
                    "issues_new_url": "https://github.com/geobtaa/harvest-operations/issues/new",
                    "template": "harvest-task.md",
                    "labels": ["harvest-task"],
                }
            ],
            "today": "2026-04-01",
        }
    )

    results = job.harvest_pipeline()

    standalone_dashboard_html = Path(results["standalone_dashboard_html"]).read_text(
        encoding="utf-8"
    )
    public_standalone_dashboard_html = Path(
        results["public_standalone_dashboard_html"]
    ).read_text(encoding="utf-8")
    standalone_view_html = job.render_dashboard_view(report_type="standalone")
    standalone_alias_html = job.render_dashboard_view(report_type="standalone-websites")

    assert standalone_dashboard_html == standalone_view_html
    assert standalone_dashboard_html == standalone_alias_html
    assert standalone_dashboard_html == public_standalone_dashboard_html
    assert "Standalone Websites by Institution" in standalone_dashboard_html
    assert "Get Latest Source CSVs" not in standalone_dashboard_html
    assert "Table of Contents" in standalone_dashboard_html
    assert "University of Minnesota" in standalone_dashboard_html
    assert "The Ohio State University" in standalone_dashboard_html
    assert "Other" in standalone_dashboard_html
    assert "Anoka County GIS Data Downloads" in standalone_dashboard_html
    assert "Allen County GIS Data Download Page" in standalone_dashboard_html
    assert "Diversity Data Kids" in standalone_dashboard_html
    assert "Harvested Website" not in standalone_dashboard_html
    assert 'href="#university-of-minnesota"' in standalone_dashboard_html
    assert 'href="#the-ohio-state-university"' in standalone_dashboard_html
    assert 'href="#other"' in standalone_dashboard_html
    assert 'id="university-of-minnesota"' in standalone_dashboard_html
    assert 'id="the-ohio-state-university"' in standalone_dashboard_html
    assert 'id="other"' in standalone_dashboard_html
    assert "https://geo.btaa.org/catalog/05b-27003" in standalone_dashboard_html
    assert "https://geo.btaa.org/catalog/11b-39003" in public_standalone_dashboard_html
    assert "https://geo.btaa.org/catalog/1000f-0004" in standalone_dashboard_html
    assert "https://github.com/geobtaa/harvest-operations/issues/new" in standalone_dashboard_html
    assert "template=standalone-website.md" in standalone_dashboard_html
    assert "Create issue on GitHub for new website" in standalone_dashboard_html
    assert standalone_dashboard_html.count("Create issue</a>") == 3
    assert (
        "https://geomg.lib.umn.edu/admin/documents?q=&amp;f%5Bb1g_code_s%5D%5B%5D=w00_01"
        not in standalone_dashboard_html
    )
    assert "Create issue on GitHub for new website" in public_standalone_dashboard_html
    assert "Create issue</a>" in public_standalone_dashboard_html
    assert "<code>w00_01</code>" not in standalone_dashboard_html
    assert "Last harvested:" not in standalone_dashboard_html
    assert "Periodicity:" not in standalone_dashboard_html
    assert Path(results["standalone_dashboard_html"]).name == (
        "harvest-task-dashboard-standalone-websites.html"
    )
    assert Path(results["public_standalone_dashboard_html"]).name == (
        "harvest-task-dashboard-standalone-websites.html"
    )


def test_harvest_task_dashboard_supports_alphanumeric_institution_prefixes(
    tmp_path: Path,
) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    code_schema_map_path = tmp_path / "code-schema-map.csv"
    outputs_dir = tmp_path / "outputs"

    pd.DataFrame(
        [
            {
                "ID": "task-b1g",
                "Title": "Curated Dataset Set",
                "Harvest Workflow": "template_csv",
                "Identifier": "site-b1g",
                "Code": "b1g-0001",
                "Last Harvested": "2026-04-01",
                "Accrual Periodicity": "weekly",
            },
            {
                "ID": "task-01",
                "Title": "Indiana Dataset Set",
                "Harvest Workflow": "template_csv",
                "Identifier": "site-01",
                "Code": "01a-01",
                "Last Harvested": "2026-04-01",
                "Accrual Periodicity": "weekly",
            },
        ]
    ).to_csv(harvest_records_path, index=False)

    pd.DataFrame(columns=["ID", "Harvest Workflow", "Name", "URL"]).to_csv(
        websites_path, index=False
    )

    code_schema_map_path.write_text(
        "code_prefix,Related institution or source\n"
        "01,Indiana University\n"
        "b1g,BTAA-GIN curated datasets\n",
        encoding="utf-8",
    )

    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "code_schema_map_csv": str(code_schema_map_path),
            "output_tasks_csv": str(outputs_dir / "harvest-task-dashboard.csv"),
            "output_dashboard_html": str(outputs_dir / "harvest-task-dashboard.html"),
            "output_due_dashboard_html": str(outputs_dir / "harvest-task-dashboard-due.html"),
            "output_retrospective_dashboard_html": str(
                outputs_dir / "harvest-task-dashboard-retrospective.html"
            ),
            "output_workflow_dir": str(outputs_dir / "harvest-workflow-inputs"),
            "today": "2026-04-03",
        }
    )

    institution_html = job.render_dashboard_view(report_type="institutions")

    assert "BTAA-GIN curated datasets" in institution_html
    assert "Indiana University" in institution_html
    assert 'href="#btaa-gin-curated-datasets"' in institution_html
    assert "Curated Dataset Set" in institution_html
    assert "Indiana Dataset Set" in institution_html


def test_harvest_task_dashboard_marks_pending_updates_tag_as_due(tmp_path: Path) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    outputs_dir = tmp_path / "outputs"

    pd.DataFrame(
        [
            {
                "ID": "task-pending",
                "Title": "Pending Updates Task",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "2026-03-29",
                "Accrual Periodicity": "irregular",
                "Tags": "queue:pending_updates|ops",
            }
        ]
    ).to_csv(harvest_records_path, index=False)

    pd.DataFrame(columns=["ID", "Harvest Workflow", "Name", "URL"]).to_csv(websites_path, index=False)

    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "output_tasks_csv": str(outputs_dir / "harvest-task-dashboard.csv"),
            "output_dashboard_html": str(outputs_dir / "harvest-task-dashboard.html"),
            "output_due_dashboard_html": str(outputs_dir / "harvest-task-dashboard-due.html"),
            "output_retrospective_dashboard_html": str(
                outputs_dir / "harvest-task-dashboard-retrospective.html"
            ),
            "output_workflow_dir": str(outputs_dir / "harvest-workflow-inputs"),
            "today": "2026-03-30",
        }
    )

    results = job.harvest_pipeline()

    task_df = pd.read_csv(results["task_csv"], dtype=str).fillna("")
    dashboard_html = Path(results["dashboard_html"]).read_text(encoding="utf-8")
    due_dashboard_html = Path(results["due_dashboard_html"]).read_text(encoding="utf-8")

    pending_task = task_df.loc[task_df["ID"] == "task-pending"].iloc[0]

    assert pending_task["Due Date"] == "2026-03-30"
    assert pending_task["Due Status"] == "Due"
    assert "Pending Updates Task" in dashboard_html
    assert "To be reviewed (1)" in dashboard_html
    assert "Pending Updates Task" in due_dashboard_html
    assert "2026-03-30" in due_dashboard_html


def test_harvest_task_dashboard_splits_review_and_todo_views(
    tmp_path: Path,
) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"

    pd.DataFrame(
        [
            {
                "ID": "calendar-due",
                "Title": "Calendar Due Task",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "2026-02-15",
                "Accrual Periodicity": "monthly",
                "Tags": "",
            },
            {
                "ID": "tag-due",
                "Title": "Tag Due Task",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "2026-03-29",
                "Accrual Periodicity": "irregular",
                "Tags": "queue:pending_updates",
            },
            {
                "ID": "calendar-future",
                "Title": "Calendar Future Task",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "2026-03-29",
                "Accrual Periodicity": "monthly",
                "Tags": "",
            },
            {
                "ID": "calendar-no-last-harvested",
                "Title": "Calendar No Last Harvested Task",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "",
                "Accrual Periodicity": "monthly",
                "Tags": "",
            },
            {
                "ID": "tag-future",
                "Title": "Tag Future Task",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "2026-03-29",
                "Accrual Periodicity": "irregular",
                "Tags": "queue:pending_harvest|harvest_due:2026-04-15",
            },
        ]
    ).to_csv(harvest_records_path, index=False)

    pd.DataFrame(columns=["ID", "Harvest Workflow", "Name", "URL"]).to_csv(websites_path, index=False)

    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "issue_repositories": [
                {
                    "name": "harvest-operations",
                    "issues_new_url": "https://github.com/geobtaa/harvest-operations/issues/new",
                    "template": "harvest-task.md",
                    "labels": ["harvest-task"],
                }
            ],
            "today": "2026-03-30",
        }
    )

    task_df = job._build_task_dataframe(
        pd.read_csv(harvest_records_path, dtype=str).fillna(""),
        pd.read_csv(websites_path, dtype=str).fillna(""),
    )
    review_html = job.render_dashboard_view(report_type="review")
    todo_html = job.render_dashboard_view(report_type="todo")

    calendar_due = task_df.loc[task_df["ID"] == "calendar-due"].iloc[0]
    tag_due = task_df.loc[task_df["ID"] == "tag-due"].iloc[0]
    tag_future = task_df.loc[task_df["ID"] == "tag-future"].iloc[0]

    assert calendar_due["Schedule Due Date"] == "2026-03-15"
    assert calendar_due["Schedule Due Status"] == "Due"
    assert calendar_due["Tag Due Date"] == ""
    assert tag_due["Schedule Due Date"] == ""
    assert tag_due["Tag Due Date"] == "2026-03-30"
    assert tag_due["Tag Due Status"] == "Due"
    assert tag_future["Tag Due Date"] == "2026-04-15"
    assert tag_future["Tag Due Status"] == "Scheduled"

    assert "Collections Triage" in review_html
    assert "Reharvest due (2)" in review_html
    assert "Reharvest upcoming (1)" in review_html
    assert "Calendar Due Task" in review_html
    assert "Calendar Future Task" in review_html
    assert "Calendar No Last Harvested Task" in review_html
    assert "Tag Due Task" not in review_html
    assert "Tag Future Task" not in review_html
    assert "Use the issue buttons" not in review_html
    assert "Create issue" not in review_html
    assert "github.com/geobtaa/harvest-operations/issues/new" not in review_html
    assert "Total Tasks" not in review_html
    assert "Reviews due" not in review_html
    assert "Harvests due" not in review_html
    assert 'class="summary"' not in review_html
    assert '<th class="actions">Update Harvest record</th>' in review_html
    assert 'class="action-link" href="https://geomg.lib.umn.edu/admin/documents/calendar-due/edit" target="_blank" rel="noreferrer">Update</a>' in review_html

    assert "Harvest Tasks To Do" in todo_html
    assert "To do (2)" in todo_html
    assert "<th class=\"actions\">Harvest record</th>" in todo_html
    assert "<th class=\"actions\">GitHub issues</th>" in todo_html
    assert "Tag Due Task" in todo_html
    assert "Tag Future Task" in todo_html
    assert "Calendar Due Task" not in todo_html
    assert "Calendar Future Task" not in todo_html
    assert "Calendar No Last Harvested Task" not in todo_html
    assert "Harvest record:" not in todo_html
    assert "<h3>" not in todo_html
    assert "Create Harvest task issue" in todo_html
    assert "Create Review due issue" in todo_html
    assert "template=harvest-task.md" in todo_html
    assert "template=review-due.md" in todo_html
    assert "github.com/geobtaa/harvest-operations/issues/new" in todo_html
    assert 'class="todo-issue-actions"' in todo_html
    assert 'class="action-link" href="https://geomg.lib.umn.edu/admin/documents/tag-due/edit" target="_blank" rel="noreferrer">Harvest record</a>' in todo_html
    assert todo_html.index(
        'href="https://geomg.lib.umn.edu/admin/documents/tag-due/edit"'
    ) < todo_html.index("Create Harvest task issue")
    assert "Tags: queue:pending_updates" in todo_html
    assert "Tags: queue:pending_updates" not in review_html
    assert 'class="triage-view"' in todo_html
    assert "border-radius: 0" in todo_html


def test_harvest_task_dashboard_creates_reviews_section_for_due_irregular_review_tags(
    tmp_path: Path,
) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    outputs_dir = tmp_path / "outputs"

    pd.DataFrame(
        [
            {
                "ID": "review-annual",
                "Title": "Annual Review Task",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "2025-03-15",
                "Accrual Periodicity": "Irregular",
                "Tags": "ops|review:1y|collection",
            },
            {
                "ID": "review-biennial",
                "Title": "Biennial Review Task",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "2025-05-01",
                "Accrual Periodicity": "Irregular",
                "Tags": "review:2y|ops",
            },
        ]
    ).to_csv(harvest_records_path, index=False)

    pd.DataFrame(columns=["ID", "Harvest Workflow", "Name", "URL"]).to_csv(websites_path, index=False)

    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "output_tasks_csv": str(outputs_dir / "harvest-task-dashboard.csv"),
            "output_dashboard_html": str(outputs_dir / "harvest-task-dashboard.html"),
            "output_due_dashboard_html": str(outputs_dir / "harvest-task-dashboard-due.html"),
            "output_retrospective_dashboard_html": str(
                outputs_dir / "harvest-task-dashboard-retrospective.html"
            ),
            "output_workflow_dir": str(outputs_dir / "harvest-workflow-inputs"),
            "today": "2026-04-01",
        }
    )

    results = job.harvest_pipeline()

    task_df = pd.read_csv(results["task_csv"], dtype=str).fillna("")
    dashboard_html = Path(results["dashboard_html"]).read_text(encoding="utf-8")
    due_dashboard_html = Path(results["due_dashboard_html"]).read_text(encoding="utf-8")

    annual_review = task_df.loc[task_df["ID"] == "review-annual"].iloc[0]
    biennial_review = task_df.loc[task_df["ID"] == "review-biennial"].iloc[0]

    assert annual_review["Review Date"] == "2026-03-15"
    assert annual_review["Review Status"] == "Due"
    assert annual_review["Due Status"] == "No Schedule"

    assert biennial_review["Review Date"] == "2027-05-01"
    assert biennial_review["Review Status"] == "Scheduled"
    assert biennial_review["Due Status"] == "No Schedule"

    assert "To be reviewed (2)" in dashboard_html
    assert "Annual Review Task" in dashboard_html
    assert "2026-03-15" in dashboard_html
    assert "Biennial Review Task" in dashboard_html
    assert "To be harvested" not in dashboard_html
    assert "To be reviewed (1)" in due_dashboard_html
    assert "Annual Review Task" in due_dashboard_html
    assert "Biennial Review Task" not in due_dashboard_html


def test_irregular_review_uses_latest_provenance_review_date(tmp_path: Path) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    outputs_dir = tmp_path / "outputs"

    pd.DataFrame(
        [
            {
                "ID": "harvest_08d-01",
                "Title": "Digital Map Drawer",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "2021-04-27",
                "Accrual Periodicity": "Irregular",
                "Tags": "ogm|review:2y",
                "Provenance": (
                    "2021-04-27 / harvest|2026-08-15 / review / completed|"
                    "2026-10-08 / review / IIIF and thumbnails working"
                ),
            }
        ]
    ).to_csv(harvest_records_path, index=False)
    pd.DataFrame(columns=["ID", "Harvest Workflow", "Name", "URL"]).to_csv(
        websites_path, index=False
    )

    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "output_tasks_csv": str(outputs_dir / "harvest-task-dashboard.csv"),
            "output_dashboard_html": str(outputs_dir / "harvest-task-dashboard.html"),
            "output_due_dashboard_html": str(
                outputs_dir / "harvest-task-dashboard-due.html"
            ),
            "output_review_dashboard_html": str(
                outputs_dir / "harvest-task-dashboard-review.html"
            ),
            "output_todo_dashboard_html": str(
                outputs_dir / "harvest-task-dashboard-todo.html"
            ),
            "output_retrospective_dashboard_html": str(
                outputs_dir / "harvest-task-dashboard-retrospective.html"
            ),
            "output_workflow_dir": str(outputs_dir / "harvest-workflow-inputs"),
            "today": "2026-10-17",
        }
    )

    results = job.harvest_pipeline()

    task = pd.read_csv(results["task_csv"], dtype=str).fillna("").iloc[0]
    review_html = Path(results["review_dashboard_html"]).read_text(encoding="utf-8")

    assert task["Last Reviewed"] == "2026-10-08"
    assert task["Review Date"] == "2028-10-08"
    assert task["Review Status"] == "Scheduled"
    assert "Last reviewed: 2026-10-08" in review_html
    assert "Next Review · 2028-10-08" in review_html


def test_harvest_task_dashboard_routes_pending_harvest_rows_to_harvest_section(
    tmp_path: Path,
) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    outputs_dir = tmp_path / "outputs"

    pd.DataFrame(
        [
            {
                "ID": "task-pending-harvest",
                "Title": "Pending Harvest Task",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "2026-03-29",
                "Accrual Periodicity": "Irregular",
                "Tags": "queue:pending_harvest|harvest_due:2026-04-01|ops",
            }
        ]
    ).to_csv(harvest_records_path, index=False)

    pd.DataFrame(columns=["ID", "Harvest Workflow", "Name", "URL"]).to_csv(websites_path, index=False)

    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "output_tasks_csv": str(outputs_dir / "harvest-task-dashboard.csv"),
            "output_dashboard_html": str(outputs_dir / "harvest-task-dashboard.html"),
            "output_due_dashboard_html": str(outputs_dir / "harvest-task-dashboard-due.html"),
            "output_retrospective_dashboard_html": str(
                outputs_dir / "harvest-task-dashboard-retrospective.html"
            ),
            "output_workflow_dir": str(outputs_dir / "harvest-workflow-inputs"),
            "today": "2026-04-01",
        }
    )

    results = job.harvest_pipeline()

    task_df = pd.read_csv(results["task_csv"], dtype=str).fillna("")
    dashboard_html = Path(results["dashboard_html"]).read_text(encoding="utf-8")
    due_dashboard_html = Path(results["due_dashboard_html"]).read_text(encoding="utf-8")
    pending_harvest_task = task_df.loc[task_df["ID"] == "task-pending-harvest"].iloc[0]

    assert pending_harvest_task["Due Date"] == "2026-04-01"
    assert pending_harvest_task["Due Status"] == "Due"
    assert "Pending Harvest Task" in dashboard_html
    assert "To be harvested (1)" in dashboard_html
    assert "To be reviewed" not in dashboard_html
    assert "Pending Harvest Task" in due_dashboard_html
    assert "2026-04-01" in due_dashboard_html


def test_harvest_task_dashboard_marks_pending_harvest_rows_due_today() -> None:
    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": "unused-harvest-records.csv",
            "websites_csv": "unused-websites.csv",
            "today": "2026-06-04",
        }
    )
    harvest_df = pd.DataFrame(
        [
            {
                "ID": "task-pending-default",
                "Title": "Pending Harvest Default",
                "Harvest Workflow": "py_ogm_aardvark",
                "Last Harvested": "",
                "Accrual Periodicity": "Irregular",
                "Tags": "queue:pending_harvest",
            },
            {
                "ID": "task-pending-due-alias",
                "Title": "Pending Harvest Due Alias",
                "Harvest Workflow": "py_ogm_aardvark",
                "Last Harvested": "",
                "Accrual Periodicity": "Irregular",
                "Tags": "queue:pending_harvest|due:2026-06-04|review:1y",
            },
        ]
    )
    websites_df = pd.DataFrame(columns=["ID", "Harvest Workflow"])

    task_df = job._build_task_dataframe(harvest_df, websites_df)
    pending_default = task_df.loc[task_df["ID"] == "task-pending-default"].iloc[0]
    pending_due_alias = task_df.loc[task_df["ID"] == "task-pending-due-alias"].iloc[0]

    assert pending_default["Due Date"] == "2026-06-04"
    assert pending_default["Due Status"] == "Due"
    assert pending_default["Days Until Due"] == "0"
    assert pending_due_alias["Due Date"] == "2026-06-04"
    assert pending_due_alias["Due Status"] == "Due"
    assert pending_due_alias["Review Status"] == "No Review"


def test_harvest_task_dashboard_honors_due_tags_for_every_pending_queue_type() -> None:
    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": "unused-harvest-records.csv",
            "websites_csv": "unused-websites.csv",
            "today": "2026-06-04",
        }
    )
    harvest_df = pd.DataFrame(
        [
            {
                "ID": "pending-updates",
                "Title": "Pending Updates",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "",
                "Accrual Periodicity": "Irregular",
                "Tags": "queue:pending_updates|due:2026-06-18",
            },
            {
                "ID": "pending-review",
                "Title": "Pending Review",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "2026-01-01",
                "Accrual Periodicity": "Irregular",
                "Tags": "queue:pending_review|due:2026-06-18",
            },
        ]
    )
    websites_df = pd.DataFrame(columns=["ID", "Harvest Workflow"])

    task_df = job._build_task_dataframe(harvest_df, websites_df)
    pending_updates = task_df.loc[task_df["ID"] == "pending-updates"].iloc[0]
    pending_review = task_df.loc[task_df["ID"] == "pending-review"].iloc[0]

    assert pending_updates["Tag Due Date"] == "2026-06-18"
    assert pending_updates["Due Date"] == "2026-06-18"
    assert pending_updates["Due Status"] == "Scheduled"
    assert pending_review["Tag Due Date"] == "2026-06-18"
    assert pending_review["Due Date"] == "2026-06-18"
    assert pending_review["Review Date"] == "2026-06-18"
    assert pending_review["Review Status"] == "Scheduled"


def test_harvest_task_dashboard_generates_retrospective_report_with_month_grouping(
    tmp_path: Path,
) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    outputs_dir = tmp_path / "outputs"

    pd.DataFrame(
        [
            {
                "ID": "task-retro-1",
                "Title": "Retro Record One",
                "Identifier": "retro-1",
                "Harvest Workflow": "template_csv",
                "Last Harvested": "2026-03-15",
                "Provenance": '2026-03-20 / review / completed|2026-04-01 / augment / Resource Type to "Index maps|Aerial Photographs"|2026-04-05 / harvest / added 365, retired 1',
            },
            {
                "ID": "task-retro-2",
                "Title": "Retro Record Two",
                "Identifier": "retro-2",
                "Harvest Workflow": "template_json",
                "Last Harvested": "2026-04-10",
                "Provenance": "2026-04-12 / harvest|2026-04-13 / ingest",
            },
        ]
    ).to_csv(harvest_records_path, index=False)

    pd.DataFrame(columns=["ID", "Harvest Workflow", "Name", "URL"]).to_csv(websites_path, index=False)

    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "output_tasks_csv": str(outputs_dir / "harvest-task-dashboard.csv"),
            "output_dashboard_html": str(outputs_dir / "harvest-task-dashboard.html"),
            "output_due_dashboard_html": str(outputs_dir / "harvest-task-dashboard-due.html"),
            "output_retrospective_dashboard_html": str(
                outputs_dir / "harvest-task-dashboard-retrospective.html"
            ),
            "output_workflow_dir": str(outputs_dir / "harvest-workflow-inputs"),
            "arcgis_reports_dir": str(outputs_dir),
            "today": "2026-04-15",
        }
    )

    results = job.harvest_pipeline()

    retrospective_dashboard_html = Path(results["retrospective_dashboard_html"]).read_text(
        encoding="utf-8"
    )
    retrospective_view_html = job.render_dashboard_view(report_type="retrospective")
    arcgis_retrospective_html = job.render_dashboard_view(
        report_type="retrospective",
        workflow="py_arcgis_hub",
    )

    assert "Harvest Task Retrospective" in retrospective_dashboard_html
    assert "April 2026" in retrospective_dashboard_html
    assert "March 2026" in retrospective_dashboard_html
    assert "Total Actions" not in retrospective_dashboard_html
    assert "Harvested</span>" not in retrospective_dashboard_html
    assert "Reviewed</span>" not in retrospective_dashboard_html
    assert "Months</span>" not in retrospective_dashboard_html
    assert "4 actions" in retrospective_dashboard_html
    assert "1 action" in retrospective_dashboard_html
    assert "2026-04-12" in retrospective_dashboard_html
    assert "2026-03-20" in retrospective_dashboard_html
    assert ">review</span>" in retrospective_dashboard_html
    assert ">harvest</span>" in retrospective_dashboard_html
    assert ">ingest</span>" in retrospective_dashboard_html
    assert ">augment</span>" in retrospective_dashboard_html
    assert "border: 1px solid currentColor" in retrospective_dashboard_html
    assert ".status-pill--harvest { color: var(--action-harvest); background-color: var(--action-harvest-soft); }" in retrospective_dashboard_html
    assert ".status-pill--review { color: var(--action-review); background-color: var(--action-review-soft); }" in retrospective_dashboard_html
    assert ".status-pill--ingest { color: var(--action-ingest); background-color: var(--action-ingest-soft); }" in retrospective_dashboard_html
    assert ".status-pill--other { color: var(--action-other); background-color: var(--action-other-soft); }" in retrospective_dashboard_html
    assert "<th>Workflow</th>" not in retrospective_dashboard_html
    assert 'data-label="Workflow"' not in retrospective_dashboard_html
    assert 'class="status-pill status-pill--harvest">harvest</span>' in retrospective_dashboard_html
    assert 'class="status-pill status-pill--review">review</span>' in retrospective_dashboard_html
    assert 'class="status-pill status-pill--ingest">ingest</span>' in retrospective_dashboard_html
    assert 'class="status-pill status-pill--other">augment</span>' in retrospective_dashboard_html
    assert ">completed</div>" in retrospective_dashboard_html
    assert ">added 365, retired 1</div>" in retrospective_dashboard_html
    assert "harvest / added 365, retired 1" not in retrospective_dashboard_html
    assert "2026-04-12" in retrospective_dashboard_html
    assert retrospective_dashboard_html == job.render_dashboard_view(
        report_type="retrospective", public=True
    )
    assert '>Resource Type to &quot;Index maps|Aerial Photographs&quot;</div>' in retrospective_dashboard_html
    assert retrospective_dashboard_html.count(">harvest</span>") >= 2
    assert "Last Harvested field" not in retrospective_dashboard_html
    assert "2026-04-10" not in retrospective_dashboard_html
    assert "2026-03-15" not in retrospective_dashboard_html
    assert "Harvest Task Retrospective" in retrospective_view_html
    assert "ArcGIS Hubs Harvest Report - Unknown date" in arcgis_retrospective_html
    assert "Harvest report date" in arcgis_retrospective_html
    assert "ArcGIS Hub Harvest Results" in arcgis_retrospective_html
    assert "No ArcGIS Hub harvest records were found in the input file." in arcgis_retrospective_html


def test_harvest_task_issue_body_includes_hidden_task_marker() -> None:
    job = HarvestTaskDashboardJob({"today": "2026-04-01"})

    body = job._build_issue_body(
        {
            "ID": "harvest_ornl",
            "Title": "Harvest record for ORNL LandScan Viewer",
            "Due Date": "2026-04-30",
            "Last Harvested": "2026-03-30",
            "Identifier": "04a-01",
        }
    )

    assert "<!-- harvest-task-key: harvest:harvest_ornl:2026-04-30 -->" in body


def test_standalone_website_issue_body_includes_hidden_task_marker() -> None:
    job = HarvestTaskDashboardJob({"today": "2026-04-01"})

    body = job._build_standalone_issue_body(
        {
            "ID": "05b-27003",
            "Title": "Anoka County GIS Data Downloads",
            "Identifier": "https://www.anokacounty.us/1990/Data-Downloads",
            "Website Platform": "Other",
            "Code": "w00_01",
            "__institution_group": "University of Minnesota",
        }
    )

    assert "<!-- harvest-task-key: standalone:05b-27003 -->" in body


def test_harvest_task_dashboard_links_existing_issue_when_marker_matches(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harvest_records_path = tmp_path / "harvest-records.csv"
    websites_path = tmp_path / "websites.csv"
    outputs_dir = tmp_path / "outputs"

    pd.DataFrame(
        [
            {
                "ID": "harvest_ornl",
                "Title": "Harvest record for ORNL LandScan Viewer",
                "Harvest Workflow": "template_csv",
                "Identifier": "04a-01",
                "Code": "04a-01",
                "Last Harvested": "2026-03-30",
                "Accrual Periodicity": "monthly",
            }
        ]
    ).to_csv(harvest_records_path, index=False)

    pd.DataFrame(columns=["ID", "Harvest Workflow", "Name", "URL"]).to_csv(websites_path, index=False)

    job = HarvestTaskDashboardJob(
        {
            "harvest_records_csv": str(harvest_records_path),
            "websites_csv": str(websites_path),
            "output_tasks_csv": str(outputs_dir / "harvest-task-dashboard.csv"),
            "output_dashboard_html": str(outputs_dir / "harvest-task-dashboard.html"),
            "output_due_dashboard_html": str(outputs_dir / "harvest-task-dashboard-due.html"),
            "output_retrospective_dashboard_html": str(
                outputs_dir / "harvest-task-dashboard-retrospective.html"
            ),
            "output_workflow_dir": str(outputs_dir / "harvest-workflow-inputs"),
            "issue_repositories": [
                {
                    "name": "harvest-operations",
                    "repository": "geobtaa/harvest-operations",
                    "issues_new_url": "https://github.com/geobtaa/harvest-operations/issues/new",
                    "template": "harvest-task.md",
                    "lookup_existing_issues": True,
                    "labels": ["harvest-task"],
                }
            ],
            "today": "2026-04-01",
        }
    )

    def fake_fetch_existing_issue_index(
        issue_repository: dict[str, str],
        repository_slug: str,
    ) -> dict[str, dict[str, str]]:
        assert issue_repository["name"] == "harvest-operations"
        assert repository_slug == "geobtaa/harvest-operations"
        return {
            "harvest:harvest_ornl:2026-04-30": {
                "html_url": "https://github.com/geobtaa/harvest-operations/issues/123",
                "number": "123",
                "state": "open",
            }
        }

    monkeypatch.setattr(job, "_fetch_existing_issue_index", fake_fetch_existing_issue_index)

    results = job.harvest_pipeline()
    dashboard_html = Path(results["dashboard_html"]).read_text(encoding="utf-8")
    public_dashboard_html = Path(results["public_dashboard_html"]).read_text(encoding="utf-8")
    public_view_html = job.render_dashboard_view(public=True)
    public_retrospective_html = job.render_dashboard_view(report_type="retrospective", public=True)

    assert "Open issue #123" in dashboard_html
    assert "Harvest record for ORNL LandScan Viewer" not in dashboard_html
    assert "ORNL LandScan Viewer" in dashboard_html
    assert "https://github.com/geobtaa/harvest-operations/issues/123" in dashboard_html
    assert "Create issue" not in dashboard_html
    assert "Open issue #123" in public_dashboard_html
    assert "https://github.com/geobtaa/harvest-operations/issues/123" in public_dashboard_html
    assert "Create issue" not in public_dashboard_html
    assert "https://geo.btaa.org/search?include_filters%5Bb1g_code_s%5D%5B%5D=04a-01" in public_dashboard_html
    assert "https://geomg.lib.umn.edu/admin/documents/harvest_ornl/edit" in public_dashboard_html
    assert "https://geo.btaa.org/resources/04a-01" in public_dashboard_html
    assert "https://geo.btaa.org/search?include_filters%5Bb1g_code_s%5D%5B%5D=04a-01" in public_retrospective_html
    assert "https://geomg.lib.umn.edu/admin/documents/harvest_ornl/edit" in public_retrospective_html
    assert public_view_html == public_dashboard_html


def test_todo_issue_choices_are_hidden_when_a_template_issue_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    job = HarvestTaskDashboardJob(
        {
            "issue_repositories": [
                {
                    "name": "harvest-operations",
                    "repository": "geobtaa/harvest-operations",
                    "issues_new_url": "https://github.com/geobtaa/harvest-operations/issues/new",
                    "lookup_existing_issues": True,
                }
            ]
        }
    )
    row = {
        "ID": "harvest_review",
        "Title": "Reviewable Record",
        "Review Date": "2026-05-01",
        "Tag Due Date": "2026-05-01",
    }

    def fake_fetch_existing_issue_index(
        issue_repository: dict[str, str],
        repository_slug: str,
    ) -> dict[str, dict[str, str]]:
        return {
            "review:harvest_review:2026-05-01": {
                "html_url": "https://github.com/geobtaa/harvest-operations/issues/456",
                "number": "456",
                "state": "open",
            }
        }

    monkeypatch.setattr(job, "_fetch_existing_issue_index", fake_fetch_existing_issue_index)
    issue_html = job._render_issue_links(row, template_choices=True)

    assert "Open issue #456" in issue_html
    assert "Create Harvest task issue" not in issue_html
    assert "Create Review due issue" not in issue_html
