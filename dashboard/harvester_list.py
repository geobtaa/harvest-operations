"""List every harvester, with its last run and result, for the home page."""

from datetime import date
from typing import Any

import pandas as pd

from dashboard.harvest_task_dashboard import HarvestTaskDashboardJob

# In page order. The last run comes from one of these:
#   report: the shared report files for this workflow, which also give the result
#   record: Last Harvested in one harvest record
#   record_workflows: the latest Last Harvested among records with these workflows
HARVESTERS = {
    "Regular": (
        {"label": "ArcGIS Hub", "url": "/harvesters/arcgis", "report": "py_arcgis_hub"},
        {"label": "Socrata", "url": "/harvesters/socrata", "report": "py_socrata"},
        {"label": "CKAN", "url": "/harvesters/ckan", "report": "py_ckan"},
        {
            "label": "Standalone Websites",
            "url": "/harvesters/standalone-websites",
            "report": "standalone-websites",
        },
        {"label": "HDX", "url": "/harvesters/hdx", "record": "harvest_99-1400"},
        {
            "label": "PASDA Metadata Directory",
            "url": "/harvesters/pasda",
            "record": "harvest_08a-04",
        },
    ),
    "Occasional": (
        {
            "label": "OpenGeoMetadata Aardvark",
            "url": "/harvesters/ogm-aardvark",
            "record_workflows": ("py_ogm_aardvark",),
        },
        {
            "label": "OpenGeoMetadata Wisconsin",
            "url": "/harvesters/ogmWisc",
            "record": "harvest_10d_00",
        },
        {
            "label": "OAI-PMH",
            "url": "/static/oai-qdc.html",
            "record_workflows": ("py_oaipmh", "py_oai_pmh", "py_oai_qdc"),
        },
        {"label": "uMedia", "url": "/harvesters/umedia", "record": "harvest_05d-01_py"},
        {
            "label": "Polar Geospatial Center",
            "url": "/harvesters/pgc",
            "record": "harvest_05d-06",
        },
        {
            "label": "Oregon Digital Maps",
            "url": "/harvesters/oregon-digital-maps",
            "record": "harvest_17d-01",
        },
        {"label": "Chicago Luna", "url": "/harvesters/chicago-luna"},
    ),
}


def build_harvester_list(job: HarvestTaskDashboardJob) -> dict[str, list[dict[str, Any]]]:
    """Return each group of harvesters with last_run, result, and links filled in."""
    records = pd.DataFrame(columns=["ID", "Harvest Workflow", "Last Harvested"])
    if job.harvest_records_path.is_file():
        records = job._load_csv(job.harvest_records_path)
        job._ensure_columns(records, ["ID", "Harvest Workflow", "Last Harvested"])

    return {
        group: [
            {
                "label": harvester["label"],
                "url": harvester["url"],
                "last_run": "",
                "result": "",
                **(
                    last_run_from_report(job, harvester["report"])
                    if "report" in harvester
                    else last_run_from_records(job, records, harvester)
                ),
            }
            for harvester in harvesters
        ]
        for group, harvesters in HARVESTERS.items()
    }


def last_run_from_report(job: HarvestTaskDashboardJob, workflow: str) -> dict[str, Any]:
    if workflow == "standalone-websites":
        paths = job._standalone_website_report_paths()
        if not paths:
            return {}
        report = job._load_csv(paths[0][1])
        total = count(report, "Sites Checked")
        problems = count(report, "Broken Links")
        short_text = "broken"
        problem_text, good_text = "links broken", f"{total} of {total} links work"
    else:
        paths = job._harvest_report_paths(workflow)
        if not paths:
            return {}
        report = job._load_harvest_report(paths[0][1])
        total = len(report)
        problems = int(report["Harvest Run"].str.strip().str.lower().eq("error").sum())
        short_text = "failed"
        problem_text, good_text = "sites had errors", f"{total} of {total} sites harvested"

    return {
        "last_run": format_date(paths[0][0]),
        "result": f"{problems} of {total} {problem_text}" if problems else good_text,
        "warning": f"{problems} {short_text}" if problems else "",
        "state": "warning" if problems else "success",
        "reports_url": ""
        if workflow == "standalone-websites"
        else f"/jobs/harvest-task-dashboard/reports/{workflow}",
    }


def last_run_from_records(
    job: HarvestTaskDashboardJob, records: pd.DataFrame, harvester: dict[str, Any]
) -> dict[str, Any]:
    if "record" in harvester:
        matches = records[records["ID"].str.strip().eq(harvester["record"])]
    else:
        workflows = harvester.get("record_workflows", ())
        matches = records[records["Harvest Workflow"].str.strip().isin(workflows)]
    if matches.empty:
        return {}

    last_run = pd.to_datetime(matches["Last Harvested"], errors="coerce").max()
    return {
        "last_run": "" if pd.isna(last_run) else format_date(last_run),
        "note": f"latest of {len(matches)} sources" if len(matches) > 1 else "",
        "record_url": job._harvest_record_url(harvester.get("record", "")) or "",
    }


def count(report: pd.DataFrame, column: str) -> int:
    values = pd.to_numeric(report.get(column, pd.Series(dtype=str)), errors="coerce")
    return int(values.fillna(0).sum())


def format_date(value: date) -> str:
    return f"{value:%b} {value.day}, {value.year}"
