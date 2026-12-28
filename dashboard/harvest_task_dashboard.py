from __future__ import annotations

import csv
from html import escape
import os
from pathlib import Path
import re
from typing import Any, Callable
from urllib.parse import quote, urlencode

import pandas as pd
import requests


UNSCHEDULED_PERIODICITIES = {
    "",
    "ad hoc",
    "as needed",
    "irregular",
    "not planned",
    "none",
    "one time",
    "once",
    "unknown",
}

CONSOLIDATED_WORKFLOW_TITLES = {
    "py_arcgis_hub": "Scan ArcGIS Hubs",
    "py_ckan": "Scan CKAN Sites",
    "py_socrata": "Scan Socrata Sites",
}

CONSOLIDATED_WORKFLOW_PERIODICITY_OVERRIDES = {
    "py_ckan": "Monthly",
}

ADMIN_BASE_URL = "https://geomg.lib.umn.edu/admin"
ADMIN_RESTRICTED_GLYPH = "🔒"

SOURCE_HARVEST_RECORDS_EXPORT_URL = (
    f"{ADMIN_BASE_URL}/documents?"
    "f%5Bb1g_publication_state_s%5D%5B%5D=draft&"
    "f%5Bgbl_resourceClass_sm%5D%5B%5D=Series"
)
SOURCE_WEBSITES_EXPORT_URL = (
    f"{ADMIN_BASE_URL}/documents?"
    "f%5Bb1g_publication_state_s%5D%5B%5D=published&"
    "f%5Bgbl_resourceClass_sm%5D%5B%5D=Websites"
)
DEFAULT_HARVEST_RECORDS_CSV = "inputs/harvest-records.csv"
DEFAULT_WEBSITES_CSV = "reference_data/websites.csv"
STANDALONE_WEBSITE_CODE = "w00_01"

HARVEST_RECORD_LINKS = {
    "py_arcgis_hub": f"{ADMIN_BASE_URL}/documents?f%5Bb1g_harvestWorkflow_s%5D%5B%5D=py_arcgis_hub&f%5Bgbl_resourceClass_sm%5D%5B%5D=Series&rows=20&sort=score+desc",
    "py_socrata": f"{ADMIN_BASE_URL}/documents?f%5Bb1g_websitePlatform_s%5D%5B%5D=Socrata&f%5Bgbl_resourceClass_sm%5D%5B%5D=Series&rows=20&sort=score+desc",
}

HARVEST_WORKFLOW_STATIC_PAGES = {
    "py_arcgis_hub": {
        "label": "ArcGIS Harvester",
        "url": "/static/arcgis.html",
    },
    "py_chicago_luna": {
        "label": "Chicago Luna Harvester",
        "url": "/static/chicago-luna.html",
    },
    "py_ckan": {
        "label": "CKAN Harvester",
        "url": "/static/ckan.html",
    },
    "py_hdx": {
        "label": "HDX Harvester",
        "url": "/static/hdx.html",
    },
    "py_isgs": {
        "label": "ISGS Harvester",
        "url": "/static/isgs.html",
    },
    "py_oai_qdc": {
        "label": "OAI QDC Harvester",
        "url": "/static/oai-qdc.html",
    },
    "py_ogm_aardvark": {
        "label": "OpenGeoMetadata Aardvark Harvester",
        "url": "/static/ogm-aardvark.html",
    },
    "py_ogm_wisc": {
        "label": "OpenGeoMetadata Wisconsin Harvester",
        "url": "/static/ogmWisc.html",
    },
    "py_ogmwisc": {
        "label": "OpenGeoMetadata Wisconsin Harvester",
        "url": "/static/ogmWisc.html",
    },
    "py_pasda": {
        "label": "PASDA Harvester",
        "url": "/static/pasda.html",
    },
    "py_socrata": {
        "label": "Socrata Harvester",
        "url": "/static/socrata.html",
    },
    "standalone-websites": {
        "label": "Standalone Website Link Check",
        "url": "/static/standalone-websites.html",
    },
}

FREQUENT_HARVESTERS = (
    {
        "workflow": "py_arcgis_hub",
        "label": "ArcGIS Hub",
        "group": "Batch tasks",
        "static_page": HARVEST_WORKFLOW_STATIC_PAGES["py_arcgis_hub"],
        "report_workflow": "py_arcgis_hub",
    },
    {
        "workflow": "py_socrata",
        "label": "Socrata",
        "group": "Batch tasks",
        "static_page": HARVEST_WORKFLOW_STATIC_PAGES["py_socrata"],
        "report_workflow": "py_socrata",
    },
    {
        "workflow": "py_hdx",
        "label": "HDX",
        "group": "Single-site tasks",
        "static_page": HARVEST_WORKFLOW_STATIC_PAGES["py_hdx"],
        "harvest_record_code": "99-1400",
        "harvest_record_workflow": "py_hdx",
        "last_run_path": "outputs/hdx_primary.csv",
    },
    {
        "workflow": "py_ckan",
        "label": "CKAN",
        "group": "Batch tasks",
        "static_page": HARVEST_WORKFLOW_STATIC_PAGES["py_ckan"],
        "report_workflow": "py_ckan",
    },
    {
        "workflow": "standalone-websites",
        "label": "Standalone Websites",
        "group": "Batch tasks",
        "static_page": HARVEST_WORKFLOW_STATIC_PAGES["standalone-websites"],
        "standalone_website_report": True,
    },
    {
        "workflow": "pasda-metadata",
        "label": "PASDA Metadata Directory",
        "group": "Single-site tasks",
        "static_page": {
            "label": "PASDA Metadata Directory Harvester",
            "url": "/static/pasda-metadata.html",
        },
        "harvest_record_code": "08a-04",
        "harvest_record_workflow": "py_pasda_metadata_directory",
        "last_run_path": "registry/pasda_metadata_registry.csv",
    },
)

DEFAULT_DEDICATED_WORKFLOW_VIEWS = ("py_arcgis_hub", "py_socrata")
ISSUE_TASK_MARKER_PREFIX = "harvest-task-key"
DEFAULT_STANDALONE_ISSUE_TEMPLATE = "standalone-website.md"
TODO_ISSUE_TEMPLATES = (
    {"label": "Harvest task", "template": "harvest-task.md", "issue_type": "harvest"},
    {"label": "Review due", "template": "review-due.md", "issue_type": "review"},
)
DEFAULT_CODE_SCHEMA_MAP_PATH = "schemas/code-schema-map.csv"
DEFAULT_GEO_API_FACET_URL = ""
DEFAULT_GEO_API_TIMEOUT_SECONDS = 10
GEO_API_FACET_PAGE_SIZE = 100
OTHER_INSTITUTION_LABEL = "Other"
DEFAULT_ARCGIS_REPORTS_DIR = "reports/arcgis"
DEFAULT_SOCRATA_REPORTS_DIR = "reports/socrata"
DEFAULT_CKAN_REPORTS_DIR = "reports/ckan"
DEFAULT_STANDALONE_WEBSITES_REPORTS_DIR = "reports/standalone-websites"
DEFAULT_PUBLIC_DASHBOARD_SITE_BASE_PATH = "/harvest-operations"
TRIAGE_TITLE_MAX_LENGTH = 72
VALID_DASHBOARD_TASKS = {"all", "source_csvs", "triage", "reports", "lists"}
LEGACY_DATED_DASHBOARD_REPORT_PATTERN = re.compile(
    r"^\d{4}-\d{2}-\d{2}_harvest-task-dashboard"
    r"(?:-(?:due|review|todo|records|institutions|map-collections|standalone-websites|retrospective))?"
    r"\.html$"
)
LEGACY_DATED_PUBLIC_REPORT_PATTERN = re.compile(
    r"^\d{4}-\d{2}-\d{2}_harvest-task-dashboard.*-public\.html$"
)
LEGACY_DATED_TASK_CSV_PATTERN = re.compile(
    r"^\d{4}-\d{2}-\d{2}_harvest-task-dashboard\.csv$"
)
DATED_WORKFLOW_DASHBOARD_REPORT_PATTERN = re.compile(
    r"^(\d{4}-\d{2}-\d{2})_harvest-task-dashboard-(py-[a-z0-9-]+)\.html$"
)
ARCGIS_REPORT_FILENAME_PATTERN = re.compile(r"^(\d{4}-\d{2}-\d{2})_arcgis_report\.csv$")
SOCRATA_REPORT_FILENAME_PATTERN = re.compile(r"^(\d{4}-\d{2}-\d{2})_socrata_report\.csv$")
CKAN_REPORT_FILENAME_PATTERN = re.compile(r"^(\d{4}-\d{2}-\d{2})_ckan_report\.csv$")
STANDALONE_WEBSITES_REPORT_FILENAME_PATTERN = re.compile(
    r"^(\d{4}-\d{2}-\d{2})_standalone_websites_report\.csv$"
)
ARCGIS_REPORT_NUMBER_COLUMNS = (
    "Total Records Found",
    "New Records",
    "Unpublished Records",
)
ARCGIS_REPORT_STATUS_COLUMNS = ("Harvest Run", "Harvest Message")
HARVEST_REPORT_WORKFLOW_CONFIG = {
    "py_arcgis_hub": {
        "title": "ArcGIS Hubs Harvest Report",
        "results_heading": "ArcGIS Hub Harvest Results",
        "current_heading": "Currently Harvested ArcGIS Hubs",
        "empty_message": "No ArcGIS Hub harvest records were found in the input file.",
        "description": "This report summarizes the ArcGIS Hub harvest run for the date shown below.",
    },
    "py_socrata": {
        "title": "Socrata Harvest Report",
        "results_heading": "Socrata Harvest Results",
        "current_heading": "Currently Harvested Socrata Sites",
        "empty_message": "No Socrata harvest records were found in the input file.",
        "description": "This report summarizes the Socrata harvest run for the date shown below.",
    },
    "py_ckan": {
        "title": "CKAN Harvest Report",
        "results_heading": "CKAN Harvest Results",
        "current_heading": "Currently Harvested CKAN Sites",
        "empty_message": "No CKAN harvest records were found in the input file.",
        "description": "This report summarizes the CKAN harvest run for the date shown below.",
    },
}


class HarvestTaskDashboardJob:
    def __init__(self, config: dict[str, Any]):
        self.config = config
        self.dashboard_task = self._clean_value(config.get("dashboard_task", "all")).lower() or "all"
        if self.dashboard_task not in VALID_DASHBOARD_TASKS:
            raise ValueError(
                "dashboard_task must be one of: "
                f"{', '.join(sorted(VALID_DASHBOARD_TASKS))}"
            )
        self.harvest_records_path = Path(
            config.get("harvest_records_csv", DEFAULT_HARVEST_RECORDS_CSV)
        )
        self.websites_path = Path(config.get("websites_csv", DEFAULT_WEBSITES_CSV))
        self.output_tasks_csv = Path(config.get("output_tasks_csv", "reports/harvest-task-dashboard.csv"))
        self.output_dashboard_html = Path(
            config.get("output_dashboard_html", "reports/harvest-task-dashboard.html")
        )
        self.output_due_dashboard_html = Path(
            config.get("output_due_dashboard_html", "reports/harvest-task-dashboard-due.html")
        )
        self.output_review_dashboard_html = Path(
            config.get(
                "output_review_dashboard_html",
                self.output_dashboard_html.with_name(
                    f"{self.output_dashboard_html.stem}-review{self.output_dashboard_html.suffix}"
                ),
            )
        )
        self.output_todo_dashboard_html = Path(
            config.get(
                "output_todo_dashboard_html",
                self.output_dashboard_html.with_name(
                    f"{self.output_dashboard_html.stem}-todo{self.output_dashboard_html.suffix}"
                ),
            )
        )
        self.output_records_dashboard_html = Path(
            config.get(
                "output_records_dashboard_html",
                self.output_dashboard_html.with_name(
                    f"{self.output_dashboard_html.stem}-records{self.output_dashboard_html.suffix}"
                ),
            )
        )
        self.output_institution_dashboard_html = Path(
            config.get(
                "output_institution_dashboard_html",
                self.output_dashboard_html.with_name(
                    f"{self.output_dashboard_html.stem}-institutions{self.output_dashboard_html.suffix}"
                ),
            )
        )
        self.output_map_collections_dashboard_html = Path(
            config.get(
                "output_map_collections_dashboard_html",
                self.output_dashboard_html.with_name(
                    f"{self.output_dashboard_html.stem}-map-collections{self.output_dashboard_html.suffix}"
                ),
            )
        )
        self.output_standalone_dashboard_html = Path(
            config.get(
                "output_standalone_dashboard_html",
                self.output_dashboard_html.with_name(
                    f"{self.output_dashboard_html.stem}-standalone-websites{self.output_dashboard_html.suffix}"
                ),
            )
        )
        self.output_retrospective_dashboard_html = Path(
            config.get(
                "output_retrospective_dashboard_html",
                "reports/harvest-task-dashboard-retrospective.html",
            )
        )
        # Dashboard reports are shared by local and public views. The public result
        # keys remain as aliases for callers that consumed the earlier API.
        self.output_public_dashboard_html = self.output_dashboard_html
        self.output_public_due_dashboard_html = self.output_due_dashboard_html
        self.output_public_review_dashboard_html = self.output_review_dashboard_html
        self.output_public_todo_dashboard_html = self.output_todo_dashboard_html
        self.output_public_records_dashboard_html = self.output_records_dashboard_html
        self.output_public_institution_dashboard_html = self.output_institution_dashboard_html
        self.output_public_map_collections_dashboard_html = self.output_map_collections_dashboard_html
        self.output_public_standalone_dashboard_html = self.output_standalone_dashboard_html
        self.output_public_retrospective_dashboard_html = self.output_retrospective_dashboard_html
        self.output_workflow_dir = Path(
            config.get("output_workflow_dir", "inputs/harvest-workflow-inputs")
        )
        self.arcgis_reports_dir = Path(
            config.get("arcgis_reports_dir", DEFAULT_ARCGIS_REPORTS_DIR)
        )
        self.socrata_reports_dir = Path(
            config.get("socrata_reports_dir", DEFAULT_SOCRATA_REPORTS_DIR)
        )
        self.ckan_reports_dir = Path(
            config.get("ckan_reports_dir", DEFAULT_CKAN_REPORTS_DIR)
        )
        self.standalone_websites_reports_dir = Path(
            config.get(
                "standalone_websites_reports_dir",
                DEFAULT_STANDALONE_WEBSITES_REPORTS_DIR,
            )
        )
        self.public_dashboard_site_base_path = (
            self._clean_value(
                config.get(
                    "public_dashboard_site_base_path",
                    DEFAULT_PUBLIC_DASHBOARD_SITE_BASE_PATH,
                )
            ).rstrip("/")
            or DEFAULT_PUBLIC_DASHBOARD_SITE_BASE_PATH
        )
        self.issue_repositories = config.get("issue_repositories", [])
        configured_dedicated_workflows = config.get(
            "dedicated_workflow_views",
            DEFAULT_DEDICATED_WORKFLOW_VIEWS,
        )
        if isinstance(configured_dedicated_workflows, str):
            configured_dedicated_workflows = [configured_dedicated_workflows]
        self.dedicated_workflow_views = tuple(
            dict.fromkeys(
                workflow
                for workflow in (
                    self._clean_value(value) for value in configured_dedicated_workflows
                )
                if workflow
            )
        )

        configured_today = config.get("today")
        if configured_today:
            self.today = pd.Timestamp(configured_today).normalize()
        else:
            self.today = pd.Timestamp.now().normalize()
        self.code_schema_map_path = Path(
            config.get("code_schema_map_csv", DEFAULT_CODE_SCHEMA_MAP_PATH)
        )
        self.geoportal_api_facet_url = self._clean_value(
            config.get("geoportal_api_facet_url", DEFAULT_GEO_API_FACET_URL)
        )
        self.geoportal_api_timeout_seconds = int(
            config.get("geoportal_api_timeout_seconds", DEFAULT_GEO_API_TIMEOUT_SECONDS)
        )
        self.institution_map, self.institution_order = self._load_institution_map()
        self._issue_index_cache: dict[str, dict[str, dict[str, str]]] = {}
        self._geoportal_code_count_cache: dict[str, int] = {}
        self._geoportal_code_counts_loaded = False
        self._geoportal_code_counts_available = False
        self._latest_arcgis_report_cache: pd.DataFrame | None = None
        self._latest_socrata_report_cache: pd.DataFrame | None = None
        self._latest_ckan_report_cache: pd.DataFrame | None = None

    def harvest_pipeline(self) -> dict[str, Any]:
        harvest_df = self._load_csv(self.harvest_records_path)
        websites_df = self._load_csv(self.websites_path)
        standalone_websites_df = self._filter_standalone_websites(websites_df)

        task_df = self._build_task_dataframe(harvest_df, websites_df)
        triage_task_df = self._build_task_dataframe(
            harvest_df,
            websites_df,
            consolidate_workflows=False,
        )
        main_task_df = self._filter_task_view(task_df)
        main_harvest_df = self._filter_harvest_view(harvest_df)
        dashboard_html = self._render_dashboard_html(
            main_task_df,
            report_title=self._report_title(),
            include_source_download_box=True,
            workflow_queue_df=task_df,
        )
        due_dashboard_html = self._render_dashboard_html(
            self._filter_due_only_tasks(main_task_df),
            report_title=self._report_title(report_type="due"),
        )
        review_dashboard_html = self._render_dashboard_html(
            triage_task_df,
            report_title=self._report_title(report_type="review"),
            section_mode="review",
        )
        todo_dashboard_html = self._render_dashboard_html(
            self._filter_todo_tasks(triage_task_df),
            report_title=self._report_title(report_type="todo"),
            section_mode="todo",
        )
        records_dashboard_html = self._render_record_list_html(
            main_harvest_df,
            report_title=self._report_title(report_type="records"),
        )
        institution_dashboard_html = self._render_institution_record_list_html(
            harvest_df,
            report_title=self._report_title(report_type="institutions"),
        )
        map_collections_dashboard_html = self._render_map_collection_record_list_html(
            harvest_df,
            report_title=self._report_title(report_type="map-collections"),
        )
        standalone_dashboard_html = self._render_standalone_website_list_html(
            standalone_websites_df,
            report_title=self._report_title(report_type="standalone"),
        )
        retrospective_dashboard_html = self._render_retrospective_html(
            main_harvest_df,
            report_title=self._report_title(report_type="retrospective"),
        )

        results: dict[str, Any] = {
            "status": "completed",
            "dashboard_task": self.dashboard_task,
            "task_count": len(task_df),
            "summary": self._build_summary(task_df),
        }

        if self.dashboard_task in {"all", "source_csvs"}:
            results["workflow_inputs"] = self._write_workflow_inputs(harvest_df)
            results["workflow_count"] = len(results["workflow_inputs"])

        if self.dashboard_task in {"all", "triage"}:
            review_output_path = self._write_text(
                review_dashboard_html, self.output_public_review_dashboard_html
            )
            todo_output_path = self._write_text(
                todo_dashboard_html, self.output_public_todo_dashboard_html
            )
            due_output_path = self._write_text(
                due_dashboard_html, self.output_public_due_dashboard_html
            )
            results.update(
                {
                    "review_dashboard_html": str(review_output_path),
                    "public_review_dashboard_html": str(review_output_path),
                    "todo_dashboard_html": str(todo_output_path),
                    "public_todo_dashboard_html": str(todo_output_path),
                    "due_dashboard_html": str(due_output_path),
                    "public_due_dashboard_html": str(due_output_path),
                }
            )

        if self.dashboard_task in {"all", "reports"}:
            task_output_path = self._write_dataframe(task_df, self.output_tasks_csv)
            dashboard_output_path = self._write_text(
                dashboard_html, self.output_public_dashboard_html
            )
            retrospective_output_path = self._write_text(
                retrospective_dashboard_html,
                self.output_public_retrospective_dashboard_html,
            )
            results.update(
                {
                    "task_csv": str(task_output_path),
                    "dashboard_html": str(dashboard_output_path),
                    "public_dashboard_html": str(dashboard_output_path),
                    "retrospective_dashboard_html": str(retrospective_output_path),
                    "public_retrospective_dashboard_html": str(retrospective_output_path),
                }
            )
            dedicated_dashboard_outputs = self._write_dedicated_workflow_dashboards(harvest_df)
            results["dedicated_dashboard_html"] = dedicated_dashboard_outputs
            results["public_dedicated_dashboard_html"] = dedicated_dashboard_outputs
            removed_legacy_reports = self._cleanup_legacy_dated_dashboard_reports()
            results["removed_legacy_report_count"] = len(removed_legacy_reports)
            if removed_legacy_reports:
                results["removed_legacy_reports"] = removed_legacy_reports

        if self.dashboard_task in {"all", "lists"}:
            records_output_path = self._write_text(
                records_dashboard_html, self.output_public_records_dashboard_html
            )
            institution_output_path = self._write_text(
                institution_dashboard_html,
                self.output_public_institution_dashboard_html,
            )
            map_collections_output_path = self._write_text(
                map_collections_dashboard_html,
                self.output_public_map_collections_dashboard_html,
            )
            standalone_output_path = self._write_text(
                standalone_dashboard_html,
                self.output_public_standalone_dashboard_html,
            )
            results.update(
                {
                    "records_dashboard_html": str(records_output_path),
                    "public_records_dashboard_html": str(records_output_path),
                    "institution_dashboard_html": str(institution_output_path),
                    "public_institution_dashboard_html": str(institution_output_path),
                    "map_collections_dashboard_html": str(map_collections_output_path),
                    "public_map_collections_dashboard_html": str(map_collections_output_path),
                    "standalone_dashboard_html": str(standalone_output_path),
                    "public_standalone_dashboard_html": str(standalone_output_path),
                }
            )

        return results

    def render_dashboard_view(
        self,
        embedded: bool = False,
        report_type: str = "full",
        workflow: str = "",
        report_date: str = "",
        public: bool = False,
    ) -> str:
        harvest_df = self._load_csv(self.harvest_records_path)
        websites_df = self._load_csv(self.websites_path)
        standalone_websites_df = self._filter_standalone_websites(websites_df)
        task_df = self._build_task_dataframe(harvest_df, websites_df)
        normalized_report_type = self._clean_value(report_type).lower()
        scoped_workflow = self._clean_value(workflow)
        report_workflow, workflow_from_report_type = self._extract_workflow_from_report_type(
            normalized_report_type
        )
        if workflow_from_report_type:
            scoped_workflow = report_workflow
            normalized_report_type = "full"
        if self._use_combined_workflow_view(scoped_workflow):
            historical_report_path = None
            if report_date:
                historical_report_path = self._harvest_report_path_for_date(
                    scoped_workflow, report_date
                )
                if historical_report_path is None:
                    raise ValueError(
                        f"No {self._workflow_view_label(scoped_workflow)} report was found for {report_date}."
                    )
            return self._render_combined_workflow_html(
                self._filter_harvest_view(harvest_df, scoped_workflow),
                workflow=scoped_workflow,
                embedded=embedded,
                public=public,
                historical_report_path=historical_report_path,
            )
        if normalized_report_type == "due":
            task_df = self._filter_due_only_tasks(self._filter_task_view(task_df, scoped_workflow))
            return self._render_dashboard_html(
                task_df,
                embedded=embedded,
                report_title=self._report_title(report_type="due", workflow=scoped_workflow),
                public=public,
            )
        if normalized_report_type in {"review", "to-be-reviewed", "to_be_reviewed"}:
            triage_task_df = self._build_task_dataframe(
                harvest_df,
                websites_df,
                consolidate_workflows=False,
            )
            task_df = (
                self._filter_task_view(triage_task_df, scoped_workflow)
                if scoped_workflow
                else triage_task_df
            )
            return self._render_dashboard_html(
                task_df,
                embedded=embedded,
                report_title=self._report_title(report_type="review", workflow=scoped_workflow),
                public=public,
                section_mode="review",
            )
        if normalized_report_type in {"todo", "to-do", "to_do"}:
            triage_task_df = self._build_task_dataframe(
                harvest_df,
                websites_df,
                consolidate_workflows=False,
            )
            todo_source_df = (
                self._filter_task_view(triage_task_df, scoped_workflow)
                if scoped_workflow
                else triage_task_df
            )
            task_df = self._filter_todo_tasks(todo_source_df)
            return self._render_dashboard_html(
                task_df,
                embedded=embedded,
                report_title=self._report_title(report_type="todo", workflow=scoped_workflow),
                public=public,
                section_mode="todo",
            )
        if normalized_report_type == "records":
            return self._render_record_list_html(
                self._filter_harvest_view(harvest_df, scoped_workflow),
                embedded=embedded,
                report_title=self._report_title(report_type="records", workflow=scoped_workflow),
                public=public,
            )
        if normalized_report_type in {"institution", "institutions"}:
            institution_harvest_df = (
                self._filter_harvest_view(harvest_df, scoped_workflow)
                if scoped_workflow
                else harvest_df.copy()
            )
            return self._render_institution_record_list_html(
                institution_harvest_df,
                embedded=embedded,
                report_title=self._report_title(
                    report_type="institutions",
                    workflow=scoped_workflow,
                ),
                public=public,
            )
        if normalized_report_type in {
            "map-collection",
            "map-collections",
            "map_collection",
            "map_collections",
        }:
            map_collection_harvest_df = (
                self._filter_harvest_view(harvest_df, scoped_workflow)
                if scoped_workflow
                else harvest_df.copy()
            )
            return self._render_map_collection_record_list_html(
                map_collection_harvest_df,
                embedded=embedded,
                report_title=self._report_title(
                    report_type="map-collections",
                    workflow=scoped_workflow,
                ),
                public=public,
            )
        if normalized_report_type in {"standalone", "standalone-websites", "standalone_websites"}:
            return self._render_standalone_website_list_html(
                standalone_websites_df,
                embedded=embedded,
                report_title=self._report_title(report_type="standalone"),
                public=public,
            )
        if normalized_report_type == "retrospective":
            return self._render_retrospective_html(
                self._filter_harvest_view(harvest_df, scoped_workflow),
                embedded=embedded,
                report_title=self._report_title(report_type="retrospective", workflow=scoped_workflow),
                public=False,
            )
        return self._render_dashboard_html(
            self._filter_task_view(task_df, scoped_workflow),
            embedded=embedded,
            report_title=self._report_title(workflow=scoped_workflow),
            public=public,
            include_source_download_box=True,
            workflow_queue_df=(
                self._filter_task_view(task_df, scoped_workflow)
                if scoped_workflow
                else task_df
            ),
        )

    def render_workflow_report_archive(self, workflow: str) -> str:
        workflow_name = self._clean_value(workflow)
        if workflow_name not in HARVEST_REPORT_WORKFLOW_CONFIG:
            raise ValueError(f"Unsupported workflow report archive: {workflow_name}")

        report_rows = []
        for report_date, report_path in self._harvest_report_paths(workflow_name):
            report_date_string = report_date.strftime("%Y-%m-%d")
            report_url = (
                "/jobs/harvest-task-dashboard/view?"
                f"{urlencode({'workflow': workflow_name, 'report_date': report_date_string})}"
            )
            report_rows.append(
                "        <tr>"
                f"<th scope=\"row\">{escape(report_date_string)}</th>"
                f"<td><a href=\"{escape(report_url, quote=True)}\">View report</a></td>"
                f"<td><code>{escape(report_path.name)}</code></td>"
                "</tr>"
            )

        report_title = self._harvest_report_title(workflow_name)
        html_parts = [
            "<!DOCTYPE html>",
            '<html lang="en">',
            "<head>",
            '  <meta charset="UTF-8">',
            f"  <title>{escape(report_title)} Reports</title>",
            "  <style>",
            "    :root { color-scheme: light; --ink: #17324d; --muted: #5b6b7d; --line: #d7e1ec; --link: #4f7f9f; --border: #9fbfd0; }",
            '    body { margin: 1rem auto; max-width: 900px; padding: 0 1rem 2rem; font-family: "Segoe UI", sans-serif; line-height: 1.35; color: var(--ink); }',
            "    h1, p { margin-top: 0; }",
            "    a { color: var(--link); }",
            "    .muted { color: var(--muted); }",
            "    .report-list { border: 3px solid var(--border); }",
            "    table { width: 100%; border-collapse: collapse; }",
            "    th, td { padding: 0.75rem; text-align: left; vertical-align: top; border-bottom: 1px solid var(--line); }",
            "    tbody tr:last-child th, tbody tr:last-child td { border-bottom: none; }",
            "    code { border: 1px solid var(--line); padding: 0.08rem 0.32rem; border-radius: 4px; }",
            "  </style>",
            "</head>",
            "<body>",
            f"  <h1>{escape(report_title)} Reports</h1>",
            "  <p class=\"muted\">Select a report date to view its harvest results.</p>",
        ]
        if report_rows:
            html_parts.extend(
                [
                    "  <section class=\"report-list\">",
                    "    <table>",
                    "      <thead><tr><th>Date</th><th>Report</th><th>Source CSV</th></tr></thead>",
                    "      <tbody>",
                    *report_rows,
                    "      </tbody>",
                    "    </table>",
                    "  </section>",
                ]
            )
        else:
            html_parts.append("  <p>No workflow reports are available.</p>")
        html_parts.extend(["</body>", "</html>"])
        return "\n".join(html_parts)

    def build_workflow_queue(self) -> dict[str, Any]:
        harvest_df = self._load_csv(self.harvest_records_path)
        websites_df = self._load_csv(self.websites_path)
        task_df = self._build_task_dataframe(harvest_df, websites_df)
        workflows = self._build_workflow_run_queue(task_df)

        return {
            "status": "ready",
            "today": self.today.strftime("%Y-%m-%d"),
            "queue_end_date": self._workflow_queue_end_date().strftime("%Y-%m-%d"),
            "source_downloads": self._source_download_items(),
            "workflow_inputs_dir": str(self.output_workflow_dir),
            "harvest_queue_count": sum(row["queue_count"] for row in workflows),
            "harvest_due_count": sum(row["due_now_count"] for row in workflows),
            "review_due_count": self._due_review_count(task_df),
            "workflows": workflows,
        }

    def build_frequent_harvesters(self) -> dict[str, list[dict[str, str]]]:
        harvest_records_df = (
            self._load_csv(self.harvest_records_path)
            if self.harvest_records_path.is_file()
            else pd.DataFrame()
        )
        harvesters = []
        for harvester in FREQUENT_HARVESTERS:
            report_workflow = self._clean_value(harvester.get("report_workflow", ""))
            last_run_path = Path(str(harvester.get("last_run_path", "")))
            last_run_glob = self._clean_value(harvester.get("last_run_glob", ""))
            harvest_record_last_run = self._frequent_harvester_record_last_run(
                harvest_records_df,
                code=self._clean_value(harvester.get("harvest_record_code", "")),
                workflow=self._clean_value(harvester.get("harvest_record_workflow", "")),
            )
            if harvest_record_last_run:
                last_run = harvest_record_last_run
            elif report_workflow:
                report_path = self._latest_harvest_report_path(report_workflow)
                last_run = self._harvest_report_date_from_path(report_path) or "Not available"
            elif harvester.get("standalone_website_report"):
                report_paths = self._standalone_website_report_paths()
                last_run = (
                    report_paths[0][0].strftime("%Y-%m-%d")
                    if report_paths
                    else "Not available"
                )
            elif last_run_glob:
                latest_output = max(
                    Path().glob(last_run_glob),
                    key=lambda path: path.stat().st_mtime,
                    default=None,
                )
                last_run = (
                    pd.Timestamp.fromtimestamp(latest_output.stat().st_mtime).strftime("%Y-%m-%d")
                    if latest_output is not None
                    else "Not available"
                )
            elif last_run_path.is_file():
                last_run = pd.Timestamp.fromtimestamp(last_run_path.stat().st_mtime).strftime(
                    "%Y-%m-%d"
                )
            else:
                last_run = "Not available"

            static_page = dict(harvester["static_page"])
            harvest_record_url = self._frequent_harvester_record_url(
                harvest_records_df,
                code=self._clean_value(harvester.get("harvest_record_code", "")),
                workflow=self._clean_value(harvester.get("harvest_record_workflow", "")),
            )
            harvesters.append(
                {
                    "workflow": str(harvester["workflow"]),
                    "label": str(harvester["label"]),
                    "group": str(harvester["group"]),
                    "last_run": last_run,
                    "static_page_label": str(static_page["label"]),
                    "static_page_url": str(static_page["url"]),
                    "harvest_record_url": harvest_record_url,
                }
            )
        return {"harvesters": harvesters}

    def _frequent_harvester_record_last_run(
        self,
        harvest_records_df: pd.DataFrame,
        code: str,
        workflow: str,
    ) -> str:
        if harvest_records_df.empty or not code or not workflow:
            return ""

        matching_records = self._frequent_harvester_records(
            harvest_records_df, code=code, workflow=workflow
        )
        last_harvested = pd.to_datetime(
            matching_records["Last Harvested"], errors="coerce"
        ).dropna()
        if last_harvested.empty:
            return ""
        return last_harvested.max().strftime("%Y-%m-%d")

    def _frequent_harvester_record_url(
        self,
        harvest_records_df: pd.DataFrame,
        code: str,
        workflow: str,
    ) -> str:
        matching_records = self._frequent_harvester_records(
            harvest_records_df, code=code, workflow=workflow
        )
        if matching_records.empty:
            return ""
        record_id = self._clean_value(matching_records.iloc[0].get("ID", ""))
        return self._harvest_record_url(record_id) or ""

    def _frequent_harvester_records(
        self,
        harvest_records_df: pd.DataFrame,
        code: str,
        workflow: str,
    ) -> pd.DataFrame:
        if harvest_records_df.empty or not code or not workflow:
            return pd.DataFrame(columns=harvest_records_df.columns)

        working_df = harvest_records_df.copy()
        self._ensure_columns(
            working_df,
            ["Code", "Identifier", "Harvest Workflow", "Last Harvested", "ID"],
        )
        return working_df.loc[
            (
                working_df["Code"].map(self._clean_value).eq(code)
                | working_df["Identifier"].map(self._clean_value).eq(code)
            )
            & working_df["Harvest Workflow"].map(self._clean_value).eq(workflow)
        ]

    def _load_csv(self, path: Path) -> pd.DataFrame:
        df = pd.read_csv(path, dtype=str).fillna("")
        df.columns = [str(column).strip() for column in df.columns]
        return df

    def _filter_standalone_websites(self, websites_df: pd.DataFrame) -> pd.DataFrame:
        working_df = websites_df.copy()
        self._ensure_columns(working_df, ["ID", "Title", "Code"])
        return working_df[
            working_df["Code"].map(self._clean_value).eq(STANDALONE_WEBSITE_CODE)
        ].reset_index(drop=True)

    def _build_task_dataframe(
        self,
        harvest_df: pd.DataFrame,
        websites_df: pd.DataFrame,
        consolidate_workflows: bool = True,
    ) -> pd.DataFrame:
        harvest_df = harvest_df.copy()
        websites_df = websites_df.copy()

        self._ensure_columns(
            harvest_df,
            [
                "ID",
                "Identifier",
                "Harvest Workflow",
                "Last Harvested",
                "Accrual Periodicity",
                "Provenance",
            ],
        )
        self._ensure_columns(websites_df, ["ID", "Harvest Workflow"])

        website_columns = list(websites_df.columns)
        prefixed_website_columns = [f"Website {column}" for column in website_columns]

        websites_df["__normalized_id"] = websites_df["ID"].map(self._normalize_key)
        website_lookup = {}
        for _, website_row in websites_df.iterrows():
            website_key = website_row["__normalized_id"]
            if website_key:
                website_lookup.setdefault(website_key, []).append(website_row)

        task_rows: list[dict[str, Any]] = []

        for _, harvest_row in harvest_df.iterrows():
            row_dict = harvest_row.to_dict()
            base_task = row_dict.copy()

            schedule_due_date = self._calculate_due_date(
                row_dict.get("Last Harvested", ""),
                row_dict.get("Accrual Periodicity", ""),
            )
            tag_due_date = self._tag_due_date(row_dict)
            due_date = schedule_due_date
            if self._has_pending_queue_tag(row_dict):
                due_date = tag_due_date or self.today
            base_task["Schedule Due Date"] = (
                schedule_due_date.strftime("%Y-%m-%d") if schedule_due_date is not None else ""
            )
            base_task["Schedule Due Status"] = self._determine_schedule_due_status(
                schedule_due_date,
                row_dict.get("Accrual Periodicity", ""),
            )
            base_task["Tag Due Date"] = (
                tag_due_date.strftime("%Y-%m-%d") if tag_due_date is not None else ""
            )
            base_task["Tag Due Status"] = self._determine_tag_due_status(tag_due_date)
            base_task["Due Date"] = due_date.strftime("%Y-%m-%d") if due_date is not None else ""
            base_task["Due Status"] = self._determine_due_status(
                due_date,
                row_dict.get("Accrual Periodicity", ""),
                row_dict,
            )
            base_task["Days Until Due"] = (
                str((due_date - self.today).days) if due_date is not None else ""
            )
            review_date = self._calculate_review_date(
                row_dict.get("Last Harvested", ""),
                row_dict.get("Accrual Periodicity", ""),
                row_dict,
            )
            last_reviewed = self._last_reviewed_date(row_dict)
            base_task["Last Reviewed"] = (
                last_reviewed.strftime("%Y-%m-%d") if last_reviewed is not None else ""
            )
            base_task["Review Date"] = review_date.strftime("%Y-%m-%d") if review_date is not None else ""
            base_task["Review Status"] = self._determine_review_status(review_date, row_dict)

            identifier_values = self._extract_identifier_values(row_dict.get("Identifier", ""))
            matched_websites = []
            for identifier in identifier_values:
                matched_websites.extend(website_lookup.get(identifier, []))

            unique_matches = []
            seen_match_ids = set()
            for match in matched_websites:
                website_id = self._normalize_key(match.get("ID", ""))
                if website_id and website_id not in seen_match_ids:
                    seen_match_ids.add(website_id)
                    unique_matches.append(match)

            if not unique_matches:
                task_row = base_task.copy()
                for website_column in prefixed_website_columns:
                    task_row[website_column] = ""
                task_row["Effective Harvest Workflow"] = self._clean_value(
                    row_dict.get("Harvest Workflow", "")
                )
                task_row["Website Match Count"] = "0"
                task_rows.append(task_row)
                continue

            for website_match in unique_matches:
                task_row = base_task.copy()
                for website_column in website_columns:
                    task_row[f"Website {website_column}"] = self._clean_value(
                        website_match.get(website_column, "")
                    )
                task_row["Effective Harvest Workflow"] = self._first_non_empty(
                    row_dict.get("Harvest Workflow", ""),
                    website_match.get("Harvest Workflow", ""),
                )
                task_row["Website Match Count"] = str(len(unique_matches))
                task_rows.append(task_row)

        task_df = pd.DataFrame(task_rows)

        for column in prefixed_website_columns:
            if column not in task_df.columns:
                task_df[column] = ""

        if task_df.empty:
            return task_df

        if consolidate_workflows:
            task_df = self._consolidate_workflows(task_df, websites_df)

        task_df["Effective Harvest Workflow"] = task_df["Effective Harvest Workflow"].map(
            lambda value: self._clean_value(value) or "unspecified"
        )
        task_df["__due_sort"] = pd.to_datetime(task_df["Due Date"], errors="coerce")
        task_df["__display_name"] = task_df.apply(self._build_display_name, axis=1)

        task_df = task_df.sort_values(
            by=["__due_sort", "Effective Harvest Workflow", "__display_name"],
            ascending=[True, True, True],
            na_position="last",
        ).reset_index(drop=True)

        return task_df.drop(columns=["__due_sort", "__display_name"])

    def _consolidate_workflows(self, task_df: pd.DataFrame, websites_df: pd.DataFrame) -> pd.DataFrame:
        consolidated_rows: list[dict[str, Any]] = []
        remaining_frames: list[pd.DataFrame] = []

        for workflow, group in task_df.groupby("Effective Harvest Workflow", dropna=False):
            workflow_name = self._clean_value(workflow)
            if workflow_name not in CONSOLIDATED_WORKFLOW_TITLES:
                remaining_frames.append(group)
                continue

            website_count = self._count_grouped_websites(group, websites_df, workflow_name)

            consolidated_row = group.iloc[0].to_dict()
            consolidated_row["Title"] = CONSOLIDATED_WORKFLOW_TITLES[workflow_name]
            consolidated_row["ID"] = workflow_name
            consolidated_row["Identifier"] = ""
            consolidated_row["Website Match Count"] = str(website_count)
            consolidated_row["Website Name"] = self._format_website_count_label(website_count)
            consolidated_row["Website Title"] = self._format_website_count_label(website_count)
            consolidated_row["Website ID"] = ""
            consolidated_row["Effective Harvest Workflow"] = workflow_name
            consolidated_row["Last Harvested"] = self._format_date_range(group["Last Harvested"].tolist())
            consolidated_row["Accrual Periodicity"] = self._format_unique_values(
                group["Accrual Periodicity"].tolist()
            )
            periodicity_override = CONSOLIDATED_WORKFLOW_PERIODICITY_OVERRIDES.get(workflow_name)
            if periodicity_override:
                latest_run_date = self._first_non_empty(
                    self._latest_harvest_report_date(workflow_name),
                    self._latest_harvest_date(group),
                )
                due_date = self._calculate_due_date(latest_run_date, periodicity_override)
                consolidated_row["Last Harvested"] = latest_run_date
                consolidated_row["Accrual Periodicity"] = periodicity_override
                consolidated_row["Due Date"] = (
                    due_date.strftime("%Y-%m-%d") if due_date is not None else ""
                )
                consolidated_row["Due Status"] = self._determine_due_status(
                    due_date,
                    periodicity_override,
                )
            else:
                consolidated_row["Due Date"] = self._select_due_date(group)
                consolidated_row["Due Status"] = self._select_due_status(group)
            consolidated_rows.append(consolidated_row)

        frames = remaining_frames.copy()
        if consolidated_rows:
            frames.append(pd.DataFrame(consolidated_rows))
        if not frames:
            return pd.DataFrame(columns=task_df.columns)
        return pd.concat(frames, ignore_index=True, sort=False)

    def _count_grouped_websites(
        self,
        group: pd.DataFrame,
        websites_df: pd.DataFrame,
        workflow_name: str,
    ) -> int:
        referenced_ids = {
            self._normalize_key(value)
            for value in group.get("Website ID", pd.Series(dtype=str)).tolist()
            if self._normalize_key(value)
        }
        if not referenced_ids:
            for identifier_value in group.get("Identifier", pd.Series(dtype=str)).tolist():
                referenced_ids.update(self._extract_identifier_values(identifier_value))

        if referenced_ids:
            website_ids = websites_df["ID"].map(self._normalize_key)
            return int(website_ids.isin(referenced_ids).sum())

        workflow_matches = websites_df["Harvest Workflow"].map(self._clean_value) == workflow_name
        return int(websites_df.loc[workflow_matches, "ID"].map(self._normalize_key).nunique())

    def _write_workflow_inputs(self, harvest_df: pd.DataFrame) -> dict[str, str]:
        self._ensure_columns(harvest_df, ["Harvest Workflow"])
        output_dir = self.output_workflow_dir
        output_dir.mkdir(parents=True, exist_ok=True)

        workflow_outputs: dict[str, str] = {}
        workflow_series = harvest_df["Harvest Workflow"].map(
            lambda value: self._clean_value(value) or "unspecified"
        )

        for workflow_name, workflow_group in harvest_df.assign(
            **{"Harvest Workflow": workflow_series}
        ).groupby("Harvest Workflow", dropna=False):
            workflow_slug = self._slugify(workflow_name or "unspecified")
            output_path = output_dir / f"{workflow_slug}.csv"
            workflow_group.drop(
                columns=["Created At", "Updated At"],
                errors="ignore",
            ).to_csv(
                output_path,
                index=False,
                encoding="utf-8",
            )
            workflow_outputs[workflow_name] = str(output_path)

        return dict(sorted(workflow_outputs.items()))

    def _write_dataframe(self, df: pd.DataFrame, configured_path: Path) -> Path:
        configured_path.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(configured_path, index=False, encoding="utf-8")
        return configured_path

    def _write_text(self, content: str, configured_path: Path) -> Path:
        configured_path.parent.mkdir(parents=True, exist_ok=True)
        configured_path.write_text(content, encoding="utf-8")
        return configured_path

    def _cleanup_legacy_dated_dashboard_reports(self) -> list[str]:
        reports_dir = self.output_dashboard_html.parent
        if not reports_dir.exists():
            return []

        removed_paths: list[str] = []
        for report_path in sorted(reports_dir.iterdir()):
            if not report_path.is_file():
                continue
            if not self._is_legacy_dated_dashboard_report(report_path.name):
                continue
            report_path.unlink()
            removed_paths.append(str(report_path))
        return removed_paths

    def _is_legacy_dated_dashboard_report(self, filename: str) -> bool:
        if LEGACY_DATED_PUBLIC_REPORT_PATTERN.match(filename):
            return True

        workflow_match = DATED_WORKFLOW_DASHBOARD_REPORT_PATTERN.match(filename)
        if workflow_match is not None:
            return not self._workflow_dashboard_matches_harvest_report_csv(
                workflow_match.group(1),
                workflow_match.group(2),
            )

        return any(
            pattern.match(filename)
            for pattern in (
                LEGACY_DATED_DASHBOARD_REPORT_PATTERN,
                LEGACY_DATED_TASK_CSV_PATTERN,
            )
        )

    def _workflow_dashboard_matches_harvest_report_csv(
        self,
        report_date: str,
        workflow_slug: str,
    ) -> bool:
        workflow = workflow_slug.replace("-", "_")
        if not self._is_harvest_report_workflow(workflow):
            return True
        return any(
            date_value.strftime("%Y-%m-%d") == report_date
            for date_value, _ in self._harvest_report_paths(workflow)
        )

    def _write_dedicated_workflow_dashboards(
        self,
        harvest_df: pd.DataFrame,
    ) -> dict[str, str]:
        dedicated_outputs: dict[str, str] = {}
        for workflow_name in self.dedicated_workflow_views:
            configured_path = self._dedicated_workflow_output_path(workflow_name)
            if self._is_harvest_report_workflow(workflow_name):
                output_path = self._write_historical_workflow_dashboards(
                    harvest_df,
                    workflow_name,
                    configured_path,
                )
            else:
                workflow_html = self._render_combined_workflow_html(
                    self._filter_harvest_view(harvest_df, workflow_name),
                    workflow=workflow_name,
                )
                report_date = self._latest_harvest_report_date(workflow_name)
                output_path = self._write_text(
                    workflow_html,
                    self._dated_output_path(configured_path, report_date=report_date),
                )
            dedicated_outputs[workflow_name] = str(output_path)
        return dict(sorted(dedicated_outputs.items()))

    def _write_historical_workflow_dashboards(
        self,
        harvest_df: pd.DataFrame,
        workflow_name: str,
        configured_path: Path,
    ) -> Path:
        report_paths = self._harvest_report_paths(workflow_name)
        if not report_paths:
            workflow_html = self._render_combined_workflow_html(
                self._filter_harvest_view(harvest_df, workflow_name),
                workflow=workflow_name,
            )
            return self._write_text(workflow_html, self._dated_output_path(configured_path))

        latest_output_path: Path | None = None
        for report_date, report_path in report_paths:
            report_date_string = report_date.strftime("%Y-%m-%d")
            workflow_html = self._render_combined_workflow_html(
                self._filter_harvest_view(harvest_df, workflow_name),
                workflow=workflow_name,
                historical_report_path=report_path,
            )
            output_path = self._write_text(
                workflow_html,
                self._dated_output_path(configured_path, report_date=report_date_string),
            )
            latest_output_path = latest_output_path or output_path

        if latest_output_path is None:
            raise ValueError(f"No workflow dashboard could be written for {workflow_name}.")
        return latest_output_path

    def _build_summary(self, task_df: pd.DataFrame) -> dict[str, int]:
        if "Due Status" in task_df.columns:
            due_status = task_df["Due Status"]
        else:
            due_status = pd.Series(dtype=str)

        return {
            "total": int(len(task_df)),
            "reviews": int((task_df.get("Review Status", pd.Series(dtype=str)) == "Due").sum()),
            "due": int((due_status == "Due").sum()),
            "scheduled": int((due_status == "Scheduled").sum()),
            "no_schedule": int((due_status == "No Schedule").sum()),
        }

    def _source_download_items(self) -> list[dict[str, str]]:
        return [
            {
                "label": "harvest-records.csv",
                "url": SOURCE_HARVEST_RECORDS_EXPORT_URL,
                "save_as": str(self.harvest_records_path),
            },
            {
                "label": "websites.csv",
                "url": SOURCE_WEBSITES_EXPORT_URL,
                "save_as": str(self.websites_path),
            },
        ]

    def _render_source_download_box(self) -> str:
        item_lines = []
        for item in self._source_download_items():
            restricted_glyph = self._restricted_login_glyph(item["url"])
            item_lines.append(
                "      <li>"
                f"<a href=\"{escape(item['url'], quote=True)}\" target=\"_blank\" "
                f"rel=\"noreferrer\"><code>{escape(item['label'])}</code></a>{restricted_glyph} "
                f"-> save as <code>{escape(item['save_as'])}</code>"
                "</li>"
            )

        return "\n".join(
            [
                "  <div class=\"source-box\">",
                "    <h2>Get Latest Source CSVs</h2>",
                "    <p>Download the newest files before running the dashboard, then save them with these names:</p>",
                "    <ul>",
                *item_lines,
                "    </ul>",
                "    <p class=\"muted\">After saving the source CSVs, generate per-workflow CSVs in <code>inputs/harvest-workflow-inputs/</code> before running Triage, Reports, or Lists.</p>",
                "  </div>",
            ]
        )

    def _build_workflow_run_queue(self, task_df: pd.DataFrame) -> list[dict[str, Any]]:
        if task_df.empty:
            return []

        working_df = task_df.copy()
        self._ensure_columns(
            working_df,
            [
                "Effective Harvest Workflow",
                "Due Date",
                "Due Status",
                "Accrual Periodicity",
                "Tag",
                "Tags",
            ],
        )
        periodicity_values = working_df["Accrual Periodicity"]
        irregular_mask = periodicity_values.map(self._normalize_periodicity) == "irregular"
        pending_harvest_mask = working_df.apply(self._has_pending_harvest_tag, axis=1)
        due_dates = pd.to_datetime(working_df["Due Date"], errors="coerce")
        harvest_run_mask = (
            ((~irregular_mask) | pending_harvest_mask)
            & due_dates.notna()
            & (due_dates <= self._workflow_queue_end_date())
        )
        harvest_run_df = working_df.loc[harvest_run_mask].copy()
        if harvest_run_df.empty:
            return []

        queue_rows: list[dict[str, Any]] = []
        for workflow_name, workflow_group in harvest_run_df.groupby(
            "Effective Harvest Workflow",
            dropna=False,
        ):
            cleaned_workflow = self._clean_value(workflow_name) or "unspecified"
            static_page = self._workflow_static_page_info(cleaned_workflow)
            due_dates = sorted(
                {
                    cleaned_date
                    for due_date in workflow_group.get("Due Date", pd.Series(dtype=str)).tolist()
                    if (cleaned_date := self._clean_value(due_date))
                }
            )
            queue_rows.append(
                {
                    "workflow": cleaned_workflow,
                    "label": static_page.get(
                        "label",
                        self._workflow_view_label(cleaned_workflow),
                    ),
                    "queue_count": int(len(workflow_group)),
                    "due_count": int(len(workflow_group)),
                    "due_now_count": int((workflow_group["Due Status"] == "Due").sum()),
                    "next_due_date": due_dates[0] if due_dates else "",
                    "static_page_label": static_page.get("label", ""),
                    "static_page_url": static_page.get("url", ""),
                    "workflow_input_csv": str(
                        self.output_workflow_dir / f"{self._slugify(cleaned_workflow)}.csv"
                    ),
                }
            )

        return sorted(
            queue_rows,
            key=lambda row: (
                row["next_due_date"] or "9999-99-99",
                row["label"].lower(),
                row["workflow"],
            ),
        )

    def _due_review_count(self, task_df: pd.DataFrame) -> int:
        if task_df.empty:
            return 0

        working_df = task_df.copy()
        self._ensure_columns(working_df, ["Review Status"])
        return int((working_df["Review Status"] == "Due").sum())

    def _workflow_queue_end_date(self) -> pd.Timestamp:
        return (self.today + pd.DateOffset(months=1)).normalize()

    def _workflow_static_page_info(self, workflow: str) -> dict[str, str]:
        return HARVEST_WORKFLOW_STATIC_PAGES.get(self._clean_value(workflow), {})

    def _render_workflow_run_queue_html(self, task_df: pd.DataFrame) -> str:
        queue_rows = self._build_workflow_run_queue(task_df)
        review_due_count = self._due_review_count(task_df)
        if not queue_rows:
            review_note = (
                f" {review_due_count} review task{'s are' if review_due_count != 1 else ' is'} due."
                if review_due_count
                else ""
            )
            return "\n".join(
                [
                    "  <section class=\"workflow-run-queue\">",
                    "    <div class=\"workflow-run-header\">",
                    "      <h2>Workflow Run Queue</h2>",
                    "    </div>",
                    "    <p class=\"muted\">No harvest jobs are due within the next month."
                    f"{escape(review_note)}</p>",
                    "  </section>",
                ]
            )

        table_rows = []
        for row in queue_rows:
            static_page_url = self._clean_value(row.get("static_page_url", ""))
            static_page_label = self._clean_value(row.get("static_page_label", ""))
            if static_page_url:
                action_html = (
                    f"<a class=\"action-link\" href=\"{escape(static_page_url, quote=True)}\" "
                    f"target=\"_blank\" rel=\"noreferrer\">Open {escape(static_page_label)}</a>"
                )
            else:
                action_html = "<span class=\"muted\">No static page configured</span>"

            queue_count = int(row.get("queue_count", row.get("due_count", 0)))
            due_now_count = int(row.get("due_now_count", 0))
            queue_label = f"{queue_count} task{'s' if queue_count != 1 else ''}"
            due_now_label = f"{due_now_count} due now"
            table_rows.append(
                "        <tr>"
                f"<td data-label=\"Workflow\"><strong>{escape(row['label'])}</strong></td>"
                f"<td data-label=\"Queued Tasks\">{escape(queue_label)}<div class=\"timing-meta\">{escape(due_now_label)}</div></td>"
                f"<td data-label=\"Next Due\">{escape(row['next_due_date'] or 'Unknown')}</td>"
                f"<td data-label=\"Prepared Input\"><code>{escape(row['workflow_input_csv'])}</code></td>"
                f"<td class=\"actions\" data-label=\"Harvester Page\">{action_html}</td>"
                "</tr>"
            )

        review_note = (
            f" {review_due_count} review task{'s are' if review_due_count != 1 else ' is'} also due."
            if review_due_count
            else ""
        )
        return "\n".join(
            [
                "  <section class=\"workflow-run-queue\">",
                "    <div class=\"workflow-run-header\">",
                "      <h2>Workflow Run Queue</h2>",
                f"      <div class=\"workflow-meta\">{len(queue_rows)} workflow{'s' if len(queue_rows) != 1 else ''}</div>",
                "    </div>",
                "    <p class=\"muted\">Harvest jobs due now or within the next month, grouped by workflow."
                f"{escape(review_note)}</p>",
                "    <table>",
                "      <thead>",
                "        <tr>",
                "          <th>Workflow</th>",
                "          <th>Queued Tasks</th>",
                "          <th>Next Due</th>",
                "          <th>Prepared Input</th>",
                "          <th class=\"actions\">Harvester Page</th>",
                "        </tr>",
                "      </thead>",
                "      <tbody>",
                *table_rows,
                "      </tbody>",
                "    </table>",
                "  </section>",
            ]
        )

    def _build_record_list_dataframe(self, harvest_df: pd.DataFrame) -> pd.DataFrame:
        record_columns = [
            "ID",
            "Title",
            "Identifier",
            "Code",
            "Last Harvested",
            "Last Reviewed",
            "Accrual Periodicity",
            "Due Date",
            "Due Status",
            "Review Date",
            "Review Status",
        ]
        if harvest_df.empty:
            return pd.DataFrame(columns=record_columns)

        working_df = harvest_df.copy()
        self._ensure_columns(
            working_df,
            [
                "ID",
                "Title",
                "Identifier",
                "Code",
                "Last Harvested",
                "Accrual Periodicity",
                "Provenance",
                "Tag",
                "Tags",
            ],
        )

        record_rows: list[dict[str, Any]] = []
        for _, harvest_row in working_df.iterrows():
            row_dict = harvest_row.to_dict()
            due_date = self._calculate_due_date(
                row_dict.get("Last Harvested", ""),
                row_dict.get("Accrual Periodicity", ""),
            )
            if self._has_pending_queue_tag(row_dict):
                due_date = self._tag_due_date(row_dict) or self.today
            review_date = self._calculate_review_date(
                row_dict.get("Last Harvested", ""),
                row_dict.get("Accrual Periodicity", ""),
                row_dict,
            )
            last_reviewed = self._last_reviewed_date(row_dict)
            record_rows.append(
                {
                    **row_dict,
                    "Last Reviewed": (
                        last_reviewed.strftime("%Y-%m-%d")
                        if last_reviewed is not None
                        else ""
                    ),
                    "Due Date": due_date.strftime("%Y-%m-%d") if due_date is not None else "",
                    "Due Status": self._determine_due_status(
                        due_date,
                        row_dict.get("Accrual Periodicity", ""),
                        row_dict,
                    ),
                    "Review Date": review_date.strftime("%Y-%m-%d") if review_date is not None else "",
                    "Review Status": self._determine_review_status(review_date, row_dict),
                    "__display_name": self._build_display_name(row_dict),
                    "__periodicity_group": self._periodicity_group_label(
                        row_dict.get("Accrual Periodicity", "")
                    ),
                    "__periodicity_order": self._periodicity_group_sort_key(
                        row_dict.get("Accrual Periodicity", "")
                    ),
                    "__code_sort": self._record_code_sort_value(row_dict.get("Code", "")),
                }
            )

        record_df = pd.DataFrame(record_rows)
        sort_dates = record_df["Review Date"].where(
            record_df["Review Date"].map(self._clean_value).astype(bool),
            record_df["Due Date"],
        )
        record_df["__sort_date"] = pd.to_datetime(sort_dates, errors="coerce")
        record_df = record_df.sort_values(
            by=[
                "__periodicity_order",
                "__periodicity_group",
                "__code_sort",
                "__display_name",
                "__sort_date",
            ],
            ascending=[True, True, True, True, True],
            na_position="last",
        ).reset_index(drop=True)
        return record_df

    def _build_institution_record_list_dataframe(self, harvest_df: pd.DataFrame) -> pd.DataFrame:
        record_df = self._build_record_list_dataframe(harvest_df)
        return self._decorate_institution_record_list_dataframe(record_df)

    def _build_map_collection_record_list_dataframe(self, harvest_df: pd.DataFrame) -> pd.DataFrame:
        record_df = self._build_record_list_dataframe(
            self._filter_harvest_records_by_subject(harvest_df, "Maps")
        )
        return self._decorate_institution_record_list_dataframe(record_df)

    def _decorate_institution_record_list_dataframe(
        self,
        record_df: pd.DataFrame,
    ) -> pd.DataFrame:
        if record_df.empty:
            return record_df

        record_df = record_df.copy()
        geoportal_counts = self._geoportal_code_counts()
        record_df["__institution_group"] = record_df["Code"].map(self._institution_label_for_code)
        record_df["__institution_order"] = record_df["__institution_group"].map(
            self._institution_group_sort_key
        )
        record_df["__geoportal_match_count"] = record_df["Code"].map(
            lambda code: self._geoportal_match_count_for_code(code, geoportal_counts)
        )
        record_df = record_df.sort_values(
            by=[
                "__institution_order",
                "__institution_group",
                "__code_sort",
                "__display_name",
                "__sort_date",
            ],
            ascending=[True, True, True, True, True],
            na_position="last",
        ).reset_index(drop=True)
        return record_df

    def _build_standalone_website_list_dataframe(
        self, standalone_websites_df: pd.DataFrame
    ) -> pd.DataFrame:
        record_columns = [
            "ID",
            "Title",
            "Code",
            "Public Link URL",
            "Public Link Label",
            "Hide Record Metadata",
        ]
        if standalone_websites_df.empty:
            return pd.DataFrame(columns=record_columns)

        working_df = standalone_websites_df.copy()
        self._ensure_columns(working_df, ["ID", "Title", "Code"])

        record_rows: list[dict[str, Any]] = []
        for _, website_row in working_df.iterrows():
            row_dict = website_row.to_dict()
            standalone_id = self._clean_value(row_dict.get("ID", ""))
            institution_group = self._institution_label_for_standalone_website(row_dict)
            record_rows.append(
                {
                    **row_dict,
                    "__display_name": self._build_display_name(row_dict),
                    "__code_sort": self._record_code_sort_value(row_dict.get("Code", "")),
                    "__institution_group": institution_group,
                    "__institution_order": self._institution_group_sort_key(institution_group),
                    "Public Link URL": self._standalone_catalog_url(standalone_id),
                    "Public Link Label": standalone_id,
                    "Hide Record Metadata": "true",
                }
            )

        record_df = pd.DataFrame(record_rows)
        record_df = record_df.sort_values(
            by=["__institution_order", "__institution_group", "__code_sort", "__display_name", "ID"],
            ascending=[True, True, True, True, True],
            na_position="last",
        ).reset_index(drop=True)
        return record_df

    def _render_record_list_html(
        self,
        harvest_df: pd.DataFrame,
        embedded: bool = False,
        report_title: str = "Harvest Records",
        public: bool = False,
    ) -> str:
        record_df = self._build_record_list_dataframe(harvest_df)
        return self._render_grouped_record_list_html(
            record_df=record_df,
            group_column="__periodicity_group",
            embedded=embedded,
            report_title=report_title,
            public=public,
            intro_text=(
                "This view lists harvest records grouped by accrual periodicity, "
                "with current timing details and public BTAA links."
            ),
            empty_message="No harvest records were found in the input file.",
        )

    def _render_institution_record_list_html(
        self,
        harvest_df: pd.DataFrame,
        embedded: bool = False,
        report_title: str = "Harvest Records by Institution",
        public: bool = False,
    ) -> str:
        record_df = self._build_institution_record_list_dataframe(harvest_df)
        return self._render_grouped_record_list_html(
            record_df=record_df,
            group_column="__institution_group",
            embedded=embedded,
            report_title=report_title,
            public=public,
            intro_text=self._institution_report_intro_text(),
            empty_message="No harvest records were found in the input file.",
            include_table_of_contents=True,
            metadata_only_timing=True,
            task_cell_renderer=(
                (lambda row: self._render_task_cell(row, public=True))
                if public
                else self._render_admin_record_list_task_cell
            ),
        )

    def _render_map_collection_record_list_html(
        self,
        harvest_df: pd.DataFrame,
        embedded: bool = False,
        report_title: str = "Map Collections",
        public: bool = False,
    ) -> str:
        record_df = self._build_map_collection_record_list_dataframe(harvest_df)
        return self._render_grouped_record_list_html(
            record_df=record_df,
            group_column="__institution_group",
            embedded=embedded,
            report_title=report_title,
            public=public,
            intro_text=self._map_collection_report_intro_text(),
            empty_message="No map collection records were found in the input file.",
            include_table_of_contents=True,
            metadata_only_timing=True,
            metadata_renderer=self._render_map_collection_metadata_cell,
            task_cell_renderer=(
                (lambda row: self._render_task_cell(row, public=True))
                if public
                else self._render_admin_record_list_task_cell
            ),
        )

    def _render_standalone_website_list_html(
        self,
        standalone_websites_df: pd.DataFrame,
        embedded: bool = False,
        report_title: str = "Standalone Websites by Institution",
        public: bool = False,
    ) -> str:
        record_df = self._build_standalone_website_list_dataframe(standalone_websites_df)
        return self._render_grouped_record_list_html(
            record_df=record_df,
            group_column="__institution_group",
            embedded=embedded,
            report_title=report_title,
            public=public,
            intro_text=(
                "This view lists standalone website records that are not harvested, "
                "grouped by institution code prefix derived from the record ID, "
                "with unmatched IDs collected under Other."
            ),
            empty_message="No standalone website records were found in the input file.",
            include_table_of_contents=True,
            metadata_only_timing=True,
            record_action_renderer=self._render_standalone_issue_links,
            header_action_html=self._render_new_standalone_website_issue_link(public=public),
            task_cell_renderer=self._render_standalone_website_task_cell,
            source_download_items=[
                {
                    "label": "websites.csv",
                    "url": SOURCE_WEBSITES_EXPORT_URL,
                    "save_as": str(self.websites_path),
                }
            ],
        )

    def _render_grouped_record_list_html(
        self,
        record_df: pd.DataFrame,
        group_column: str,
        embedded: bool,
        report_title: str,
        public: bool,
        intro_text: str,
        empty_message: str,
        include_table_of_contents: bool = False,
        metadata_only_timing: bool = False,
        metadata_renderer: Callable[[pd.Series | dict[str, Any]], str] | None = None,
        record_action_renderer: Callable[[pd.Series | dict[str, Any], bool], str] | None = None,
        record_cell_public: bool = True,
        task_cell_renderer: Callable[[pd.Series | dict[str, Any]], str] | None = None,
        header_action_html: str = "",
        source_download_items: list[dict[str, str | None]] | None = None,
    ) -> str:
        html_parts = [
            "<!DOCTYPE html>",
            "<html lang=\"en\">",
            "<head>",
            "  <meta charset=\"UTF-8\">",
            f"  <title>{escape(report_title)}</title>",
            "  <style>",
            "    :root {",
            "      color-scheme: light;",
            "      --ink: #17324d;",
            "      --muted: #5b6b7d;",
            "      --line: #d7e1ec;",
            "      --panel: #ffffff;",
            "      --panel-soft: #f6f9fc;",
            "      --bg: #eef3f8;",
            "      --accent: #1f6fb2;",
            "      --reviews: #0f766e;",
            "      --reviews-soft: #d8f3ee;",
            "      --due: #b42318;",
            "      --due-soft: #fee4e2;",
            "      --scheduled: #b76e00;",
            "      --scheduled-soft: #fff1d6;",
            "      --no-schedule: #667085;",
            "      --no-schedule-soft: #edf1f5;",
            "    }",
            "    * { box-sizing: border-box; }",
            "    body { margin: 1.5rem auto; max-width: 1100px; padding: 0 1rem 2.5rem; font-family: \"Segoe UI\", sans-serif; line-height: 1.35; color: var(--ink); }",
            "    h1, h2, p { margin-top: 0; }",
            "    a { color: var(--accent); }",
            "    .restricted-login-glyph { display: inline-block; margin-left: 0.25rem; font-size: 0.86em; vertical-align: text-top; }",
            "    .muted { color: var(--muted); }",
            "    code { border: 1px solid var(--line); padding: 0.08rem 0.32rem; border-radius: 6px; }",
            "    .source-box, .periodicity-section { border: 1px solid var(--line); border-radius: 16px; }",
            "    .source-box { padding: 1rem; margin: 1rem 0 1.4rem; }",
            "    .source-box ul { margin: 0.5rem 0 0; padding-left: 1.15rem; }",
            "    .periodicity-section { overflow: hidden; margin-top: 1rem; }",
            "    .section-header { display: flex; justify-content: space-between; align-items: center; gap: 0.75rem; padding: 0.85rem 1rem; border-bottom: 1px solid var(--line); }",
            "    .section-meta { color: var(--muted); font-size: 0.82rem; }",
            "    .toc-box { padding: 1rem; margin: 1rem 0 1.4rem; border: 1px solid var(--line); border-radius: 16px; }",
            "    .toc-box ul { columns: 2; column-gap: 2rem; margin: 0.75rem 0 0; padding-left: 1.15rem; }",
            "    .toc-box li { break-inside: avoid; margin-bottom: 0.35rem; }",
            "    .header-actions { display: flex; flex-wrap: wrap; gap: 0.55rem; margin: 1rem 0 1.2rem; }",
            "    .record-list { display: grid; gap: 0; }",
            "    .record-item { display: grid; grid-template-columns: minmax(0, 1.2fr) minmax(220px, 0.8fr); gap: 1rem; padding: 0.85rem 1rem; border-top: 1px solid var(--line); }",
            "    .record-item:first-child { border-top: none; }",
            "    .task-name { font-weight: 700; margin-bottom: 0.2rem; }",
            "    .task-meta, .timing-meta { color: var(--muted); font-size: 0.82rem; margin-top: 0.18rem; }",
            "    .task-meta code, .timing-meta code { border: 1px solid var(--line); padding: 0.08rem 0.32rem; border-radius: 6px; }",
            "    .record-actions { display: flex; flex-wrap: wrap; gap: 0.45rem; margin-top: 0.55rem; }",
            "    .action-link { display: inline-flex; align-items: center; padding: 0.34rem 0.62rem; border: 1px solid var(--line); border-radius: 999px; text-decoration: none; color: var(--accent); font-size: 0.84rem; font-weight: 600; }",
            "    .action-link:hover { border-color: var(--accent); }",
            "    .date-line { display: flex; align-items: center; flex-wrap: wrap; gap: 0.45rem; font-weight: 700; }",
            "    .status-pill { display: inline-flex; align-items: center; padding: 0.18rem 0.55rem; border: 1px solid currentColor; border-radius: 999px; font-size: 0.74rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; }",
            "    .status-pill--reviews { color: var(--reviews); }",
            "    .status-pill--due { color: var(--due); }",
            "    .status-pill--scheduled { color: var(--scheduled); }",
            "    .status-pill--no-schedule { color: var(--no-schedule); }",
            "    @media (max-width: 760px) { body { padding: 0 0.7rem 2rem; } .toc-box ul { columns: 1; } .record-item { grid-template-columns: 1fr; gap: 0.45rem; } .section-header { align-items: flex-start; flex-direction: column; } }",
            "  </style>",
            "</head>",
            "<body>",
        ]

        if not embedded:
            html_parts.extend(
                [
                    f"  <h1>{escape(report_title)}</h1>",
                    f"  <p class=\"muted\">{escape(intro_text)}</p>",
                ]
            )
            if header_action_html:
                html_parts.append(f"  <div class=\"header-actions\">{header_action_html}</div>")

        if record_df.empty:
            html_parts.extend(
                [
                    f"  <p>{escape(empty_message)}</p>",
                    "</body>",
                    "</html>",
                ]
            )
            return "\n".join(html_parts)

        if include_table_of_contents:
            html_parts.extend(
                [
                    "  <nav class=\"toc-box\" aria-labelledby=\"institution-toc-heading\">",
                    "    <h2 id=\"institution-toc-heading\">Table of Contents</h2>",
                    "    <p class=\"muted\">Jump directly to an institution section.</p>",
                    "    <ul>",
                ]
            )
            for group_label in record_df[group_column].drop_duplicates().tolist():
                group_anchor = self._slugify(group_label)
                html_parts.append(
                    "      <li>"
                    f"<a href=\"#{escape(group_anchor, quote=True)}\">{escape(group_label)}</a>"
                    "</li>"
                )
            html_parts.extend(
                [
                    "    </ul>",
                    "  </nav>",
                ]
            )

        for group_label, group_df in record_df.groupby(group_column, sort=False):
            group_anchor = self._slugify(group_label)
            html_parts.extend(
                [
                    f"  <section class=\"periodicity-section\" id=\"{escape(group_anchor, quote=True)}\">",
                    "    <div class=\"section-header\">",
                    f"      <h2>{escape(group_label)}</h2>",
                    f"      <div class=\"section-meta\">{len(group_df)} record{'s' if len(group_df) != 1 else ''}</div>",
                    "    </div>",
                    "    <div class=\"record-list\">",
                ]
            )
            for _, row in group_df.iterrows():
                detail_html = (
                    (metadata_renderer or self._render_record_metadata_cell)(row)
                    if metadata_only_timing
                    else self._render_timing_cell(row, self._record_due_label(row))
                )
                if record_action_renderer is not None:
                    action_html = record_action_renderer(row, public=public)
                    if action_html:
                        detail_html = f"{detail_html}<div class=\"record-actions\">{action_html}</div>"
                html_parts.extend(
                    [
                        "      <article class=\"record-item\">",
                        f"        <div>{(task_cell_renderer or (lambda item: self._render_task_cell(item, public=record_cell_public)))(row)}</div>",
                        f"        <div>{detail_html}</div>",
                        "      </article>",
                    ]
                )
            html_parts.extend(
                [
                    "    </div>",
                    "  </section>",
                ]
            )

        html_parts.extend(["</body>", "</html>"])
        return "\n".join(html_parts)

    def _render_combined_workflow_html(
        self,
        harvest_df: pd.DataFrame,
        workflow: str,
        embedded: bool = False,
        public: bool = False,
        historical_report_path: Path | None = None,
    ) -> str:
        workflow_name = self._clean_value(workflow) or "unspecified"
        workflow_label = self._workflow_view_label(workflow_name)
        is_harvest_report = self._is_harvest_report_workflow(workflow_name)
        last_run = (
            self._harvest_report_date_from_path(historical_report_path)
            if historical_report_path is not None
            else (
                self._latest_harvest_report_date(workflow_name)
                if is_harvest_report
                else self._latest_harvest_date(harvest_df)
            )
        )
        page_title = (
            f"{self._harvest_report_title(workflow_name)} - {last_run or 'Unknown date'}"
            if is_harvest_report
            else f"{workflow_label} Harvest Overview"
        )
        current_records = self._prepare_harvest_record_view(harvest_df)
        if is_harvest_report:
            current_records = self._attach_harvest_report_numbers(
                current_records,
                workflow_name,
                report_path=historical_report_path,
            )
        report_totals = (
            self._harvest_report_totals(
                current_records,
                workflow_name,
                report_path=historical_report_path,
            )
            if is_harvest_report
            else {}
        )

        html_parts = [
            "<!DOCTYPE html>",
            "<html lang=\"en\">",
            "<head>",
            "  <meta charset=\"UTF-8\">",
            f"  <title>{escape(page_title)}</title>",
            "  <style>",
            "    :root {",
            "      color-scheme: light;",
            "      --ink: #17324d;",
            "      --muted: #5b6b7d;",
            "      --line: #d7e1ec;",
            "      --line-strong: #bfd0e2;",
            "      --panel: #ffffff;",
            "      --panel-soft: #f6f9fc;",
            "      --bg: #eef3f8;",
            "      --accent: #1f6fb2;",
            "      --accent-soft: #dcecff;",
            "      --success: #0f766e;",
            "      --success-soft: #d8f3ee;",
            "      --error: #b42318;",
            "      --error-soft: #fee4e2;",
            "    }",
            "    * { box-sizing: border-box; }",
            "    body { margin: 1.5rem auto; max-width: 1180px; padding: 0 1rem 2.5rem; font-family: \"Segoe UI\", sans-serif; line-height: 1.35; color: var(--ink); }",
            "    h1, h2, p { margin-top: 0; }",
            "    h1 { margin-bottom: 0.4rem; }",
            "    h2 { margin-bottom: 0.9rem; }",
            "    a { color: var(--accent); }",
            "    .restricted-login-glyph { display: inline-block; margin-left: 0.25rem; font-size: 0.86em; vertical-align: text-top; }",
            "    .muted { color: var(--muted); }",
            "    code { border: 1px solid var(--line); padding: 0.08rem 0.32rem; border-radius: 6px; }",
            "    .source-box, .status-box, .section-box { border: 1px solid var(--line); border-radius: 16px; padding: 1rem; }",
            "    .source-box { margin: 1rem 0 1.4rem; }",
            "    .source-box ul { margin: 0.5rem 0 0; padding-left: 1.15rem; }",
            "    .status-box { margin: 1.25rem 0 1.4rem; border-color: var(--success); }",
            "    .status-label { color: var(--muted); font-size: 0.82rem; text-transform: uppercase; letter-spacing: 0.05em; font-weight: 700; }",
            "    .status-value { display: block; margin-top: 0.35rem; font-size: 1.65rem; font-weight: 700; color: var(--success); }",
            "    .section-box { padding: 0; overflow: hidden; }",
            "    .section-header { display: flex; justify-content: space-between; align-items: center; gap: 0.75rem; padding: 0.9rem 1rem; border-bottom: 1px solid var(--line); }",
            "    .section-meta { color: var(--muted); font-size: 0.82rem; }",
            "    table { width: 100%; border-collapse: collapse; font-size: 0.92rem; }",
            "    th, td { padding: 0.6rem 0.75rem; text-align: left; vertical-align: top; border-bottom: 1px solid var(--line); }",
            "    th { color: var(--muted); font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.04em; }",
            "    tbody tr:last-child td { border-bottom: none; }",
            "    tbody tr.report-error { border-left: 3px solid var(--error); }",
            "    tfoot th, tfoot td { border-top: 2px solid var(--line-strong); font-weight: 700; }",
            "    .task-name { font-weight: 700; margin-bottom: 0.2rem; }",
            "    .task-meta, .detail-meta { color: var(--muted); font-size: 0.82rem; margin-top: 0.18rem; }",
            "    .task-meta code, .detail-meta code { border: 1px solid var(--line); padding: 0.08rem 0.32rem; border-radius: 6px; }",
            "    .run-pill { display: inline-flex; align-items: center; padding: 0.16rem 0.5rem; border: 1px solid currentColor; border-radius: 999px; font-size: 0.74rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; }",
            "    .run-pill--success { color: var(--success); }",
            "    .run-pill--error { color: var(--error); }",
            "    .run-pill--unknown { color: var(--muted); }",
            "    .number-cell { text-align: right; white-space: nowrap; }",
            "    @media (max-width: 840px) { body { padding: 0 0.7rem 2rem; } .section-header { align-items: flex-start; flex-direction: column; } table, thead, tbody, th, td, tr { display: block; } thead { display: none; } tbody tr { padding: 0.45rem 0.7rem; } td { border-bottom: none; padding: 0.25rem 0; } td::before { content: attr(data-label); display: block; color: var(--muted); font-size: 0.74rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; margin-bottom: 0.1rem; } }",
            "  </style>",
            "</head>",
            "<body>",
        ]

        if not embedded:
            subtitle = (
                self._harvest_report_description(workflow_name)
                if is_harvest_report
                else (
                    f"Generated from <code>{escape(str(self.harvest_records_path))}</code>. "
                    f"This view combines the current workflow status with the active {escape(workflow_label)} harvest record list."
                )
            )
            html_parts.extend(
                [
                    f"  <h1>{escape(page_title)}</h1>",
                    f"  <p class=\"muted\">{subtitle}</p>",
                ]
            )

        html_parts.extend(
            [
                "  <div class=\"status-box\">",
                f"    <span class=\"status-label\">{'Harvest report date' if is_harvest_report else 'Last time the process was run'}</span>",
                f"    <strong class=\"status-value\">{escape(last_run or 'Unknown')}</strong>",
                "  </div>",
                "  <section class=\"section-box\">",
                "    <div class=\"section-header\">",
                f"      <h2>{escape(self._harvest_report_results_heading(workflow_name) if is_harvest_report else self._current_harvest_heading(workflow_name))}</h2>",
                f"      <div class=\"section-meta\">{len(current_records)} record{'s' if len(current_records) != 1 else ''}</div>",
                "    </div>",
            ]
        )

        if current_records.empty:
            html_parts.extend(
                [
                    f"    <div style=\"padding: 1rem;\">{escape(self._harvest_report_empty_message(workflow_name))}</div>",
                    "  </section>",
                    "</body>",
                    "</html>",
                ]
            )
            return "\n".join(html_parts)

        html_parts.extend(
            [
                "    <table>",
                "      <thead>",
                "        <tr>",
                "          <th>Harvest Record</th>",
                "          <th>Harvest Run</th>",
                "          <th class=\"number-cell\">Total Records Found</th>",
                "          <th class=\"number-cell\">New Records</th>",
                "          <th class=\"number-cell\">Unpublished Records</th>",
                "        </tr>",
                "      </thead>",
                "      <tbody>",
            ]
        )
        for _, row in current_records.iterrows():
            row_class = ' class="report-error"' if self._is_harvest_report_error(row) else ""
            html_parts.extend(
                [
                    f"        <tr{row_class}>",
                    f"          <td data-label=\"Harvest Record\">{self._render_task_cell(row, public=public)}</td>",
                    f"          <td data-label=\"Harvest Run\">{self._render_harvest_report_status_cell(row)}</td>",
                    f"          <td class=\"number-cell\" data-label=\"Total Records Found\">{self._render_harvest_report_number_cell(row, 'Total Records Found')}</td>",
                    f"          <td class=\"number-cell\" data-label=\"New Records\">{self._render_harvest_report_number_cell(row, 'New Records')}</td>",
                    f"          <td class=\"number-cell\" data-label=\"Unpublished Records\">{self._render_harvest_report_number_cell(row, 'Unpublished Records')}</td>",
                    "        </tr>",
                ]
            )
        html_parts.extend(
            [
                "      </tbody>",
                "      <tfoot>",
                "        <tr>",
                "          <th scope=\"row\">Total</th>",
                "          <td></td>",
                f"          <td class=\"number-cell\" data-label=\"Total Records Found\">{self._render_harvest_report_number_cell(report_totals, 'Total Records Found')}</td>",
                f"          <td class=\"number-cell\" data-label=\"New Records\">{self._render_harvest_report_number_cell(report_totals, 'New Records')}</td>",
                f"          <td class=\"number-cell\" data-label=\"Unpublished Records\">{self._render_harvest_report_number_cell(report_totals, 'Unpublished Records')}</td>",
                "        </tr>",
                "      </tfoot>",
                "    </table>",
                "  </section>",
                "</body>",
                "</html>",
            ]
        )
        return "\n".join(html_parts)

    def _filter_task_view(self, task_df: pd.DataFrame, workflow: str = "") -> pd.DataFrame:
        if task_df.empty:
            return task_df.copy()

        workflow_name = self._clean_value(workflow)
        view_df = task_df.copy()
        self._ensure_columns(view_df, ["Effective Harvest Workflow"])
        normalized_workflow = view_df["Effective Harvest Workflow"].map(self._clean_value)
        if workflow_name:
            return view_df.loc[normalized_workflow == workflow_name].copy()

        if not self.dedicated_workflow_views:
            return view_df

        dedicated_workflows = set(self.dedicated_workflow_views)
        return view_df.loc[~normalized_workflow.isin(dedicated_workflows)].copy()

    def _filter_harvest_view(self, harvest_df: pd.DataFrame, workflow: str = "") -> pd.DataFrame:
        if harvest_df.empty:
            return harvest_df.copy()

        workflow_name = self._clean_value(workflow)
        view_df = harvest_df.copy()
        self._ensure_columns(view_df, ["Harvest Workflow"])
        normalized_workflow = view_df["Harvest Workflow"].map(self._clean_value)
        if workflow_name:
            return view_df.loc[normalized_workflow == workflow_name].copy()

        if not self.dedicated_workflow_views:
            return view_df

        dedicated_workflows = set(self.dedicated_workflow_views)
        return view_df.loc[~normalized_workflow.isin(dedicated_workflows)].copy()

    def _load_institution_map(self) -> tuple[dict[str, str], dict[str, int]]:
        if not self.code_schema_map_path.exists():
            return {}, {}

        institution_map: dict[str, str] = {}
        institution_order: dict[str, int] = {}

        with self.code_schema_map_path.open(encoding="utf-8", newline="") as map_file:
            reader = csv.reader(map_file)
            next(reader, None)
            for row in reader:
                if len(row) < 2:
                    continue
                normalized_prefix = self._normalize_code_prefix(row[0])
                institution_label = self._clean_value(row[1])
                if not normalized_prefix or not institution_label:
                    continue
                institution_map[normalized_prefix] = institution_label
                institution_order.setdefault(institution_label, len(institution_order))

        return institution_map, institution_order

    def _institution_label_for_code(self, code: Any) -> str:
        prefix = self._code_prefix(code)
        if not prefix:
            return OTHER_INSTITUTION_LABEL
        return self.institution_map.get(prefix, OTHER_INSTITUTION_LABEL)

    def _institution_label_for_standalone_website(
        self, row: pd.Series | dict[str, Any]
    ) -> str:
        for candidate in (row.get("ID", ""), row.get("Code", "")):
            prefix = self._standalone_code_prefix(candidate)
            if prefix:
                return self.institution_map.get(prefix, OTHER_INSTITUTION_LABEL)
        return OTHER_INSTITUTION_LABEL

    def _institution_group_sort_key(self, institution_label: str) -> int:
        cleaned_label = self._clean_value(institution_label)
        if cleaned_label == OTHER_INSTITUTION_LABEL:
            return len(self.institution_order) + 1
        return self.institution_order.get(cleaned_label, len(self.institution_order))

    def _standalone_code_prefix(self, value: Any) -> str:
        cleaned_value = self._clean_value(value)
        if not cleaned_value:
            return ""
        match = re.match(r"^(\d{2})(?=[A-Za-z]-)", cleaned_value)
        if not match:
            return ""
        return self._normalize_code_prefix(match.group(1))

    def _code_prefix(self, code: Any) -> str:
        cleaned_code = self._clean_value(code)
        if not cleaned_code:
            return ""
        match = re.match(r"^(\d+)", cleaned_code)
        if match:
            return self._normalize_code_prefix(match.group(1))

        match = re.match(r"^([A-Za-z][A-Za-z0-9]*)", cleaned_code)
        if not match:
            return ""
        return self._normalize_code_prefix(match.group(1))

    def _normalize_code_prefix(self, prefix: Any) -> str:
        cleaned_prefix = self._clean_value(prefix)
        if not cleaned_prefix:
            return ""

        alphanumeric = re.sub(r"[^A-Za-z0-9]+", "", cleaned_prefix).lower()
        if not alphanumeric:
            return ""
        return alphanumeric

    def _institution_report_intro_text(self) -> str:
        base_text = (
            "This view lists all harvest records grouped by institution code prefix, "
            "including ArcGIS Hub records, with unmatched codes collected under Other."
        )
        if not self.geoportal_api_facet_url:
            return base_text
        return f"{base_text} Geoportal item counts are loaded from the development metadata API facet."

    def _map_collection_report_intro_text(self) -> str:
        base_text = (
            "This view lists harvest records whose Subject includes Maps, grouped by "
            "institution code prefix, with unmatched codes collected under Other."
        )
        if not self.geoportal_api_facet_url:
            return base_text
        return f"{base_text} Geoportal item counts are loaded from the development metadata API facet."

    def _normalize_code_value(self, code: Any) -> str:
        return self._clean_value(code).lower()

    def _record_code_sort_value(self, code: Any) -> str:
        cleaned_code = self._clean_value(code)
        if not cleaned_code:
            return "~"
        return cleaned_code.lower()

    def _subject_values(self, value: Any) -> list[str]:
        cleaned_value = self._clean_value(value)
        if not cleaned_value:
            return []
        return [part.strip() for part in cleaned_value.split("|") if part.strip()]

    def _has_subject_value(self, value: Any, subject: str) -> bool:
        normalized_subject = self._clean_value(subject).lower()
        if not normalized_subject:
            return False
        return any(
            self._clean_value(subject_value).lower() == normalized_subject
            for subject_value in self._subject_values(value)
        )

    def _filter_harvest_records_by_subject(
        self,
        harvest_df: pd.DataFrame,
        subject: str,
    ) -> pd.DataFrame:
        if harvest_df.empty:
            return harvest_df.copy()

        view_df = harvest_df.copy()
        self._ensure_columns(view_df, ["Subject"])
        subject_mask = view_df["Subject"].map(lambda value: self._has_subject_value(value, subject))
        return view_df.loc[subject_mask].copy()

    def _geoportal_code_counts(self) -> dict[str, int] | None:
        if not self.geoportal_api_facet_url:
            return None
        if not self._geoportal_code_counts_loaded:
            code_counts = self._fetch_geoportal_code_counts()
            self._geoportal_code_counts_loaded = True
            self._geoportal_code_counts_available = code_counts is not None
            self._geoportal_code_count_cache = code_counts or {}
        if not self._geoportal_code_counts_available:
            return None
        return self._geoportal_code_count_cache

    def _geoportal_match_count_for_code(
        self,
        code: Any,
        code_counts: dict[str, int] | None,
    ) -> int | None:
        cleaned_code = self._clean_value(code)
        if not cleaned_code:
            return None
        if code_counts is None:
            return None
        return code_counts.get(self._normalize_code_value(cleaned_code), 0)

    def _geoportal_count_label(self, row: pd.Series | dict[str, Any]) -> str:
        count_value = row.get("__geoportal_match_count")
        if count_value is None or pd.isna(count_value):
            code_value = self._clean_value(row.get("Code", ""))
            if not code_value:
                return "Not available"
            if not self.geoportal_api_facet_url:
                return "Not configured"
            return "Unavailable"
        return str(int(count_value))

    def _fetch_geoportal_code_counts(self) -> dict[str, int] | None:
        page = 1
        code_counts: dict[str, int] = {}

        try:
            while True:
                response = requests.get(
                    self.geoportal_api_facet_url,
                    params={"page": page, "per_page": GEO_API_FACET_PAGE_SIZE},
                    timeout=self.geoportal_api_timeout_seconds,
                )
                response.raise_for_status()
                response_data = response.json()

                for facet_value in response_data.get("data", []):
                    attributes = facet_value.get("attributes", {})
                    normalized_code = self._normalize_code_value(attributes.get("value", ""))
                    hits = attributes.get("hits")
                    if not normalized_code or not isinstance(hits, int):
                        continue
                    code_counts[normalized_code] = hits

                meta = response_data.get("meta", {})
                total_pages = meta.get("totalPages", 0)
                if not isinstance(total_pages, int) or page >= total_pages:
                    break
                page += 1
        except (requests.RequestException, ValueError):
            return None

        return code_counts

    def _build_arcgis_retrospective_rows(self) -> list[dict[str, str]]:
        return self._build_harvest_report_retrospective_rows("py_arcgis_hub")

    def _build_standalone_website_retrospective_rows(self) -> list[dict[str, str]]:
        action_rows: list[dict[str, str]] = []
        for report_date, report_path in self._standalone_website_report_paths():
            report_df = self._load_csv(report_path)
            if report_df.empty:
                continue
            summary = report_df.iloc[-1]
            report_date_string = report_date.strftime("%Y-%m-%d")
            sites_checked = self._clean_value(summary.get("Sites Checked", ""))
            broken_links = self._clean_value(summary.get("Broken Links", ""))
            action_rows.append(
                {
                    "Action Month": report_date.strftime("%B %Y"),
                    "Action Date": report_date_string,
                    "Type": "Review",
                    "Title": (
                        "Standalone Website Link Check Report"
                        f" - {report_date_string}"
                    ),
                    "ID": "harvest_standalone_websites",
                    "Identifier": "",
                    "Code": "w00_01",
                    "Harvest Workflow": "standalone-websites",
                    "Details": (
                        f"Sites Checked: {sites_checked or 'Not available'}; "
                        f"Broken Links: {broken_links or 'Not available'}"
                    ),
                    "Report Href": "",
                    "Public Report Href": "",
                }
            )
        return action_rows

    def _build_harvest_report_retrospective_rows(self, workflow: str) -> list[dict[str, str]]:
        workflow_name = self._clean_value(workflow)
        action_rows: list[dict[str, str]] = []
        for report_date, report_path in self._harvest_report_paths(workflow_name):
            totals = self._harvest_report_totals_for_path(report_path)
            report_date_string = report_date.strftime("%Y-%m-%d")
            action_rows.append(
                {
                    "Action Month": report_date.strftime("%B %Y"),
                    "Action Date": report_date_string,
                    "Type": "Harvest",
                    "Title": f"{self._harvest_report_title(workflow_name)} - {report_date_string}",
                    "ID": "",
                    "Identifier": "",
                    "Code": "",
                    "Harvest Workflow": workflow_name,
                    "Details": self._harvest_report_totals_details(totals),
                    "Report Href": self._harvest_report_href(
                        workflow_name,
                        report_date_string,
                    ),
                    "Public Report Href": self._harvest_report_href(
                        workflow_name,
                        report_date_string,
                        public=True,
                    ),
                }
            )
        return action_rows

    def _build_retrospective_dataframe(self, harvest_df: pd.DataFrame) -> pd.DataFrame:
        retrospective_columns = [
            "Action Month",
            "Action Date",
            "Type",
            "Title",
            "ID",
            "Identifier",
            "Code",
            "Harvest Workflow",
            "Details",
            "Report Href",
            "Public Report Href",
        ]

        action_rows: list[dict[str, str]] = []
        for workflow_name in HARVEST_REPORT_WORKFLOW_CONFIG:
            action_rows.extend(self._build_harvest_report_retrospective_rows(workflow_name))
        action_rows.extend(self._build_standalone_website_retrospective_rows())

        if not harvest_df.empty:
            working_df = harvest_df.copy()
            self._ensure_columns(
                working_df,
                ["ID", "Identifier", "Title", "Harvest Workflow", "Last Harvested", "Provenance"],
            )

            for _, harvest_row in working_df.iterrows():
                row_dict = harvest_row.to_dict()
                display_name = self._build_display_name(row_dict)
                workflow_name = self._clean_value(row_dict.get("Harvest Workflow", "")) or "unspecified"
                provenance_entries = self._extract_provenance_entries(row_dict.get("Provenance", ""))

                last_harvested = self._clean_value(row_dict.get("Last Harvested", ""))
                last_harvested_date = pd.to_datetime(last_harvested, errors="coerce")
                if not pd.isna(last_harvested_date) and not self._has_provenance_entry_for_month(
                    provenance_entries, last_harvested_date
                ):
                    action_rows.append(
                        {
                            "Action Month": last_harvested_date.strftime("%B %Y"),
                            "Action Date": last_harvested_date.strftime("%Y-%m-%d"),
                            "Type": self._select_month_provenance_action_type(
                                provenance_entries, last_harvested_date
                            )
                            or "Harvested",
                            "Title": display_name,
                            "ID": self._clean_value(row_dict.get("ID", "")),
                            "Identifier": self._clean_value(row_dict.get("Identifier", "")),
                            "Code": self._clean_value(row_dict.get("Code", "")),
                            "Harvest Workflow": workflow_name,
                            "Details": self._select_month_provenance_note(
                                provenance_entries, last_harvested_date
                            ),
                            "Report Href": "",
                            "Public Report Href": "",
                        }
                    )

                for provenance_entry in provenance_entries:
                    provenance_date = self._extract_dated_entry_date(provenance_entry)
                    if provenance_date is None:
                        continue
                    action_rows.append(
                        {
                            "Action Month": provenance_date.strftime("%B %Y"),
                            "Action Date": provenance_date.strftime("%Y-%m-%d"),
                            "Type": self._extract_provenance_action_type(provenance_entry) or "Reviewed",
                            "Title": display_name,
                            "ID": self._clean_value(row_dict.get("ID", "")),
                            "Identifier": self._clean_value(row_dict.get("Identifier", "")),
                            "Code": self._clean_value(row_dict.get("Code", "")),
                            "Harvest Workflow": workflow_name,
                            "Details": self._extract_provenance_details(provenance_entry),
                            "Report Href": "",
                            "Public Report Href": "",
                        }
                    )

        if not action_rows:
            return pd.DataFrame(columns=retrospective_columns)

        retrospective_df = pd.DataFrame(action_rows)
        retrospective_df["__action_sort"] = pd.to_datetime(
            retrospective_df["Action Date"], errors="coerce"
        )
        retrospective_df["__month_sort"] = retrospective_df["__action_sort"].dt.to_period("M").dt.to_timestamp()
        retrospective_df = retrospective_df.sort_values(
            by=["__month_sort", "__action_sort", "Type", "Title"],
            ascending=[False, False, True, True],
            na_position="last",
        ).reset_index(drop=True)
        return retrospective_df

    def _build_retrospective_summary(self, retrospective_df: pd.DataFrame) -> dict[str, int]:
        if retrospective_df.empty:
            return {"total": 0, "harvested": 0, "reviewed": 0, "months": 0}

        action_types = retrospective_df.get("Type", pd.Series(dtype=str))
        month_values = retrospective_df.get("Action Month", pd.Series(dtype=str))
        return {
            "total": int(len(retrospective_df)),
            "harvested": int(action_types.isin(["Harvested", "Harvest", "harvest"]).sum()),
            "reviewed": int((action_types == "Reviewed").sum()),
            "months": int(month_values[month_values.astype(str).str.len() > 0].nunique()),
        }

    def _render_retrospective_html(
        self,
        harvest_df: pd.DataFrame,
        embedded: bool = False,
        report_title: str = "Harvest Task Retrospective",
        public: bool = False,
    ) -> str:
        retrospective_df = self._build_retrospective_dataframe(harvest_df)

        html_parts = [
            "<!DOCTYPE html>",
            "<html lang=\"en\">",
            "<head>",
            "  <meta charset=\"UTF-8\">",
            f"  <title>{escape(report_title)}</title>",
            "  <style>",
            "    :root {",
            "      color-scheme: light;",
            "      --ink: #17324d;",
            "      --muted: #5b6b7d;",
            "      --line: #d7e1ec;",
            "      --panel: #ffffff;",
            "      --panel-soft: #f6f9fc;",
            "      --bg: #eef3f8;",
            "      --accent: #1f6fb2;",
            "      --accent-soft: #dcecff;",
            "      --action-harvest: #854d0e;",
            "      --action-harvest-soft: #fef3c7;",
            "      --action-review: #0f766e;",
            "      --action-review-soft: #d8f3ee;",
            "      --action-ingest: #1d4ed8;",
            "      --action-ingest-soft: #dbeafe;",
            "      --action-other: #6d28d9;",
            "      --action-other-soft: #ede9fe;",
            "    }",
            "    * { box-sizing: border-box; }",
            "    body { margin: 1.5rem auto; max-width: 1180px; padding: 0 1rem 2.5rem; font-family: \"Segoe UI\", sans-serif; line-height: 1.35; color: var(--ink); }",
            "    h1, h2, h3, p { margin-top: 0; }",
            "    h1 { margin-bottom: 0.4rem; }",
            "    h2 { margin-bottom: 0.9rem; }",
            "    a { color: var(--accent); }",
            "    .restricted-login-glyph { display: inline-block; margin-left: 0.25rem; font-size: 0.86em; vertical-align: text-top; }",
            "    .month-section { margin-top: 1.6rem; }",
            "    .month-block { margin: 0.9rem 0 1.15rem; border: 1px solid var(--line); border-radius: 16px; overflow: hidden; }",
            "    .month-header { display: flex; justify-content: space-between; align-items: center; gap: 0.75rem; padding: 0.75rem 0.95rem; border-bottom: 1px solid var(--line); }",
            "    .month-meta { color: var(--muted); font-size: 0.82rem; }",
            "    table { width: 100%; border-collapse: collapse; font-size: 0.92rem; }",
            "    th, td { padding: 0.55rem 0.7rem; text-align: left; vertical-align: top; border-bottom: 1px solid var(--line); }",
            "    th { color: var(--muted); font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.04em; }",
            "    tbody tr:last-child td { border-bottom: none; }",
            "    .task-name { font-weight: 700; margin-bottom: 0.2rem; }",
            "    .task-meta, .detail-meta { color: var(--muted); font-size: 0.82rem; margin-top: 0.18rem; }",
            "    .task-meta code, .muted code { border: 1px solid var(--line); padding: 0.08rem 0.32rem; border-radius: 6px; }",
            "    .date-line { display: flex; align-items: center; flex-wrap: wrap; gap: 0.45rem; font-weight: 700; }",
            "    .status-pill { display: inline-flex; align-items: center; padding: 0.18rem 0.55rem; border: 1px solid currentColor; border-radius: 999px; font-size: 0.74rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; }",
            "    .status-pill--harvest { color: var(--action-harvest); background-color: var(--action-harvest-soft); }",
            "    .status-pill--review { color: var(--action-review); background-color: var(--action-review-soft); }",
            "    .status-pill--ingest { color: var(--action-ingest); background-color: var(--action-ingest-soft); }",
            "    .status-pill--other { color: var(--action-other); background-color: var(--action-other-soft); }",
            "    .muted { color: var(--muted); }",
            "    code { border: 1px solid var(--line); padding: 0.08rem 0.32rem; border-radius: 6px; }",
            "    .source-box { border: 1px solid var(--line); border-radius: 16px; padding: 1rem; margin: 1rem 0 1.4rem; }",
            "    .source-box ul { margin: 0.5rem 0 0; padding-left: 1.15rem; }",
            "    @media (max-width: 840px) { body { padding: 0 0.7rem 2rem; } .month-header { align-items: flex-start; flex-direction: column; } table, thead, tbody, th, td, tr { display: block; } thead { display: none; } tbody tr { padding: 0.45rem 0.7rem; } td { border-bottom: none; padding: 0.25rem 0; } td::before { content: attr(data-label); display: block; color: var(--muted); font-size: 0.74rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; margin-bottom: 0.1rem; } }",
            "  </style>",
            "</head>",
            "<body>",
        ]

        if not embedded:
            html_parts.extend(
                [
                    f"  <h1>{escape(report_title)}</h1>",
                    "  <p class=\"muted\">This list shows recorded harvest tasks over time, organized by source and date. It is not a complete history and may only reflect the most recent task for a source.</p>",
                ]
            )

        if retrospective_df.empty:
            html_parts.extend(
                [
                    "  <p>No retrospective actions were found in the input file.</p>",
                    "</body>",
                    "</html>",
                ]
            )
            return "\n".join(html_parts)

        for month_label, month_group in retrospective_df.groupby("Action Month", sort=False):
            html_parts.extend(
                [
                    "  <section class=\"month-section\">",
                    "    <div class=\"month-block\">",
                    "      <div class=\"month-header\">",
                    f"        <h2>{escape(month_label)}</h2>",
                    f"        <div class=\"month-meta\">{len(month_group)} action{'s' if len(month_group) != 1 else ''}</div>",
                    "      </div>",
                    "      <table>",
                    "        <thead>",
                    "          <tr>",
                    "            <th>Record</th>",
                    "            <th>Action</th>",
                    "            <th>Details</th>",
                    "          </tr>",
                    "        </thead>",
                    "        <tbody>",
                ]
            )
            for _, row in month_group.iterrows():
                html_parts.extend(
                    [
                        "          <tr>",
                        f"            <td data-label=\"Record\">{self._render_retrospective_record_cell(row, public=public)}</td>",
                        f"            <td data-label=\"Action\">{self._render_retrospective_action_cell(row)}</td>",
                        f"            <td data-label=\"Details\">{self._render_retrospective_details_cell(row)}</td>",
                        "          </tr>",
                    ]
                )
            html_parts.extend(
                [
                    "        </tbody>",
                    "      </table>",
                    "    </div>",
                    "  </section>",
                ]
            )

        html_parts.extend(["</body>", "</html>"])
        return "\n".join(html_parts)

    def _render_dashboard_html(
        self,
        task_df: pd.DataFrame,
        embedded: bool = False,
        report_title: str = "Harvest Task Dashboard",
        public: bool = False,
        include_source_download_box: bool = False,
        workflow_queue_df: pd.DataFrame | None = None,
        section_mode: str = "default",
    ) -> str:
        summary = self._build_summary(task_df)
        sections = self._build_dashboard_sections(task_df, section_mode=section_mode)
        is_triage_view = section_mode in {"review", "todo"}
        show_summary = not is_triage_view
        body_class = ""
        if section_mode == "review":
            body_class = ' class="triage-view triage-view--review"'
        elif section_mode == "todo":
            body_class = ' class="triage-view"'

        html_parts = [
            "<!DOCTYPE html>",
            "<html lang=\"en\">",
            "<head>",
            "  <meta charset=\"UTF-8\">",
            f"  <title>{escape(report_title)}</title>",
            "  <style>",
            "    :root {",
            "      color-scheme: light;",
            "      --ink: #17324d;",
            "      --muted: #5b6b7d;",
            "      --line: #d7e1ec;",
            "      --line-strong: #bfd0e2;",
            "      --panel: #ffffff;",
            "      --panel-soft: #f6f9fc;",
            "      --bg: #eef3f8;",
            "      --accent: #1f6fb2;",
            "      --accent-soft: #dcecff;",
            "      --reviews: #0f766e;",
            "      --reviews-soft: #d8f3ee;",
            "      --due: #b42318;",
            "      --due-soft: #fee4e2;",
            "      --scheduled: #b76e00;",
            "      --scheduled-soft: #fff1d6;",
            "      --no-schedule: #667085;",
            "      --no-schedule-soft: #edf1f5;",
            "    }",
            "    * { box-sizing: border-box; }",
            "    body { margin: 1.5rem auto; max-width: 1180px; padding: 0 1rem 2.5rem; font-family: \"Segoe UI\", sans-serif; line-height: 1.35; color: var(--ink); }",
            "    h1, h2, h3, p { margin-top: 0; }",
            "    h1 { margin-bottom: 0.4rem; }",
            "    h2 { margin-bottom: 0.9rem; }",
            "    h3 { margin-bottom: 0; font-size: 1rem; }",
            "    a { color: var(--accent); }",
            "    .restricted-login-glyph { display: inline-block; margin-left: 0.25rem; font-size: 0.86em; vertical-align: text-top; }",
            "    .summary { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 0.75rem; margin: 1.25rem 0 1.5rem; }",
            "    .card { border: 1px solid var(--line); border-top: 4px solid var(--accent); border-radius: 14px; padding: 0.8rem 0.9rem; }",
            "    .card strong { display: block; margin-top: 0.2rem; font-size: 1.5rem; }",
            "    .card.card--reviews { border-top-color: var(--reviews); }",
            "    .card.card--due { border-top-color: var(--due); }",
            "    .card.card--scheduled { border-top-color: var(--scheduled); }",
            "    .card.card--no-schedule { border-top-color: var(--no-schedule); }",
            "    .due-section { margin-top: 1.6rem; }",
            "    .section-header { display: flex; align-items: center; gap: 0.7rem; margin-bottom: 0.8rem; }",
            "    .section-pill { display: inline-flex; align-items: center; padding: 0.25rem 0.7rem; border: 1px solid currentColor; border-radius: 999px; font-size: 0.8rem; font-weight: 700; letter-spacing: 0.02em; }",
            "    .section-pill--reviews { color: var(--reviews); }",
            "    .section-pill--due { color: var(--due); }",
            "    .section-pill--scheduled { color: var(--scheduled); }",
            "    .section-pill--no-schedule { color: var(--no-schedule); }",
            "    .workflow-block { margin: 0.9rem 0 1.15rem; border: 1px solid var(--line); border-radius: 16px; overflow: hidden; }",
            "    .workflow-header { display: flex; justify-content: space-between; align-items: center; gap: 0.75rem; padding: 0.75rem 0.95rem; border-bottom: 1px solid var(--line); }",
            "    .workflow-meta { color: var(--muted); font-size: 0.82rem; }",
            "    .workflow-run-queue { margin: 1rem 0 1.5rem; border: 1px solid var(--line); border-radius: 16px; overflow: hidden; }",
            "    .workflow-run-queue > p { padding: 0 1rem 1rem; }",
            "    .workflow-run-header { display: flex; justify-content: space-between; align-items: center; gap: 0.75rem; padding: 0.9rem 1rem; border-bottom: 1px solid var(--line); }",
            "    .workflow-run-header h2 { margin-bottom: 0; }",
            "    table { width: 100%; border-collapse: collapse; font-size: 0.92rem; }",
            "    th, td { padding: 0.55rem 0.7rem; text-align: left; vertical-align: top; border-bottom: 1px solid var(--line); }",
            "    th { color: var(--muted); font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.04em; }",
            "    tbody tr:last-child td { border-bottom: none; }",
            "    .task-name { font-weight: 700; margin-bottom: 0.2rem; }",
            "    .task-meta, .timing-meta { color: var(--muted); font-size: 0.82rem; margin-top: 0.18rem; }",
            "    .task-meta code, .timing-meta code, .muted code { border: 1px solid var(--line); padding: 0.08rem 0.32rem; border-radius: 6px; }",
            "    .date-line { display: flex; align-items: center; flex-wrap: wrap; gap: 0.45rem; font-weight: 700; }",
            "    .status-pill { display: inline-flex; align-items: center; padding: 0.18rem 0.55rem; border: 1px solid currentColor; border-radius: 999px; font-size: 0.74rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; }",
            "    .status-pill--reviews { color: var(--reviews); }",
            "    .status-pill--due { color: var(--due); }",
            "    .status-pill--scheduled { color: var(--scheduled); }",
            "    .status-pill--no-schedule { color: var(--no-schedule); }",
            "    .website-name { font-weight: 600; }",
            "    .muted { color: var(--muted); }",
            "    code { border: 1px solid var(--line); padding: 0.08rem 0.32rem; border-radius: 6px; }",
            "    .actions { min-width: 170px; }",
            "    .action-link { display: inline-flex; align-items: center; margin: 0.1rem 0.3rem 0.1rem 0; padding: 0.34rem 0.62rem; border: 1px solid var(--line-strong); border-radius: 999px; text-decoration: none; color: var(--accent); font-size: 0.84rem; font-weight: 600; }",
            "    .action-link:hover { border-color: var(--accent); }",
            "    .source-box { border: 1px solid var(--line); border-radius: 16px; padding: 1rem; margin: 1rem 0 1.4rem; }",
            "    .source-box ul { margin: 0.5rem 0 0; padding-left: 1.15rem; }",
            "    .tag-cheat-sheet { margin: 1rem 0 1.5rem; padding: 0.9rem 1rem; border: 1px solid var(--line-strong); border-left: 5px solid var(--accent); border-radius: 10px; background: var(--panel-soft); }",
            "    .tag-cheat-sheet h2 { margin-bottom: 0.35rem; font-size: 1.05rem; }",
            "    .tag-cheat-sheet p { margin-bottom: 0.65rem; color: var(--muted); font-size: 0.88rem; }",
            "    .tag-cheat-sheet dl { display: grid; grid-template-columns: max-content 1fr; gap: 0.38rem 0.7rem; margin: 0; font-size: 0.86rem; }",
            "    .tag-cheat-sheet dt { font-weight: 700; }",
            "    .tag-cheat-sheet dd { margin: 0; color: var(--muted); }",
            "    .triage-overview { --current: #2e7d32; margin: 1.1rem 0 1rem; padding: 1rem; border: 1px solid var(--line); border-radius: 12px; background: var(--panel-soft); }",
            "    .triage-overview h2 { margin-bottom: 0.2rem; }",
            "    .triage-overview-intro { margin-bottom: 0.8rem; color: var(--muted); font-size: 0.88rem; }",
            "    .workload-bar { display: flex; min-height: 2.5rem; overflow: hidden; border: 1px solid var(--line-strong); border-radius: 8px; background: var(--panel); }",
            "    .workload-segment { display: flex; align-items: center; justify-content: center; min-width: 2.3rem; padding: 0.35rem; font-weight: 800; }",
            "    .workload-segment--due { background: var(--due); color: #ffffff; }",
            "    .workload-segment--soon { background: var(--scheduled); color: #ffffff; }",
            "    .workload-segment--next { background: var(--scheduled-soft); color: var(--ink); }",
            "    .workload-segment--current { background: var(--current); color: #ffffff; }",
            "    .workload-legend { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 0.45rem; margin: 0.65rem 0 0; padding: 0; list-style: none; font-size: 0.82rem; }",
            "    .workload-legend li { display: flex; align-items: flex-start; gap: 0.35rem; }",
            "    .workload-key { flex: 0 0 auto; width: 0.75rem; height: 0.75rem; margin-top: 0.17rem; border-radius: 2px; }",
            "    .workload-key--due { background: var(--due); }",
            "    .workload-key--soon { background: var(--scheduled); }",
            "    .workload-key--next { background: var(--scheduled-soft); border: 1px solid var(--line-strong); }",
            "    .workload-key--current { background: var(--current); }",
            "    .triage-toc { position: sticky; top: 0; z-index: 10; display: flex; align-items: center; flex-wrap: wrap; gap: 0.6rem; margin: 1rem 0 1.15rem; padding: 0.9rem 1rem; border: 1px solid var(--line-strong); border-radius: 10px; background: rgba(255, 255, 255, 0.97); box-shadow: 0 2px 8px rgba(23, 50, 77, 0.08); }",
            "    .triage-toc strong { margin-right: 0.2rem; font-size: 1.08rem; }",
            "    .triage-toc a { display: inline-flex; gap: 0.35rem; padding: 0.42rem 0.68rem; border: 1px solid var(--line-strong); border-radius: 6px; background: var(--panel-soft); color: var(--ink); text-decoration: none; font-size: 0.94rem; font-weight: 700; }",
            "    .triage-toc a:hover { border-color: var(--accent); color: var(--accent); }",
            "    .triage-toc .triage-toc-group { background: var(--accent-soft); border-color: var(--accent); }",
            "    .triage-toc-count { color: var(--muted); font-weight: 600; }",
            "    .triage-area-heading { margin: 2rem 0 0.8rem; padding: 0.8rem 0 0.55rem; border-bottom: 3px solid var(--accent); scroll-margin-top: 4.3rem; }",
            "    .triage-area-heading h2 { margin-bottom: 0.15rem; font-size: 1.65rem; }",
            "    .triage-area-heading p { margin-bottom: 0; color: var(--muted); }",
            "    .triage-area-heading--reviews { border-bottom-color: var(--reviews); }",
            "    .triage-view .due-section { margin-top: 1.4rem; }",
            "    .triage-view--review .due-section { scroll-margin-top: 4.3rem; }",
            "    .triage-view .workflow-block { margin: 0; border-radius: 0; }",
            "    .triage-view .section-pill, .triage-view .status-pill, .triage-view code { border-radius: 0; }",
            "    .triage-view--review .action-link { border-color: var(--accent); border-radius: 6px; background-color: var(--accent); color: #ffffff; }",
            "    .triage-view--review .action-link:hover { border-color: var(--ink); background-color: var(--ink); }",
            "    .triage-work-date { font-weight: 700; }",
            "    .triage-work-date--due { color: var(--due); }",
            "    .review-flag { display: inline-flex; align-items: center; margin-bottom: 0.28rem; padding: 0.28rem 0.5rem; border: 2px solid currentColor; border-radius: 6px; font-size: 0.78rem; font-weight: 800; }",
            "    .review-flag--due { color: var(--due); background: var(--due-soft); }",
            "    .review-flag--upcoming { color: var(--scheduled); background: var(--scheduled-soft); }",
            "    .triage-view--review table { table-layout: fixed; }",
            "    .triage-view--review .task-column { width: 31%; }",
            "    .triage-view--review .timing-column { width: 22%; }",
            "    .triage-view--review .admin-notes { width: 31%; overflow-wrap: anywhere; }",
            "    .triage-view--review .actions { width: 16%; min-width: 0; }",
            "    .admin-note { color: var(--ink); white-space: pre-wrap; }",
            "    .todo-issue-actions { display: grid; justify-items: start; gap: 0.45rem; }",
            "    .todo-issue-actions .action-link { margin: 0; }",
            "    @media (max-width: 840px) { body { padding: 0 0.7rem 2rem; } .workflow-header { align-items: flex-start; flex-direction: column; } .tag-cheat-sheet dl { grid-template-columns: 1fr; gap: 0.2rem; } .tag-cheat-sheet dd { margin-bottom: 0.35rem; } .workload-legend { grid-template-columns: repeat(2, minmax(0, 1fr)); } .triage-toc { position: static; } .triage-area-heading { scroll-margin-top: 1rem; } table, thead, tbody, th, td, tr { display: block; } thead { display: none; } tbody tr { padding: 0.45rem 0.7rem; } td { border-bottom: none; padding: 0.25rem 0; } td::before { content: attr(data-label); display: block; color: var(--muted); font-size: 0.74rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; margin-bottom: 0.1rem; } .actions, .triage-view--review .task-column, .triage-view--review .timing-column, .triage-view--review .admin-notes, .triage-view--review .actions { width: auto; min-width: 0; } .actions { padding-top: 0.25rem; } }",
            "  </style>",
            "</head>",
            f"<body{body_class}>",
        ]

        if embedded:
            html_parts.append("  <div class=\"summary\">")
        else:
            if report_title == "Harvest Tasks Due Now":
                subtitle = "This view lists harvest and review tasks that are currently due."
            elif section_mode == "review":
                subtitle = (
                    "Choose work here by Accrual Periodicity. Monthly, quarterly, annual, and "
                    "other scheduled records need reharvesting; irregular records need review. "
                    "Update the Harvest record with a queue tag and due date, sync it, and rerun "
                    "Triage to add it to To do."
                )
            elif report_title == "Harvest Tasks To Do":
                subtitle = (
                    "For each queued task, open the Harvest record first, then create or open "
                    "its GitHub issue. When complete, update Last Harvested, remove the Tags, "
                    "sync, and rerun Triage."
                )
            else:
                subtitle = (
                    f"Generated from <code>{escape(str(self.harvest_records_path))}</code> and "
                    f"<code>{escape(str(self.websites_path))}</code>."
                )
            html_parts.extend(
                [
                    f"  <h1>{escape(report_title)}</h1>",
                    f"  <p class=\"muted\">{subtitle}</p>",
                ]
            )
            if section_mode == "review":
                html_parts.extend(
                    [
                        self._render_triage_table_of_contents(sections),
                        self._render_dashboard_tag_cheat_sheet(),
                    ]
                )
            if not is_triage_view:
                html_parts.append(
                    "  <p class=\"muted\">Use the issue buttons to open a prefilled GitHub issue from the harvest-task template.</p>"
                )
            if show_summary:
                html_parts.append("  <div class=\"summary\">")
            if include_source_download_box:
                insert_at = -1 if show_summary else len(html_parts)
                html_parts[insert_at:insert_at] = [self._render_source_download_box()]

            if show_summary:
                queue_source_df = workflow_queue_df if workflow_queue_df is not None else task_df
                html_parts[-1:-1] = [self._render_workflow_run_queue_html(queue_source_df)]

        if show_summary:
            summary_cards = [
                ("Total Tasks", summary["total"], ""),
                ("Reviews due", summary["reviews"], "card--reviews"),
                ("Harvests due", summary["due"], "card--due"),
            ]
            if report_title != "Harvest Tasks Due Now":
                summary_cards.extend(
                    [
                        ("Scheduled", summary["scheduled"], "card--scheduled"),
                        ("No Schedule", summary["no_schedule"], "card--no-schedule"),
                    ]
                )
            for label, value, class_name in summary_cards:
                card_class = f"card {class_name}".strip()
                html_parts.extend(
                    [
                        f"    <div class=\"{card_class}\">",
                        f"      <span>{escape(label)}</span>",
                        f"      <strong>{value}</strong>",
                        "    </div>",
                    ]
                )

            html_parts.append("  </div>")

        if not sections:
            html_parts.extend(
                [
                    "  <p>No harvest tasks were found in the input file.</p>",
                    "</body>",
                    "</html>",
                ]
            )
            return "\n".join(html_parts)

        rendered_triage_group = ""
        triage_harvest_count, triage_review_count = self._triage_group_counts(sections)
        for due_label, workflow_groups in sections:
            if section_mode == "review":
                triage_group = "Reviews" if due_label == "Irregular reviews" else "Harvests"
                if triage_group != rendered_triage_group:
                    is_review_group = triage_group == "Reviews"
                    group_count = triage_review_count if is_review_group else triage_harvest_count
                    group_id = "triage-reviews" if is_review_group else "triage-harvests"
                    group_class = (
                        "triage-area-heading triage-area-heading--reviews"
                        if is_review_group
                        else "triage-area-heading"
                    )
                    group_description = (
                        "Irregular records, with scheduled reviews ordered before as-needed reviews."
                        if is_review_group
                        else "Scheduled reharvest cycles and records that need a periodicity."
                    )
                    html_parts.extend(
                        [
                            f'  <header id="{group_id}" class="{group_class}">',
                            f"    <h2>{triage_group} ({group_count})</h2>",
                            f"    <p>{group_description}</p>",
                            "  </header>",
                        ]
                    )
                    if not is_review_group:
                        html_parts.append(self._render_triage_overview(sections))
                    rendered_triage_group = triage_group
            total_in_section = sum(len(group) for _, group in workflow_groups)
            section_class = self._section_class_name(due_label)
            section_id = self._triage_section_id(due_label) if section_mode == "review" else ""
            section_id_attribute = f' id="{escape(section_id, quote=True)}"' if section_id else ""
            action_heading = "Update Harvest record" if section_mode == "review" else "Actions"
            html_parts.extend(
                [
                    f"  <section{section_id_attribute} class=\"due-section {section_class}\">",
                    "    <div class=\"section-header\">",
                    f"      <h2>{escape(due_label)} ({total_in_section})</h2>",
                    "    </div>",
                ]
            )
            for workflow_name, workflow_group in workflow_groups:
                html_parts.extend(
                    [
                        "    <div class=\"workflow-block\">",
                        *(
                            [
                                "      <div class=\"workflow-header\">",
                                f"        <h3>{escape(workflow_name)}</h3>",
                                f"        <div class=\"workflow-meta\">{len(workflow_group)} task{'s' if len(workflow_group) != 1 else ''}</div>",
                                "      </div>",
                            ]
                            if workflow_name
                            else []
                        ),
                        "      <table>",
                        "        <thead>",
                        "          <tr>",
                        "            <th class=\"task-column\">Task</th>",
                        "            <th class=\"timing-column\">Timing</th>",
                        *(
                            ["            <th class=\"admin-notes\">Admin notes</th>"]
                            if section_mode == "review"
                            else []
                        ),
                        *(
                            [
                                "            <th class=\"actions\">Harvest record</th>",
                                "            <th class=\"actions\">GitHub issues</th>",
                            ]
                            if section_mode == "todo"
                            else [f"            <th class=\"actions\">{action_heading}</th>"]
                        ),
                        "          </tr>",
                        "        </thead>",
                        "        <tbody>",
                    ]
                )
                for _, row in workflow_group.iterrows():
                    if section_mode == "todo":
                        harvest_record_html = self._render_harvest_record_action_link(row)
                        issue_html = self._render_issue_links(
                            row, public=public, template_choices=True
                        )
                    elif is_triage_view:
                        action_html = self._render_harvest_record_action_link(row, label="Update")
                    else:
                        action_html = self._render_issue_links(row, public=public)
                    if section_mode == "todo":
                        html_parts.extend(
                            [
                                "          <tr>",
                                f"            <td data-label=\"Task\">{self._render_task_cell(row, public=public, include_harvest_record=False)}</td>",
                                f"            <td data-label=\"Timing\">{self._render_timing_cell(row, due_label)}</td>",
                                f"            <td class=\"actions\" data-label=\"Harvest record\">{harvest_record_html}</td>",
                                f"            <td class=\"actions\" data-label=\"GitHub issues\"><div class=\"todo-issue-actions\">{issue_html}</div></td>",
                                "          </tr>",
                            ]
                        )
                    else:
                        admin_note_cell = (
                            f'            <td class="admin-notes" data-label="Admin notes">'
                            f"{self._render_admin_note_cell(row)}</td>"
                            if section_mode == "review"
                            else ""
                        )
                        html_parts.extend(
                            [
                                "          <tr>",
                                f"            <td class=\"task-column\" data-label=\"Task\">{self._render_task_cell(row, public=public, include_harvest_record=not is_triage_view, truncate_title=section_mode == 'review')}</td>",
                                f"            <td class=\"timing-column\" data-label=\"Timing\">{self._render_triage_timing_cell(row) if section_mode == 'review' else self._render_timing_cell(row, due_label)}</td>",
                                *([admin_note_cell] if admin_note_cell else []),
                                f"            <td class=\"actions\" data-label=\"{escape(action_heading)}\">{action_html}</td>",
                                "          </tr>",
                            ]
                        )
                html_parts.extend(
                    [
                        "        </tbody>",
                        "      </table>",
                        "    </div>",
                    ]
                )
            html_parts.append("  </section>")

        html_parts.extend(["</body>", "</html>"])
        return "\n".join(html_parts)

    def _build_dashboard_sections(
        self,
        task_df: pd.DataFrame,
        section_mode: str = "default",
    ) -> list[tuple[str, list[tuple[str, pd.DataFrame]]]]:
        if task_df.empty:
            return []

        sections: list[tuple[str, list[tuple[str, pd.DataFrame]]]] = []
        working_df = task_df.copy()
        self._ensure_columns(
            working_df,
            [
                "Due Date",
                "Review Date",
                "Schedule Due Date",
                "Tag Due Date",
                "Review Status",
                "Schedule Due Status",
                "Tag Due Status",
                "Accrual Periodicity",
                "Effective Harvest Workflow",
                "Title",
            ],
        )
        working_df["__due_sort"] = pd.to_datetime(working_df["Due Date"], errors="coerce")
        working_df["__review_sort"] = pd.to_datetime(working_df.get("Review Date", ""), errors="coerce")
        working_df["__schedule_due_sort"] = pd.to_datetime(
            working_df["Schedule Due Date"], errors="coerce"
        )
        working_df["__tag_due_sort"] = pd.to_datetime(working_df["Tag Due Date"], errors="coerce")

        if section_mode == "review":
            triage_group = working_df.loc[
                ~working_df["Tag Due Status"].isin(["Due", "Scheduled"])
                & ~working_df["Effective Harvest Workflow"].isin(
                    {"py_arcgis_hub", "py_socrata", "py_ckan"}
                )
            ].copy()
            if triage_group.empty:
                return []

            review_status = triage_group.get("Review Status", pd.Series("", index=triage_group.index))
            schedule_status = triage_group.get(
                "Schedule Due Status", pd.Series("", index=triage_group.index)
            )
            is_irregular = triage_group["Accrual Periodicity"].map(
                lambda value: self._normalize_periodicity(value) == "irregular"
            )
            triage_group["__triage_group"] = "Periodicity needs attention"
            triage_group.loc[
                ~is_irregular & (schedule_status == "Scheduled"), "__triage_group"
            ] = "Reharvest upcoming"
            triage_group.loc[
                ~is_irregular & (schedule_status == "Due"), "__triage_group"
            ] = "Reharvest due"
            triage_group.loc[is_irregular, "__triage_group"] = "Irregular reviews"
            triage_group["__triage_sort"] = triage_group["__schedule_due_sort"]
            triage_group.loc[is_irregular, "__triage_sort"] = triage_group.loc[
                is_irregular, "__review_sort"
            ]
            triage_group["__section_date_display"] = triage_group["Review Date"].where(
                is_irregular & triage_group["Review Date"].map(self._clean_value).astype(bool),
                triage_group["Schedule Due Date"],
            )
            triage_group["__review_status_sort"] = review_status.map(
                {"Due": 0, "Scheduled": 1, "No Review": 2}
            ).fillna(2)
            group_order = (
                "Reharvest due",
                "Reharvest upcoming",
                "Periodicity needs attention",
                "Irregular reviews",
            )
            sections = []
            for label in group_order:
                status_group = triage_group.loc[
                    triage_group["__triage_group"] == label
                ].sort_values(
                    by=["__review_status_sort", "__triage_sort", "Title"],
                    ascending=[True, True, True],
                    na_position="last",
                )
                if not status_group.empty:
                    sections.append(
                        (label, self._group_triage_by_periodicity(status_group))
                    )
            return sections

        if section_mode == "todo":
            todo_group = working_df.copy()
            todo_group["__section_date_display"] = todo_group["Tag Due Date"]
            todo_group = todo_group.sort_values(
                by=["__tag_due_sort", "Tag Due Date", "Title"],
                ascending=[True, True, True],
                na_position="last",
            )
            return [("To do", [("", todo_group)])]

        periodicity_values = working_df.get("Accrual Periodicity", pd.Series("", index=working_df.index))
        irregular_mask = periodicity_values.map(self._normalize_periodicity) == "irregular"
        pending_harvest_mask = working_df.apply(self._has_pending_harvest_tag, axis=1)

        harvest_group = working_df[(~irregular_mask) | pending_harvest_mask].copy()
        if not harvest_group.empty:
            harvest_group["__section_date_display"] = harvest_group["Due Date"]
            harvest_group = harvest_group.sort_values(
                by=["__due_sort", "Effective Harvest Workflow", "Due Date", "Title"],
                ascending=[True, True, True, True],
                na_position="last",
            )
            sections.append(("To be harvested", self._group_section_by_workflow(harvest_group)))

        review_group = working_df[irregular_mask & ~pending_harvest_mask].copy()
        if not review_group.empty:
            review_group["__section_date_display"] = review_group["Review Date"].where(
                review_group["Review Date"].map(self._clean_value).astype(bool),
                review_group["Due Date"],
            )
            review_group = review_group.sort_values(
                by=["__review_sort", "__due_sort", "Effective Harvest Workflow", "Review Date", "Due Date", "Title"],
                ascending=[True, True, True, True, True, True],
                na_position="last",
            )
            sections.append(("To be reviewed", self._group_section_by_workflow(review_group)))

        return sections

    def _filter_due_only_tasks(self, task_df: pd.DataFrame) -> pd.DataFrame:
        if task_df.empty:
            return task_df.copy()

        review_due_mask = task_df.get("Review Status", pd.Series("", index=task_df.index)) == "Due"
        harvest_due_mask = task_df.get("Due Status", pd.Series("", index=task_df.index)) == "Due"
        return task_df.loc[review_due_mask | harvest_due_mask].copy()

    def _filter_review_tasks(self, task_df: pd.DataFrame) -> pd.DataFrame:
        if task_df.empty:
            return task_df.copy()

        working_df = task_df.copy()
        self._ensure_columns(working_df, ["Last Harvested", "Schedule Due Status"])
        has_last_harvested = working_df["Last Harvested"].map(self._clean_value).astype(bool)
        review_due_mask = working_df["Schedule Due Status"] == "Due"
        return working_df.loc[has_last_harvested & review_due_mask].copy()

    def _filter_todo_tasks(self, task_df: pd.DataFrame) -> pd.DataFrame:
        if task_df.empty:
            return task_df.copy()

        working_df = task_df.copy()
        self._ensure_columns(working_df, ["Tag Due Status"])
        todo_mask = working_df["Tag Due Status"].isin(["Due", "Scheduled"])
        return working_df.loc[todo_mask].copy()

    def _group_section_by_workflow(self, section_df: pd.DataFrame) -> list[tuple[str, pd.DataFrame]]:
        workflow_groups: list[tuple[str, pd.DataFrame]] = []
        for workflow_name, workflow_group in section_df.groupby("Effective Harvest Workflow", dropna=False):
            workflow_groups.append((workflow_name or "unspecified", workflow_group))

        workflow_groups.sort(key=lambda item: item[0])
        return workflow_groups

    def _group_triage_by_periodicity(
        self,
        section_df: pd.DataFrame,
    ) -> list[tuple[str, pd.DataFrame]]:
        grouped_df = section_df.copy()
        grouped_df["__periodicity_group"] = grouped_df["Accrual Periodicity"].map(
            self._periodicity_group_label
        )
        periodicity_groups = [
            (group_label, group)
            for group_label, group in grouped_df.groupby(
                "__periodicity_group",
                sort=False,
                dropna=False,
            )
        ]
        periodicity_groups.sort(
            key=lambda item: self._periodicity_group_sort_key(item[0])
        )
        return periodicity_groups

    def _section_class_name(self, label: str) -> str:
        section_classes = {
            "Triage": "section-pill--reviews",
            "Review Due": "section-pill--reviews",
            "Review Scheduled": "section-pill--reviews",
            "Reharvest due": "section-pill--due",
            "Reharvest upcoming": "section-pill--scheduled",
            "Irregular reviews": "section-pill--reviews",
            "To be reviewed": "section-pill--reviews",
            "To be harvested": "section-pill--due",
            "To do": "section-pill--due",
        }
        return section_classes.get(label, "section-pill--no-schedule")

    def _render_retrospective_action_cell(self, row: pd.Series | dict[str, Any]) -> str:
        action_type = self._clean_value(row.get("Type", "")) or "Reviewed"
        action_date = self._clean_value(row.get("Action Date", "")) or "Unknown date"
        pill_class = self._retrospective_pill_class(action_type)
        return (
            f'<div class="date-line"><span class="status-pill {pill_class}">{escape(action_type)}</span>'
            f"<span>{escape(action_date)}</span></div>"
        )

    def _render_retrospective_record_cell(
        self,
        row: pd.Series | dict[str, Any],
        public: bool = False,
    ) -> str:
        report_href = self._clean_value(
            row.get("Public Report Href", "") or row.get("Report Href", "")
        )
        if report_href:
            display_name = escape(self._build_display_name(row))
            return (
                f'<div class="task-name"><a href="{escape(report_href, quote=True)}">'
                f"{display_name}</a></div>"
            )
        return self._render_task_cell(row, public=public)

    def _render_retrospective_details_cell(self, row: pd.Series | dict[str, Any]) -> str:
        details = self._clean_value(row.get("Details", "")) or "Not provided"
        if not details or details == "Not provided":
            return ""
        return f'<div class="detail-meta">{escape(details)}</div>'

    def _render_workflow_last_harvested_cell(self, row: pd.Series | dict[str, Any]) -> str:
        last_harvested = self._clean_value(row.get("Last Harvested", "")) or "Not yet harvested"
        return f"<div>{escape(last_harvested)}</div>"

    def _render_endpoint_cell(self, row: pd.Series | dict[str, Any]) -> str:
        endpoint_url = self._clean_value(row.get("Endpoint URL", ""))
        endpoint_description = self._clean_value(row.get("Endpoint Description", ""))
        website_platform = self._clean_value(row.get("Website Platform", ""))
        parts: list[str] = []
        if endpoint_url:
            parts.append(
                f'<a class="endpoint-link" href="{escape(endpoint_url, quote=True)}" target="_blank" rel="noreferrer">{escape(endpoint_url)}</a>'
            )
        else:
            parts.append("<span class=\"detail-meta\">Not provided</span>")

        metadata = self._format_unique_values([endpoint_description, website_platform])
        if metadata:
            parts.append(f'<div class="detail-meta">{escape(metadata)}</div>')
        return "".join(parts)

    def _render_arcgis_report_number_cell(
        self,
        row: pd.Series | dict[str, Any],
        column: str,
    ) -> str:
        return self._render_harvest_report_number_cell(row, column)

    def _render_harvest_report_number_cell(
        self,
        row: pd.Series | dict[str, Any],
        column: str,
    ) -> str:
        value = self._clean_value(row.get(column, ""))
        if not value:
            return '<span class="detail-meta">Not available</span>'
        return escape(value)

    def _render_arcgis_report_status_cell(self, row: pd.Series | dict[str, Any]) -> str:
        return self._render_harvest_report_status_cell(row)

    def _render_harvest_report_status_cell(self, row: pd.Series | dict[str, Any]) -> str:
        run_status = self._clean_value(row.get("Harvest Run", "")) or "unknown"
        run_message = self._clean_value(row.get("Harvest Message", ""))
        pill_class = (
            "run-pill--error"
            if self._is_harvest_report_error(row)
            else "run-pill--success" if run_status.lower() == "success" else "run-pill--unknown"
        )
        run_label = "Not reached" if self._is_harvest_report_error(row) else run_status
        parts = [
            f'<span class="run-pill {pill_class}">{escape(run_label)}</span>',
        ]
        if run_message and self._is_harvest_report_error(row):
            parts.append(f'<div class="detail-meta">{escape(run_message)}</div>')
        return "".join(parts)

    def _is_arcgis_report_error(self, row: pd.Series | dict[str, Any]) -> bool:
        return self._is_harvest_report_error(row)

    def _is_harvest_report_error(self, row: pd.Series | dict[str, Any]) -> bool:
        return self._clean_value(row.get("Harvest Run", "")).lower() == "error"

    def _retrospective_pill_class(self, action_type: str) -> str:
        normalized_action_type = action_type.strip().lower()
        pill_classes = {
            "harvest": "status-pill--harvest",
            "harvested": "status-pill--harvest",
            "review": "status-pill--review",
            "reviewed": "status-pill--review",
            "ingest": "status-pill--ingest",
            "ingested": "status-pill--ingest",
        }
        return pill_classes.get(normalized_action_type, "status-pill--other")

    def _render_task_cell(
        self,
        row: pd.Series | dict[str, Any],
        public: bool = False,
        include_harvest_record: bool = True,
        truncate_title: bool = False,
    ) -> str:
        full_display_name = self._build_display_name(row)
        visible_display_name = (
            self._truncate_text(full_display_name, TRIAGE_TITLE_MAX_LENGTH)
            if truncate_title
            else full_display_name
        )
        display_name = escape(visible_display_name)
        title_attributes = ""
        if visible_display_name != full_display_name:
            escaped_full_display_name = escape(full_display_name, quote=True)
            title_attributes = (
                f' class="task-name task-name--truncated" '
                f'title="{escaped_full_display_name}" '
                f'aria-label="{escaped_full_display_name}"'
            )
        else:
            title_attributes = ' class="task-name"'
        task_id = self._clean_value(row.get("ID", ""))
        identifier = self._clean_value(row.get("Identifier", ""))
        identifier_html = self._render_identifier_links(identifier)
        public_site_html = self._render_public_site_link(row)
        public_site_line = (
            f'<div class="task-meta">Geoportal link: {public_site_html}</div>'
            if public_site_html != "<code>Not provided</code>"
            else ""
        )

        task_parts = [f"<div{title_attributes}>{display_name}</div>"]
        if include_harvest_record:
            harvest_record_html = self._render_record_link(task_id, self._harvest_record_url(task_id))
            task_parts.append(f'<div class="task-meta">Harvest record: {harvest_record_html}</div>')
        task_parts.extend(
            [
                f'<div class="task-meta">Identifier: {identifier_html}</div>',
                public_site_line,
            ]
        )
        return "".join(task_parts)

    def _render_admin_note_cell(self, row: pd.Series | dict[str, Any]) -> str:
        admin_note = self._first_non_empty(
            row.get("Admin Note", ""),
            row.get("Admin Notes", ""),
            row.get("Website Admin Note", ""),
        )
        if not admin_note:
            return '<span class="muted">—</span>'
        return f'<div class="admin-note">{escape(admin_note)}</div>'

    def _render_admin_record_list_task_cell(self, row: pd.Series | dict[str, Any]) -> str:
        display_name = escape(self._build_display_name(row))
        task_id = self._clean_value(row.get("ID", ""))
        identifier = self._clean_value(row.get("Identifier", ""))
        harvest_record_html = self._render_record_link(task_id, self._harvest_record_url(task_id))
        identifier_html = self._render_identifier_links(identifier)
        public_site_html = self._render_public_site_link(row)
        public_site_line = (
            f'<div class="task-meta">Geoportal link: {public_site_html}</div>'
            if public_site_html != "<code>Not provided</code>"
            else ""
        )
        return (
            f'<div class="task-name">{display_name}</div>'
            f'<div class="task-meta">Harvest record: {harvest_record_html}</div>'
            f'<div class="task-meta">Identifier: {identifier_html}</div>'
            f"{public_site_line}"
        )

    def _render_standalone_website_task_cell(self, row: pd.Series | dict[str, Any]) -> str:
        display_name = escape(self._build_display_name(row))
        website_id = self._clean_value(row.get("ID", ""))
        website_url = self._standalone_website_source_url(row)
        source_url_line = (
            f'<div class="task-meta">Website URL: {self._render_record_link(website_url, website_url)}</div>'
            if website_url
            else ""
        )
        return (
            f'<div class="task-name">{display_name}</div>'
            f'<div class="task-meta">Website record: {self._render_record_link(website_id, self._harvest_record_url(website_id))}</div>'
            f'<div class="task-meta">Catalog page: {self._render_record_link(website_id, self._standalone_catalog_url(website_id))}</div>'
            f"{source_url_line}"
        )

    def _render_public_site_link(self, row: pd.Series | dict[str, Any]) -> str:
        task_id = self._clean_value(row.get("ID", ""))
        custom_url = self._clean_value(row.get("Public Link URL", ""))
        custom_label = self._clean_value(row.get("Public Link Label", ""))
        if custom_url or custom_label:
            return self._render_record_link(custom_label or task_id, custom_url or None)
        if task_id in CONSOLIDATED_WORKFLOW_TITLES:
            return "<code>Not provided</code>"

        code = self._first_non_empty(row.get("Code", ""), row.get("Website Code", ""))
        return self._render_record_link(code, self._public_site_url(code))

    def _public_site_url(self, code: str) -> str | None:
        cleaned_code = self._clean_value(code)
        if not cleaned_code:
            return None
        return (
            "https://geo.btaa.org/search?include_filters%5Bb1g_code_s%5D%5B%5D="
            f"{quote(cleaned_code, safe='')}"
        )

    def _standalone_catalog_url(self, record_id: str) -> str | None:
        cleaned_id = self._clean_value(record_id)
        if not cleaned_id:
            return None
        return f"https://geo.btaa.org/catalog/{quote(cleaned_id, safe='')}"

    def _render_timing_cell(self, row: pd.Series | dict[str, Any], due_label: str) -> str:
        section_date = self._clean_value(row.get("__section_date_display", row.get("Due Date", ""))) or "No schedule"
        last_harvested = self._clean_value(row.get("Last Harvested", "")) or "Not yet harvested"
        periodicity = self._clean_value(row.get("Accrual Periodicity", "")) or "Not provided"

        if due_label in {"Triage", "To be reviewed"}:
            schedule_status = self._clean_value(row.get("Schedule Due Status", ""))
            review_status = self._clean_value(row.get("Review Status", ""))
            if schedule_status and schedule_status != "No Schedule":
                pill_label = f"Review {schedule_status}".strip()
            elif review_status and review_status != "No Review":
                pill_label = f"Review {review_status}".strip()
            else:
                pill_label = self._clean_value(row.get("Due Status", "")) or due_label
            pill_class = self._status_pill_class(pill_label)
        elif due_label == "To do":
            tag_status = self._clean_value(row.get("Tag Due Status", ""))
            pill_label = f"Tag {tag_status}".strip() if tag_status else "No tag"
            pill_class = self._status_pill_class(pill_label)
        else:
            pill_label = self._clean_value(row.get("Due Status", "")) or due_label
            pill_class = self._status_pill_class(pill_label)

        tag_values = self._clean_value(row.get("Tags", ""))
        tag_line = (
            f'<div class="timing-meta">Tags: {escape(tag_values)}</div>'
            if due_label in {"Triage", "To do"} and tag_values
            else ""
        )

        return (
            f'<div class="date-line"><span class="status-pill {pill_class}">{escape(pill_label)}</span>'
            f'<span>{escape(section_date)}</span></div>'
            f'<div class="timing-meta">Last harvested: {escape(last_harvested)}</div>'
            f'<div class="timing-meta">Periodicity: {escape(periodicity)}</div>'
            f"{tag_line}"
        )

    def _render_triage_timing_cell(self, row: pd.Series | dict[str, Any]) -> str:
        last_harvested = self._clean_value(row.get("Last Harvested", "")) or "Not yet harvested"
        last_reviewed = self._clean_value(row.get("Last Reviewed", "")) or "Not yet reviewed"
        periodicity = self._clean_value(row.get("Accrual Periodicity", "")) or "Not provided"
        normalized_periodicity = self._normalize_periodicity(periodicity)

        if normalized_periodicity == "irregular":
            review_interval = self._review_interval_years(row)
            review_date = self._clean_value(row.get("Review Date", ""))
            review_status = self._clean_value(row.get("Review Status", ""))
            if review_interval is not None and review_date and review_status == "Due":
                parsed_review_date = pd.to_datetime(review_date, errors="coerce")
                review_label = (
                    "Review due today"
                    if not pd.isna(parsed_review_date) and parsed_review_date.normalize() == self.today
                    else "Review overdue"
                )
                primary_line = (
                    f'<div class="review-flag review-flag--due">'
                    f'{escape(review_label)} · {escape(review_date)}</div>'
                )
            elif review_interval is not None and review_date and review_status == "Scheduled":
                primary_line = (
                    f'<div class="review-flag review-flag--upcoming">'
                    f'Next Review · {escape(review_date)}</div>'
                )
            else:
                primary_line = '<div class="triage-work-date">Review as needed</div>'

            interval_line = ""
            if review_interval is not None:
                year_label = "year" if review_interval == 1 else "years"
                interval_line = (
                    f'<div class="timing-meta">Review interval: every '
                    f'{review_interval} {year_label}</div>'
                )
            return (
                f"{primary_line}"
                f'<div class="timing-meta">Last reviewed: {escape(last_reviewed)}</div>'
                f'<div class="timing-meta">Last harvested: {escape(last_harvested)}</div>'
                f"{interval_line}"
            )

        schedule_date = self._clean_value(row.get("Schedule Due Date", ""))
        schedule_status = self._clean_value(row.get("Schedule Due Status", ""))
        if schedule_date:
            date_class = " triage-work-date--due" if schedule_status == "Due" else ""
            primary_line = (
                f'<div class="triage-work-date{date_class}">'
                f'Next reharvest: {escape(schedule_date)}</div>'
            )
        else:
            primary_line = '<div class="triage-work-date">Set a periodicity</div>'
        return (
            f"{primary_line}"
            f'<div class="timing-meta">Last harvested: {escape(last_harvested)}</div>'
            f'<div class="timing-meta">Reharvest interval: {escape(periodicity)}</div>'
        )

    def _render_dashboard_tag_cheat_sheet(self) -> str:
        return "\n".join(
            [
                '  <aside class="tag-cheat-sheet" aria-labelledby="tag-cheat-sheet-heading">',
                '    <h2 id="tag-cheat-sheet-heading">Dashboard tag cheat sheet</h2>',
                "    <p>Add these in the Harvest record’s Tags field. Separate multiple tags with a pipe, comma, or semicolon.</p>",
                "    <dl>",
                "      <dt><code>queue:pending_harvest</code></dt><dd>Queue a reharvest.</dd>",
                "      <dt><code>queue:pending_updates</code></dt><dd>Queue a Harvest record update.</dd>",
                "      <dt><code>queue:pending_review</code></dt><dd>Queue a review.</dd>",
                "      <dt><code>due:YYYY-MM-DD</code></dt><dd>Set the due date for queued work; <code>harvest_due:YYYY-MM-DD</code> is also accepted. Without a date, queued work is due today.</dd>",
                "      <dt><code>review:Ny</code></dt><dd>Review an irregular record every N years, such as <code>review:2y</code>. Triage highlights upcoming and overdue reviews.</dd>",
                "    </dl>",
                "  </aside>",
            ]
        )

    def _render_triage_overview(
        self,
        sections: list[tuple[str, list[tuple[str, pd.DataFrame]]]],
    ) -> str:
        section_frames = {
            label: pd.concat(
                [group for _, group in workflow_groups],
                ignore_index=True,
            )
            for label, workflow_groups in sections
            if workflow_groups
        }
        due_count = len(section_frames.get("Reharvest due", pd.DataFrame()))
        upcoming_df = section_frames.get("Reharvest upcoming", pd.DataFrame())
        upcoming_dates = pd.to_datetime(
            upcoming_df.get("Schedule Due Date", pd.Series(dtype=str)),
            errors="coerce",
        )
        next_30_cutoff = self.today + pd.Timedelta(days=30)
        next_90_cutoff = self.today + pd.Timedelta(days=90)
        next_30_count = int((upcoming_dates <= next_30_cutoff).sum())
        next_90_count = int(
            ((upcoming_dates > next_30_cutoff) & (upcoming_dates <= next_90_cutoff)).sum()
        )
        current_count = int((upcoming_dates > next_90_cutoff).sum())
        harvest_total = due_count + next_30_count + next_90_count + current_count

        attention_count = len(section_frames.get("Periodicity needs attention", pd.DataFrame()))

        buckets = [
            ("due", "Due now", due_count),
            ("soon", "Next 30 days", next_30_count),
            ("next", "31–90 days", next_90_count),
            ("current", "Current", current_count),
        ]
        bar_parts = []
        legend_parts = []
        for class_name, label, count in buckets:
            if count:
                bar_parts.append(
                    f'<div class="workload-segment workload-segment--{class_name}" '
                    f'style="flex-grow: {count}" aria-hidden="true">{count}</div>'
                )
            legend_parts.append(
                f'<li><span class="workload-key workload-key--{class_name}" '
                f'aria-hidden="true"></span><span><strong>{count}</strong> {escape(label)}</span></li>'
            )
        if not bar_parts:
            bar_parts.append(
                '<div class="workload-segment workload-segment--current" '
                'style="flex-grow: 1" aria-hidden="true">0</div>'
            )

        chart_label = (
            f"{harvest_total} scheduled reharvest records: {due_count} due now, "
            f"{next_30_count} in the next 30 days, {next_90_count} in 31 to 90 days, "
            f"and {current_count} current with no reharvest needed in the next 90 days."
        )
        attention_text = (
            f" {attention_count} additional record{' needs' if attention_count == 1 else 's need'} "
            "a periodicity set."
            if attention_count
            else ""
        )
        return "\n".join(
            [
                '  <section class="triage-overview" aria-labelledby="triage-overview-heading">',
                '    <h2 id="triage-overview-heading">Harvest cycle workload</h2>',
                f'    <p class="triage-overview-intro">{harvest_total} scheduled reharvest record{"s" if harvest_total != 1 else ""}.{attention_text}</p>',
                f'    <div class="workload-bar" role="img" aria-label="{escape(chart_label, quote=True)}">',
                *[f"      {part}" for part in bar_parts],
                "    </div>",
                '    <ul class="workload-legend">',
                *[f"      {part}" for part in legend_parts],
                "    </ul>",
                "  </section>",
            ]
        )

    def _render_triage_table_of_contents(
        self,
        sections: list[tuple[str, list[tuple[str, pd.DataFrame]]]],
    ) -> str:
        harvest_count, review_count = self._triage_group_counts(sections)
        links = [
            f'<a class="triage-toc-group" href="#triage-harvests">Harvests '
            f'<span class="triage-toc-count">({harvest_count})</span></a>'
        ]
        for label, workflow_groups in sections:
            if label == "Irregular reviews":
                continue
            count = sum(len(group) for _, group in workflow_groups)
            section_id = self._triage_section_id(label)
            links.append(
                f'<a href="#{escape(section_id, quote=True)}">{escape(label)} '
                f'<span class="triage-toc-count">({count})</span></a>'
            )
        links.append(
            f'<a class="triage-toc-group" href="#triage-reviews">Reviews '
            f'<span class="triage-toc-count">({review_count})</span></a>'
        )
        return "\n".join(
            [
                '  <nav class="triage-toc" aria-label="Triage sections">',
                "    <strong>Jump to</strong>",
                *[f"    {link}" for link in links],
                "  </nav>",
            ]
        )

    def _triage_group_counts(
        self,
        sections: list[tuple[str, list[tuple[str, pd.DataFrame]]]],
    ) -> tuple[int, int]:
        harvest_count = 0
        review_count = 0
        for label, workflow_groups in sections:
            count = sum(len(group) for _, group in workflow_groups)
            if label == "Irregular reviews":
                review_count += count
            else:
                harvest_count += count
        return harvest_count, review_count

    def _triage_section_id(self, label: str) -> str:
        slug = re.sub(r"[^a-z0-9]+", "-", label.lower()).strip("-")
        return f"triage-{slug}"

    def _render_record_metadata_cell(self, row: pd.Series | dict[str, Any]) -> str:
        if self._clean_value(row.get("Hide Record Metadata", "")).lower() in {
            "1",
            "true",
            "yes",
            "on",
        }:
            return ""
        last_harvested = self._clean_value(row.get("Last Harvested", "")) or "Not yet harvested"
        periodicity = self._clean_value(row.get("Accrual Periodicity", "")) or "Not provided"
        geoportal_count = self._geoportal_count_label(row)
        return (
            f'<div class="timing-meta">Geoportal items: {escape(geoportal_count)}</div>'
            f'<div class="timing-meta">Last harvested: {escape(last_harvested)}</div>'
            f'<div class="timing-meta">Periodicity: {escape(periodicity)}</div>'
        )

    def _render_map_collection_metadata_cell(self, row: pd.Series | dict[str, Any]) -> str:
        if self._clean_value(row.get("Hide Record Metadata", "")).lower() in {
            "1",
            "true",
            "yes",
            "on",
        }:
            return ""
        last_harvested = self._clean_value(row.get("Last Harvested", "")) or "Not yet harvested"
        geoportal_count = self._geoportal_count_label(row)
        return (
            f'<div class="timing-meta">Geoportal items: {escape(geoportal_count)}</div>'
            f'<div class="timing-meta">Last harvested: {escape(last_harvested)}</div>'
        )

    def _record_due_label(self, row: pd.Series | dict[str, Any]) -> str:
        if self._clean_value(row.get("Review Date", "")) and not self._has_pending_harvest_tag(row):
            return "To be reviewed"
        return "To be harvested"

    def _status_pill_class(self, status_label: str) -> str:
        status_classes = {
            "Due": "status-pill--due",
            "Scheduled": "status-pill--scheduled",
            "No Schedule": "status-pill--no-schedule",
            "Review Due": "status-pill--reviews",
            "Review Scheduled": "status-pill--scheduled",
            "Review No Review": "status-pill--no-schedule",
            "Tag Due": "status-pill--due",
            "Tag Scheduled": "status-pill--scheduled",
        }
        return status_classes.get(status_label, "status-pill--no-schedule")

    def _harvest_record_url(self, record_id: str) -> str | None:
        cleaned_id = self._clean_value(record_id)
        if not cleaned_id:
            return None
        if cleaned_id in HARVEST_RECORD_LINKS:
            return HARVEST_RECORD_LINKS[cleaned_id]
        return self._admin_document_url(cleaned_id)

    def _render_identifier_links(self, identifier_value: str) -> str:
        identifiers = self._extract_identifier_values(identifier_value)
        if not identifiers:
            return "<code>None</code>"

        links = [
            self._render_record_link(identifier, self._geoportal_resource_url(identifier))
            for identifier in identifiers
        ]
        return ", ".join(links)

    def _admin_document_url(self, record_id: str) -> str:
        return f"{ADMIN_BASE_URL}/documents/{quote(self._clean_value(record_id), safe='')}/edit"

    def _geoportal_resource_url(self, record_id: str) -> str:
        return f"https://geo.btaa.org/resources/{quote(self._clean_value(record_id), safe='')}"

    def _render_record_link(self, label: str, url: str | None) -> str:
        cleaned_label = self._clean_value(label)
        if not cleaned_label:
            return "<code>Not provided</code>"
        escaped_label = escape(cleaned_label)
        if not url:
            return f"<code>{escaped_label}</code>"
        restricted_glyph = self._restricted_login_glyph(url)
        return (
            f'<a href="{escape(url, quote=True)}" target="_blank" rel="noreferrer">'
            f"<code>{escaped_label}</code></a>{restricted_glyph}"
        )

    def _render_harvest_record_action_link(
        self,
        row: pd.Series | dict[str, Any],
        label: str = "Harvest record",
    ) -> str:
        task_id = self._clean_value(row.get("ID", ""))
        record_url = self._harvest_record_url(task_id)
        if not task_id or not record_url:
            return "<span class=\"muted\">No harvest record</span>"
        restricted_glyph = self._restricted_login_glyph(record_url)
        return (
            f'<a class="action-link" href="{escape(record_url, quote=True)}" '
            f'target="_blank" rel="noreferrer">{escape(label)}</a>{restricted_glyph}'
        )

    def _restricted_login_glyph(self, url: str | None) -> str:
        if not url or "/admin" not in url:
            return ""
        return (
            '<span class="restricted-login-glyph" '
            'title="Restricted login required" '
            'aria-label="restricted login required">'
            f"{ADMIN_RESTRICTED_GLYPH}</span>"
        )

    def _calculate_due_date(self, last_harvested: str, periodicity: str) -> pd.Timestamp | None:
        periodicity_offset = self._periodicity_to_offset(periodicity)
        if periodicity_offset is None:
            return None

        last_harvested_date = pd.to_datetime(last_harvested, errors="coerce")
        if pd.isna(last_harvested_date):
            return self.today

        return (last_harvested_date + periodicity_offset).normalize()

    def _periodicity_to_offset(self, value: str) -> pd.DateOffset | pd.Timedelta | None:
        normalized = self._normalize_periodicity(value)
        if normalized in UNSCHEDULED_PERIODICITIES:
            return None

        every_match = re.fullmatch(
            r"every\s+(\d+)\s+(day|week|month|year)s?",
            normalized,
        )
        if every_match:
            interval = int(every_match.group(1))
            unit = every_match.group(2)
            return self._offset_from_unit(interval, unit)

        periodicity_map: list[tuple[tuple[str, ...], pd.DateOffset | pd.Timedelta | None]] = [
            (("continual", "continuous", "daily"), pd.Timedelta(days=1)),
            (("weekly",), pd.Timedelta(weeks=1)),
            (("biweekly", "fortnightly"), pd.Timedelta(days=14)),
            (("semimonthly", "semi monthly"), pd.Timedelta(days=15)),
            (("monthly",), pd.DateOffset(months=1)),
            (("bimonthly",), pd.DateOffset(months=2)),
            (("quarterly",), pd.DateOffset(months=3)),
            (("semiannual", "semi annual", "biannual", "twice a year"), pd.DateOffset(months=6)),
            (("annual", "annually", "yearly"), pd.DateOffset(years=1)),
        ]

        for aliases, offset in periodicity_map:
            if normalized in aliases:
                return offset

        return None

    def _offset_from_unit(self, interval: int, unit: str) -> pd.DateOffset | pd.Timedelta:
        if unit == "day":
            return pd.Timedelta(days=interval)
        if unit == "week":
            return pd.Timedelta(weeks=interval)
        if unit == "month":
            return pd.DateOffset(months=interval)
        return pd.DateOffset(years=interval)

    def _determine_due_status(
        self,
        due_date: pd.Timestamp | None,
        periodicity: str,
        row: pd.Series | dict[str, Any] | None = None,
    ) -> str:
        if due_date is None:
            return "No Schedule"
        if due_date <= self.today:
            return "Due"
        return "Scheduled"

    def _determine_schedule_due_status(
        self,
        due_date: pd.Timestamp | None,
        periodicity: str,
    ) -> str:
        if due_date is None:
            return "No Schedule"
        if due_date <= self.today:
            return "Due"
        return "Scheduled"

    def _determine_tag_due_status(self, due_date: pd.Timestamp | None) -> str:
        if due_date is None:
            return ""
        if due_date <= self.today:
            return "Due"
        return "Scheduled"

    def _calculate_review_date(
        self,
        last_harvested: str,
        periodicity: str,
        row: pd.Series | dict[str, Any] | None = None,
    ) -> pd.Timestamp | None:
        if self._has_pending_review_tag(row):
            return self._tag_due_date(row) or self.today

        if self._normalize_periodicity(periodicity) != "irregular":
            return None

        review_interval_years = self._review_interval_years(row)
        if review_interval_years is None:
            return None

        review_base_date = self._last_reviewed_date(row)
        if review_base_date is None:
            last_harvested_date = pd.to_datetime(last_harvested, errors="coerce")
            if not pd.isna(last_harvested_date):
                review_base_date = last_harvested_date.normalize()

        if review_base_date is None:
            return None

        return review_base_date + pd.DateOffset(years=review_interval_years)

    def _last_reviewed_date(
        self,
        row: pd.Series | dict[str, Any] | None,
    ) -> pd.Timestamp | None:
        if row is None:
            return None

        review_dates = []
        for entry in self._extract_provenance_entries(row.get("Provenance", "")):
            action_type = self._extract_provenance_action_type(entry).lower()
            if action_type != "review":
                continue
            entry_date = self._extract_dated_entry_date(entry)
            if entry_date is not None:
                review_dates.append(entry_date)

        return max(review_dates) if review_dates else None

    def _determine_review_status(
        self,
        review_date: pd.Timestamp | None,
        row: pd.Series | dict[str, Any] | None = None,
    ) -> str:
        if review_date is None:
            return "No Review"
        if review_date <= self.today:
            return "Due"
        return "Scheduled"

    def _has_pending_updates_tag(self, row: pd.Series | dict[str, Any] | None) -> bool:
        if row is None:
            return False

        return "queue:pending_updates" in self._extract_tag_values(row)

    def _has_pending_harvest_tag(self, row: pd.Series | dict[str, Any] | None) -> bool:
        if row is None:
            return False

        return "queue:pending_harvest" in self._extract_tag_values(row)

    def _has_pending_review_tag(self, row: pd.Series | dict[str, Any] | None) -> bool:
        if row is None:
            return False

        return "queue:pending_review" in self._extract_tag_values(row)

    def _has_pending_queue_tag(self, row: pd.Series | dict[str, Any] | None) -> bool:
        return (
            self._has_pending_harvest_tag(row)
            or self._has_pending_updates_tag(row)
            or self._has_pending_review_tag(row)
        )

    def _tag_due_date(self, row: pd.Series | dict[str, Any] | None) -> pd.Timestamp | None:
        if row is None:
            return None

        if not self._has_pending_queue_tag(row):
            return None
        return self._queue_due_date(row) or self.today

    def _queue_due_date(self, row: pd.Series | dict[str, Any] | None) -> pd.Timestamp | None:
        if row is None or not self._has_pending_queue_tag(row):
            return None

        for tag in self._extract_tag_values(row):
            match = re.fullmatch(r"(?:harvest_due|due):(\d{4}-\d{2}-\d{2})", tag)
            if not match:
                continue
            due_date = pd.to_datetime(match.group(1), errors="coerce")
            if not pd.isna(due_date):
                return due_date.normalize()

        return self.today

    def _review_interval_years(self, row: pd.Series | dict[str, Any] | None) -> int | None:
        if row is None:
            return None

        review_intervals = []
        for tag in self._extract_tag_values(row):
            match = re.fullmatch(r"review:(\d+)y", tag)
            if match:
                review_intervals.append(int(match.group(1)))

        if not review_intervals:
            return None
        return min(review_intervals)

    def _extract_tag_values(self, row: pd.Series | dict[str, Any] | None) -> set[str]:
        if row is None:
            return set()

        raw_values = [
            self._clean_value(row.get("Tag", "")),
            self._clean_value(row.get("Tags", "")),
        ]
        tags: set[str] = set()
        for raw_value in raw_values:
            if not raw_value:
                continue
            for tag in re.split(r"[|;,]", raw_value):
                cleaned_tag = self._clean_value(tag).lower()
                if cleaned_tag:
                    tags.add(cleaned_tag)
        return tags

    def _extract_identifier_values(self, value: str) -> list[str]:
        candidates = re.split(r"[|;,]", self._clean_value(value))
        return [normalized for candidate in candidates if (normalized := self._normalize_key(candidate))]

    def _build_display_name(self, row: pd.Series | dict[str, Any]) -> str:
        candidates = [
            "Title",
            "Name",
            "Collection Name",
            "Site Name",
            "Website Name",
            "ID",
            "Identifier",
        ]
        for candidate in candidates:
            value = self._clean_value(row.get(candidate, ""))
            if value:
                return re.sub(
                    r"^\s*Harvest record for\s+", "", value, flags=re.IGNORECASE
                ) or value
        return "Unnamed task"

    def _truncate_text(self, value: str, max_length: int) -> str:
        cleaned_value = self._clean_value(value)
        if len(cleaned_value) <= max_length:
            return cleaned_value

        candidate = cleaned_value[: max_length - 1].rstrip()
        word_boundary = candidate.rfind(" ")
        if word_boundary >= max_length // 2:
            candidate = candidate[:word_boundary].rstrip()
        return f"{candidate}…"

    def _build_website_name(self, row: pd.Series | dict[str, Any]) -> str:
        candidates = [
            "Website Title",
            "Website Name",
            "Website Site Name",
            "Website ID",
        ]
        for candidate in candidates:
            value = self._clean_value(row.get(candidate, ""))
            if value:
                return value
        return "None"

    def _select_due_date(self, group: pd.DataFrame) -> str:
        due_dates = sorted(
            {
                due_date
                for due_date in group["Due Date"].tolist()
                if self._clean_value(due_date)
            }
        )
        return due_dates[0] if due_dates else ""

    def _select_due_status(self, group: pd.DataFrame) -> str:
        priorities = {
            "Due": 0,
            "Scheduled": 1,
            "No Schedule": 2,
        }
        statuses = [
            self._clean_value(status)
            for status in group["Due Status"].tolist()
            if self._clean_value(status)
        ]
        if not statuses:
            return "No Schedule"
        return sorted(statuses, key=lambda status: priorities.get(status, 99))[0]

    def _format_date_range(self, values: list[Any]) -> str:
        cleaned = sorted({self._clean_value(value) for value in values if self._clean_value(value)})
        if not cleaned:
            return ""
        if len(cleaned) == 1:
            return cleaned[0]
        return f"{cleaned[0]} to {cleaned[-1]}"

    def _format_unique_values(self, values: list[Any]) -> str:
        cleaned = sorted({self._clean_value(value) for value in values if self._clean_value(value)})
        if not cleaned:
            return ""
        if len(cleaned) == 1:
            return cleaned[0]
        return ", ".join(cleaned)

    def _format_website_count_label(self, count: int) -> str:
        suffix = "website" if count == 1 else "websites"
        return f"{count} {suffix}"

    def _periodicity_group_label(self, value: str) -> str:
        cleaned_value = self._clean_value(value)
        if not cleaned_value:
            return "Not provided"
        normalized = self._normalize_periodicity(cleaned_value)
        label_map = {
            "ad hoc": "Ad hoc",
            "as needed": "As needed",
            "irregular": "Irregular",
            "not planned": "Not planned",
        }
        if normalized in label_map:
            return label_map[normalized]
        return " ".join(word.capitalize() for word in cleaned_value.split())

    def _periodicity_group_sort_key(self, value: str) -> tuple[int, str]:
        normalized = self._normalize_periodicity(value)
        order = {
            "continual": 0,
            "continuous": 0,
            "daily": 0,
            "weekly": 1,
            "biweekly": 2,
            "fortnightly": 2,
            "semimonthly": 3,
            "semi monthly": 3,
            "monthly": 4,
            "bimonthly": 5,
            "quarterly": 6,
            "semiannual": 7,
            "semi annual": 7,
            "biannual": 7,
            "twice a year": 7,
            "annual": 8,
            "annually": 8,
            "yearly": 8,
            "irregular": 9,
            "ad hoc": 10,
            "as needed": 10,
            "not planned": 11,
            "none": 11,
            "one time": 11,
            "once": 11,
            "unknown": 11,
            "": 11,
        }
        return (order.get(normalized, 12), self._periodicity_group_label(value).lower())

    def _extract_provenance_entries(self, value: str) -> list[str]:
        cleaned_value = self._clean_value(value)
        if not cleaned_value:
            return []
        entries = re.split(r"\|(?=\d{4}-\d{2}-\d{2}\b)", cleaned_value)
        return [cleaned_entry for entry in entries if (cleaned_entry := self._clean_value(entry))]

    def _extract_dated_entry_date(self, value: str) -> pd.Timestamp | None:
        cleaned_value = self._clean_value(value)
        if not cleaned_value:
            return None
        match = re.match(r"^(\d{4}-\d{2}-\d{2})\b", cleaned_value)
        if not match:
            return None
        parsed_date = pd.to_datetime(match.group(1), errors="coerce")
        if pd.isna(parsed_date):
            return None
        return parsed_date.normalize()

    def _strip_dated_entry_prefix(self, value: str) -> str:
        cleaned_value = self._clean_value(value)
        stripped_value = re.sub(r"^\d{4}-\d{2}-\d{2}\s*", "", cleaned_value)
        stripped_value = re.sub(r"^[|/\-]+\s*", "", stripped_value)
        return stripped_value or cleaned_value

    def _extract_provenance_action_type(self, value: str) -> str:
        content = self._strip_dated_entry_prefix(value)
        if not content:
            return ""
        parts = [self._clean_value(part) for part in content.split("/")]
        for part in parts:
            if part:
                return part
        return ""

    def _extract_provenance_details(self, value: str) -> str:
        content = self._strip_dated_entry_prefix(value)
        if not content:
            return ""
        parts = [self._clean_value(part) for part in content.split("/")]
        non_empty_parts = [part for part in parts if part]
        if len(non_empty_parts) <= 1:
            return ""
        return " / ".join(non_empty_parts[1:])

    def _select_month_provenance_note(
        self, provenance_entries: list[str], target_date: pd.Timestamp | None
    ) -> str:
        if target_date is None:
            return "Not provided"

        target_period = target_date.to_period("M")
        matched_notes: list[str] = []
        for provenance_entry in provenance_entries:
            provenance_date = self._extract_dated_entry_date(provenance_entry)
            if provenance_date is None or provenance_date.to_period("M") != target_period:
                continue
            note = self._extract_provenance_details(provenance_entry)
            if note:
                matched_notes.append(note)

        if not matched_notes:
            return ""

        unique_notes = list(dict.fromkeys(matched_notes))
        return " | ".join(unique_notes)

    def _select_month_provenance_action_type(
        self, provenance_entries: list[str], target_date: pd.Timestamp | None
    ) -> str:
        if target_date is None:
            return ""

        target_period = target_date.to_period("M")
        for provenance_entry in provenance_entries:
            provenance_date = self._extract_dated_entry_date(provenance_entry)
            if provenance_date is None or provenance_date.to_period("M") != target_period:
                continue
            action_type = self._extract_provenance_action_type(provenance_entry)
            if action_type:
                return action_type
        return ""

    def _has_provenance_entry_for_month(
        self, provenance_entries: list[str], target_date: pd.Timestamp | None
    ) -> bool:
        if target_date is None:
            return False

        target_period = target_date.to_period("M")
        for provenance_entry in provenance_entries:
            provenance_date = self._extract_dated_entry_date(provenance_entry)
            if provenance_date is not None and provenance_date.to_period("M") == target_period:
                return True
        return False

    def _render_issue_links(
        self,
        row: pd.Series | dict[str, Any],
        public: bool = False,
        template_choices: bool = False,
    ) -> str:
        if not self.issue_repositories:
            return "<span class=\"muted\">No issue target configured</span>"

        links = []
        for issue_repository in self.issue_repositories:
            existing_issue = self._find_existing_issue(row, issue_repository)
            if template_choices and not existing_issue:
                for issue_template in TODO_ISSUE_TEMPLATES:
                    existing_issue = self._find_existing_issue_for_task_key(
                        self._issue_task_key(
                            row,
                            self._clean_value(issue_template["issue_type"]),
                        ),
                        issue_repository,
                    )
                    if existing_issue:
                        break
            if existing_issue:
                issue_state = self._clean_value(existing_issue.get("state", "")).lower()
                issue_label = "Closed issue" if issue_state == "closed" else "Open issue"
                issue_number = self._clean_value(existing_issue.get("number", ""))
                label = f"{issue_label} #{issue_number}" if issue_number else issue_label
                links.append(
                    f'<a class="action-link" href="{escape(existing_issue["html_url"], quote=True)}" target="_blank" rel="noreferrer">{escape(label)}</a>'
                )
                continue

            if template_choices:
                for issue_template in TODO_ISSUE_TEMPLATES:
                    issue_type = self._clean_value(issue_template["issue_type"])
                    configured_template = (
                        self._clean_value(issue_repository.get("review_due_template"))
                        if issue_type == "review"
                        else self._clean_value(issue_repository.get("template"))
                    )
                    issue_url = self._build_issue_url(
                        row,
                        issue_repository,
                        template=configured_template
                        or self._clean_value(issue_template["template"]),
                        issue_type=issue_type,
                    )
                    links.append(
                        f'<a class="action-link" href="{escape(issue_url, quote=True)}" target="_blank" rel="noreferrer">Create {escape(str(issue_template["label"]))} issue</a>'
                    )
            else:
                issue_url = self._build_issue_url(row, issue_repository)
                links.append(
                    f'<a class="action-link" href="{escape(issue_url, quote=True)}" target="_blank" rel="noreferrer">Create issue</a>'
                )
        return "".join(links)

    def _render_standalone_issue_links(
        self, row: pd.Series | dict[str, Any], public: bool = False
    ) -> str:
        if not self.issue_repositories:
            return ""

        links = []
        task_key = self._standalone_issue_task_key(row)
        for issue_repository in self.issue_repositories:
            existing_issue = self._find_existing_issue_for_task_key(task_key, issue_repository)
            if existing_issue:
                issue_state = self._clean_value(existing_issue.get("state", "")).lower()
                issue_label = "Closed issue" if issue_state == "closed" else "Open issue"
                issue_number = self._clean_value(existing_issue.get("number", ""))
                label = f"{issue_label} #{issue_number}" if issue_number else issue_label
                links.append(
                    f'<a class="action-link" href="{escape(existing_issue["html_url"], quote=True)}" target="_blank" rel="noreferrer">{escape(label)}</a>'
                )
                continue

            issue_url = self._build_standalone_issue_url(row, issue_repository)
            links.append(
                f'<a class="action-link" href="{escape(issue_url, quote=True)}" target="_blank" rel="noreferrer">Create issue</a>'
            )
        return "".join(links)

    def _render_new_standalone_website_issue_link(self, public: bool = False) -> str:
        if not self.issue_repositories:
            return ""

        links = []
        for issue_repository in self.issue_repositories:
            issue_url = self._build_new_standalone_website_issue_url(issue_repository)
            links.append(
                f'<a class="action-link" href="{escape(issue_url, quote=True)}" target="_blank" rel="noreferrer">Create issue on GitHub for new website</a>'
            )
        return "".join(links)

    def _build_issue_url(
        self,
        row: pd.Series | dict[str, Any],
        issue_repository: dict[str, Any],
        template: str = "",
        issue_type: str = "",
    ) -> str:
        labels = [
            self._clean_value(label)
            for label in issue_repository.get("labels", [])
            if self._clean_value(label)
        ]
        issue_label = self._issue_label(row, issue_type)
        if issue_label and issue_label not in labels:
            labels.append(issue_label)

        projects = [
            self._clean_value(project)
            for project in issue_repository.get("projects", [])
            if self._clean_value(project)
        ]
        return self._build_prefilled_issue_url(
            issue_repository,
            title=self._build_issue_title(row, issue_type),
            body=self._build_issue_body(row, issue_type),
            template=(
                self._clean_value(template)
                or self._clean_value(issue_repository.get("template"))
                or "harvest-task.md"
            ),
            labels=labels,
            projects=projects,
        )

    def _build_standalone_issue_url(
        self, row: pd.Series | dict[str, Any], issue_repository: dict[str, Any]
    ) -> str:
        return self._build_prefilled_issue_url(
            issue_repository,
            title=self._build_standalone_issue_title(row),
            body=self._build_standalone_issue_body(row),
            template=(
                self._clean_value(issue_repository.get("standalone_website_template"))
                or DEFAULT_STANDALONE_ISSUE_TEMPLATE
            ),
            labels=[
                self._clean_value(label)
                for label in issue_repository.get("labels", [])
                if self._clean_value(label)
            ],
            projects=[
                self._clean_value(project)
                for project in issue_repository.get("projects", [])
                if self._clean_value(project)
            ],
        )

    def _build_new_standalone_website_issue_url(self, issue_repository: dict[str, Any]) -> str:
        return self._build_prefilled_issue_url(
            issue_repository,
            title=self._build_new_standalone_website_issue_title(),
            body=self._build_new_standalone_website_issue_body(),
            template=(
                self._clean_value(issue_repository.get("standalone_website_template"))
                or DEFAULT_STANDALONE_ISSUE_TEMPLATE
            ),
            labels=[
                self._clean_value(label)
                for label in issue_repository.get("labels", [])
                if self._clean_value(label)
            ],
            projects=[
                self._clean_value(project)
                for project in issue_repository.get("projects", [])
                if self._clean_value(project)
            ],
        )

    def _build_prefilled_issue_url(
        self,
        issue_repository: dict[str, Any],
        *,
        title: str,
        body: str,
        template: str = "",
        labels: list[str] | None = None,
        projects: list[str] | None = None,
    ) -> str:
        issues_new_url = self._clean_value(issue_repository.get("issues_new_url"))
        if not issues_new_url:
            return "#"

        query_params = {
            "title": title,
            "body": body,
        }

        cleaned_template = self._clean_value(template)
        if cleaned_template:
            query_params["template"] = cleaned_template

        cleaned_labels = list(
            dict.fromkeys(self._clean_value(label) for label in (labels or []) if self._clean_value(label))
        )
        if cleaned_labels:
            query_params["labels"] = ",".join(cleaned_labels)

        cleaned_projects = list(
            dict.fromkeys(
                self._clean_value(project)
                for project in (projects or [])
                if self._clean_value(project)
            )
        )
        if cleaned_projects:
            query_params["projects"] = ",".join(cleaned_projects)

        return f"{issues_new_url}?{urlencode(query_params)}"

    def _build_issue_title(
        self, row: pd.Series | dict[str, Any], issue_type: str = ""
    ) -> str:
        return f"[{self._issue_prefix(row, issue_type)}] {self._issue_display_name(row)}"

    def _build_issue_body(
        self, row: pd.Series | dict[str, Any], issue_type: str = ""
    ) -> str:
        issue_title = self._build_issue_title(row, issue_type)
        due_date = self._issue_due_date(row, issue_type)
        harvest_record_id = self._clean_value(row.get("ID", ""))
        harvest_record_line = self._markdown_link_line(
            "Harvest record",
            harvest_record_id or "Not provided",
            self._harvest_record_url(harvest_record_id),
        )
        identifier_line = self._build_identifier_markdown_line(row)
        lines = [
            f"# {issue_title}",
            "",
            harvest_record_line,
            identifier_line,
            f"- Due date: {due_date}",
            f"- Last harvested: {self._clean_value(row.get('Last Harvested', '')) or 'Not yet harvested'}",
            "",
            self._issue_task_marker(row, issue_type),
            "",
            "## Notes",
            "",
        ]
        return "\n".join(lines)

    def _issue_prefix(self, row: pd.Series | dict[str, Any], issue_type: str = "") -> str:
        return "Review due" if self._issue_label(row, issue_type) == "review" else "Harvest Due"

    def _issue_display_name(self, row: pd.Series | dict[str, Any]) -> str:
        display_name = self._build_display_name(row)
        return re.sub(r"^\s*Harvest record for\s+", "", display_name, flags=re.IGNORECASE) or display_name

    def _issue_label(self, row: pd.Series | dict[str, Any], issue_type: str = "") -> str:
        normalized_issue_type = self._clean_value(issue_type).lower()
        if normalized_issue_type in {"harvest", "review"}:
            return normalized_issue_type
        return "review" if self._is_review_issue(row) else "harvest"

    def _issue_task_key(self, row: pd.Series | dict[str, Any], issue_type: str = "") -> str:
        task_id = self._clean_value(row.get("ID", "")) or self._issue_display_name(row)
        return f"{self._issue_label(row, issue_type)}:{task_id}:{self._issue_due_date(row, issue_type)}"

    def _issue_task_marker(self, row: pd.Series | dict[str, Any], issue_type: str = "") -> str:
        return self._issue_task_marker_for_key(self._issue_task_key(row, issue_type))

    def _issue_task_marker_for_key(self, task_key: str) -> str:
        cleaned_task_key = self._clean_value(task_key)
        if not cleaned_task_key:
            return ""
        return f"<!-- {ISSUE_TASK_MARKER_PREFIX}: {cleaned_task_key} -->"

    def _standalone_issue_task_key(self, row: pd.Series | dict[str, Any]) -> str:
        website_id = self._clean_value(row.get("ID", "")) or self._build_display_name(row)
        return f"standalone:{website_id}"

    def _new_standalone_website_issue_task_key(self) -> str:
        return "standalone:add-new-website"

    def _build_standalone_issue_title(self, row: pd.Series | dict[str, Any]) -> str:
        return f"[Standalone Website] {self._build_display_name(row)}"

    def _build_new_standalone_website_issue_title(self) -> str:
        return "[Standalone Website] Add new website"

    def _build_standalone_issue_body(self, row: pd.Series | dict[str, Any]) -> str:
        issue_title = self._build_standalone_issue_title(row)
        website_id = self._clean_value(row.get("ID", ""))
        website_url = self._standalone_website_source_url(row)
        website_platform = self._clean_value(row.get("Website Platform", ""))
        institution_group = self._clean_value(row.get("__institution_group", "")) or (
            self._institution_label_for_standalone_website(row)
        )
        date_accessioned = self._clean_value(row.get("Date Accessioned", ""))
        updated_at = self._clean_value(row.get("Updated At", ""))
        admin_note = self._clean_value(row.get("Admin Note", ""))
        lines = [
            f"# {issue_title}",
            "",
            self._markdown_link_line(
                "Standalone website record",
                website_id or "Not provided",
                self._harvest_record_url(website_id),
            ),
            self._markdown_link_line(
                "Catalog page",
                website_id or "Not provided",
                self._standalone_catalog_url(website_id),
            ),
            self._markdown_link_line(
                "Website URL",
                website_url or "Not provided",
                website_url or None,
            ),
            f"- Website platform: {website_platform or 'Not provided'}",
            f"- Institution group: {institution_group or OTHER_INSTITUTION_LABEL}",
            f"- Date accessioned: {date_accessioned or 'Not provided'}",
            f"- Updated at: {updated_at or 'Not provided'}",
            f"- Standalone Websites CSV: {self._standalone_websites_input_label()}",
        ]
        if admin_note:
            lines.append(f"- Admin note: {admin_note}")
        lines.extend(
            [
                "",
                self._issue_task_marker_for_key(self._standalone_issue_task_key(row)),
                "",
                "## Summary",
                "",
                "Describe the standalone website follow-up needed.",
                "",
                "## Notes",
                "",
            ]
        )
        return "\n".join(lines)

    def _build_new_standalone_website_issue_body(self) -> str:
        issue_title = self._build_new_standalone_website_issue_title()
        lines = [
            f"# {issue_title}",
            "",
            self._markdown_link_line(
                "Standalone websites harvest record",
                "harvest_standalone_websites",
                self._harvest_record_url("harvest_standalone_websites"),
            ),
            f"- Standalone Websites CSV: {self._standalone_websites_input_label()}",
            "",
            self._issue_task_marker_for_key(self._new_standalone_website_issue_task_key()),
            "",
            "## Website Details",
            "",
            "- Title:",
            "- ID:",
            "- URL:",
            "- Creator/Publisher:",
            "- Website platform:",
            "- Justification for addition:",
            "",
            "## Notes",
            "",
        ]
        return "\n".join(lines)

    def _standalone_websites_input_label(self) -> str:
        return str(self.websites_path)

    def _standalone_website_source_url(self, row: pd.Series | dict[str, Any]) -> str:
        return self._first_non_empty(
            row.get("Identifier", ""),
            row.get("Endpoint URL", ""),
            row.get("Source", ""),
        )

    def _is_review_issue(self, row: pd.Series | dict[str, Any]) -> bool:
        return self._clean_value(row.get("Review Date", "")) != ""

    def _issue_due_date(self, row: pd.Series | dict[str, Any], issue_type: str = "") -> str:
        if self._issue_label(row, issue_type) == "review":
            return self._first_non_empty(
                row.get("Review Date", ""),
                row.get("Tag Due Date", ""),
                row.get("Due Date", ""),
            ) or "No review date"
        return self._clean_value(row.get("Due Date", "")) or "No schedule"

    def _markdown_link_line(self, label: str, text: str, url: str | None) -> str:
        cleaned_text = self._clean_value(text) or "Not provided"
        if url:
            return f"- {label}: [{cleaned_text}]({url})"
        return f"- {label}: {cleaned_text}"

    def _build_identifier_markdown_line(self, row: pd.Series | dict[str, Any]) -> str:
        identifiers = self._extract_identifier_values(self._clean_value(row.get("Identifier", "")))
        if not identifiers:
            return "- Identifier: None"

        links = [f"[{identifier}]({self._geoportal_resource_url(identifier)})" for identifier in identifiers]
        return f"- Identifier: {', '.join(links)}"

    def _find_existing_issue(
        self,
        row: pd.Series | dict[str, Any],
        issue_repository: dict[str, Any],
    ) -> dict[str, str] | None:
        return self._find_existing_issue_for_task_key(self._issue_task_key(row), issue_repository)

    def _find_existing_issue_for_task_key(
        self,
        task_key: str,
        issue_repository: dict[str, Any],
    ) -> dict[str, str] | None:
        cleaned_task_key = self._clean_value(task_key)
        if not cleaned_task_key:
            return None
        return self._existing_issue_index(issue_repository).get(cleaned_task_key)

    def _existing_issue_index(self, issue_repository: dict[str, Any]) -> dict[str, dict[str, str]]:
        if not self._lookup_existing_issues_enabled(issue_repository):
            return {}
        repository_slug = self._issue_repository_slug(issue_repository)
        if not repository_slug:
            return {}
        if repository_slug not in self._issue_index_cache:
            self._issue_index_cache[repository_slug] = self._fetch_existing_issue_index(
                issue_repository,
                repository_slug,
            )
        return self._issue_index_cache[repository_slug]

    def _fetch_existing_issue_index(
        self,
        issue_repository: dict[str, Any],
        repository_slug: str,
    ) -> dict[str, dict[str, str]]:
        owner, repo = repository_slug.split("/", 1)
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "harvest-task-dashboard",
        }
        token = self._issue_repository_token(issue_repository)
        if token:
            headers["Authorization"] = f"Bearer {token}"

        issue_index: dict[str, dict[str, str]] = {}
        page = 1

        try:
            while True:
                params = {
                    "state": "all",
                    "per_page": "100",
                    "page": str(page),
                }

                response = requests.get(
                    f"https://api.github.com/repos/{owner}/{repo}/issues",
                    params=params,
                    headers=headers,
                    timeout=10,
                )
                response.raise_for_status()
                issues = response.json()
                if not isinstance(issues, list):
                    return issue_index

                for issue in issues:
                    if "pull_request" in issue:
                        continue
                    body = self._clean_value(issue.get("body", ""))
                    task_key = self._extract_issue_task_key(body)
                    if not task_key or task_key in issue_index:
                        continue

                    html_url = self._clean_value(issue.get("html_url", ""))
                    if not html_url:
                        continue

                    issue_index[task_key] = {
                        "html_url": html_url,
                        "number": self._clean_value(issue.get("number", "")),
                        "state": self._clean_value(issue.get("state", "")),
                    }

                if len(issues) < 100:
                    break
                page += 1
        except requests.RequestException:
            return {}

        return issue_index

    def _lookup_existing_issues_enabled(self, issue_repository: dict[str, Any]) -> bool:
        raw_value = self._clean_value(issue_repository.get("lookup_existing_issues", ""))
        return raw_value.lower() in {"1", "true", "yes", "on"}

    def _issue_repository_slug(self, issue_repository: dict[str, Any]) -> str:
        configured_repository = self._clean_value(issue_repository.get("repository", ""))
        if configured_repository:
            return configured_repository.strip("/")

        issues_new_url = self._clean_value(issue_repository.get("issues_new_url", ""))
        match = re.search(r"github\.com/([^/]+/[^/]+)/issues/new/?$", issues_new_url)
        if not match:
            return ""
        return match.group(1)

    def _issue_repository_token(self, issue_repository: dict[str, Any]) -> str:
        configured_env = self._clean_value(issue_repository.get("token_env", ""))
        candidate_envs = [configured_env] if configured_env else ["GITHUB_TOKEN", "GEOBTAA_PROJECTS_TOKEN"]
        for env_name in candidate_envs:
            token = os.environ.get(env_name, "").strip()
            if token:
                return token
        return ""

    def _extract_issue_task_key(self, issue_body: str) -> str:
        match = re.search(
            rf"<!--\s*{ISSUE_TASK_MARKER_PREFIX}:\s*(.*?)\s*-->",
            self._clean_value(issue_body),
            flags=re.IGNORECASE,
        )
        if not match:
            return ""
        return self._clean_value(match.group(1))

    def _normalize_periodicity(self, value: str) -> str:
        normalized = re.sub(r"[^a-z0-9]+", " ", self._clean_value(value).lower()).strip()
        return normalized

    def _normalize_key(self, value: str) -> str:
        return self._clean_value(value).strip().lower()

    def _dated_output_path(self, configured_path: Path, report_date: str = "") -> Path:
        dated_value = pd.to_datetime(self._clean_value(report_date), errors="coerce")
        date_prefix = (
            dated_value.strftime("%Y-%m-%d")
            if not pd.isna(dated_value)
            else self.today.strftime("%Y-%m-%d")
        )
        filename = f"{date_prefix}_{configured_path.name}"
        return configured_path.parent / filename

    def _dated_directory(self, configured_path: Path) -> Path:
        dated_name = f"{self.today.strftime('%Y-%m-%d')}_{configured_path.name}"
        return configured_path.parent / dated_name

    def _dedicated_workflow_output_path(self, workflow: str) -> Path:
        workflow_slug = self._slugify(self._clean_value(workflow) or "unspecified")
        filename = f"{self.output_dashboard_html.stem}-{workflow_slug}{self.output_dashboard_html.suffix}"
        return self.output_dashboard_html.with_name(filename)

    def _slugify(self, value: str) -> str:
        slug = re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")
        return slug or "unspecified"

    def _clean_value(self, value: Any) -> str:
        if value is None:
            return ""
        if pd.isna(value):
            return ""
        return str(value).strip()

    def _first_non_empty(self, *values: Any) -> str:
        for value in values:
            cleaned = self._clean_value(value)
            if cleaned:
                return cleaned
        return ""

    def _ensure_columns(self, df: pd.DataFrame, required_columns: list[str]) -> None:
        for column in required_columns:
            if column not in df.columns:
                df[column] = ""

    def _extract_workflow_from_report_type(self, report_type: str) -> tuple[str, bool]:
        workflow_name = self._clean_value(report_type)
        if workflow_name in self.dedicated_workflow_views:
            return workflow_name, True
        return "", False

    def _use_combined_workflow_view(self, workflow: str) -> bool:
        return self._clean_value(workflow) in self.dedicated_workflow_views

    def _latest_harvest_date(self, harvest_df: pd.DataFrame) -> str:
        if harvest_df.empty:
            return ""

        self._ensure_columns(harvest_df, ["Last Harvested"])
        last_harvested = pd.to_datetime(harvest_df["Last Harvested"], errors="coerce")
        if last_harvested.isna().all():
            return ""
        return last_harvested.max().strftime("%Y-%m-%d")

    def _prepare_harvest_record_view(self, harvest_df: pd.DataFrame) -> pd.DataFrame:
        if harvest_df.empty:
            return harvest_df.copy()

        working_df = harvest_df.copy()
        self._ensure_columns(
            working_df,
            ["Last Harvested", "Title", "ID", "Identifier", "Endpoint URL", "Endpoint Description", "Website Platform", "Updated At"],
        )
        working_df["__last_harvested_sort"] = pd.to_datetime(
            working_df["Last Harvested"],
            errors="coerce",
        )
        working_df["__display_name"] = working_df.apply(self._build_display_name, axis=1)
        working_df = working_df.sort_values(
            by=["__last_harvested_sort", "__display_name", "ID"],
            ascending=[False, True, True],
            na_position="last",
        ).reset_index(drop=True)
        return working_df.drop(columns=["__last_harvested_sort", "__display_name"])

    def _attach_arcgis_report_numbers(self, harvest_df: pd.DataFrame) -> pd.DataFrame:
        return self._attach_harvest_report_numbers(harvest_df, "py_arcgis_hub")

    def _attach_harvest_report_numbers(
        self,
        harvest_df: pd.DataFrame,
        workflow: str,
        report_path: Path | None = None,
    ) -> pd.DataFrame:
        working_df = harvest_df.copy()
        self._ensure_columns(
            working_df,
            ["Code", "Identifier", "ID", *ARCGIS_REPORT_NUMBER_COLUMNS, *ARCGIS_REPORT_STATUS_COLUMNS],
        )
        report_df = (
            self._load_harvest_report(report_path)
            if report_path is not None
            else self._load_latest_harvest_report(workflow)
        )
        selected_report_path = report_path or self._latest_harvest_report_path(workflow)
        if selected_report_path is None:
            return working_df

        # The dated report owns membership; today's registry only supplies display metadata.
        report_lookup = self._harvest_report_lookup(report_df)
        matched_keys: set[str] = set()
        report_rows: list[dict[str, Any]] = []
        for _, row in working_df.iterrows():
            metrics = self._harvest_report_metrics_for_row(row, report_lookup)
            if not metrics:
                continue
            matched_keys.update(self._harvest_report_match_keys(row))
            for column in (*ARCGIS_REPORT_NUMBER_COLUMNS, *ARCGIS_REPORT_STATUS_COLUMNS):
                row[column] = metrics.get(column, "")
            report_rows.append(row.to_dict())

        # Retain results for portals that have since been removed from the registry.
        for _, row in report_df.iterrows():
            if matched_keys.intersection(self._harvest_report_match_keys(row)):
                continue
            record = row.to_dict()
            identifier = self._first_non_empty(record.get("Identifier"), record.get("Code"))
            record["ID"] = self._first_non_empty(record.get("ID"), f"harvest_{identifier}")
            record["Harvest Workflow"] = workflow
            report_rows.append(record)
        return pd.DataFrame(report_rows, columns=working_df.columns.union(report_df.columns)).fillna("")

    def _load_latest_arcgis_report(self) -> pd.DataFrame:
        return self._load_latest_harvest_report("py_arcgis_hub")

    def _load_latest_harvest_report(self, workflow: str) -> pd.DataFrame:
        workflow_name = self._clean_value(workflow)
        if workflow_name == "py_arcgis_hub" and self._latest_arcgis_report_cache is not None:
            return self._latest_arcgis_report_cache.copy()
        if workflow_name == "py_socrata" and self._latest_socrata_report_cache is not None:
            return self._latest_socrata_report_cache.copy()
        if workflow_name == "py_ckan" and self._latest_ckan_report_cache is not None:
            return self._latest_ckan_report_cache.copy()

        report_path = self._latest_harvest_report_path(workflow_name)
        if report_path is None:
            report_df = pd.DataFrame()
            self._set_latest_harvest_report_cache(workflow_name, report_df)
            return report_df.copy()

        report_df = self._load_csv(report_path)
        self._ensure_columns(
            report_df,
            ["Code", "Identifier", *ARCGIS_REPORT_NUMBER_COLUMNS, *ARCGIS_REPORT_STATUS_COLUMNS],
        )
        report_df = report_df.loc[
            report_df["Code"].map(self._clean_value).str.upper() != "TOTAL"
        ].copy()
        self._set_latest_harvest_report_cache(workflow_name, report_df)
        return report_df.copy()

    def _set_latest_harvest_report_cache(self, workflow: str, report_df: pd.DataFrame) -> None:
        workflow_name = self._clean_value(workflow)
        if workflow_name == "py_arcgis_hub":
            self._latest_arcgis_report_cache = report_df
        elif workflow_name == "py_socrata":
            self._latest_socrata_report_cache = report_df
        elif workflow_name == "py_ckan":
            self._latest_ckan_report_cache = report_df

    def _arcgis_report_totals(self, harvest_df: pd.DataFrame) -> dict[str, str]:
        return self._harvest_report_totals(harvest_df, "py_arcgis_hub")

    def _harvest_report_totals(
        self,
        harvest_df: pd.DataFrame,
        workflow: str,
        report_path: Path | None = None,
    ) -> dict[str, str]:
        selected_report_path = report_path or self._latest_harvest_report_path(workflow)
        if selected_report_path is not None:
            totals = self._harvest_report_totals_for_path(selected_report_path)
            if any(totals.values()):
                return totals

        totals: dict[str, str] = {}
        for column in ARCGIS_REPORT_NUMBER_COLUMNS:
            values = pd.to_numeric(harvest_df.get(column, pd.Series(dtype=str)), errors="coerce")
            totals[column] = str(int(values.sum())) if values.notna().any() else ""
        return totals

    def _latest_arcgis_report_path(self) -> Path | None:
        return self._latest_harvest_report_path("py_arcgis_hub")

    def _latest_harvest_report_path(self, workflow: str) -> Path | None:
        candidates = self._harvest_report_paths(workflow)
        if not candidates:
            return None
        return max(candidates, key=lambda item: (item[0], item[1].name))[1]

    def _arcgis_report_paths(self) -> list[tuple[pd.Timestamp, Path]]:
        return self._harvest_report_paths("py_arcgis_hub")

    def _harvest_report_paths(self, workflow: str) -> list[tuple[pd.Timestamp, Path]]:
        workflow_name = self._clean_value(workflow)
        reports_dir = self._harvest_reports_dir(workflow_name)
        filename_pattern = self._harvest_report_filename_pattern(workflow_name)
        if reports_dir is None or filename_pattern is None or not reports_dir.exists():
            return []

        candidates: list[tuple[pd.Timestamp, Path]] = []
        for report_path in reports_dir.glob("*.csv"):
            match = filename_pattern.match(report_path.name)
            if match is None:
                continue
            report_date = pd.to_datetime(match.group(1), errors="coerce")
            if pd.isna(report_date):
                continue
            candidates.append((report_date, report_path))
        return sorted(candidates, key=lambda item: (item[0], item[1].name), reverse=True)

    def _standalone_website_report_paths(self) -> list[tuple[pd.Timestamp, Path]]:
        if not self.standalone_websites_reports_dir.exists():
            return []

        candidates: list[tuple[pd.Timestamp, Path]] = []
        for report_path in self.standalone_websites_reports_dir.glob("*.csv"):
            match = STANDALONE_WEBSITES_REPORT_FILENAME_PATTERN.match(report_path.name)
            if match is None:
                continue
            report_date = pd.to_datetime(match.group(1), errors="coerce")
            if pd.isna(report_date):
                continue
            candidates.append((report_date, report_path))
        return sorted(candidates, key=lambda item: (item[0], item[1].name), reverse=True)

    def _harvest_report_path_for_date(self, workflow: str, report_date: str) -> Path | None:
        normalized_date = self._clean_value(report_date)
        for date_value, report_path in self._harvest_report_paths(workflow):
            if date_value.strftime("%Y-%m-%d") == normalized_date:
                return report_path
        return None

    def _harvest_report_date_from_path(self, report_path: Path | None) -> str:
        if report_path is None:
            return ""
        match = re.match(r"^(\d{4}-\d{2}-\d{2})_", report_path.name)
        return match.group(1) if match else ""

    def _load_harvest_report(self, report_path: Path) -> pd.DataFrame:
        report_df = self._load_csv(report_path)
        self._ensure_columns(
            report_df,
            ["Code", "Identifier", *ARCGIS_REPORT_NUMBER_COLUMNS, *ARCGIS_REPORT_STATUS_COLUMNS],
        )
        return report_df.loc[
            report_df["Code"].map(self._clean_value).str.upper() != "TOTAL"
        ].copy()

    def _arcgis_report_totals_for_path(self, report_path: Path) -> dict[str, str]:
        return self._harvest_report_totals_for_path(report_path)

    def _harvest_report_totals_for_path(self, report_path: Path) -> dict[str, str]:
        report_df = self._load_csv(report_path)
        self._ensure_columns(report_df, ["Code", *ARCGIS_REPORT_NUMBER_COLUMNS])
        total_rows = report_df.loc[
            report_df["Code"].map(self._clean_value).str.upper() == "TOTAL"
        ]
        if not total_rows.empty:
            total_row = total_rows.iloc[-1]
            return {
                column: self._clean_value(total_row.get(column, ""))
                for column in ARCGIS_REPORT_NUMBER_COLUMNS
            }

        non_total_rows = report_df.loc[
            report_df["Code"].map(self._clean_value).str.upper() != "TOTAL"
        ]
        totals: dict[str, str] = {}
        for column in ARCGIS_REPORT_NUMBER_COLUMNS:
            values = pd.to_numeric(non_total_rows.get(column, pd.Series(dtype=str)), errors="coerce")
            totals[column] = str(int(values.sum())) if values.notna().any() else ""
        return totals

    def _arcgis_report_totals_details(self, totals: dict[str, str]) -> str:
        return self._harvest_report_totals_details(totals)

    def _harvest_report_totals_details(self, totals: dict[str, str]) -> str:
        return "; ".join(
            f"{column}: {self._clean_value(totals.get(column, '')) or 'Not available'}"
            for column in ARCGIS_REPORT_NUMBER_COLUMNS
        )

    def _arcgis_report_href(self, report_date: str, public: bool = False) -> str:
        return self._harvest_report_href("py_arcgis_hub", report_date, public=public)

    def _harvest_report_href(self, workflow: str, report_date: str, public: bool = False) -> str:
        workflow_slug = self._slugify(workflow)
        if public:
            return (
                f"{self.public_dashboard_site_base_path}/{report_date}"
                f"/workflows/{workflow_slug}/"
            )
        return (
            f"/reports/{report_date}_{self.output_dashboard_html.stem}-{workflow_slug}"
            f"{self.output_dashboard_html.suffix}"
        )

    def _latest_arcgis_report_date(self) -> str:
        return self._latest_harvest_report_date("py_arcgis_hub")

    def _latest_harvest_report_date(self, workflow: str) -> str:
        report_path = self._latest_harvest_report_path(workflow)
        if report_path is None:
            return ""

        match = self._harvest_report_filename_pattern(workflow).match(report_path.name)
        if match is None:
            return ""
        return match.group(1)

    def _arcgis_report_lookup(self, report_df: pd.DataFrame) -> dict[str, dict[str, str]]:
        return self._harvest_report_lookup(report_df)

    def _harvest_report_lookup(self, report_df: pd.DataFrame) -> dict[str, dict[str, str]]:
        lookup: dict[str, dict[str, str]] = {}
        for _, row in report_df.iterrows():
            metrics = {
                column: self._clean_value(row.get(column, ""))
                for column in (*ARCGIS_REPORT_NUMBER_COLUMNS, *ARCGIS_REPORT_STATUS_COLUMNS)
            }
            for key in self._harvest_report_match_keys(row):
                lookup.setdefault(key, metrics)
        return lookup

    def _arcgis_report_metrics_for_row(
        self,
        row: pd.Series | dict[str, Any],
        report_lookup: dict[str, dict[str, str]],
    ) -> dict[str, str] | None:
        return self._harvest_report_metrics_for_row(row, report_lookup)

    def _harvest_report_metrics_for_row(
        self,
        row: pd.Series | dict[str, Any],
        report_lookup: dict[str, dict[str, str]],
    ) -> dict[str, str] | None:
        for key in self._harvest_report_match_keys(row):
            if key in report_lookup:
                return report_lookup[key]
        return None

    def _arcgis_report_match_keys(self, row: pd.Series | dict[str, Any]) -> list[str]:
        return self._harvest_report_match_keys(row)

    def _harvest_report_match_keys(self, row: pd.Series | dict[str, Any]) -> list[str]:
        keys = [
            self._clean_value(row.get("Identifier", "")),
            self._clean_value(row.get("ID", "")).removeprefix("harvest_"),
            self._clean_value(row.get("Code", "")),
        ]
        return [key for key in dict.fromkeys(keys) if key]

    def _is_harvest_report_workflow(self, workflow: str) -> bool:
        return self._clean_value(workflow) in HARVEST_REPORT_WORKFLOW_CONFIG

    def _harvest_report_title(self, workflow: str) -> str:
        workflow_name = self._clean_value(workflow)
        return HARVEST_REPORT_WORKFLOW_CONFIG.get(workflow_name, {}).get(
            "title",
            f"{self._workflow_view_label(workflow_name)} Harvest Report",
        )

    def _harvest_report_results_heading(self, workflow: str) -> str:
        workflow_name = self._clean_value(workflow)
        return HARVEST_REPORT_WORKFLOW_CONFIG.get(workflow_name, {}).get(
            "results_heading",
            f"{self._workflow_view_label(workflow_name)} Harvest Results",
        )

    def _current_harvest_heading(self, workflow: str) -> str:
        workflow_name = self._clean_value(workflow)
        return HARVEST_REPORT_WORKFLOW_CONFIG.get(workflow_name, {}).get(
            "current_heading",
            f"Currently Harvested {self._workflow_view_label(workflow_name)} Records",
        )

    def _harvest_report_empty_message(self, workflow: str) -> str:
        workflow_name = self._clean_value(workflow)
        return HARVEST_REPORT_WORKFLOW_CONFIG.get(workflow_name, {}).get(
            "empty_message",
            f"No {self._workflow_view_label(workflow_name)} harvest records were found in the input file.",
        )

    def _harvest_report_description(self, workflow: str) -> str:
        workflow_name = self._clean_value(workflow)
        return HARVEST_REPORT_WORKFLOW_CONFIG.get(workflow_name, {}).get(
            "description",
            f"This report summarizes the {self._workflow_view_label(workflow_name)} harvest run for the date shown below.",
        )

    def _harvest_reports_dir(self, workflow: str) -> Path | None:
        workflow_name = self._clean_value(workflow)
        if workflow_name == "py_arcgis_hub":
            return self.arcgis_reports_dir
        if workflow_name == "py_socrata":
            return self.socrata_reports_dir
        if workflow_name == "py_ckan":
            return self.ckan_reports_dir
        return None

    def _harvest_report_filename_pattern(self, workflow: str) -> re.Pattern[str] | None:
        workflow_name = self._clean_value(workflow)
        if workflow_name == "py_arcgis_hub":
            return ARCGIS_REPORT_FILENAME_PATTERN
        if workflow_name == "py_socrata":
            return SOCRATA_REPORT_FILENAME_PATTERN
        if workflow_name == "py_ckan":
            return CKAN_REPORT_FILENAME_PATTERN
        return None

    def _report_title(self, report_type: str = "full", workflow: str = "") -> str:
        workflow_name = self._clean_value(workflow)
        if report_type == "retrospective":
            base_title = "Harvest Task Retrospective"
        elif report_type == "due":
            base_title = "Harvest Tasks Due Now"
        elif report_type in {"review", "to-be-reviewed", "to_be_reviewed"}:
            base_title = "Collections Triage"
        elif report_type in {"todo", "to-do", "to_do"}:
            base_title = "Harvest Tasks To Do"
        elif report_type == "records":
            base_title = "Harvest Records"
        elif report_type in {"institution", "institutions"}:
            base_title = "Harvest Records by Institution"
        elif report_type in {
            "map-collection",
            "map-collections",
            "map_collection",
            "map_collections",
        }:
            base_title = "Map Collections"
        elif report_type in {"standalone", "standalone-websites", "standalone_websites"}:
            base_title = "Standalone Websites by Institution"
        else:
            base_title = "Harvest Task Dashboard"

        if not workflow_name:
            return base_title

        workflow_label = self._workflow_view_label(workflow_name)
        return f"{workflow_label} {base_title}"

    def _workflow_view_label(self, workflow: str) -> str:
        workflow_name = self._clean_value(workflow)
        consolidated_title = CONSOLIDATED_WORKFLOW_TITLES.get(workflow_name, workflow_name)
        return re.sub(r"^\s*Scan\s+", "", consolidated_title).strip() or workflow_name


if __name__ == "__main__":
    default_config = {
        "harvest_records_csv": DEFAULT_HARVEST_RECORDS_CSV,
        "websites_csv": DEFAULT_WEBSITES_CSV,
        "geoportal_api_facet_url": "https://lib-btaageoapi-dev-app-01.oit.umn.edu/api/v1/search/facets/b1g_code_s",
        "output_tasks_csv": "reports/harvest-task-dashboard.csv",
        "output_dashboard_html": "reports/harvest-task-dashboard.html",
        "output_workflow_dir": "inputs/harvest-workflow-inputs",
        "socrata_reports_dir": DEFAULT_SOCRATA_REPORTS_DIR,
        "standalone_websites_reports_dir": DEFAULT_STANDALONE_WEBSITES_REPORTS_DIR,
        "dedicated_workflow_views": ["py_arcgis_hub", "py_socrata"],
        "issue_repositories": [
            {
                "name": "harvest-operations",
                "repository": "geobtaa/harvest-operations",
                "issues_new_url": "https://github.com/geobtaa/harvest-operations/issues/new",
                "template": "harvest-task.md",
                "token_env": "GEOBTAA_PROJECTS_TOKEN",
                "lookup_existing_issues": True,
                "labels": ["harvest-task"],
                "projects": ["geobtaa/4"],
            }
        ],
    }
    results = HarvestTaskDashboardJob(default_config).harvest_pipeline()
    print(results)
