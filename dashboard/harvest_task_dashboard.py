"""What each task dashboard button does: which pages it builds, and where it saves them."""

from __future__ import annotations

from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
import re
from typing import Any

import pandas as pd

from dashboard.due_dates import build_task_dataframe
from dashboard.geoportal_counts import fetch_item_counts
from dashboard.github_issues import GitHubIssues
from dashboard.harvest_report_page import build_harvest_report, build_report_list
from dashboard.list_pages import (
    build_institutions,
    build_map_collections,
    build_standalone_websites,
)
from dashboard.page_templates import render_saved_page
from dashboard.records import (
    clean_value,
    ensure_columns,
    filter_standalone_websites,
    load_csv,
    load_institution_map,
    slugify,
)
from dashboard.retrospective_page import build_retrospective
from dashboard.saved_reports import (
    HARVEST_REPORT_TITLES,
    harvest_report_date_from_path,
    harvest_report_path_for_date,
    harvest_report_paths,
    latest_harvest_report_path,
)
from dashboard.todo_page import build_todo
from dashboard.triage_page import build_triage

DEFAULT_HARVEST_RECORDS_CSV = "inputs/harvest-records.csv"
DEFAULT_WEBSITES_CSV = "reference_data/websites.csv"
DEFAULT_DEDICATED_WORKFLOW_VIEWS = ("py_arcgis_hub", "py_socrata")
DEFAULT_CODE_SCHEMA_MAP_PATH = "schemas/code-schema-map.csv"
DEFAULT_GEO_API_FACET_URL = ""
DEFAULT_GEO_API_TIMEOUT_SECONDS = 10
DEFAULT_PAGES_DIR = "reports"
DEFAULT_ARCGIS_REPORTS_DIR = "reports/arcgis"
DEFAULT_SOCRATA_REPORTS_DIR = "reports/socrata"
DEFAULT_CKAN_REPORTS_DIR = "reports/ckan"
DEFAULT_STANDALONE_WEBSITES_REPORTS_DIR = "reports/standalone-websites"
DEFAULT_PUBLIC_DASHBOARD_SITE_BASE_PATH = "/harvest-operations"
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


@dataclass(frozen=True)
class Page:
    title: str
    button: str  # the dashboard task that saves this page
    file_name: str


# Every page, under the name used in its web address.
PAGE_FILE_PREFIX = "harvest-task-dashboard"
PAGES = {
    "review": Page("Collections Triage", "triage", "review"),
    "todo": Page("Harvest Tasks To Do", "triage", "todo"),
    "retrospective": Page("Harvest Task Retrospective", "reports", "retrospective"),
    "institutions": Page("Harvest Records by Institution", "lists", "institutions"),
    "map-collections": Page("Map Collections", "lists", "map-collections"),
    "standalone": Page("Standalone Websites by Institution", "lists", "standalone-websites"),
}


class HarvestTaskDashboardJob:
    def __init__(self, config: dict[str, Any]):
        self.config = config
        self.dashboard_task = clean_value(config.get("dashboard_task", "all")).lower() or "all"
        if self.dashboard_task not in VALID_DASHBOARD_TASKS:
            raise ValueError(
                "dashboard_task must be one of: "
                f"{', '.join(sorted(VALID_DASHBOARD_TASKS))}"
            )
        self.harvest_records_path = Path(
            config.get("harvest_records_csv", DEFAULT_HARVEST_RECORDS_CSV)
        )
        self.websites_path = Path(config.get("websites_csv", DEFAULT_WEBSITES_CSV))
        self.pages_dir = Path(config.get("pages_dir", DEFAULT_PAGES_DIR))
        self.output_workflow_dir = Path(
            config.get("output_workflow_dir", "inputs/harvest-workflow-inputs")
        )
        self.harvest_report_dirs = {
            "py_arcgis_hub": Path(config.get("arcgis_reports_dir", DEFAULT_ARCGIS_REPORTS_DIR)),
            "py_socrata": Path(config.get("socrata_reports_dir", DEFAULT_SOCRATA_REPORTS_DIR)),
            "py_ckan": Path(config.get("ckan_reports_dir", DEFAULT_CKAN_REPORTS_DIR)),
        }
        self.standalone_websites_reports_dir = Path(
            config.get(
                "standalone_websites_reports_dir",
                DEFAULT_STANDALONE_WEBSITES_REPORTS_DIR,
            )
        )
        self.public_dashboard_site_base_path = (
            clean_value(
                config.get(
                    "public_dashboard_site_base_path",
                    DEFAULT_PUBLIC_DASHBOARD_SITE_BASE_PATH,
                )
            ).rstrip("/")
            or DEFAULT_PUBLIC_DASHBOARD_SITE_BASE_PATH
        )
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
                    clean_value(value) for value in configured_dedicated_workflows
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
        self.geoportal_api_facet_url = clean_value(
            config.get("geoportal_api_facet_url", DEFAULT_GEO_API_FACET_URL)
        )
        self.geoportal_api_timeout_seconds = int(
            config.get("geoportal_api_timeout_seconds", DEFAULT_GEO_API_TIMEOUT_SECONDS)
        )
        self.institution_map = load_institution_map(self.code_schema_map_path)
        self.issues = GitHubIssues(
            config.get("issue_repositories", []), self.websites_path, self.institution_map
        )

    @cached_property
    def geoportal_counts(self) -> dict[str, int] | None:
        """Items for each code, read once. None if no address is set or it does not answer."""
        if not self.geoportal_api_facet_url:
            return None
        return fetch_item_counts(self.geoportal_api_facet_url, self.geoportal_api_timeout_seconds)

    def harvest_pipeline(self) -> dict[str, Any]:
        """Do the work behind one dashboard button, or behind all of them."""
        harvest_df = load_csv(self.harvest_records_path)
        websites_df = load_csv(self.websites_path)
        results: dict[str, Any] = {
            "status": "completed",
            "dashboard_task": self.dashboard_task,
            "pages": {},
        }

        if self.dashboard_task in {"all", "source_csvs"}:
            results["workflow_inputs"] = self._write_workflow_inputs(harvest_df)
            results["workflow_count"] = len(results["workflow_inputs"])

        for name, page in PAGES.items():
            if self.dashboard_task in {"all", page.button}:
                path = self.pages_dir / f"{PAGE_FILE_PREFIX}-{page.file_name}.html"
                self._write_text(self._render_page(name, harvest_df, websites_df), path)
                results["pages"][name] = str(path)

        if self.dashboard_task in {"all", "reports"}:
            results["harvest_reports"] = self._write_dedicated_workflow_dashboards(harvest_df)
            removed_legacy_reports = self._cleanup_legacy_dated_dashboard_reports()
            results["removed_legacy_report_count"] = len(removed_legacy_reports)
            if removed_legacy_reports:
                results["removed_legacy_reports"] = removed_legacy_reports

        return results

    def render_dashboard_view(
        self,
        report_type: str = "review",
        workflow: str = "",
        report_date: str = "",
    ) -> str:
        """Show one page on screen, or one harvest report if a workflow is given."""
        workflow_name = clean_value(workflow)
        if workflow_name:
            return self._render_harvest_report_view(workflow_name, report_date)
        if report_type not in PAGES:
            raise ValueError(f"There is no report named {report_type}.")
        return self._render_page(
            report_type,
            load_csv(self.harvest_records_path),
            load_csv(self.websites_path),
        )

    def _render_page(
        self, name: str, harvest_df: pd.DataFrame, websites_df: pd.DataFrame
    ) -> str:
        """Build one of the PAGES. Saving a page and showing it both come here."""
        template = "list.html"
        if name == "review":
            template = "triage.html"
            values = build_triage(self, build_task_dataframe(self.today, harvest_df, websites_df))
        elif name == "todo":
            template = "todo.html"
            values = build_todo(self, build_task_dataframe(self.today, harvest_df, websites_df))
        elif name == "institutions":
            values = build_institutions(self, harvest_df)
        elif name == "map-collections":
            values = build_map_collections(self, harvest_df)
        elif name == "retrospective":
            template = "retrospective.html"
            values = build_retrospective(
                self, self._filter_harvest_view(harvest_df), list(HARVEST_REPORT_TITLES)
            )
        else:
            values = build_standalone_websites(self, filter_standalone_websites(websites_df))
        return render_saved_page(template, title=PAGES[name].title, **values)

    def _render_harvest_report_view(self, workflow: str, report_date: str = "") -> str:
        if workflow not in self.dedicated_workflow_views:
            raise ValueError(f"There are no harvest reports for {workflow}.")
        report_path = latest_harvest_report_path(self.harvest_report_dirs, workflow)
        if report_date:
            report_path = harvest_report_path_for_date(self.harvest_report_dirs, workflow, report_date)
            if report_path is None:
                raise ValueError(f"No {workflow} report was found for {report_date}.")
        return self._render_harvest_report(
            load_csv(self.harvest_records_path), workflow, report_path
        )

    def _render_harvest_report(
        self, harvest_df: pd.DataFrame, workflow: str, report_path: Path | None
    ) -> str:
        values = build_harvest_report(self._filter_harvest_view(harvest_df, workflow), report_path)
        title = f"{HARVEST_REPORT_TITLES[workflow]} - {values['report_date']}"
        return render_saved_page("harvest_report.html", title=title, **values)

    def render_workflow_report_archive(self, workflow: str) -> str:
        workflow_name = clean_value(workflow)
        if workflow_name not in HARVEST_REPORT_TITLES:
            raise ValueError(f"Unsupported workflow report archive: {workflow_name}")
        return render_saved_page(
            "harvest_report_list.html",
            title=f"{HARVEST_REPORT_TITLES[workflow_name]}s",
            **build_report_list(self, workflow_name),
        )

    def _write_workflow_inputs(self, harvest_df: pd.DataFrame) -> dict[str, str]:
        ensure_columns(harvest_df, ["Harvest Workflow"])
        output_dir = self.output_workflow_dir
        output_dir.mkdir(parents=True, exist_ok=True)

        workflow_outputs: dict[str, str] = {}
        workflow_series = harvest_df["Harvest Workflow"].map(
            lambda value: clean_value(value) or "unspecified"
        )

        for workflow_name, workflow_group in harvest_df.assign(
            **{"Harvest Workflow": workflow_series}
        ).groupby("Harvest Workflow", dropna=False):
            workflow_slug = slugify(workflow_name or "unspecified")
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

    def _write_text(self, content: str, configured_path: Path) -> Path:
        configured_path.parent.mkdir(parents=True, exist_ok=True)
        configured_path.write_text(content, encoding="utf-8")
        return configured_path

    def _cleanup_legacy_dated_dashboard_reports(self) -> list[str]:
        if not self.pages_dir.exists():
            return []

        removed_paths: list[str] = []
        for report_path in sorted(self.pages_dir.iterdir()):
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
        if workflow not in HARVEST_REPORT_TITLES:
            return True
        return any(
            date_value.strftime("%Y-%m-%d") == report_date
            for date_value, _ in harvest_report_paths(self.harvest_report_dirs, workflow)
        )

    def _write_dedicated_workflow_dashboards(self, harvest_df: pd.DataFrame) -> dict[str, str]:
        """Save every dated harvest report. Return the newest one for each kind of portal."""
        newest_reports: dict[str, str] = {}
        for workflow in sorted(self.dedicated_workflow_views):
            configured_path = self._dedicated_workflow_output_path(workflow)
            # With no reports yet, save one page that lists the portals without results.
            for path in [path for _, path in harvest_report_paths(self.harvest_report_dirs, workflow)] or [None]:
                output_path = self._write_text(
                    self._render_harvest_report(harvest_df, workflow, path),
                    self._dated_output_path(
                        configured_path, report_date=harvest_report_date_from_path(path)
                    ),
                )
                newest_reports.setdefault(workflow, str(output_path))
        return newest_reports

    def _filter_harvest_view(self, harvest_df: pd.DataFrame, workflow: str = "") -> pd.DataFrame:
        if harvest_df.empty:
            return harvest_df.copy()

        workflow_name = clean_value(workflow)
        view_df = harvest_df.copy()
        ensure_columns(view_df, ["Harvest Workflow"])
        normalized_workflow = view_df["Harvest Workflow"].map(clean_value)
        if workflow_name:
            return view_df.loc[normalized_workflow == workflow_name].copy()

        if not self.dedicated_workflow_views:
            return view_df

        dedicated_workflows = set(self.dedicated_workflow_views)
        return view_df.loc[~normalized_workflow.isin(dedicated_workflows)].copy()

    def _dated_output_path(self, configured_path: Path, report_date: str = "") -> Path:
        dated_value = pd.to_datetime(clean_value(report_date), errors="coerce")
        date_prefix = (
            dated_value.strftime("%Y-%m-%d")
            if not pd.isna(dated_value)
            else self.today.strftime("%Y-%m-%d")
        )
        filename = f"{date_prefix}_{configured_path.name}"
        return configured_path.parent / filename

    def _dedicated_workflow_output_path(self, workflow: str) -> Path:
        workflow_slug = slugify(clean_value(workflow) or "unspecified")
        return self.pages_dir / f"{PAGE_FILE_PREFIX}-{workflow_slug}.html"


if __name__ == "__main__":
    default_config = {
        "harvest_records_csv": DEFAULT_HARVEST_RECORDS_CSV,
        "websites_csv": DEFAULT_WEBSITES_CSV,
        "geoportal_api_facet_url": "https://lib-btaageoapi-dev-app-01.oit.umn.edu/api/v1/search/facets/b1g_code_s",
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
