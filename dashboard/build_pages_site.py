"""Build the live dashboard on GitHub Pages from the reports saved in reports/."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
import re
import shutil
from zoneinfo import ZoneInfo

from dashboard.collection_cycles import (
    CYCLES_PATH,
    current_cycle,
    group_cycles,
    load_cycles,
)
from dashboard.page_templates import ROOT, render_saved_page


SITE_TITLE = "Harvest Task Dashboard"
DEDICATED_WORKFLOW_PREFIX = "harvest-task-dashboard-"
ARCGIS_WORKFLOW_SLUG = "py-arcgis-hub"
SOCRATA_WORKFLOW_SLUG = "py-socrata"
CKAN_WORKFLOW_SLUG = "py-ckan"
STANDARD_REPORT_TYPES = {
    "review": {
        "suffix": "harvest-task-dashboard-review.html",
        "label": "Triage",
        "description": "Every harvest record, grouped for review",
        "latest_href": "latest/triage/",
    },
    "todo": {
        "suffix": "harvest-task-dashboard-todo.html",
        "label": "To do",
        "description": "Harvest records that need work",
        "latest_href": "latest/to-do/",
    },
    "retrospective": {
        "suffix": "harvest-task-dashboard-retrospective.html",
        "label": "Retrospective",
        "description": "What was harvested and reviewed each month",
        "latest_href": "latest/retrospective/",
    },
    "institutions": {
        "suffix": "harvest-task-dashboard-institutions.html",
        "label": "Institutions",
        "description": "Harvest records for each institution and source",
        "latest_href": "latest/institutions/",
    },
    "map-collections": {
        "suffix": "harvest-task-dashboard-map-collections.html",
        "label": "Map collections",
        "description": "Scanned maps, grouped by institution",
        "latest_href": "latest/map-collections/",
    },
    "standalone": {
        "suffix": "harvest-task-dashboard-standalone-websites.html",
        "label": "Websites",
        "description": "Standalone websites by institution",
        "latest_href": "latest/standalone-websites/",
    },
}
LOGO = "static/BTAA-Geospatial-logo.png"
# The most visited reports get their own boxes on the home page: report and color.
FEATURED_REPORTS = (
    ("retrospective", "orange"),
    ("institutions", "green"),
    ("map-collections", "purple"),
)
OTHER_REPORTS = (
    (
        "Batch harvest reports",
        (
            f"workflow:{ARCGIS_WORKFLOW_SLUG}",
            f"workflow:{SOCRATA_WORKFLOW_SLUG}",
            f"workflow:{CKAN_WORKFLOW_SLUG}",
        ),
    ),
    ("Review queues", ("review", "todo")),
    ("Other lists", ("standalone",)),
)


@dataclass(frozen=True)
class DashboardReport:
    date: str
    report_key: str
    source_path: Path
    label: str
    description: str
    latest_href: str
    archive_href: str


def collect_reports(reports_dir: Path) -> dict[str, DashboardReport]:
    """Collect the current, shared dashboard reports.

    Dashboard report files are overwritten on each run. Older public-suffixed
    and date-prefixed files are deliberately ignored so Pages only publishes
    the current set of reports.
    """
    reports: dict[str, DashboardReport] = {}
    for report_type, report_config in STANDARD_REPORT_TYPES.items():
        report_path = reports_dir / str(report_config["suffix"])
        if not report_path.is_file():
            continue
        reports[report_type] = DashboardReport(
            date="",
            report_key=report_type,
            source_path=report_path,
            label=str(report_config["label"]),
            description=str(report_config["description"]),
            latest_href=str(report_config["latest_href"]),
            archive_href="",
        )

    for workflow_reports in collect_workflow_reports(reports_dir).values():
        if workflow_reports:
            latest_report = max(workflow_reports, key=lambda report: report.date)
            reports[latest_report.report_key] = latest_report

    return reports


def collect_workflow_reports(reports_dir: Path) -> dict[str, list[DashboardReport]]:
    reports_by_workflow_and_date: dict[str, dict[str, DashboardReport]] = {}
    for report_path in sorted(
        reports_dir.glob(f"????-??-??_{DEDICATED_WORKFLOW_PREFIX}*.html")
    ):
        dashboard_date, report_name = report_path.name.split("_", 1)
        report = _collect_dedicated_workflow_report(
            dashboard_date, report_name, report_path
        )
        if report is None:
            continue
        workflow_slug = report.report_key.removeprefix("workflow:")
        reports_by_date = reports_by_workflow_and_date.setdefault(workflow_slug, {})
        # A dashboard can be refreshed more than once for the same harvest run.
        # Keep the most recently named dashboard artifact for that report date.
        reports_by_date[report.date] = report
    return {
        workflow_slug: list(reports_by_date.values())
        for workflow_slug, reports_by_date in reports_by_workflow_and_date.items()
    }


def build_pages_site(
    reports_dir: Path,
    output_dir: Path,
    collection_cycles_path: Path | None = CYCLES_PATH,
) -> None:
    reports = collect_reports(reports_dir)
    workflow_reports = collect_workflow_reports(reports_dir)
    cycles = load_cycles(collection_cycles_path) if collection_cycles_path else []
    # GitHub's computers use UTC, where the next day starts early.
    today = datetime.now(ZoneInfo("America/Chicago")).date()
    output_dir.mkdir(parents=True, exist_ok=True)

    if not reports:
        raise ValueError(f"No dashboard HTML files were found in {reports_dir}")

    for stale_archive_dir in (
        output_dir / "archive",
        output_dir / "workflows",
        output_dir / "priorities",
    ):
        if stale_archive_dir.exists():
            shutil.rmtree(stale_archive_dir)
    for dated_directory in output_dir.iterdir():
        if dated_directory.is_dir() and re.fullmatch(
            r"\d{4}-\d{2}-\d{2}", dated_directory.name
        ):
            shutil.rmtree(dated_directory)

    output_dir.joinpath(".nojekyll").write_text("", encoding="utf-8")

    _copy_reports(reports, output_dir)
    output_dir.joinpath(LOGO).parent.mkdir(exist_ok=True)
    shutil.copy2(ROOT / LOGO, output_dir / LOGO)
    write_page(output_dir, render_home_page(reports, cycles, today))
    if cycles:
        write_page(
            output_dir / "priorities",
            render_collection_cycles_page(cycles, today=today),
        )
    write_workflow_report_pages(output_dir, workflow_reports)


def write_page(folder: Path, html: str) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    folder.joinpath("index.html").write_text(html, encoding="utf-8")


def _copy_reports(reports: dict[str, DashboardReport], output_dir: Path) -> None:
    for report in reports.values():
        if report.report_key.startswith("workflow:"):
            continue
        latest_target = output_dir / report.latest_href / "index.html"
        latest_target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(report.source_path, latest_target)


def render_home_page(
    reports: dict[str, DashboardReport], cycles: list[dict], today: date
) -> str:
    others = [
        (name, [reports[k] for k in keys if k in reports])
        for name, keys in OTHER_REPORTS
    ]
    return render_saved_page(
        "live_home.html",
        title=SITE_TITLE,
        updated=long_date(today),
        # The current cycle first, then the next one.
        cycles=[
            g for g in reversed(group_cycles(cycles, today)) if g["timing"] != "past"
        ],
        featured=[
            (reports[key], color) for key, color in FEATURED_REPORTS if key in reports
        ],
        others=[(name, items) for name, items in others if items],
        logo_url=LOGO,
    )


def render_collection_cycles_page(
    cycles: list[dict], *, today: date | None = None, home_url: str = "../"
) -> str:
    return render_saved_page(
        "live_collection_cycles.html",
        title="Collection Cycles",
        home_url=home_url,
        logo_url=home_url + LOGO,
        introduction=current_cycle(cycles, today).get("introduction", ""),
        cycles=group_cycles(cycles, today),
    )


def write_workflow_report_pages(
    output_dir: Path,
    reports_by_workflow: dict[str, list[DashboardReport]],
) -> None:
    for workflow_slug, reports in reports_by_workflow.items():
        years: dict[str, list[dict[str, str]]] = {}
        for report in sorted(reports, key=lambda item: item.date, reverse=True):
            report_target = output_dir / report.archive_href / "index.html"
            report_target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(report.source_path, report_target)
            years.setdefault(report.date[:4], []).append(
                {
                    "url": f"../../{report.archive_href}",
                    "label": long_date(date.fromisoformat(report.date)),
                }
            )
        html = render_saved_page(
            "live_report_dates.html",
            title=f"{reports[0].label} harvest reports",
            years=years,
            logo_url="../../" + LOGO,
        )
        write_page(output_dir / "workflows" / workflow_slug, html)


def long_date(day: date) -> str:
    return f"{day:%B} {day.day}, {day.year}"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build a GitHub Pages site from committed dashboard report HTML files."
    )
    parser.add_argument(
        "--reports-dir",
        type=Path,
        default=Path("reports"),
        help="Directory containing dated dashboard HTML files.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("site"),
        help="Directory to write the GitHub Pages site into.",
    )
    parser.add_argument(
        "--collection-cycles",
        type=Path,
        default=CYCLES_PATH,
        help="JSON file with the collection cycles.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    build_pages_site(args.reports_dir, args.output_dir, args.collection_cycles)


def _collect_dedicated_workflow_report(
    dashboard_date: str,
    report_name: str,
    report_path: Path,
) -> DashboardReport | None:
    if not report_name.startswith(
        DEDICATED_WORKFLOW_PREFIX
    ) or not report_name.endswith(".html"):
        return None

    workflow_slug = report_name.removeprefix(DEDICATED_WORKFLOW_PREFIX).removesuffix(
        ".html"
    )
    if not workflow_slug:
        return None

    workflow_title = _extract_html_title(report_path)
    harvest_report_date = _extract_harvest_report_date(report_path)
    workflow_label = _workflow_report_label(workflow_title, workflow_slug)
    # Older committed files used the dashboard refresh date in the filename.
    # Prefer the date rendered inside the report, which is the harvest run date.
    report_date = harvest_report_date or dashboard_date
    return DashboardReport(
        date=report_date,
        report_key=f"workflow:{workflow_slug}",
        source_path=report_path,
        label=workflow_label,
        description=f"Latest: {long_date(date.fromisoformat(report_date))}",
        latest_href=f"workflows/{workflow_slug}/",
        archive_href=f"{report_date}/workflows/{workflow_slug}/",
    )


def _extract_html_title(report_path: Path) -> str:
    html = report_path.read_text(encoding="utf-8", errors="ignore")
    match = re.search(r"<title>(.*?)</title>", html, flags=re.IGNORECASE | re.DOTALL)
    if match is None:
        return ""
    return re.sub(r"\s+", " ", match.group(1)).strip()


def _extract_harvest_report_date(report_path: Path) -> str:
    html = report_path.read_text(encoding="utf-8", errors="ignore")
    labeled_date = re.search(
        r"Harvest\s+report\s+date\s*</span>\s*<strong\b[^>]*>\s*"
        r"(\d{4}-\d{2}-\d{2})\s*</strong>",
        html,
        flags=re.IGNORECASE,
    )
    if labeled_date is not None:
        return labeled_date.group(1)

    title_date = re.search(
        r"<title>.*?Harvest\s+(?:Overview|Report)\s*-\s*"
        r"(\d{4}-\d{2}-\d{2})\s*</title>",
        html,
        flags=re.IGNORECASE | re.DOTALL,
    )
    return title_date.group(1) if title_date is not None else ""


def _workflow_report_label(workflow_title: str, workflow_slug: str) -> str:
    if workflow_slug == ARCGIS_WORKFLOW_SLUG:
        return "ArcGIS Hub"
    if workflow_slug == SOCRATA_WORKFLOW_SLUG:
        return "Socrata"
    if workflow_slug == CKAN_WORKFLOW_SLUG:
        return "CKAN"
    if workflow_title:
        normalized_title = re.sub(
            r"\s+Harvest (?:Overview|Report)(?:\s+-\s+\d{4}-\d{2}-\d{2})?\s*$",
            "",
            workflow_title,
        ).strip()
        if normalized_title:
            return normalized_title
    return workflow_slug.replace("-", " ").title()


if __name__ == "__main__":
    main()
