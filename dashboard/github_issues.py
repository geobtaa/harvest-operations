"""Find the GitHub issue for a task or website, or build a link that starts a new one."""

from __future__ import annotations

import os
from pathlib import Path
import re
from typing import Any
from urllib.parse import urlencode

import pandas as pd
import requests

from dashboard.records import (
    OTHER_INSTITUTION_LABEL,
    build_display_name,
    clean_value,
    extract_identifier_values,
    first_non_empty,
    geoportal_resource_url,
    harvest_record_url,
    institution_label_for_standalone_website,
    standalone_catalog_url,
    standalone_website_source_url,
)

ISSUE_TASK_MARKER_PREFIX = "harvest-task-key"
DEFAULT_STANDALONE_ISSUE_TEMPLATE = "standalone-website.md"
TODO_ISSUE_TEMPLATES = (
    {"label": "Harvest task", "template": "harvest-task.md", "issue_type": "harvest"},
    {"label": "Review due", "template": "review-due.md", "issue_type": "review"},
)


class GitHubIssues:
    """The issues in the configured repositories. Each repository is only read once."""

    def __init__(
        self,
        repositories: list[dict[str, Any]],
        websites_path: Path,
        institution_map: dict[str, str],
    ):
        self.repositories = repositories
        self.websites_path = websites_path
        self.institution_map = institution_map
        self._issues: dict[str, dict[str, dict[str, str]]] = {}

    def task_links(self, row: pd.Series | dict[str, Any]) -> list[dict[str, str]]:
        """Link to the task's GitHub issue, or to a new one from each template."""
        links = []
        for issue_repository in self.repositories:
            existing_issue = self.find_issue(issue_task_key(row), issue_repository)
            if not existing_issue:
                for issue_template in TODO_ISSUE_TEMPLATES:
                    existing_issue = self.find_issue(
                        issue_task_key(
                            row,
                            clean_value(issue_template["issue_type"]),
                        ),
                        issue_repository,
                    )
                    if existing_issue:
                        break
            if existing_issue:
                issue_state = clean_value(existing_issue.get("state", "")).lower()
                issue_label = "Closed issue" if issue_state == "closed" else "Open issue"
                issue_number = clean_value(existing_issue.get("number", ""))
                label = f"{issue_label} #{issue_number}" if issue_number else issue_label
                links.append({"label": label, "url": existing_issue["html_url"]})
                continue

            for issue_template in TODO_ISSUE_TEMPLATES:
                issue_type = clean_value(issue_template["issue_type"])
                configured_template = (
                    clean_value(issue_repository.get("review_due_template"))
                    if issue_type == "review"
                    else clean_value(issue_repository.get("template"))
                )
                issue_url = build_issue_url(
                    row,
                    issue_repository,
                    template=configured_template or clean_value(issue_template["template"]),
                    issue_type=issue_type,
                )
                links.append({"label": f"Create {issue_template['label']} issue", "url": issue_url})
        return links

    def website_links(self, row: pd.Series | dict[str, Any]) -> list[dict[str, str]]:
        links = []
        task_key = standalone_issue_task_key(row)
        for issue_repository in self.repositories:
            existing_issue = self.find_issue(task_key, issue_repository)
            if existing_issue:
                issue_state = clean_value(existing_issue.get("state", "")).lower()
                issue_label = "Closed issue" if issue_state == "closed" else "Open issue"
                issue_number = clean_value(existing_issue.get("number", ""))
                label = f"{issue_label} #{issue_number}" if issue_number else issue_label
                links.append({"label": label, "url": existing_issue["html_url"]})
                continue

            issue_url = self.website_url(row, issue_repository)
            links.append({"label": "Create issue", "url": issue_url})
        return links

    def website_url(self, row: pd.Series | dict[str, Any], issue_repository: dict[str, Any]) -> str:
        return build_prefilled_issue_url(
            issue_repository,
            title=build_standalone_issue_title(row),
            body=self.website_body(row),
            template=(
                clean_value(issue_repository.get("standalone_website_template"))
                or DEFAULT_STANDALONE_ISSUE_TEMPLATE
            ),
            labels=[
                clean_value(label)
                for label in issue_repository.get("labels", [])
                if clean_value(label)
            ],
            projects=[
                clean_value(project)
                for project in issue_repository.get("projects", [])
                if clean_value(project)
            ],
        )

    def new_website_url(self, issue_repository: dict[str, Any]) -> str:
        return build_prefilled_issue_url(
            issue_repository,
            title=build_new_standalone_website_issue_title(),
            body=self.new_website_body(),
            template=(
                clean_value(issue_repository.get("standalone_website_template"))
                or DEFAULT_STANDALONE_ISSUE_TEMPLATE
            ),
            labels=[
                clean_value(label)
                for label in issue_repository.get("labels", [])
                if clean_value(label)
            ],
            projects=[
                clean_value(project)
                for project in issue_repository.get("projects", [])
                if clean_value(project)
            ],
        )

    def website_body(self, row: pd.Series | dict[str, Any]) -> str:
        issue_title = build_standalone_issue_title(row)
        website_id = clean_value(row.get("ID", ""))
        website_url = standalone_website_source_url(row)
        website_platform = clean_value(row.get("Website Platform", ""))
        institution_group = clean_value(row.get("__institution_group", "")) or (
            institution_label_for_standalone_website(self.institution_map, row)
        )
        date_accessioned = clean_value(row.get("Date Accessioned", ""))
        updated_at = clean_value(row.get("Updated At", ""))
        admin_note = clean_value(row.get("Admin Note", ""))
        lines = [
            f"# {issue_title}",
            "",
            markdown_link_line(
                "Standalone website record",
                website_id or "Not provided",
                harvest_record_url(website_id),
            ),
            markdown_link_line(
                "Catalog page",
                website_id or "Not provided",
                standalone_catalog_url(website_id),
            ),
            markdown_link_line(
                "Website URL",
                website_url or "Not provided",
                website_url or None,
            ),
            f"- Website platform: {website_platform or 'Not provided'}",
            f"- Institution group: {institution_group or OTHER_INSTITUTION_LABEL}",
            f"- Date accessioned: {date_accessioned or 'Not provided'}",
            f"- Updated at: {updated_at or 'Not provided'}",
            f"- Standalone Websites CSV: {self.websites_path}",
        ]
        if admin_note:
            lines.append(f"- Admin note: {admin_note}")
        lines.extend(
            [
                "",
                issue_task_marker_for_key(standalone_issue_task_key(row)),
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

    def new_website_body(self) -> str:
        issue_title = build_new_standalone_website_issue_title()
        lines = [
            f"# {issue_title}",
            "",
            markdown_link_line(
                "Standalone websites harvest record",
                "harvest_standalone_websites",
                harvest_record_url("harvest_standalone_websites"),
            ),
            f"- Standalone Websites CSV: {self.websites_path}",
            "",
            issue_task_marker_for_key(new_standalone_website_issue_task_key()),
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

    def find_issue(
        self,
        task_key: str,
        issue_repository: dict[str, Any],
    ) -> dict[str, str] | None:
        cleaned_task_key = clean_value(task_key)
        if not cleaned_task_key:
            return None
        return self.issues_in(issue_repository).get(cleaned_task_key)

    def issues_in(self, issue_repository: dict[str, Any]) -> dict[str, dict[str, str]]:
        if not lookup_existing_issues_enabled(issue_repository):
            return {}
        repository_slug = issue_repository_slug(issue_repository)
        if not repository_slug:
            return {}
        if repository_slug not in self._issues:
            self._issues[repository_slug] = fetch_issues(
                issue_repository,
                repository_slug,
            )
        return self._issues[repository_slug]


def build_issue_url(
    row: pd.Series | dict[str, Any],
    issue_repository: dict[str, Any],
    template: str = "",
    issue_type: str = "",
) -> str:
    labels = [
        clean_value(label) for label in issue_repository.get("labels", []) if clean_value(label)
    ]
    issue_label = issue_kind(row, issue_type)
    if issue_label and issue_label not in labels:
        labels.append(issue_label)

    projects = [
        clean_value(project)
        for project in issue_repository.get("projects", [])
        if clean_value(project)
    ]
    return build_prefilled_issue_url(
        issue_repository,
        title=build_issue_title(row, issue_type),
        body=build_issue_body(row, issue_type),
        template=(
            clean_value(template)
            or clean_value(issue_repository.get("template"))
            or "harvest-task.md"
        ),
        labels=labels,
        projects=projects,
    )


def build_prefilled_issue_url(
    issue_repository: dict[str, Any],
    *,
    title: str,
    body: str,
    template: str = "",
    labels: list[str] | None = None,
    projects: list[str] | None = None,
) -> str:
    issues_new_url = clean_value(issue_repository.get("issues_new_url"))
    if not issues_new_url:
        return "#"

    query_params = {
        "title": title,
        "body": body,
    }

    cleaned_template = clean_value(template)
    if cleaned_template:
        query_params["template"] = cleaned_template

    cleaned_labels = list(
        dict.fromkeys(clean_value(label) for label in (labels or []) if clean_value(label))
    )
    if cleaned_labels:
        query_params["labels"] = ",".join(cleaned_labels)

    cleaned_projects = list(
        dict.fromkeys(clean_value(project) for project in (projects or []) if clean_value(project))
    )
    if cleaned_projects:
        query_params["projects"] = ",".join(cleaned_projects)

    return f"{issues_new_url}?{urlencode(query_params)}"


def build_issue_title(row: pd.Series | dict[str, Any], issue_type: str = "") -> str:
    return f"[{issue_prefix(row, issue_type)}] {issue_display_name(row)}"


def build_issue_body(row: pd.Series | dict[str, Any], issue_type: str = "") -> str:
    issue_title = build_issue_title(row, issue_type)
    due_date = issue_due_date(row, issue_type)
    harvest_record_id = clean_value(row.get("ID", ""))
    harvest_record_line = markdown_link_line(
        "Harvest record",
        harvest_record_id or "Not provided",
        harvest_record_url(harvest_record_id),
    )
    identifier_line = build_identifier_markdown_line(row)
    lines = [
        f"# {issue_title}",
        "",
        harvest_record_line,
        identifier_line,
        f"- Due date: {due_date}",
        f"- Last harvested: {clean_value(row.get('Last Harvested', '')) or 'Not yet harvested'}",
        "",
        issue_task_marker(row, issue_type),
        "",
        "## Notes",
        "",
    ]
    return "\n".join(lines)


def issue_prefix(row: pd.Series | dict[str, Any], issue_type: str = "") -> str:
    return "Review due" if issue_kind(row, issue_type) == "review" else "Harvest Due"


def issue_display_name(row: pd.Series | dict[str, Any]) -> str:
    display_name = build_display_name(row)
    return (
        re.sub(r"^\s*Harvest record for\s+", "", display_name, flags=re.IGNORECASE) or display_name
    )


def issue_kind(row: pd.Series | dict[str, Any], issue_type: str = "") -> str:
    normalized_issue_type = clean_value(issue_type).lower()
    if normalized_issue_type in {"harvest", "review"}:
        return normalized_issue_type
    return "review" if is_review_issue(row) else "harvest"


def issue_task_key(row: pd.Series | dict[str, Any], issue_type: str = "") -> str:
    task_id = clean_value(row.get("ID", "")) or issue_display_name(row)
    return f"{issue_kind(row, issue_type)}:{task_id}:{issue_due_date(row, issue_type)}"


def issue_task_marker(row: pd.Series | dict[str, Any], issue_type: str = "") -> str:
    return issue_task_marker_for_key(issue_task_key(row, issue_type))


def issue_task_marker_for_key(task_key: str) -> str:
    cleaned_task_key = clean_value(task_key)
    if not cleaned_task_key:
        return ""
    return f"<!-- {ISSUE_TASK_MARKER_PREFIX}: {cleaned_task_key} -->"


def standalone_issue_task_key(row: pd.Series | dict[str, Any]) -> str:
    website_id = clean_value(row.get("ID", "")) or build_display_name(row)
    return f"standalone:{website_id}"


def new_standalone_website_issue_task_key() -> str:
    return "standalone:add-new-website"


def build_standalone_issue_title(row: pd.Series | dict[str, Any]) -> str:
    return f"[Standalone Website] {build_display_name(row)}"


def build_new_standalone_website_issue_title() -> str:
    return "[Standalone Website] Add new website"


def is_review_issue(row: pd.Series | dict[str, Any]) -> bool:
    return clean_value(row.get("Review Date", "")) != ""


def issue_due_date(row: pd.Series | dict[str, Any], issue_type: str = "") -> str:
    if issue_kind(row, issue_type) == "review":
        return (
            first_non_empty(
                row.get("Review Date", ""),
                row.get("Tag Due Date", ""),
                row.get("Due Date", ""),
            )
            or "No review date"
        )
    return clean_value(row.get("Due Date", "")) or "No schedule"


def markdown_link_line(label: str, text: str, url: str | None) -> str:
    cleaned_text = clean_value(text) or "Not provided"
    if url:
        return f"- {label}: [{cleaned_text}]({url})"
    return f"- {label}: {cleaned_text}"


def build_identifier_markdown_line(row: pd.Series | dict[str, Any]) -> str:
    identifiers = extract_identifier_values(clean_value(row.get("Identifier", "")))
    if not identifiers:
        return "- Identifier: None"

    links = [f"[{identifier}]({geoportal_resource_url(identifier)})" for identifier in identifiers]
    return f"- Identifier: {', '.join(links)}"


def fetch_issues(
    issue_repository: dict[str, Any],
    repository_slug: str,
) -> dict[str, dict[str, str]]:
    owner, repo = repository_slug.split("/", 1)
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "harvest-task-dashboard",
    }
    token = issue_repository_token(issue_repository)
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
                body = clean_value(issue.get("body", ""))
                task_key = extract_issue_task_key(body)
                if not task_key or task_key in issue_index:
                    continue

                html_url = clean_value(issue.get("html_url", ""))
                if not html_url:
                    continue

                issue_index[task_key] = {
                    "html_url": html_url,
                    "number": clean_value(issue.get("number", "")),
                    "state": clean_value(issue.get("state", "")),
                }

            if len(issues) < 100:
                break
            page += 1
    except requests.RequestException:
        return {}

    return issue_index


def lookup_existing_issues_enabled(issue_repository: dict[str, Any]) -> bool:
    raw_value = clean_value(issue_repository.get("lookup_existing_issues", ""))
    return raw_value.lower() in {"1", "true", "yes", "on"}


def issue_repository_slug(issue_repository: dict[str, Any]) -> str:
    configured_repository = clean_value(issue_repository.get("repository", ""))
    if configured_repository:
        return configured_repository.strip("/")

    issues_new_url = clean_value(issue_repository.get("issues_new_url", ""))
    match = re.search(r"github\.com/([^/]+/[^/]+)/issues/new/?$", issues_new_url)
    if not match:
        return ""
    return match.group(1)


def issue_repository_token(issue_repository: dict[str, Any]) -> str:
    configured_env = clean_value(issue_repository.get("token_env", ""))
    candidate_envs = (
        [configured_env] if configured_env else ["GITHUB_TOKEN", "GEOBTAA_PROJECTS_TOKEN"]
    )
    for env_name in candidate_envs:
        token = os.environ.get(env_name, "").strip()
        if token:
            return token
    return ""


def extract_issue_task_key(issue_body: str) -> str:
    match = re.search(
        rf"<!--\s*{ISSUE_TASK_MARKER_PREFIX}:\s*(.*?)\s*-->",
        clean_value(issue_body),
        flags=re.IGNORECASE,
    )
    if not match:
        return ""
    return clean_value(match.group(1))
