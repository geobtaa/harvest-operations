"""Decide which portals' records to hold, and which portals a person should review.

Outages are counted from the dated reports in ``reports/<source>/`` and people's
choices are kept in ``registry/portal_decisions.csv``. Both are tracked by Git, so
the result does not depend on whose computer runs the harvest.
"""

import re
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import pandas as pd

from utils.harvester_helpers import first_non_empty, read_csv_rows
from utils.registry_uploads import (
    active_registry_rows,
    item_rows_for_registry,
    load_primary_registry,
)


REVIEW_AFTER_FAILURES = 3
REVIEW_AFTER_DAYS = 30
LARGE_DROP_SHARE = 0.25

NOT_REACHED = "not reached"
LARGE_DROP = "large drop"
NOT_LISTED = "not listed"

TEMPORARY = "temporary"
MOVED = "moved"
RETIRED = "retired"
ACCEPT_DROP = "accept_drop"
DECISIONS = (TEMPORARY, MOVED, RETIRED, ACCEPT_DROP)

DECISION_FIELDS = [
    "Source",
    "Code",
    "Decision",
    "Decided On",
    "Endpoint URL",
    "New Endpoint URL",
    "Accepted Records",
]


@dataclass
class PortalHoldPlan:
    """Records to keep for one harvest, grouped by portal code."""

    holds: dict[str, dict] = field(default_factory=dict)
    applied_decisions: list[dict] = field(default_factory=list)
    decisions_path: str = ""
    unlisted_rows: list[dict] = field(default_factory=list)

    @property
    def held_ids(self) -> set[str]:
        return {record_id for hold in self.holds.values() for record_id in hold["ids"]}

    def finish(self) -> None:
        """Clear one-time decisions after the harvest that used them."""
        for decision in self.applied_decisions:
            clear_applied_decision(self.decisions_path, decision)


def portal_code(row: dict) -> str:
    return first_non_empty(row.get("Code", ""), row.get("ID", ""))


# Decisions


def read_portal_decisions(path: str) -> list[dict]:
    return [
        {name: str(row.get(name) or "").strip() for name in DECISION_FIELDS}
        for row in read_csv_rows(str(path or ""))
    ]


def write_portal_decisions(path: str, rows: list[dict]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    ordered = sorted(rows, key=lambda row: (row["Source"], row["Code"]))
    pd.DataFrame(ordered, columns=DECISION_FIELDS).to_csv(target, index=False, encoding="utf-8")


def load_portal_decisions(path: str, source: str) -> dict[str, dict]:
    """Return one source's decisions by portal code."""
    return {
        row["Code"]: row for row in read_portal_decisions(path) if row["Source"] == source
    }


def save_portal_decision(
    path: str,
    source: str,
    code: str,
    decision: str,
    *,
    endpoint_url: str = "",
    new_endpoint_url: str = "",
    accepted_records: int | None = None,
    decided_on: date | None = None,
) -> dict:
    """Record one choice, replacing the portal's earlier choice."""
    if decision not in DECISIONS:
        raise ValueError(f"Unknown decision: {decision}")
    rows = read_portal_decisions(path)
    earlier = next(
        (row for row in rows if (row["Source"], row["Code"]) == (source, code)), {}
    )
    if decision != MOVED:
        # An earlier address correction still applies after a later choice.
        endpoint_url = earlier.get("Endpoint URL", "")
        new_endpoint_url = earlier.get("New Endpoint URL", "")
    row = {
        "Source": source,
        "Code": code,
        "Decision": decision,
        "Decided On": (decided_on or date.today()).isoformat(),
        "Endpoint URL": endpoint_url,
        "New Endpoint URL": new_endpoint_url,
        "Accepted Records": "" if accepted_records is None else str(accepted_records),
    }
    write_portal_decisions(path, [other for other in rows if other is not earlier] + [row])
    return row


def delete_portal_decision(path: str, source: str, code: str) -> bool:
    rows = read_portal_decisions(path)
    kept = [row for row in rows if (row["Source"], row["Code"]) != (source, code)]
    if len(kept) == len(rows):
        return False
    write_portal_decisions(path, kept)
    return True


def clear_applied_decision(path: str, decision: dict) -> None:
    rows = read_portal_decisions(path)
    # Leave the row alone if someone changed it while the harvest was running.
    if decision not in rows:
        return
    rows.remove(decision)
    if decision["New Endpoint URL"]:
        rows.append({**decision, "Decision": MOVED, "Accepted Records": ""})
    write_portal_decisions(path, rows)


def is_retired_portal(row: dict, decisions: dict[str, dict]) -> bool:
    return decisions.get(portal_code(row), {}).get("Decision") == RETIRED


def apply_moved_endpoints(rows: list[dict], decisions: dict[str, dict]) -> list[dict]:
    """Use the corrected address until the harvest record itself has been updated."""
    updated = []
    for row in rows:
        decision = decisions.get(portal_code(row), {})
        current_url = str(row.get("Endpoint URL") or "").strip()
        if decision.get("New Endpoint URL") and current_url == decision["Endpoint URL"]:
            row = {**row, "Endpoint URL": decision["New Endpoint URL"]}
        updated.append(row)
    return updated


def new_address_status(decision: dict, listed_url: str, latest_run: dict) -> str:
    """Say how far a corrected Endpoint URL has got on its way to GBL Admin."""
    new_url = decision.get("New Endpoint URL", "")
    if not new_url or decision["Decision"] == RETIRED:
        return ""
    if listed_url == new_url:
        return "in_list"
    if listed_url and listed_url != decision["Endpoint URL"]:
        return "unused"
    if str(latest_run.get("Endpoint URL") or "").strip() != new_url:
        return "waiting"
    return "ready" if latest_run.get("Harvest Run") == "success" else "failed"


# Holding records during a harvest


def failed_portal_codes(report_rows: list[dict]) -> set[str]:
    return {row["Code"] for row in report_rows if row["Harvest Run"] == "error"}


def reached_harvest_records(
    harvest_record_df: pd.DataFrame,
    report_rows: list[dict],
    decisions: dict[str, dict],
) -> pd.DataFrame:
    """Drop unreached and retired portals so their Last Harvested date is not updated."""
    if harvest_record_df.empty:
        return harvest_record_df
    failed = failed_portal_codes(report_rows)
    rows = [
        row
        for row in apply_moved_endpoints(harvest_record_df.to_dict("records"), decisions)
        if portal_code(row) not in failed and not is_retired_portal(row, decisions)
    ]
    return pd.DataFrame(rows, columns=harvest_record_df.columns)


def plan_portal_holds(
    report_rows: list[dict],
    current_primary_csv: str,
    primary_registry_csv: str,
    decisions: dict[str, dict] | None = None,
    decisions_path: str = "",
    check_unlisted: bool = False,
) -> PortalHoldPlan:
    """Find missing records that must stay published until a person decides.

    ``check_unlisted`` also covers portals that are in the registry but not in the
    harvest list. Leave it off for test runs, which use only part of the list.
    """
    decisions = decisions or {}
    plan = PortalHoldPlan(decisions_path=decisions_path)
    if not Path(primary_registry_csv).exists():
        return plan

    current = item_rows_for_registry(
        pd.read_csv(current_primary_csv, dtype=str, keep_default_na=False)
    )
    registry = active_registry_rows(
        item_rows_for_registry(load_primary_registry(Path(primary_registry_csv)))
    )
    current_ids = set(current["ID"].str.strip())
    registry_ids = set(registry["ID"])
    new_rows = current[~current["ID"].str.strip().isin(registry_ids)]
    new_counts = (
        new_rows["Code"].str.strip().value_counts().to_dict() if "Code" in new_rows else {}
    )
    previous_by_code = registry.groupby("Code")["ID"].agg(set).to_dict()
    failed = failed_portal_codes(report_rows)

    for code in dict.fromkeys(row["Code"] for row in report_rows):
        decision = decisions.get(code, {})
        if decision.get("Decision") == RETIRED:
            continue
        previous = previous_by_code.get(code, set())
        missing = previous - current_ids
        if code in failed:
            if missing:
                plan.holds[code] = {"reason": NOT_REACHED, "ids": missing}
            continue

        found = len(previous) - len(missing) + new_counts.get(code, 0)
        baseline = len(previous)
        accepted = decision.get("Decision") == ACCEPT_DROP
        if accepted:
            baseline = min(baseline, int(decision["Accepted Records"] or 0))
        if missing and baseline and found <= baseline * (1 - LARGE_DROP_SHARE):
            plan.holds[code] = {"reason": LARGE_DROP, "ids": missing}
        elif accepted:
            plan.applied_decisions.append(decision)

    if check_unlisted:
        attempted = {row["Code"] for row in report_rows}
        publishers = registry.groupby("Code")["Publisher"].first()
        for code, previous in previous_by_code.items():
            if not code or code in attempted:
                continue
            retired = decisions.get(code, {}).get("Decision") == RETIRED
            missing = previous - current_ids
            if missing and not retired:
                plan.holds[code] = {"reason": NOT_LISTED, "ids": missing}
            plan.unlisted_rows.append(
                {
                    "Code": code,
                    "Title": publishers[code],
                    "Identifier": code,
                    "Harvest Run": RETIRED if retired else NOT_LISTED,
                    "Harvest Message": "This portal is not in the harvest list.",
                    "Total Records Found": 0,
                }
            )
    return plan


# Review list


def load_report_history(report_dir: Path, source: str) -> list[tuple[date, list[dict]]]:
    """Load regular dated reports, oldest first. Test and review reports are ignored."""
    pattern = re.compile(rf"^(\d{{4}}-\d{{2}}-\d{{2}})_{re.escape(source)}_report\.csv$")
    history = []
    for path in sorted(report_dir.glob("*.csv")):
        match = pattern.match(path.name)
        if match:
            rows = [row for row in read_csv_rows(str(path)) if row.get("Code") != "TOTAL"]
            history.append((date.fromisoformat(match.group(1)), rows))
    return history


def summarize_portals(
    source: str,
    report_dir: Path,
    primary_registry_csv: str,
    decisions: dict[str, dict],
    endpoints: dict[str, str] | None = None,
    today: date | None = None,
) -> list[dict]:
    """Describe every portal in the reports and flag those that need a decision."""
    today = today or date.today()
    endpoints = endpoints or {}
    record_counts: dict[str, int] = {}
    if Path(primary_registry_csv).exists():
        registry = item_rows_for_registry(load_primary_registry(Path(primary_registry_csv)))
        record_counts = registry["Code"].value_counts().to_dict()

    runs_by_code: dict[str, list[tuple[date, dict]]] = {}
    history = load_report_history(report_dir, source)
    for run_date, rows in history:
        by_code: dict[str, dict] = {}
        for row in rows:
            code = str(row.get("Code") or "").strip()
            # When one code covers several addresses, any failure counts.
            if code and by_code.get(code, {}).get("Harvest Run") != "error":
                by_code[code] = row
        for code, row in by_code.items():
            runs_by_code.setdefault(code, []).append((run_date, row))

    portals = []
    for code, runs in runs_by_code.items():
        decision = decisions.get(code, {})
        choice = decision.get("Decision", "")
        decided_on = date.fromisoformat(decision["Decided On"]) if decision else None

        failures = []
        # A portal absent from the newest report has left the harvest list.
        current = runs[-1][0] == history[-1][0]
        for run_date, row in reversed(runs) if current else ():
            if row.get("Harvest Run") == NOT_LISTED:
                continue
            if row.get("Harvest Run") != "error":
                break
            if choice == MOVED and run_date <= decided_on:
                break
            failures.append(run_date)
        _, latest = runs[-1]
        held = int(latest.get("Records Held") or 0)
        large_drop = current and latest.get("Hold Reason") == LARGE_DROP
        unlisted = current and latest.get("Hold Reason") == NOT_LISTED
        problem = (
            NOT_LISTED
            if unlisted
            else LARGE_DROP
            if large_drop
            else NOT_REACHED
            if failures
            else ""
        )

        long_outage = (
            len(failures) >= REVIEW_AFTER_FAILURES
            and (today - failures[-1]).days >= REVIEW_AFTER_DAYS
        )
        snoozed = choice == TEMPORARY and (today - decided_on).days < REVIEW_AFTER_DAYS
        settled = choice in (RETIRED, ACCEPT_DROP)
        records = record_counts.get(code, 0)
        worked = [run_date for run_date, row in runs if row.get("Harvest Run") == "success"]
        portals.append(
            {
                "source": source,
                "code": code,
                "title": latest.get("Title", ""),
                "problem": problem,
                "address_status": new_address_status(decision, endpoints.get(code, ""), latest),
                "needs_review": (problem == NOT_LISTED or large_drop or long_outage)
                and not snoozed and not settled,
                "failures": len(failures),
                "failing_since": failures[-1].isoformat() if failures else "",
                "last_worked": worked[-1].isoformat() if worked else "",
                "error": latest.get("Harvest Message", "") if problem == NOT_REACHED else "",
                "records": records,
                "found": max(records - held, 0) if large_drop else None,
                "endpoint_url": first_non_empty(
                    decision.get("New Endpoint URL", ""), endpoints.get(code, "")
                ),
                "new_endpoint_url": decision.get("New Endpoint URL", ""),
                "decision": choice,
                "decided_on": decision.get("Decided On", ""),
            }
        )
    return sorted(portals, key=lambda portal: (-portal["records"], portal["code"]))
