"""Read and change the Collection Cycles in collection_cycles.json.

GitHub also uses this file to build the live site. It has only Jinja installed there.
"""

from __future__ import annotations

import calendar
from datetime import date, timedelta
import json
from pathlib import Path

CYCLES_PATH = Path(__file__).resolve().parent / "collection_cycles.json"
STATUSES = ("planned", "active", "waiting", "complete")
# An item that starts with this mark is finished.
DONE_MARK = "✓ "
TITLE_START = "Collection Cycles — "


def load_cycles(path: Path = CYCLES_PATH) -> list[dict]:
    """Return every cycle, oldest first."""
    if not path.is_file():
        return []
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("cycles"), list):
        raise ValueError(f"{path} must have a list of cycles")
    return check_cycles(data["cycles"])


def save_cycles(cycles: list[dict], path: Path = CYCLES_PATH) -> None:
    text = json.dumps({"cycles": check_cycles(cycles)}, indent=2, ensure_ascii=False)
    path.write_text(text + "\n", encoding="utf-8")


def check_cycles(cycles: list[dict]) -> list[dict]:
    """Tidy the cycles and put them in order, or explain what is wrong."""
    cycles = sorted(
        (clean_cycle(cycle) for cycle in cycles), key=lambda cycle: cycle["start"]
    )
    for earlier, later in zip(cycles, cycles[1:]):
        if later["start"] <= earlier["end"]:
            raise ValueError(
                f"The dates of {earlier['title']} and {later['title']} overlap. "
                "Change the start or end date."
            )
    return cycles


def clean_cycle(cycle: dict) -> dict:
    """Keep the known fields that have something in them, in a steady order."""
    title = _text(cycle, "title")
    if not title:
        raise ValueError("The cycle needs a title.")
    try:
        start = date.fromisoformat(_text(cycle, "start"))
        end = date.fromisoformat(_text(cycle, "end"))
    except ValueError:
        raise ValueError(f"{title} needs a start date and an end date.") from None
    if end <= start:
        raise ValueError(f"The end date of {title} must be after its start date.")
    areas = [_clean_area(area, "focus area") for area in cycle.get("focus_areas") or []]
    if not areas:
        raise ValueError(f"{title} needs at least one focus area.")
    return {
        "title": title,
        "start": start.isoformat(),
        "end": end.isoformat(),
        **_filled(cycle, "last_updated", "introduction"),
        "focus_areas": areas,
    }


def _clean_area(area: dict, kind: str) -> dict:
    title = _text(area, "title")
    if not title:
        raise ValueError(f"Every {kind} needs a title.")
    status = _text(area, "status").lower()
    if status and status not in STATUSES:
        raise ValueError(
            f"The status of {title} must be one of: {', '.join(STATUSES)}."
        )
    cleaned = {"title": title, **_filled(area, "period")}
    if status:
        cleaned["status"] = status
    cleaned.update(_filled(area, "goal"))
    items = [" ".join(str(item).split()) for item in area.get("items") or []]
    items = [item for item in items if item and item != DONE_MARK.strip()]
    if items:
        cleaned["items"] = items
    parts = [
        _clean_area(part, "part of a focus area")
        for part in area.get("workstreams") or []
    ]
    if parts:
        cleaned["workstreams"] = parts
    cleaned.update(_filled(area, "outcome"))
    return cleaned


def _text(source: dict, field: str) -> str:
    return " ".join(str(source.get(field) or "").split())


def _filled(source: dict, *fields: str) -> dict:
    return {field: _text(source, field) for field in fields if _text(source, field)}


def date_range(cycle: dict) -> str:
    """Write the dates out by month, such as July-December 2026."""
    start, end = date.fromisoformat(cycle["start"]), date.fromisoformat(cycle["end"])
    first = f"{start:%B}" if start.year == end.year else f"{start:%B %Y}"
    return f"{first}-{end:%B %Y}"


def current_cycle(cycles: list[dict], today: date | None = None) -> dict | None:
    """Return the latest cycle that has started, or the first one if none has."""
    day = (today or date.today()).isoformat()
    started = [cycle for cycle in cycles if cycle["start"] <= day]
    return started[-1] if started else next(iter(cycles), None)


def cycle_timing(cycle: dict, cycles: list[dict], today: date | None = None) -> str:
    """Say whether a cycle is current, next, or past."""
    current = current_cycle(cycles, today)
    if cycle["start"] == current["start"]:
        return "current"
    return "past" if cycle["start"] < current["start"] else "next"


def group_cycles(cycles: list[dict], today: date | None = None) -> list[dict]:
    """Put the cycles in reading order: current, next, then past, with the newest past first."""
    groups = [
        {
            "timing": cycle_timing(cycle, cycles, today),
            "name": cycle["title"].removeprefix(TITLE_START),
            "dates": date_range(cycle),
            "cycle": cycle,
        }
        for cycle in cycles
    ]
    past = [group for group in groups if group["timing"] == "past"]
    return [group for group in groups if group["timing"] != "past"] + past[::-1]


def next_cycle(cycles: list[dict], today: date | None = None) -> dict:
    """Start the cycle that follows the last one, for as many months, with no focus areas."""
    if cycles:
        last_start = date.fromisoformat(cycles[-1]["start"])
        start = date.fromisoformat(cycles[-1]["end"]) + timedelta(days=1)
        length = (
            start.year - last_start.year
        ) * 12 + start.month - last_start.month or 1
    else:
        day = today or date.today()
        start = date(day.year, 1 if day.month <= 6 else 7, 1)
        length = 6
    months = start.year * 12 + start.month - 1 + length - 1
    year, month = months // 12, months % 12 + 1
    end = date(year, month, calendar.monthrange(year, month)[1])
    first, last = f"Q{(start.month + 2) // 3}", f"Q{(end.month + 2) // 3}"
    quarters = f"{first} {end.year}" if first == last else f"{first}-{last} {end.year}"
    return {
        "title": f"{TITLE_START}{quarters}",
        "start": start.isoformat(),
        "end": end.isoformat(),
        "introduction": cycles[-1].get("introduction", "") if cycles else "",
        "focus_areas": [],
    }


def unfinished_areas(cycle: dict) -> list[dict]:
    """Copy the focus areas that are not complete, without their finished parts and items.

    The old dates are left out, because they belong to the earlier cycle.
    """
    return [
        _unfinished(area)
        for area in cycle["focus_areas"]
        if area.get("status") != "complete"
    ]


def _unfinished(area: dict) -> dict:
    copy = {field: value for field, value in area.items() if field != "period"}
    copy["items"] = [i for i in area.get("items", []) if not i.startswith(DONE_MARK)]
    copy["workstreams"] = [
        _unfinished(part)
        for part in area.get("workstreams", [])
        if part.get("status") != "complete"
    ]
    return copy
