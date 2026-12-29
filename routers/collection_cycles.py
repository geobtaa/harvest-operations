"""The Collection Cycles page, and the page for editing it."""

from datetime import date
import hashlib

from fastapi import APIRouter, Body, HTTPException, Request
from fastapi.responses import HTMLResponse

from dashboard import collection_cycles as cycles_file
from dashboard.build_pages_site import render_collection_cycle_page
from routers.harvester_pages import templates

router = APIRouter()


def file_version() -> str:
    """Identify the saved file, to notice when it changes while someone is editing."""
    path = cycles_file.CYCLES_PATH
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else ""


def find_cycle(cycles: list[dict], start: str) -> dict:
    for cycle in cycles:
        if cycle["start"] == start:
            return cycle
    raise HTTPException(status_code=404, detail="That collection cycle was not found.")


@router.get("/collection-priorities", response_class=HTMLResponse)
def collection_priorities(cycle: str = ""):
    cycles = cycles_file.load_cycles(cycles_file.CYCLES_PATH)
    if not cycles:
        raise HTTPException(
            status_code=404, detail="Collection priorities are not configured."
        )
    chosen = find_cycle(cycles, cycle) if cycle else cycles_file.current_cycle(cycles)
    return HTMLResponse(render_collection_cycle_page(chosen, back_href="/"))


@router.get("/collection-cycles", response_class=HTMLResponse)
def edit_collection_cycles(request: Request, cycle: str = ""):
    """Edit the current cycle, the one that starts on the given date, or a new one."""
    version = file_version()
    cycles = cycles_file.load_cycles(cycles_file.CYCLES_PATH)
    adding = cycle == "new" or not cycles
    if adding:
        chosen = cycles_file.next_cycle(cycles)
    else:
        chosen = (
            find_cycle(cycles, cycle) if cycle else cycles_file.current_cycle(cycles)
        )
    return templates.TemplateResponse(
        request,
        "collection_cycles.html",
        {
            "cycles": [
                {
                    "start": item["start"],
                    "dates": cycles_file.date_range(item),
                    "timing": cycles_file.cycle_timing(item, cycles),
                }
                for item in cycles
            ],
            "adding": adding,
            "chosen": chosen,
            "dates": cycles_file.date_range(chosen),
            "previous_dates": cycles_file.date_range(cycles[-1]) if cycles else "",
            "unfinished": (
                cycles_file.unfinished_areas(cycles[-1]) if adding and cycles else []
            ),
            "statuses": cycles_file.STATUSES,
            "done_mark": cycles_file.DONE_MARK,
            "version": version,
        },
    )


@router.post("/collection-cycles")
def save_collection_cycle(
    cycle: dict = Body(...), original_start: str = Body(""), version: str = Body("")
):
    """Save one cycle. An empty original start date means that the cycle is new."""
    if version != file_version():
        raise HTTPException(
            status_code=409,
            detail="The saved cycles changed after you opened this page. "
            "Copy any new text, then reload the page and enter it again.",
        )
    cycles = cycles_file.load_cycles(cycles_file.CYCLES_PATH)
    if original_start:
        cycles.remove(find_cycle(cycles, original_start))
    today = date.today()
    cycle["last_updated"] = f"{today:%B} {today.day}, {today.year}"
    try:
        cycles_file.save_cycles([*cycles, cycle], cycles_file.CYCLES_PATH)
    except (ValueError, AttributeError, TypeError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"start": cycle["start"], "version": file_version()}
