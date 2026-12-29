"""Check the Collection Cycles file and the page for editing it."""

from datetime import date

from fastapi import HTTPException
import pytest

from dashboard import collection_cycles as cycles_file
from routers import collection_cycles as page
from tests.page_helpers import get

FALL = {
    "title": "Fall",
    "start": "2026-07-01",
    "end": "2026-12-31",
    "focus_areas": [
        {
            "title": "Maps",
            "period": "August 2026",
            "status": "active",
            "items": ["✓ Review.", "Fix."],
            "workstreams": [
                {"title": "Cohort 2", "status": "complete"},
                {"title": "Cohort 3", "status": "active", "period": "October 2026"},
            ],
        },
        {"title": "New members", "status": "complete"},
    ],
}
SPRING = {**FALL, "title": "Spring", "start": "2027-01-01", "end": "2027-06-30"}


@pytest.fixture
def saved(tmp_path, monkeypatch):
    path = tmp_path / "collection_cycles.json"
    monkeypatch.setattr(cycles_file, "CYCLES_PATH", path)
    cycles_file.save_cycles([FALL], path)
    return path


def test_the_dates_decide_which_cycle_is_current() -> None:
    cycles = [FALL, SPRING]

    def timing(day):
        return [cycles_file.cycle_timing(cycle, cycles, day) for cycle in cycles]

    assert timing(date(2026, 12, 31)) == ["current", "next"]
    assert timing(date(2027, 1, 1)) == ["past", "current"]
    # The last cycle stays up until another one is added.
    assert cycles_file.current_cycle([FALL], date(2027, 3, 1)) == FALL


def test_the_next_cycle_starts_when_the_last_one_ends() -> None:
    spring = cycles_file.next_cycle([FALL])
    assert (spring["title"], spring["start"], spring["end"]) == (
        "Collection Cycles — Q1-Q2 2027",
        "2027-01-01",
        "2027-06-30",
    )
    assert cycles_file.next_cycle([SPRING])["end"] == "2027-12-31"
    # A new cycle is as long as the last one.
    winter = {**SPRING, "end": "2027-03-31"}
    after = cycles_file.next_cycle([FALL, winter])
    assert (after["title"], after["end"]) == ("Collection Cycles — Q2 2027", "2027-06-30")
    assert cycles_file.date_range(spring) == "January-June 2027"


def test_only_unfinished_work_is_carried_over() -> None:
    [maps] = cycles_file.unfinished_areas(FALL)
    assert maps["items"] == ["Fix."]
    assert [part["title"] for part in maps["workstreams"]] == ["Cohort 3"]
    assert "period" not in maps and "period" not in maps["workstreams"][0]


def test_saving_adds_a_cycle_and_keeps_the_others(saved) -> None:
    result = page.save_collection_cycle({**SPRING}, "", page.file_version())
    cycles = cycles_file.load_cycles(saved)
    assert [cycle["title"] for cycle in cycles] == ["Fall", "Spring"]

    changed = {**SPRING, "title": "Winter", "start": "2027-01-15"}
    page.save_collection_cycle(changed, result["start"], result["version"])
    cycles = cycles_file.load_cycles(saved)
    assert [cycle["title"] for cycle in cycles] == ["Fall", "Winter"]
    assert cycles[0]["focus_areas"] == cycles_file.clean_cycle(FALL)["focus_areas"]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"start": "2026-12-01"}, "overlap"),
        ({"end": "2026-01-01"}, "after its start date"),
        ({"end": ""}, "needs a start date"),
        ({"focus_areas": []}, "at least one focus area"),
        ({"focus_areas": [{"goal": "No title"}]}, "needs a title"),
    ],
)
def test_a_problem_is_explained_and_nothing_is_saved(saved, change, message) -> None:
    before = saved.read_bytes()
    with pytest.raises(HTTPException, match=message):
        page.save_collection_cycle({**SPRING, **change}, "", page.file_version())
    assert saved.read_bytes() == before


def test_saving_stops_if_the_file_changed_since_the_page_opened(saved) -> None:
    version = page.file_version()
    cycles_file.save_cycles([FALL, SPRING], saved)
    with pytest.raises(HTTPException) as problem:
        page.save_collection_cycle({**FALL}, "2026-07-01", version)
    assert problem.value.status_code == 409


def test_the_pages_open_with_the_saved_cycles(saved) -> None:
    status, _, html = get("/collection-cycles")
    assert status == 200
    assert "July-December 2026 (current)" in html
    status, _, html = get("/collection-priorities")
    assert status == 200 and "Cohort 3" in html
