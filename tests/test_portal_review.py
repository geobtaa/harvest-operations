"""Run real harvests against fake portals and check what is held, retired, or listed."""

from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pytest
import requests
from fastapi import HTTPException

from harvesters.arcgis import ArcGISHarvester
from harvesters.ckan import CkanHarvester
from harvesters.socrata import SocrataHarvester
from utils.portal_review import (
    load_portal_decisions,
    save_portal_decision,
    summarize_portals,
)
from utils.registry_uploads import build_retired_portal_upload


HARVESTERS = {
    "arcgis": ArcGISHarvester,
    "ckan": CkanHarvester,
    "socrata": SocrataHarvester,
}
TODAY = date.today()
REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCES = pytest.mark.parametrize("source", HARVESTERS)
# For rules that live entirely in code the harvesters share, one is enough.
ONE_SOURCE = pytest.mark.parametrize("source", ["arcgis"])


class FakePortals:
    """Serve each portal's record numbers, or fail when its value is None."""

    def __init__(self, source, tmp_path, monkeypatch):
        self.source = source
        self.records = {}
        self.fail_after_first_page = set()
        self.requested = []
        self.root = tmp_path
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(requests, "get", self.get)
        monkeypatch.setattr(requests.Session, "get", lambda _, *a, **k: self.get(*a, **k))
        (tmp_path / "websites.csv").write_text(
            "Title,ID,Code,Identifier\nPortal A,a,a,https://a.org\nPortal B,b,b,https://b.org\n"
        )
        (tmp_path / "input.csv").write_text(
            "Title,ID,Identifier,Code,Resource Class,Access Rights,Endpoint URL,Last Harvested\n"
            "Harvest record for A,harvest_a,a,a,Series,Public,https://a.org,2026-01-01\n"
            "Harvest record for B,harvest_b,b,b,Series,Public,https://b.org,2026-01-01\n"
        )
        (tmp_path / "schemas").mkdir()
        (tmp_path / "schemas/distribution_types.yaml").write_text(
            "distribution_types:\n  - key: documentation_external\n    variables: [information]\n"
        )
        (tmp_path / "registry").mkdir()
        self.primary_registry.write_text("ID,Code,Resource Class\n")

    @property
    def primary_registry(self):
        return self.root / "registry/primary.csv"

    @property
    def decisions_path(self):
        return str(self.root / "registry/portal_decisions.csv")

    def get(self, url, params=None, **_):
        self.requested.append(url)
        portal = url.split("//")[1][0]
        numbers = self.records[portal]
        start = (params or {}).get("start", 0)
        if numbers is None or (start and portal in self.fail_after_first_page):
            raise requests.ConnectionError("portal is down")
        response = requests.Response()
        response.status_code = 200
        if self.source == "ckan":
            page = [
                {"id": f"{portal}{n}", "name": f"{portal}{n}", "title": f"Data {n}", "notes": ""}
                for n in numbers
            ][start : start + params["rows"]]
            payload = {"success": True, "result": {"count": len(numbers), "results": page}}
        else:
            identifier = (
                "https://hub.arcgis.com/datasets?id=" if self.source == "arcgis" else "/views/"
            )
            payload = {
                "dataset": [
                    {
                        "title": f"Data {n}",
                        "identifier": f"{identifier}{portal}{n}",
                        "keyword": ["gis", "inland waters"],
                        "landingPage": f"https://{portal}.org/{portal}{n}",
                        "distribution": [{"title": "Shapefile", "accessURL": "https://x.org/x"}],
                    }
                    for n in numbers
                ]
            }
        response.json = lambda: payload
        return response

    def harvest(self, **records):
        self.records = records
        results = HARVESTERS[self.source](
            {
                "input_csv": "input.csv",
                "hub_metadata_csv": "websites.csv",
                "rows": 2,
                "output_primary_csv": f"outputs/{self.source}_primary.csv",
                "output_distributions_csv": f"outputs/{self.source}_distributions.csv",
                "output_report_csv": f"reports/{self.source}/{self.source}_report.csv",
                "primary_registry_csv": str(self.primary_registry),
                "distributions_registry_csv": "registry/distributions.csv",
                "portal_decisions_csv": self.decisions_path,
            }
        ).harvest_pipeline()
        self.summary = results["upload_summary"]
        self.report = read(results["report_csv"]).set_index("Code")
        self.upload = read(self.summary["primary_upload_csv"]).set_index("ID")
        self.output = read(results["primary_csv"])
        return self

    @property
    def registry_ids(self):
        return set(read(self.primary_registry)["ID"])

    def decide(self, code, decision, **details):
        save_portal_decision(self.decisions_path, self.source, code, decision, **details)

    def decisions(self):
        return load_portal_decisions(self.decisions_path, self.source)


def read(path):
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def ids(portal, count):
    return {f"{portal}{n}" for n in range(count)}


@pytest.fixture
def portals(source, tmp_path, monkeypatch):
    return FakePortals(source, tmp_path, monkeypatch)


@SOURCES
def test_unreached_portal_keeps_records_and_last_harvested(portals):
    portals.harvest(a=range(4), b=range(4))
    distributions = read("registry/distributions.csv")
    portals.harvest(a=None, b=range(1, 5))

    assert portals.registry_ids == ids("a", 4) | {"b1", "b2", "b3", "b4"}
    assert set(distributions["friendlier_id"]) >= ids("a", 4)
    assert set(read("registry/distributions.csv")["friendlier_id"]) >= ids("a", 4)
    # Portal B still behaves normally: one record added and one retired.
    assert set(portals.upload.index) == {"harvest_b", "b4", "b0"}
    assert portals.upload.loc["b0", "Publication State"] == "unpublished"
    assert portals.report.loc["a", "Harvest Run"] == "error"
    assert portals.report.loc["a", ["Unpublished Records", "Records Held"]].tolist() == ["0", "4"]
    assert portals.report.loc["b", ["New Records", "Unpublished Records"]].tolist() == ["1", "1"]
    assert portals.summary["held_portals"] == {"a": {"reason": "not reached", "count": 4}}

    # Once it responds again, nothing is new, retired, or held.
    portals.harvest(a=range(4), b=range(1, 5))
    assert set(portals.upload.index) == {"harvest_a", "harvest_b"}
    assert portals.summary["held_portals"] == {}


@pytest.mark.parametrize("source", ["ckan"])
def test_partial_failure_counts_as_unreached(portals):
    portals.harvest(a=range(4), b=range(4))
    portals.fail_after_first_page = {"a"}
    portals.harvest(a=range(10, 14), b=range(4))

    assert portals.registry_ids == ids("a", 4) | ids("b", 4)
    assert not portals.output["ID"].str.startswith("a").any()
    assert portals.report.loc["a", "Records Held"] == "4"


@ONE_SOURCE
@pytest.mark.parametrize("left, is_held", [(4, False), (3, True), (0, True)])
def test_drop_is_held_from_a_quarter_fewer_records(portals, left, is_held):
    # Portal A had five records; adding a new one means 4 + 1, 3 + 0, or 0 + 0 found.
    portals.harvest(a=range(5), b=range(4))
    found = [*range(left), 9] if left == 4 else range(left)
    portals.harvest(a=found, b=range(4))

    assert (portals.report.loc["a", "Hold Reason"] == "large drop") is is_held
    assert portals.summary["retired_count"] == (0 if is_held else 1)
    if is_held:
        assert portals.registry_ids == ids("a", 5) | ids("b", 4)
        # The hold lasts until someone decides.
        portals.harvest(a=found, b=range(4))
        assert portals.summary["retired_count"] == 0


@ONE_SOURCE
def test_accepted_drop_applies_once(portals):
    portals.harvest(a=range(8), b=range(4))
    portals.harvest(a=range(4), b=range(4))
    portals.decide("a", "accept_drop", accepted_records=4)

    # An outage or a further drop is not what was accepted.
    portals.harvest(a=None, b=range(4))
    assert portals.summary["retired_count"] == 0
    portals.harvest(a=range(1), b=range(4))
    assert portals.summary["retired_count"] == 0
    assert portals.decisions()

    portals.harvest(a=range(4), b=range(4))
    assert portals.summary["retired_count"] == 4
    assert portals.registry_ids == ids("a", 4) | ids("b", 4)
    assert portals.decisions() == {}


@SOURCES
def test_retired_portal_is_skipped_and_unpublished(portals):
    portals.harvest(a=range(4), b=range(4))
    portals.decide("a", "retired")
    portals.requested.clear()
    portals.harvest(a=None, b=range(4))

    assert not any("a.org" in url for url in portals.requested)
    assert portals.summary["retired_count"] == 4
    assert portals.registry_ids == ids("b", 4)
    assert "harvest_a" not in portals.upload.index
    assert portals.report.loc["TOTAL", "Harvest Run"] == "success: 1; error: 0; retired: 1"


@SOURCES
def test_retired_portal_upload_needs_no_harvest(portals):
    portals.harvest(a=range(4), b=range(4))
    portals.decide("a", "retired")
    portals.requested.clear()

    def build(codes):
        return build_retired_portal_upload(
            codes,
            source=portals.source,
            primary_registry_path=portals.primary_registry,
            distributions_registry_path=portals.root / "registry/distributions.csv",
            upload_dir=portals.root / "outputs/to_upload",
            retired_resource_class="Web services",
        )

    result = build({"a"})
    upload = read(result["upload_csv"]).set_index("ID")
    assert not portals.requested
    assert (set(upload.index), result["retired_count"]) == (ids("a", 4), 4)
    assert set(upload["Publication State"]) == {"unpublished"}
    assert set(upload.columns) <= set(portals.upload.columns)
    assert portals.registry_ids == ids("b", 4)
    kept = set(read("registry/distributions.csv")["friendlier_id"])
    assert kept & ids("a", 4) == set() and kept >= ids("b", 4)
    assert build({"a"}) is None

    # The next harvest has nothing left to unpublish and does not bring them back.
    portals.harvest(a=range(4), b=range(4))
    assert portals.summary["retired_count"] == 0
    assert portals.registry_ids == ids("b", 4)


@SOURCES
def test_unlisted_portal_is_held_until_retired(portals):
    portals.harvest(a=range(4), b=range(4))
    lines = (portals.root / "input.csv").read_text().splitlines(keepends=True)
    (portals.root / "input.csv").write_text(lines[0] + lines[2])

    portals.harvest(b=range(4))
    assert portals.registry_ids == ids("a", 4) | ids("b", 4)
    assert portals.summary["retired_count"] == 0
    assert portals.report.loc["a", ["Hold Reason", "Records Held"]].tolist() == ["not listed", "4"]
    report_dir = portals.root / "reports" / portals.source
    portal, _ = summarize_portals(
        portals.source, report_dir, str(portals.primary_registry), {}
    )
    assert (portal["problem"], portal["needs_review"]) == ("not listed", True)

    portals.decide("a", "retired")
    portals.harvest(b=range(4))
    assert portals.summary["retired_count"] == 4
    assert portals.report.loc["a", "Unpublished Records"] == "4"
    assert portals.registry_ids == ids("b", 4)
    # The decision is remembered after it has been used.
    assert portals.decisions()["a"]["Decision"] == "retired"


@SOURCES
def test_moved_portal_uses_and_uploads_the_new_address(portals):
    portals.harvest(a=range(4), b=range(4))
    portals.decide(
        "a", "moved", endpoint_url="https://a.org", new_endpoint_url="https://a.new.org"
    )
    # A later choice must not bring back the old address.
    portals.decide("a", "temporary")
    portals.requested.clear()
    portals.harvest(a=range(4), b=range(4))

    assert not any(url.startswith("https://a.org") for url in portals.requested)
    assert portals.report.loc["a", "Endpoint URL"] == "https://a.new.org"
    assert portals.upload.loc["harvest_a", "Endpoint URL"] == "https://a.new.org"
    assert portals.upload.loc["harvest_a", "Last Harvested"] == TODAY.isoformat()


@ONE_SOURCE
def test_same_day_runs_keep_earlier_upload_files(portals):
    portals.harvest(a=range(4), b=range(4))
    first = portals.summary["primary_upload_csv"]
    portals.harvest(a=range(5), b=range(4))

    assert portals.summary["run_number"] == 2
    assert portals.summary["primary_upload_csv"].endswith("_primary_upload_run2.csv")
    assert ids("a", 4) <= set(read(first)["ID"])
    assert "a4" in portals.upload.index


@pytest.mark.parametrize("source", ["arcgis", "socrata"])
def test_keywords_keep_spaces(portals):
    portals.harvest(a=range(1), b=range(1))
    row = portals.output.set_index("ID").loc["a0"]
    assert "inland waters" in row["Keyword"].lower()


def write_reports(directory, outcomes, **extra):
    """Write one report per (days ago, outcome) pair."""
    directory.mkdir(parents=True, exist_ok=True)
    for days_ago, outcome in outcomes:
        run_date = TODAY - timedelta(days=days_ago)
        pd.DataFrame(
            [
                {"Code": "a", "Title": "A", "Harvest Run": outcome, "Harvest Message": "m", **extra},
                {"Code": "TOTAL", "Harvest Run": "success: 0; error: 1"},
            ]
        ).to_csv(directory / f"{run_date}_arcgis_report.csv", index=False)


@pytest.mark.parametrize(
    "outcomes, needs_review, failures",
    [
        ([(40, "error"), (20, "error")], False, 2),
        ([(29, "error"), (20, "error"), (1, "error")], False, 3),
        ([(50, "success"), (30, "error"), (20, "error"), (1, "error")], True, 3),
        ([(60, "error"), (50, "error"), (40, "success"), (1, "error")], False, 1),
        ([(60, "error"), (50, "error"), (40, "error"), (1, "success")], False, 0),
    ],
)
def test_review_starts_after_three_failures_and_thirty_days(
    tmp_path, outcomes, needs_review, failures
):
    write_reports(tmp_path, outcomes)
    [portal] = summarize_portals("arcgis", tmp_path, "missing.csv", {})
    assert (portal["needs_review"], portal["failures"]) == (needs_review, failures)


def test_failing_portal_removed_from_the_list_leaves_review(tmp_path):
    write_reports(tmp_path, [(80, "error"), (40, "error"), (35, "error")])
    (tmp_path / f"{TODAY}_arcgis_report.csv").write_text("Code,Harvest Run\nb,success\n")
    portals = {p["code"]: p for p in summarize_portals("arcgis", tmp_path, "missing.csv", {})}
    assert (portals["a"]["problem"], portals["a"]["needs_review"]) == ("", False)


@pytest.mark.parametrize(
    "choice, days_ago, needs_review",
    [
        ("temporary", 29, False),
        ("temporary", 30, True),
        ("moved", 5, False),
        ("moved", 45, True),
        ("retired", 90, False),
    ],
)
def test_decisions_change_the_review_list(tmp_path, choice, days_ago, needs_review):
    write_reports(tmp_path, [(80, "error"), (40, "error"), (35, "error"), (20, "error")])
    decisions_path = str(tmp_path / "registry/decisions.csv")
    save_portal_decision(
        decisions_path, "arcgis", "a", choice, decided_on=TODAY - timedelta(days=days_ago)
    )
    decisions = load_portal_decisions(decisions_path, "arcgis")
    [portal] = summarize_portals("arcgis", tmp_path, "missing.csv", decisions)
    assert portal["needs_review"] is needs_review


@pytest.mark.parametrize(
    "listed, harvested, outcome, status",
    [
        ("old", "old", "error", "waiting"),
        ("old", "new", "error", "failed"),
        ("old", "new", "success", "ready"),
        ("", "new", "success", "ready"),
        ("new", "new", "success", "in_list"),
        ("other", "new", "success", "unused"),
    ],
)
def test_new_address_status_follows_the_workflow(tmp_path, listed, harvested, outcome, status):
    write_reports(tmp_path, [(0, outcome)], **{"Endpoint URL": harvested})
    path = str(tmp_path / "registry/decisions.csv")
    save_portal_decision(path, "arcgis", "a", "moved", endpoint_url="old", new_endpoint_url="new")
    decisions = load_portal_decisions(path, "arcgis")
    [portal] = summarize_portals("arcgis", tmp_path, "missing.csv", decisions, {"a": listed})
    assert portal["address_status"] == status


@pytest.fixture
def review_root(tmp_path, monkeypatch):
    from routers import portal_review

    monkeypatch.setattr(portal_review, "REPO_ROOT", tmp_path)
    for name in ("config", "inputs", "registry"):
        (tmp_path / name).mkdir()
    for source in HARVESTERS:
        (tmp_path / f"config/{source}.yaml").write_text(
            f"input_csv: inputs/{source}.csv\nhub_metadata_csv: websites.csv\n"
            f"output_primary_csv: outputs/{source}_primary.csv\n"
            f"output_report_csv: reports/{source}/{source}_report.csv\n"
            "portal_decisions_csv: registry/portal_decisions.csv\n"
        )
    (tmp_path / "registry/arcgis_primary_registry.csv").write_text(
        "ID,Code,Resource Class\n" + "".join(f"a{n},a,Web services\n" for n in range(10))
    )
    write_reports(
        tmp_path / "reports/arcgis",
        [(1, "success")],
        **{"Records Held": "6", "Hold Reason": "large drop"},
    )
    return tmp_path


def decide(**choice):
    from routers.portal_review import DecisionRequest, record_decision

    return record_decision(DecisionRequest(source="arcgis", **choice))


def test_review_routes_record_and_undo_a_decision(review_root):
    from routers.portal_review import portal_review, undo_decision

    [portal] = portal_review("arcgis")["portals"]
    assert (portal["needs_review"], portal["records"], portal["found"]) == (True, 10, 4)

    assert decide(code="a", decision="accept_drop")["Accepted Records"] == "4"
    [portal] = portal_review("arcgis")["portals"]
    assert (portal["needs_review"], portal["decision"]) == (False, "accept_drop")

    undo_decision("arcgis", "a")
    assert portal_review("arcgis")["portals"][0]["needs_review"]
    with pytest.raises(HTTPException) as error:
        undo_decision("arcgis", "a")
    assert error.value.status_code == 404


def test_retired_upload_route_uses_only_retired_portals(review_root):
    from routers.portal_review import build_retired_upload

    with pytest.raises(HTTPException) as error:
        build_retired_upload("arcgis")
    assert error.value.status_code == 409

    with (review_root / "registry/arcgis_primary_registry.csv").open("a") as registry:
        registry.write("b0,b,Web services\n")
    decide(code="a", decision="retired")
    result = build_retired_upload("arcgis")
    assert (result["retired_count"], result["portal_count"]) == (10, 1)
    assert set(read(review_root / result["upload_csv"])["ID"]) == ids("a", 10)
    assert set(read(review_root / "registry/arcgis_primary_registry.csv")["ID"]) == {"b0"}


def test_review_list_shows_only_that_harvester(review_root):
    from routers.portal_review import portal_review

    assert len(portal_review("arcgis")["portals"]) == 1
    assert portal_review("socrata")["portals"] == []


@SOURCES
def test_harvester_page_shows_its_own_review_list(source):
    page = (REPO_ROOT / f"static/{source}.html").read_text(encoding="utf-8")
    assert f'<section id="portal-review" data-source="{source}">' in page
    assert 'src="/static/portal-review.js"' in page
    dashboard = (REPO_ROOT / "static/task-dashboard.html").read_text(encoding="utf-8")
    assert 'id="portal-review"' not in dashboard
    # The dashboard shows only a count, taken from the same list.
    assert f': "{source}",' in dashboard
    assert "fetch(`/portal-review/${source}`)" in dashboard


def test_review_routes_check_a_moved_address(review_root):
    def status(**choice):
        with pytest.raises(HTTPException) as error:
            decide(decision="moved", **choice)
        return error.value.status_code

    assert status(code="a", new_endpoint_url="nope") == 422
    assert status(code="zzz", new_endpoint_url="https://new.org") == 404
    # Workflow inputs are not synced, so they can be absent on this computer.
    assert status(code="a", new_endpoint_url="https://new.org") == 409
    (review_root / "inputs/arcgis.csv").write_text("Code,Endpoint URL\na,https://old.org\n")
    assert status(code="a", new_endpoint_url="https://old.org") == 422
    saved = decide(code="a", decision="moved", new_endpoint_url="https://new.org")
    assert (saved["Endpoint URL"], saved["New Endpoint URL"]) == (
        "https://old.org",
        "https://new.org",
    )
