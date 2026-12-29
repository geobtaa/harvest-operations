"""Check the page that harvests one ArcGIS portal by itself."""

from fastapi import HTTPException
import pandas as pd
import pytest

from harvesters.arcgis import ArcGISHarvester
from routers import arcgis_check
from scripts import run_arcgis_review
from tests.page_helpers import get


@pytest.fixture
def lists_folder(monkeypatch, tmp_path):
    def write(name, *records):
        columns = ["ID", "Code", "Title", "Endpoint URL"]
        pd.DataFrame(records, columns=columns).to_csv(tmp_path / f"{name}.csv", index=False)

    write("py-arcgis-hub", ["harvest_05a-01", "05a-01", "Harvest record for Minnesota", "https://a.org/x"])
    write(
        "py-arcgis-hub-ca",
        ["harvest_18b-01", "18b-01", "Set record for Los Angeles", "https://b.org/x"],
        ["harvest_18a-01", "18a-01", "Set record for California", "https://c.org/x"],
    )
    write("py-ckan", ["harvest_1", "1", "Other", "https://d.org/x"])
    monkeypatch.setattr(arcgis_check, "LISTS_FOLDER", tmp_path)
    return tmp_path


def test_page_lists_every_arcgis_portal(lists_folder) -> None:
    status, _, html = get("/arcgis-portal-check")

    assert status == 200
    assert '<option value="py-arcgis-hub:harvest_05a-01">Minnesota (05a-01)</option>' in html
    assert html.index("California (18a-01)") < html.index("Los Angeles (18b-01)")
    assert 'value="py-arcgis-hub-ca:all"' in html
    # The whole regular list belongs on the regular ArcGIS page.
    assert 'value="py-arcgis-hub:all"' not in html
    assert "py-ckan" not in html


def test_page_explains_missing_lists(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(arcgis_check, "LISTS_FOLDER", tmp_path / "missing")
    status, _, html = get("/arcgis-portal-check")
    assert status == 200
    assert "There are no ArcGIS lists on this computer" in html


def test_check_runs_the_chosen_portal(monkeypatch, lists_folder) -> None:
    calls = []
    monkeypatch.setattr(arcgis_check, "stream_script", lambda *arguments: calls.append(arguments))
    ca_list = f"--input-csv={lists_folder / 'py-arcgis-hub-ca.csv'}"

    arcgis_check.run_arcgis_check("py-arcgis-hub-ca:all", "")
    arcgis_check.run_arcgis_check("py-arcgis-hub-ca:harvest_18a-01", " https://new.org ")
    assert [call[2:] for call in calls] == [
        (ca_list, "--json-result"),
        (
            ca_list,
            "--json-result",
            "--harvest-id=harvest_18a-01",
            "--endpoint-url=https://new.org/api/feed/dcat-us/1.1.json",
        ),
    ]

    for portal, address, status in (
        ("py-arcgis-hub:all", "", 404),
        ("py-arcgis-hub:harvest_0", "", 404),
        ("../secrets:all", "", 404),
        ("py-arcgis-hub-ca:all", "https://new.org", 400),
        ("py-arcgis-hub:harvest_05a-01", "new.org", 400),
    ):
        with pytest.raises(HTTPException) as exc_info:
            arcgis_check.run_arcgis_check(portal, address)
        assert exc_info.value.status_code == status
    assert len(calls) == 2


def test_different_address_is_used_for_this_check_only(monkeypatch, lists_folder) -> None:
    seen = []

    class FakeHarvester:
        def __init__(self, config):
            seen.append(pd.read_csv(config["input_csv"], dtype=str))

        def write_outputs(self):
            pass

        def harvest_pipeline(self):
            return {}

    monkeypatch.setattr(run_arcgis_review, "ArcGISHarvester", FakeHarvester)
    monkeypatch.chdir(run_arcgis_review.ROOT)
    source = lists_folder / "py-arcgis-hub-ca.csv"
    original = source.read_bytes()

    run_arcgis_review.run_review(source, "harvest_18a-01", "https://new.org/feed.json")

    assert seen[0]["Endpoint URL"].tolist() == ["https://new.org/feed.json"]
    assert source.read_bytes() == original


def test_results_show_counts_and_unread_portals(tmp_path) -> None:
    primary = tmp_path / "primary.csv"
    report = tmp_path / "report.csv"
    pd.DataFrame(
        [["a", "Web services", "1"], ["harvest_1", "Series", "1"]],
        columns=["ID", "Resource Class", "Code"],
    ).to_csv(primary, index=False)
    pd.DataFrame(
        [["1", "success", "", 3, 1, 0], ["2", "error", "No answer", 0, 0, 2], ["TOTAL", "", "", 3, 1, 2]],
        columns=["Code", "Harvest Run", "Harvest Message", "Total Records Found", "New Records", "Unpublished Records"],
    ).to_csv(report, index=False)

    summary, errors = run_arcgis_review.summarize_review(
        {"primary_csv": str(primary), "report_csv": str(report)}
    )

    assert errors == ["No answer"]
    assert summary["counts"] == {
        "Datasets in the portal": "3",
        "Records kept": 1,
        "New": "1",
        "No longer found": "2",
    }
    assert [item["label"] for item in summary["files"]] == ["Primary", "Report"]


def test_portal_without_usable_datasets_is_explained() -> None:
    harvester = ArcGISHarvester.__new__(ArcGISHarvester)
    table = {"title": "Table", "distribution": [{"title": "CSV"}]}

    with pytest.raises(ValueError, match="No datasets were found"):
        harvester.build_dataframe([])
    with pytest.raises(ValueError, match="None of the 1 datasets found can be harvested"):
        harvester.build_dataframe([{"workflow": {}, "hub_defaults": {}, "resource": table}])
