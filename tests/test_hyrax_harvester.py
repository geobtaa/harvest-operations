import json

import pandas as pd
import pytest
import requests

from harvesters.hyrax import HyraxHarvester, hyrax_extract_values

CREATOR = "http://id.loc.gov/authorities/names/n1"
UNKNOWN = "http://id.loc.gov/authorities/names/n2"


@pytest.fixture
def lookups(monkeypatch) -> list[str]:
    """Answer label lookups for one creator, and record each address requested."""
    requested = []

    def get(url, **_):
        requested.append(url)
        if not url.startswith(CREATOR):
            raise requests.ConnectionError("not found")
        response = requests.Response()
        response.status_code = 200
        response.json = lambda: [{"@id": CREATOR, "skos:prefLabel": [{"@value": "Survey Office"}]}]
        return response

    monkeypatch.setattr(requests, "get", get)
    return requested


def run_pipeline_steps(root, record):
    page = root / "json/concern/images/abc.json"
    page.parent.mkdir(parents=True, exist_ok=True)
    page.write_text(json.dumps(record))
    (page.parent / "broken.json").write_text("{")
    harvester = HyraxHarvester(
        {
            "input_json_root": str(root / "json"),
            "base_url": "https://library.example/",
            "source_id_prefix": "lib",
            "code": "00d-01",
            "default_bbox": "-124,42,-116,46",
            "linked_data_cache_json": str(root / "labels.json"),
            "output_primary_csv": "outputs/hyrax_primary.csv",
            "output_distributions_csv": "outputs/hyrax_distributions.csv",
        }
    )
    harvester.load_reference_data()
    df = harvester.build_dataframe(harvester.parse(harvester.fetch()))
    df = harvester.add_defaults(harvester.derive_fields(df))
    return harvester, df


def test_hyrax_maps_a_record_and_reuses_saved_labels(tmp_path, monkeypatch, lookups) -> None:
    record = {
        "id": "abc",
        "title": ["Estuary map", "Second title"],
        "creator": [{"id": CREATOR}, {"id": UNKNOWN}],
        "date": ["1978"],
        "language": ["http://id.loc.gov/vocabulary/iso639-2/fre"],
        "workType": [{"id": "http://vocab.getty.edu/aat/300028094"}],
    }
    harvester, df = run_pipeline_steps(tmp_path, record)
    [row] = df.to_dict("records")

    landing_page = "https://library.example/concern/images/abc"
    expected = {
        "ID": "lib-abc",
        "Title": "Estuary map",
        "Alternative Title": "Second title",
        # An address with no label is kept as it is.
        "Creator": f"Survey Office|{UNKNOWN}",
        "Language": "fre",
        "Resource Class": "Maps",
        "Date Range": "1978-1978",
        "Identifier": landing_page,
        "information": [landing_page],
        "manifest": f"{landing_page}/manifest.json",
        "Bounding Box": "-124,42,-116,46",
        "Is Part Of": "00d-01",
    }
    assert {name: row[name] for name in expected} == expected

    monkeypatch.setattr("harvesters.base.BaseHarvester.write_outputs", lambda *_: {})
    harvester.write_outputs(pd.DataFrame(columns=["ID"]))
    lookups.clear()
    _, again = run_pipeline_steps(tmp_path, record)
    assert again.loc[0, "Creator"] == row["Creator"]
    assert lookups == []


@pytest.mark.parametrize(
    "value, expected",
    [
        (None, []),
        (" a ", ["a"]),
        ({"label": "a", "id": "b"}, ["a"]),
        ([{"id": "a"}, "a", "", None, {"name": "b"}], ["a", "b"]),
    ],
)
def test_hyrax_extract_values_accepts_text_objects_and_lists(value, expected) -> None:
    assert hyrax_extract_values(value) == expected
