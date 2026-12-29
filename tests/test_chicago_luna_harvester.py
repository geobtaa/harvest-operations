import json

import pytest

from harvesters.chicago_luna import (
    ChicagoLunaHarvester,
    chicago_luna_detect_language,
    chicago_luna_record_id,
)

MANIFEST = "https://luna.example/luna/iiif/m/item1/manifest"


def bundle() -> dict:
    metadata = {
        "Title": "Map of Chicago",
        "Creator": "Rand McNally",
        "Publisher": "Chicago : Rand McNally,",
        "Date": "[1901-1905]",
        "Type": "Maps",
        "Format": "Scale 1:24,000. (W 88°00ʹ--W 87°30ʹ/N 42°00ʹ--N 41°40ʹ).",
        "Coverage": "Unitd States--Illinois--Cook County--hicago.",
    }
    entries = [{"label": label, "value": value} for label, value in metadata.items()]
    canvas = {
        "@id": "https://luna.example/luna/iiif/m/item1/canvas/c1",
        "metadata": [*entries, {"label": "Format", "value": "1 map ; color"}, "not metadata"],
        "images": [
            {
                "resource": {
                    "@id": "https://luna.example/1.jpg",
                    "service": {"@id": "https://luna.example/iiif/1"},
                }
            }
        ],
        "thumbnail": "https://luna.example/t1.jpg",
    }
    return {
        "label": "Maps",
        "manifests": [
            {"@id": MANIFEST, "sequences": [{"canvases": [canvas, "not a canvas"]}]},
            "not a manifest",
        ],
    }


def build(config: dict) -> tuple[ChicagoLunaHarvester, dict]:
    harvester = ChicagoLunaHarvester({"collection_url": "https://luna.example/c", **config})
    df = harvester.build_dataframe(harvester.parse(harvester.fetch()))
    [row] = harvester.derive_fields(df).to_dict("records")
    return harvester, row


def test_chicago_luna_maps_a_canvas_and_reads_it_back_from_the_raw_csv(tmp_path) -> None:
    input_json = tmp_path / "luna.json"
    input_json.write_text(json.dumps(bundle()), encoding="utf-8")
    harvester, row = build({"input_json": str(input_json)})

    expected = {
        "ID": "item1-c1",
        "Identifier": MANIFEST,
        "Title": "Map of Chicago",
        "Description": "1 map ; color",
        "Language": "eng",
        "Publisher": "Rand McNally",
        "Temporal Coverage": "1901-1905",
        "Date Issued": "1901",
        "Date Range": "1901-1905",
        "Spatial Coverage": "Illinois--Cook County",
        "Spatial Resolution as Text": "Scale 1:24,000",
        "Bounding Box": "W 88°00ʹ--W 87°30ʹ/N 42°00ʹ--N 41°40ʹ",
        "iiif": "https://luna.example/iiif/1",
        "image": "https://luna.example/1.jpg",
        "information": MANIFEST,
    }
    assert {name: row[name] for name in expected} == expected

    raw_csv = tmp_path / "raw.csv"
    harvester.raw_canvas_df.to_csv(raw_csv, index=False)
    assert build({"input_csv": str(raw_csv)})[1] == row


@pytest.mark.parametrize(
    "title, code",
    [
        ("Atlas of the city", "eng"),
        ("Carte des environs de Paris", "fre"),
        ("Karte von Deutschland", "ger"),
        ("Karta guberniī", "rus"),
        ("Tabula nova orbis", "lat"),
        ("Carte map", ""),
        ("Untitled", ""),
    ],
)
def test_chicago_luna_guesses_language_only_when_one_leads(title, code) -> None:
    assert chicago_luna_detect_language(title) == code


@pytest.mark.parametrize(
    "source_id, expected",
    [
        ("https://x.org/m/item1/canvas/c1", "item1-c1"),
        ("https://x.org/a/b/", "a-b"),
        ("", "unknown"),
    ],
)
def test_chicago_luna_record_ids(source_id, expected) -> None:
    assert chicago_luna_record_id(source_id) == expected
