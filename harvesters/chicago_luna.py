import csv
import json
import hashlib
import os
import re
import time
from urllib.parse import urlparse

import pandas as pd

from harvesters.base import BaseHarvester
from utils.resource_type_match import match_resource_type_values
from utils.distribution_writer import generate_secondary_table
from utils.temporal_fields import create_date_range


EMPTY_PRIMARY_COLUMNS = [
    "ID",
    "Identifier",
    "Title",
    "Description",
    "Creator",
    "Keyword",
    "Access Rights",
    "Resource Class",
    "Resource Type",
    "Format",
    "Language",
    "Publisher",
    "Provider",
    "Temporal Coverage",
    "Date Issued",
    "Date Range",
    "Spatial Coverage",
    "Bounding Box",
    "Spatial Resolution as Text",
    "manifest",
    "iiif",
    "image",
    "thumbnail",
    "information",
]
# Words that suggest a title's language. Each is a regular expression for a whole word.
LANGUAGE_WORDS = {
    "fre": [
        r"carte", r"cartes", r"plan", r"plans", r"feuille", r"feuilles", r"dress[eé]",
        r"grav[eé]", r"publi[eé]", r"d[ée]partement", r"arrondissement", r"commune",
        r"chemin", r"environs", r"g[eé]ographique", r"[eé]chelle",
    ],
    "eng": [
        r"chicago", r"map", r"maps", r"atlas", r"plat", r"plats", r"chart", r"census",
        r"postal", r"insurance", r"fire insurance", r"land use", r"drainage", r"street",
        r"streets", r"avenue", r"avenues", r"road", r"roads", r"highway", r"highways",
        r"ward", r"wards", r"precinct", r"precincts", r"election", r"elections",
        r"soil", r"geologic", r"county", r"counties", r"city", r"cities", r"town",
        r"towns", r"township", r"townships", r"survey", r"surveys", r"topographic",
        r"sheet", r"sheets", r"quadrangle", r"quadrangles", r"railroad", r"railroads",
        r"harbor", r"river", r"rivers", r"lake", r"lakes", r"territory", r"state",
        r"states", r"geological survey", r"united states", r"department", r"vicinity",
    ],
    "ger": [
        r"karte", r"karten", r"plan von", r"blatt", r"blätter", r"deutschland",
        r"preussen", r"gezeichnet", r"herausgegeben", r"fluss", r"gebiet",
    ],
    "rus": [
        r"karta", r"rossi[ī]i", r"rossiiskoi", r"evrop[eĭ]+", r"guberni[ī]",
        r"ui[e͡]zdam", r"oblast", r"selo", r"sel[ʹ']skikh", r"uchilishch",
        r"naseleni[ī]", r"vozrasta", r"goda", r"sostavil[ai]?", r"statisticheskago",
        r"komiteta", r"petrovski[ĭ]?", r"dubrovski[ĭ]?", r"t[s͡]entral[ʹ']nago",
    ],
    "lat": [
        r"tabula", r"tabulae", r"orbis", r"terrae", r"imperii", r"nova", r"novum",
        r"americae", r"europae", r"asiae", r"africae", r"septentrionalis",
        r"meridionalis", r"insula", r"insulae", r"cosmographia",
    ],
}
# Accented letters count as two matching words.
LANGUAGE_ACCENTS = {"fre": "[àâçéèêëîïôùûüœæ]", "ger": "[äöüß]"}


class ChicagoLunaHarvester(BaseHarvester):
    """
    Harvester for a University of Chicago LUNA IIIF collection.

    It reads the JSON saved by scripts/chicago_luna_download.py, or a raw CSV from an
    earlier run when input_csv is set and the file exists. Each canvas becomes a record.
    """

    def __init__(self, config):
        super().__init__(config)
        self.collection_url = self.config["collection_url"]
        self.input_csv = self.config.get("input_csv", "")
        self.input_json = self.config.get("input_json", "inputs/chicago_luna.json")
        self.raw_canvas_df = pd.DataFrame()

    def fetch(self):
        if self.input_csv and os.path.exists(self.input_csv):
            records = chicago_luna_load_raw_csv(self.input_csv)
            print(
                f"[Chicago Luna] Loaded {len(records)} raw canvas records "
                f"from {self.input_csv}"
            )
            return records

        if not self.input_json or not os.path.exists(self.input_json):
            print(
                f"[Chicago Luna] Error: no local input found. "
                f"Tried input_csv={self.input_csv or '<unset>'} and input_json={self.input_json}"
            )
            return []

        bundle = chicago_luna_load_bundle(self.input_json)
        print(
            f"[Chicago Luna] Loaded {len(bundle.get('manifests', []))} manifests "
            f"from {self.input_json}"
        )
        return bundle

    def parse(self, raw_data):
        if isinstance(raw_data, list):
            return raw_data

        if not isinstance(raw_data, dict):
            return []

        return chicago_luna_parse_bundle(
            raw_data, self.config.get("name", "Chicago Luna"), self.collection_url
        )

    def build_dataframe(self, parsed_data):
        self.raw_canvas_df = pd.DataFrame(parsed_data)

        if not parsed_data:
            print("[Chicago Luna] No local manifest records found. Returning an empty dataframe.")
            return pd.DataFrame(columns=EMPTY_PRIMARY_COLUMNS)

        self.raw_canvas_df = self.raw_canvas_df.pipe(chicago_luna_parse_format_column)
        mapped_rows = [
            chicago_luna_build_schema_row(record, self.collection_url)
            for record in self.raw_canvas_df.to_dict(orient="records")
        ]
        return pd.DataFrame(mapped_rows).reindex(columns=EMPTY_PRIMARY_COLUMNS)

    def derive_fields(self, df):
        df = super().derive_fields(df)
        if "Temporal Coverage" not in df.columns:
            df["Temporal Coverage"] = ""
        if "Date Issued" not in df.columns:
            df["Date Issued"] = ""

        df["Date Range"] = df.apply(
            lambda row: create_date_range(row, row.get("Temporal Coverage", "")),
            axis=1,
        )
        return df

    def add_defaults(self, df):
        df = super().add_defaults(df)
        df["Code"] = df.get("Code", "12d-00")
        df["Member Of"] = df.get("Member Of", "64bd8c4c-8e60-4956-b43d-bdc3f93db488")
        df["Is Part Of"] = df.get("Is Part Of", "")
        return df

    def add_provenance(self, df):
        df = super().add_provenance(df)

        today = time.strftime("%Y-%m-%d")
        df["Website Platform"] = "LUNA"
        df["Accrual Method"] = "Automated retrieval"
        df["Harvest Workflow"] = "py_chicago_luna"
        df["Endpoint Description"] = "IIIF Presentation API"
        df["Endpoint URL"] = self.collection_url
        df["Provenance"] = (
            f"The metadata for this resource was last retrieved from the University of Chicago Libraries on {today}."
        )
        return df

    def write_outputs(self, primary_df, distributions_df=None):
        distributions_df = generate_secondary_table(primary_df.copy(), self.distribution_types)
        results = super().write_outputs(primary_df, distributions_df)

        raw_out = self.config.get("output_raw_csv")
        if raw_out:
            today = time.strftime("%Y-%m-%d")
            output_dir = "outputs"
            os.makedirs(output_dir, exist_ok=True)
            raw_filename = os.path.join(output_dir, f"{today}_{os.path.basename(raw_out)}")
            raw_df = self.raw_canvas_df.copy()
            raw_df.to_csv(raw_filename, index=False, encoding="utf-8")
            results["raw_csv"] = raw_filename

        return results


# Custom functions for this harvester


def chicago_luna_load_bundle(input_json):
    with open(input_json, encoding="utf-8") as handle:
        return json.load(handle)


def chicago_luna_load_raw_csv(input_csv):
    with open(input_csv, encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def chicago_luna_parse_bundle(bundle, default_title, collection_url):
    """Return one raw record for each canvas in the saved manifests."""
    collection_title = chicago_luna_label_text(bundle.get("label")) or default_title
    parsed_items = []

    for manifest_json in bundle.get("manifests", []):
        if not isinstance(manifest_json, dict):
            continue

        canvas_records = chicago_luna_extract_canvas_records(
            manifest_json=manifest_json,
            collection_title=collection_title,
            collection_url=collection_url,
        )
        parsed_items.extend(canvas_records)
        print(
            f"[Chicago Luna] Manifest {chicago_luna_resource_id(manifest_json)} "
            f"yielded {len(canvas_records)} canvas records."
        )

    print(f"[Chicago Luna] Parsed {len(parsed_items)} collection items.")
    return parsed_items


def chicago_luna_extract_canvas_records(manifest_json, collection_title, collection_url):
    manifest_id = chicago_luna_resource_id(manifest_json)
    manifest_label = chicago_luna_label_text(manifest_json.get("label"))
    manifest_related = chicago_luna_first_url(manifest_json.get("related"))
    manifest_service = chicago_luna_first_url(manifest_json.get("service"))
    manifest_attribution = chicago_luna_label_text(manifest_json.get("attribution"))

    records = []
    for sequence_index, sequence in enumerate(manifest_json.get("sequences", [])):
        if not isinstance(sequence, dict):
            continue

        for canvas_index, canvas in enumerate(sequence.get("canvases", [])):
            if not isinstance(canvas, dict):
                continue

            metadata_map = chicago_luna_metadata_map(canvas.get("metadata", []))
            image_resource = chicago_luna_first_image_resource(canvas.get("images", []))
            image_service = chicago_luna_first_url(image_resource.get("service"))
            image_url = chicago_luna_resource_id(image_resource) or chicago_luna_resource_id(canvas.get("thumbnail"))
            canvas_descriptions = metadata_map.get("description", [])

            records.append(
                {
                    "collection_title": collection_title,
                    "manifest_id": manifest_id,
                    "manifest_label": manifest_label,
                    "manifest_attribution": manifest_attribution,
                    "manifest_related": manifest_related,
                    "manifest_service": manifest_service,
                    "manifest_json": json.dumps(manifest_json, ensure_ascii=True),
                    "canvas_index": canvas_index,
                    "sequence_index": sequence_index,
                    "canvas_id": chicago_luna_resource_id(canvas),
                    "canvas_type": canvas.get("@type") or canvas.get("type", ""),
                    "canvas_label": chicago_luna_label_text(canvas.get("label")),
                    "canvas_description": chicago_luna_label_text(canvas.get("description")),
                    "canvas_metadata_json": json.dumps(canvas.get("metadata", []), ensure_ascii=True),
                    "canvas_images_json": json.dumps(canvas.get("images", []), ensure_ascii=True),
                    "canvas_json": json.dumps(canvas, ensure_ascii=True),
                    "canvas_thumbnail": chicago_luna_resource_id(canvas.get("thumbnail")),
                    "canvas_width": canvas.get("width", ""),
                    "canvas_height": canvas.get("height", ""),
                    "call_number": "|".join(metadata_map.get("call number", [])),
                    "filename": "|".join(metadata_map.get("filename", [])),
                    "identifier_text": "|".join(metadata_map.get("identifier", [])),
                    "title_text": "|".join(metadata_map.get("title", [])),
                    "creator": "|".join(metadata_map.get("creator", [])),
                    "subject": "|".join(metadata_map.get("subject", [])),
                    "description_text": "|".join(canvas_descriptions),
                    "publisher_text": "|".join(metadata_map.get("publisher", [])),
                    "date_text": "|".join(metadata_map.get("date", [])),
                    "type_text": "|".join(metadata_map.get("type", [])),
                    "format_text": "|".join(metadata_map.get("format", [])),
                    "coverage_text": "|".join(metadata_map.get("coverage", [])),
                    "source_id": manifest_id,
                    "source_title": chicago_luna_label_text(canvas.get("label")) or manifest_label,
                    "source_summary": chicago_luna_label_text(canvas.get("description")) or "|".join(canvas_descriptions),
                    "manifest": manifest_id,
                    "iiif": image_service,
                    "image": image_url,
                    "thumbnail": chicago_luna_resource_id(canvas.get("thumbnail")),
                    "information": manifest_related or manifest_id or collection_url,
                }
            )

    return records


def chicago_luna_build_schema_row(record, collection_url):
    """Map one raw canvas record to the output schema."""

    def text(name, default=""):
        value = record.get(name)
        return default if pd.isna(value) else value

    record_id = chicago_luna_record_id(text("canvas_id") or text("manifest_id"))
    title = text("title_text") or text("canvas_label") or record_id
    years = chicago_luna_years(text("date_text"))
    return {
        "ID": record_id,
        "Identifier": text("identifier_text") or text("manifest_id"),
        "Title": title,
        "Description": chicago_luna_join_values(
            [text("description_text"), text("format_description_text"), text("canvas_description")]
        ),
        "Creator": text("creator"),
        "Keyword": text("subject"),
        "Access Rights": "Public",
        "Resource Class": "Maps",
        "Resource Type": chicago_luna_clean_resource_type(text("type_text")),
        "Format": "JPEG",
        "Language": chicago_luna_detect_language(title),
        "Publisher": chicago_luna_clean_publisher(text("publisher_text")),
        "Provider": "University of Chicago",
        "Temporal Coverage": "-".join(years if len(years) < 2 else [years[0], years[-1]]),
        "Date Issued": years[0] if years else "",
        "Date Range": "",
        "Spatial Coverage": chicago_luna_clean_spatial_coverage(text("coverage_text")),
        "Bounding Box": text("temp-Bbox"),
        "Spatial Resolution as Text": text("Spatial Resolution as Text"),
        "manifest": text("manifest_id"),
        "iiif": text("iiif"),
        "image": text("image"),
        "thumbnail": text("thumbnail"),
        "information": text("information", collection_url),
    }


def chicago_luna_parse_format_column(df):
    """Add the scale, coordinates, and description found in the format text."""
    format_text = df.get("format_text", pd.Series("", index=df.index))
    format_df = pd.DataFrame(
        list(format_text.apply(chicago_luna_parse_format_text)), index=df.index
    )
    return pd.concat([df, format_df], axis=1)


def chicago_luna_parse_format_text(format_text):
    spatial_resolution_values = []
    temp_bbox_values = []
    description_values = []

    for part in str(format_text or "").split("|"):
        clean_part = part.strip()
        if not clean_part:
            continue

        bbox_matches = [match.strip() for match in re.findall(r"\(([^()]+)\)", clean_part) if match.strip()]
        temp_bbox_values.extend(bbox_matches)

        remainder = re.sub(r"\([^()]+\)", "", clean_part).strip(" ;,.")
        if remainder.lower().startswith("scale"):
            spatial_resolution_values.append(remainder.rstrip("."))
            continue

        if remainder:
            description_values.append(remainder)

    return {
        "Spatial Resolution as Text": chicago_luna_join_values(spatial_resolution_values),
        "temp-Bbox": chicago_luna_join_values(temp_bbox_values),
        "format_description_text": chicago_luna_join_values(description_values),
    }


def chicago_luna_years(date_text):
    """Return every year from 1500 to 2099 in the text, in order."""
    return re.findall(r"\b(1[5-9]\d{2}|20\d{2})\b", str(date_text or ""))


def chicago_luna_clean_publisher(publisher_text):
    values = []
    for part in str(publisher_text or "").split("|"):
        clean_part = part.strip()
        if not clean_part:
            continue

        if ":" in clean_part:
            clean_part = clean_part.split(":", 1)[1].strip()

        clean_part = clean_part.strip(" ;,")
        if clean_part:
            values.append(clean_part)

    return chicago_luna_join_values(values)


def chicago_luna_clean_spatial_coverage(coverage_text):
    values = []
    for part in str(coverage_text or "").split("|"):
        clean_part = part.strip()
        if not clean_part:
            continue

        normalized = clean_part.replace("Unitd States", "United States")
        segments = [segment.strip(" .;,") for segment in normalized.split("--") if segment.strip(" .;,")]

        if segments and segments[0].lower() == "united states":
            segments = segments[1:]

        segments = ["Chicago" if segment.lower() == "hicago" else segment for segment in segments]

        if segments == ["Illinois", "Cook County", "Chicago"]:
            clean_part = "Illinois--Cook County"
        else:
            clean_part = "--".join(segments)

        if clean_part:
            values.append(clean_part)

    return chicago_luna_join_values(values)


def chicago_luna_clean_resource_type(type_text):
    values = []
    for part in str(type_text or "").split("|"):
        clean_part = part.strip()
        if not clean_part:
            continue

        clean_part = clean_part.split("--", 1)[0].strip()
        clean_part = clean_part.replace(".", "").strip()
        if not clean_part:
            continue

        lowered = clean_part.lower()
        if lowered in {"cartographic", "maps"}:
            continue

        values.append(clean_part)

    return chicago_luna_join_values(match_resource_type_values(values))


def chicago_luna_detect_language(title):
    """Guess a title's language from its words. Return a blank for a tie or no match."""
    text = re.sub(r"\s+", " ", str(title or "").strip().lower())
    scores = {
        code: sum(bool(re.search(rf"\b{word}\b", text)) for word in words)
        for code, words in LANGUAGE_WORDS.items()
    }
    for code, letters in LANGUAGE_ACCENTS.items():
        if re.search(letters, text):
            scores[code] += 2

    best_score = max(scores.values())
    best_codes = [code for code, score in scores.items() if score == best_score]
    return best_codes[0] if best_score > 0 and len(best_codes) == 1 else ""


def chicago_luna_metadata_map(metadata_entries):
    metadata_map = {}
    if not isinstance(metadata_entries, list):
        return metadata_map

    for entry in metadata_entries:
        if not isinstance(entry, dict):
            continue

        label = str(entry.get("label", "")).strip().lower()
        value = chicago_luna_label_text(entry.get("value"))
        if not label or not value:
            continue

        metadata_map.setdefault(label, []).append(value)

    return metadata_map


def chicago_luna_first_image_resource(images):
    if not isinstance(images, list):
        return {}

    for image in images:
        if not isinstance(image, dict):
            continue
        resource = image.get("resource")
        if isinstance(resource, dict):
            return resource

    return {}


def chicago_luna_label_text(value):
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, list):
        return next((str(item).strip() for item in value if str(item).strip()), "")
    if isinstance(value, dict):
        for candidate in value.values():
            text = chicago_luna_label_text(candidate)
            if text:
                return text
    return ""


def chicago_luna_first_url(value, keys=("id", "@id", "href")):
    """Return the first address in a string, an object, or a list of either."""
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, list):
        return next(filter(None, (chicago_luna_first_url(item, keys) for item in value)), "")
    if isinstance(value, dict):
        return next((str(value[key]).strip() for key in keys if value.get(key)), "")
    return ""


def chicago_luna_resource_id(value):
    """Return the ID of an IIIF resource, which is also its address."""
    return chicago_luna_first_url(value, keys=("id", "@id"))


def chicago_luna_record_id(source_id):
    source_id = str(source_id or "").strip()
    if not source_id:
        return "unknown"

    path = urlparse(source_id).path.rstrip("/")
    parts = [part for part in path.split("/") if part]
    if len(parts) >= 2 and parts[-2] == "canvas":
        parts.pop(-2)
    base = "-".join(parts[-2:])

    slug = re.sub(r"[^a-z0-9]+", "-", base.lower()).strip("-")
    if slug:
        return slug

    return hashlib.sha1(source_id.encode("utf-8")).hexdigest()[:12]


def chicago_luna_join_values(values):
    cleaned = []
    seen = set()
    for value in values:
        try:
            if pd.isna(value):
                continue
        except TypeError:
            pass
        text = str(value or "").strip()
        if not text or text in seen:
            continue
        seen.add(text)
        cleaned.append(text)
    return "|".join(cleaned)
