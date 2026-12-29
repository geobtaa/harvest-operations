import json
import re
import time
from pathlib import Path
from urllib.parse import urljoin

import pandas as pd
import requests

from harvesters.base import BaseHarvester
from utils.distribution_writer import generate_secondary_table
from utils.temporal_fields import create_date_range


ROLE_FIELDS = [
    "creator_display",
    "creator",
    "author",
    "cartographer",
    "contributor",
    "photographer",
    "publisher",
]
WORK_TYPE_LABELS = {
    "http://vocab.getty.edu/aat/300028094": "Maps",
}
RESOURCE_CLASS_BY_TYPE = {
    "collection": "Collections",
    "dataset": "Datasets",
    "image": "Imagery",
    "movingimage": "Imagery",
    "service": "Web services",
    "software": "Websites",
    "interactiveresource": "Websites",
}
EMPTY_PRIMARY_COLUMNS = [
    "ID",
    "Title",
    "Alternative Title",
    "Description",
    "Language",
    "Creator",
    "Creator ID",
    "Publisher",
    "Provider",
    "Resource Class",
    "Resource Type",
    "Subject",
    "Keyword",
    "Local Collection",
    "Temporal Coverage",
    "Date Issued",
    "Index Year",
    "Date Range",
    "Spatial Coverage",
    "Bounding Box",
    "GeoNames",
    "Provenance",
    "Rights",
    "License",
    "Rights Holder",
    "Access Rights",
    "Identifier",
    "Code",
    "Member Of",
    "Is Part Of",
    "information",
    "manifest",
    "thumbnail",
    "iiif",
]
LABEL_KEYS = [
    "http://www.loc.gov/mads/rdf/v1#authoritativeLabel",
    "http://www.w3.org/2004/02/skos/core#prefLabel",
    "http://www.w3.org/2000/01/rdf-schema#label",
    "madsrdf:authoritativeLabel",
    "skos:prefLabel",
    "rdfs:label",
    "authoritativeLabel",
    "prefLabel",
    "label",
]

# Columns filled with a configured default when a record has no value.
DEFAULT_SETTING_BY_COLUMN = {
    "Language": "default_language",
    "Provider": "provider",
    "Publisher": "publisher",
    "Resource Class": "default_resource_class",
    "Code": "code",
    "Member Of": "member_of",
    "Is Part Of": "is_part_of",
    "Spatial Coverage": "default_spatial_coverage",
    "Bounding Box": "default_bbox",
    "GeoNames": "default_geonames",
}


class HyraxHarvester(BaseHarvester):
    """
    Harvester for locally downloaded Hyrax/Samvera JSON records.

    It crosswalks the common Hyrax fields into the GeoBTAA schema and keeps
    authority values that cannot be resolved as raw strings.
    """

    def __init__(self, config):
        super().__init__(config)
        self.settings = hyrax_settings(self.config)
        self.linked_data_cache = {}

    def load_reference_data(self):
        super().load_reference_data()
        self.linked_data_cache = hyrax_load_linked_data_cache(
            self.settings["linked_data_cache_json"]
        )

    def fetch(self):
        root = Path(self.settings["input_json_root"]).expanduser()
        json_glob = self.settings["input_json_glob"]
        if not root.exists():
            raise FileNotFoundError(f"[HYRAX] input_json_root not found: {root}")

        json_files = sorted(path for path in root.glob(json_glob) if path.is_file())
        if not json_files:
            raise FileNotFoundError(
                f"[HYRAX] No JSON files matched {json_glob} under {root}"
            )

        print(f"[HYRAX] Found {len(json_files)} local JSON records under {root}")

        for json_path in json_files:
            try:
                with json_path.open("r", encoding="utf-8") as handle:
                    record = json.load(handle)
            except Exception as exc:
                yield f"[HYRAX] Error reading {json_path}: {exc}"
                continue

            if not isinstance(record, dict):
                yield f"[HYRAX] Skipping non-object JSON at {json_path}"
                continue

            relative_path = json_path.relative_to(root).as_posix()
            record["_source_file"] = json_path.name
            record["_relative_path"] = relative_path
            record["_json_url"] = hyrax_build_url(self.settings["base_url"], relative_path)
            record["_landing_url"] = (
                record["_json_url"].removesuffix(".json")
                if record["_json_url"].endswith(".json")
                else ""
            )
            yield record

    def parse(self, raw_data):
        return [item for item in raw_data if isinstance(item, dict)]

    def build_dataframe(self, records):
        if not records:
            print("[HYRAX] No records found. Returning an empty dataframe.")
            return pd.DataFrame(columns=EMPTY_PRIMARY_COLUMNS)

        return pd.DataFrame(
            hyrax_build_schema_row(record, self.settings, self.linked_data_cache)
            for record in records
        )

    def derive_fields(self, df):
        df = super().derive_fields(df)
        if "Temporal Coverage" not in df.columns:
            df["Temporal Coverage"] = ""

        df["Index Year"] = df["Temporal Coverage"].apply(hyrax_extract_index_year)
        df["Date Range"] = df.apply(
            lambda row: create_date_range(row, row.get("Temporal Coverage", "")),
            axis=1,
        )
        return df

    def add_defaults(self, df):
        df = super().add_defaults(df)

        for column, setting in DEFAULT_SETTING_BY_COLUMN.items():
            df = hyrax_fill_blanks(df, column, self.settings[setting])
        if self.settings["default_resource_type"]:
            df = hyrax_fill_blanks(df, "Resource Type", self.settings["default_resource_type"])

        return df

    def add_provenance(self, df):
        df = super().add_provenance(df)

        today = time.strftime("%Y-%m-%d")
        df["Website Platform"] = "Hyrax"
        df["Accrual Method"] = "Automated retrieval"
        df["Harvest Workflow"] = "py_hyrax"
        df["Endpoint Description"] = "Hyrax JSON"
        df["Endpoint URL"] = self.settings["base_url"]
        df["Provenance"] = (
            "The metadata for this resource was last retrieved from "
            f"{self.settings['source_name']} on {today}."
        )

        return df

    def write_outputs(self, primary_df, distributions_df=None):
        distributions_df = generate_secondary_table(primary_df.copy(), self.distribution_types)
        hyrax_save_linked_data_cache(
            self.settings["linked_data_cache_json"], self.linked_data_cache
        )
        return super().write_outputs(primary_df, distributions_df)


# Custom functions for this harvester


def hyrax_settings(config):
    """Return the job's settings, with a default for each one it leaves out."""
    provider = config.get("provider", "")
    code = config.get("code", "")
    return {
        "input_json_root": config["input_json_root"],
        "input_json_glob": config.get("input_json_glob", "**/*.json"),
        "base_url": config.get("base_url", "").rstrip("/"),
        "source_name": config.get("source_name", config.get("name", "Hyrax source")),
        "provider": provider,
        "publisher": config.get("publisher", provider),
        "source_id_prefix": config.get("source_id_prefix", ""),
        "code": code,
        "member_of": config.get("member_of", ""),
        "is_part_of": config.get("is_part_of", code),
        "default_language": config.get("default_language", "eng"),
        "default_resource_class": config.get("default_resource_class", "Other"),
        "default_resource_type": config.get("default_resource_type", ""),
        "default_spatial_coverage": config.get("default_spatial_coverage", ""),
        "default_bbox": config.get("default_bbox", ""),
        "default_geonames": config.get("default_geonames", ""),
        "manifest_url_template": config.get("manifest_url_template", ""),
        "iiif_url_template": config.get("iiif_url_template", ""),
        "thumbnail_url_template": config.get("thumbnail_url_template", ""),
        "resolve_linked_labels": config.get(
            "resolve_linked_labels", config.get("resolve_creator_labels", True)
        ),
        "linked_data_timeout": int(config.get("linked_data_timeout", 15)),
        "linked_data_cache_json": config.get("linked_data_cache_json"),
    }


def hyrax_fill_blanks(df, column, value):
    """Fill a column's blank cells, or add the column if it is missing."""
    df[column] = df[column].replace("", value) if column in df.columns else value
    return df


def hyrax_build_schema_row(record, settings, linked_data_cache):
    """Map one Hyrax record to the output schema."""
    title_values = hyrax_extract_values(record.get("title"))
    alternative_title_values = hyrax_extract_values(record.get("alternative"))
    description_values = hyrax_extract_values(record.get("description"))
    abstract_values = hyrax_extract_values(record.get("abstract"))
    keyword_values = hyrax_extract_values(record.get("keyword"))
    subject_ids = hyrax_extract_values(record.get("subject"))
    subject_labels = hyrax_resolve_linked_values(subject_ids, settings, linked_data_cache)
    temporal_values = hyrax_extract_values(record.get("date"))
    identifier_values = hyrax_extract_values(record.get("identifier"))
    language_values = hyrax_extract_values(record.get("language"))
    location_values = hyrax_extract_values(record.get("location"))
    publication_place_values = hyrax_extract_values(record.get("publication_place"))
    local_collection_values = hyrax_extract_values(record.get("local_collection_name"))
    license_values = hyrax_extract_values(record.get("license"))
    rights_statement_values = hyrax_extract_values(record.get("rights_statement"))
    rights_holder_values = hyrax_extract_values(record.get("rights_holder"))
    use_restrictions_values = hyrax_extract_values(record.get("use_restrictions"))
    work_type_values = hyrax_extract_values(record.get("workType"))
    resource_type_value = hyrax_normalize_resource_type(record.get("resource_type"))
    creator_ids = hyrax_role_values(record)
    creator_labels = hyrax_resolve_linked_values(creator_ids, settings, linked_data_cache)

    title = title_values[0] if title_values else ""
    extra_titles = title_values[1:] + alternative_title_values
    language_codes = [hyrax_language_code(value) for value in language_values if value]
    geonames_values = hyrax_unique(location_values + publication_place_values)
    landing_url = record.get("_landing_url", "")
    replaces_url = hyrax_clean_scalar(record.get("replaces_url"))
    info_urls = hyrax_unique([landing_url or replaces_url])
    manifest_url = hyrax_render_template(settings["manifest_url_template"], record)
    if not manifest_url and landing_url:
        manifest_url = f"{landing_url}/manifest.json"
    identifier_output = hyrax_unique(identifier_values + ([landing_url] if landing_url else []))

    resource_class, resource_type = hyrax_resource_labels(
        work_type_values=work_type_values,
        resource_type=resource_type_value,
        settings=settings,
    )

    return {
        "ID": hyrax_record_id(record, settings["source_id_prefix"]),
        "Title": title,
        "Alternative Title": "|".join(extra_titles),
        "Description": "|".join(description_values + abstract_values),
        "Language": "|".join(hyrax_unique(language_codes)),
        "Creator": "|".join(creator_labels),
        "Creator ID": "|".join(creator_ids),
        "Publisher": settings["publisher"],
        "Provider": settings["provider"],
        "Resource Class": resource_class,
        "Resource Type": resource_type,
        "Subject": "|".join(subject_labels),
        "Keyword": "|".join(keyword_values),
        "Local Collection": "|".join(local_collection_values),
        "Temporal Coverage": "|".join(temporal_values),
        "Date Issued": hyrax_first_date(record),
        "Spatial Coverage": settings["default_spatial_coverage"],
        "Bounding Box": settings["default_bbox"],
        "GeoNames": "|".join(geonames_values),
        "Rights": "|".join(rights_statement_values + use_restrictions_values),
        "License": "|".join(license_values),
        "Rights Holder": "|".join(rights_holder_values),
        "Identifier": "|".join(identifier_output),
        "Code": settings["code"],
        "Member Of": settings["member_of"],
        "Is Part Of": settings["is_part_of"],
        "information": info_urls,
        "manifest": manifest_url,
        "thumbnail": hyrax_render_template(settings["thumbnail_url_template"], record),
        "iiif": hyrax_render_template(settings["iiif_url_template"], record),
    }


def hyrax_record_id(record, source_id_prefix):
    record_id = hyrax_clean_scalar(record.get("id"))
    return f"{source_id_prefix}-{record_id}" if source_id_prefix else record_id


def hyrax_build_url(base_url, relative_path):
    return urljoin(f"{base_url}/", relative_path) if base_url else ""


def hyrax_extract_values(value):
    """Return the unique text values from a value, an object, or a list of either."""
    items = value if isinstance(value, list) else [value]
    return hyrax_unique(
        item.get("label") or item.get("name") or item.get("id")
        if isinstance(item, dict)
        else item
        for item in items
    )


def hyrax_role_values(record):
    values = []
    for field in ROLE_FIELDS:
        values.extend(hyrax_extract_values(record.get(field)))
    return hyrax_unique(values)


def hyrax_resource_labels(work_type_values, resource_type, settings):
    """Return the Resource Class and Resource Type for a record."""
    for value in work_type_values:
        if value in WORK_TYPE_LABELS:
            label = WORK_TYPE_LABELS[value]
            return label, label

    if resource_type:
        key = resource_type.lower().replace(" ", "")
        resource_class = RESOURCE_CLASS_BY_TYPE.get(key, settings["default_resource_class"])
        return resource_class, resource_type

    return settings["default_resource_class"], settings["default_resource_type"]


def hyrax_normalize_resource_type(value):
    clean = hyrax_clean_scalar(value)
    if not clean:
        return ""
    tail = clean.rstrip("/").rsplit("/", 1)[-1]
    words = re.sub(r"([a-z])([A-Z])", r"\1 \2", tail).replace("_", " ")
    return words.strip().title()


def hyrax_first_date(record):
    issued_values = hyrax_extract_values(record.get("issued"))
    if issued_values:
        return issued_values[0]

    temporal_values = hyrax_extract_values(record.get("date"))
    if temporal_values:
        return temporal_values[0]

    return hyrax_clean_scalar(record.get("date_uploaded")).split("T")[0]


def hyrax_extract_index_year(value):
    match = re.search(r"(1[0-9]{3}|20[0-9]{2})", str(value or ""))
    return match.group(1) if match else ""


def hyrax_language_code(value):
    clean = hyrax_clean_scalar(value)
    if not clean:
        return ""
    if re.fullmatch(r"[a-z]{3}", clean):
        return clean
    tail = clean.rstrip("/").rsplit("/", 1)[-1].lower()
    return tail if re.fullmatch(r"[a-z]{3}", tail) else clean


def hyrax_render_template(template, record):
    if not template:
        return ""
    return template.format(
        id=hyrax_clean_scalar(record.get("id")),
        json_url=record.get("_json_url", ""),
        landing_url=record.get("_landing_url", ""),
        relative_path=record.get("_relative_path", ""),
        source_file=record.get("_source_file", ""),
    )


def hyrax_clean_scalar(value):
    if value is None:
        return ""
    return str(value).strip()


def hyrax_unique(values):
    seen = set()
    unique = []
    for value in values:
        clean = hyrax_clean_scalar(value)
        if not clean or clean in seen:
            continue
        seen.add(clean)
        unique.append(clean)
    return unique


def hyrax_load_linked_data_cache(cache_json):
    """Read labels saved by earlier runs, so each address is looked up only once."""
    if not cache_json or not Path(cache_json).exists():
        return {}

    try:
        with Path(cache_json).open("r", encoding="utf-8") as handle:
            payload = json.load(handle)
    except Exception as exc:
        print(f"[HYRAX] Warning: could not load linked data cache: {exc}")
        return {}

    if not isinstance(payload, dict):
        return {}
    return {str(key): hyrax_clean_scalar(value) for key, value in payload.items()}


def hyrax_save_linked_data_cache(cache_json, linked_data_cache):
    if not cache_json:
        return

    try:
        cache_path = Path(cache_json)
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        with cache_path.open("w", encoding="utf-8") as handle:
            json.dump(linked_data_cache, handle, indent=2, ensure_ascii=False, sort_keys=True)
    except Exception as exc:
        print(f"[HYRAX] Warning: could not save linked data cache: {exc}")


def hyrax_resolve_linked_values(values, settings, linked_data_cache):
    """Replace linked-data addresses with their labels, keeping any without one."""
    return hyrax_unique(
        hyrax_resolve_linked_data_label(value, settings, linked_data_cache) or value
        for value in values
    )


def hyrax_resolve_linked_data_label(uri, settings, linked_data_cache):
    """Look up one label and add it to the cache. A blank means none was found."""
    if uri in linked_data_cache:
        return linked_data_cache[uri]

    label = ""
    if settings["resolve_linked_labels"] and uri.startswith(("http://", "https://")):
        headers = {
            "Accept": "application/ld+json, application/json;q=0.9, text/plain;q=0.1",
            "User-Agent": "harvester-api hyrax linked-data resolver",
        }
        for candidate_url in hyrax_linked_data_urls(uri):
            try:
                response = requests.get(
                    candidate_url, headers=headers, timeout=settings["linked_data_timeout"]
                )
                response.raise_for_status()
                payload = response.json()
            except Exception:
                continue

            label = hyrax_extract_label_from_payload(payload, uri)
            if label:
                break

    linked_data_cache[uri] = label
    return label


def hyrax_linked_data_urls(uri):
    return [uri] if uri.endswith((".json", ".jsonld")) else [f"{uri}.json", uri]


def hyrax_extract_label_from_payload(payload, target_uri):
    nodes = []
    if isinstance(payload, list):
        nodes = [item for item in payload if isinstance(item, dict)]
    elif isinstance(payload, dict):
        if isinstance(payload.get("@graph"), list):
            nodes = [item for item in payload["@graph"] if isinstance(item, dict)]
        else:
            nodes = [payload]

    preferred_nodes = [
        node for node in nodes if hyrax_clean_scalar(node.get("@id")) == target_uri
    ]

    for node_group in (preferred_nodes, nodes):
        for node in node_group:
            label = hyrax_extract_label_from_node(node)
            if label:
                return label

    return ""


def hyrax_extract_label_from_node(node):
    for key in LABEL_KEYS:
        if key not in node:
            continue

        values = node[key]
        if not isinstance(values, list):
            values = [values]

        for value in values:
            if isinstance(value, dict):
                text = (
                    value.get("@value")
                    or value.get("label")
                    or value.get("name")
                    or value.get("value")
                )
            else:
                text = value

            clean = hyrax_clean_scalar(text)
            if clean:
                return clean

    return ""
