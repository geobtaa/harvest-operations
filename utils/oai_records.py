"""Read downloaded OAI-PMH pages and derive schema values from Dublin Core records."""

import re
import xml.etree.ElementTree as ET

from utils.creator_fields import split_creator_names_and_ids
from utils.field_values import normalize_space, unique_values
from utils.linked_data import split_http_identifiers
from utils.marc_coordinates import extract_scale_statements
from utils.oai_pmh import slugify
from utils.temporal_fields import extract_issued_year

OAI_NS = {
    "oai": "http://www.openarchives.org/OAI/2.0/",
    "dc": "http://purl.org/dc/elements/1.1/",
    "dcterms": "http://purl.org/dc/terms/",
    "oai_dc": "http://www.openarchives.org/OAI/2.0/oai_dc/",
    "oai_qdc": "http://worldcat.org/xmlschemas/qdc-1.0/",
    "dspace_qdc": "http://dspace.org/qualifieddc/",
}
NS_PREFIXES = {uri: prefix for prefix, uri in OAI_NS.items() if prefix != "oai"}


def parse_oai_page(xml_text, set_row):
    root = ET.fromstring(xml_text)

    errors = []
    for error in root.findall(".//oai:error", OAI_NS):
        errors.append(
            f"{error.attrib.get('code', 'oai_error')}: {(error.text or '').strip()}"
        )
    if errors:
        raise ValueError("[OAI_QDC] OAI-PMH error(s): " + "; ".join(errors))

    record_rows = []
    for record_el in root.findall(".//oai:record", OAI_NS):
        parsed_record = _parse_oai_record(record_el, set_row)
        if parsed_record is not None:
            record_rows.append(parsed_record)

    return record_rows


def record_values(record, *keys):
    raw_fields = record.get("fields", {})
    values = []
    for key in keys:
        values.extend(raw_fields.get(key, []))
    return unique_values(values)


def build_record_context(record, source_id_prefix, id_set_spec_prefixes_to_strip=()):
    title_values = record_values(record, "dc:title", "dcterms:title")
    alternative_title_values = record_values(
        record,
        "dcterms:alternative",
        "dc:alternative",
    )
    creator_names, creator_id_values = split_creator_names_and_ids(
        record_values(record, "dc:creator", "dcterms:creator")
    )
    creator_values = split_people(creator_names)
    contributor_values = split_people(
        record_values(record, "dc:contributor", "dcterms:contributor")
    )
    subject_values, _ = split_http_identifiers(
        record_values(record, "dc:subject", "dcterms:subject")
    )
    type_values = record_values(record, "dc:type", "dcterms:type")
    identifier_values = record_values(record, "dc:identifier", "dcterms:identifier")
    all_identifiers = unique_values(
        [record.get("oai_identifier", "")] + identifier_values
    )
    wxs_identifier_values = wxs_identifiers(identifier_values)
    landing_page = record.get("information", "") or select_landing_page(all_identifiers)
    date_values = record_values(record, "dc:date", "dcterms:date", "dcterms:created")
    temporal_values = record_values(record, "dcterms:temporal")
    spatial_values = record_values(record, "dcterms:spatial", "dc:coverage")
    format_values = record_values(record, "dc:format", "dcterms:format")
    publisher_values = record_values(record, "dc:publisher", "dcterms:publisher")
    rights_values = record_values(record, "dc:rights", "dcterms:rights")
    provenance_values = record_values(record, "dcterms:provenance")
    relation_values = record_values(record, "dc:relation", "dcterms:relation")
    is_part_of_values = record_values(record, "dcterms:isPartOf")
    source_values = record_values(record, "dc:source", "dcterms:source")
    scale_values = extract_scale_statements(spatial_values + source_values)
    description_values = record_values(
        record,
        "dc:description",
        "dcterms:description",
        "dcterms:abstract",
    )
    language_values = record_values(record, "dc:language", "dcterms:language")
    spatial_coverage = spatial_coverage_values(spatial_values)

    return {
        "record": record,
        "title_values": title_values,
        "alternative_title_values": alternative_title_values,
        "creator_values": creator_values,
        "creator_id_values": creator_id_values,
        "contributor_values": contributor_values,
        "subject_values": subject_values,
        "type_values": type_values,
        "identifier_values": identifier_values,
        "all_identifiers": all_identifiers,
        "wxs_identifier_values": wxs_identifier_values,
        "landing_page": landing_page,
        "date_values": date_values,
        "temporal_values": temporal_values,
        "spatial_values": spatial_values,
        "spatial_coverage": spatial_coverage,
        "bounding_box": bbox_from_values(spatial_values),
        "scale_values": scale_values,
        "format_values": format_values,
        "manifest": record.get("manifest", ""),
        "download": record.get("download", []),
        "thumbnail": record.get("thumbnail", ""),
        "publisher_values": publisher_values,
        "rights_values": rights_values,
        "provenance_values": provenance_values,
        "relation_values": relation_values,
        "is_part_of_values": is_part_of_values,
        "source_values": source_values,
        "description_values": description_values,
        "language_values": language_values,
        "record_id": build_record_id(
            record,
            landing_page,
            source_id_prefix,
            id_set_spec_prefixes_to_strip,
        ),
        "resource_class": resource_class_from_types(
            type_values,
            record.get("set_title", ""),
        ),
        "local_collection": local_collection_from_record(record, is_part_of_values),
        "temporal_coverage": temporal_coverage_from_values(
            temporal_values, date_values
        ),
        "date_issued": extract_issued_year(
            record_values(record, "dcterms:issued") or date_values
        ),
        "date_range": date_range_from_values(temporal_values, date_values),
        "format": format_from_values(format_values, all_identifiers),
        "file_size": file_size_from_formats(format_values),
    }


def split_people(values):
    split_values = []
    for value in values:
        parts = [
            part.strip(" .") for part in re.split(r"\s*;\s*", value) if part.strip()
        ]
        split_values.extend(parts or [value])
    return unique_values(split_values)


def select_landing_page(identifiers):
    http_identifiers = [
        value
        for value in identifiers
        if value.lower().startswith(("http://", "https://"))
    ]
    preferred_patterns = ("/cdm/ref/", "/collection/", "/node/")
    for pattern in preferred_patterns:
        for value in http_identifiers:
            if pattern in value:
                return value
    for value in http_identifiers:
        if "_foxml" not in value.lower():
            return value
    return ""


def build_record_id(
    record, landing_page, source_id_prefix, id_set_spec_prefixes_to_strip=()
):
    set_part = _id_set_part(record.get("set_spec", ""), id_set_spec_prefixes_to_strip)
    raw_identifier = (
        _record_number(record.get("oai_identifier", ""))
        or _record_number(landing_page)
        or slugify(landing_page or record.get("oai_identifier", "")).replace("-", "_")
    )
    return f"{source_id_prefix}_{set_part}_{raw_identifier}".strip("_")


def temporal_coverage_from_values(temporal_values, dates):
    if temporal_values:
        return "|".join(temporal_values)

    years = _years_from_values(dates)
    if not years:
        return ""
    if len(years) == 1:
        return years[0]
    return f"{years[0]}-{years[-1]}"


def date_range_from_values(temporal_values, dates):
    source_values = temporal_values if temporal_values else dates
    years = _years_from_values(source_values)
    if not years:
        return ""
    return f"{years[0]}-{years[-1]}"


def spatial_coverage_values(spatial_values):
    coverage = []
    for value in spatial_values:
        if _looks_like_scale(value):
            continue
        if _bbox_from_value(value):
            continue
        if re.fullmatch(r"[tr]\d+[nsew]", value.lower()):
            continue
        coverage.append(value)
    return unique_values(coverage)


def bbox_from_values(spatial_values):
    for value in spatial_values:
        bbox = _bbox_from_value(value)
        if bbox:
            return bbox
    return ""


def resource_class_from_types(types, set_title):
    type_text = " ".join(types).lower()
    set_text = normalize_space(set_title).lower()

    if "collection" in type_text:
        return "Collections"
    if any(
        term in type_text for term in ["aerial", "orthophoto", "satellite", "imagery"]
    ):
        return "Imagery"
    if any(
        term in type_text
        for term in ["map", "maps", "cartograph", "stillimage", "image"]
    ):
        return "Maps"
    if any(term in type_text for term in ["dataset", "data set", "tabular"]):
        return "Datasets"
    if any(
        term in type_text for term in ["website", "interactive resource", "web site"]
    ):
        return "Websites"
    if "collection" in set_text:
        return "Collections"
    return "Other"


def local_collection_from_record(record, is_part_of_values):
    if is_part_of_values:
        return "|".join(is_part_of_values)
    if record.get("set_title"):
        return record["set_title"]
    return ""


def wxs_identifiers(identifier_values):
    return unique_values(
        value
        for value in identifier_values
        if normalize_space(value).lower().startswith("islandora:")
    )


def format_from_values(format_values, identifiers):
    extension_map = {
        ".tif": "TIFF",
        ".tiff": "TIFF",
        ".jpg": "JPEG",
        ".jpeg": "JPEG",
        ".jp2": "JPEG2000",
        ".png": "PNG",
        ".pdf": "PDF",
        ".geojson": "GeoJSON",
        ".json": "GeoJSON",
        ".zip": "Files",
    }

    format_text = " ".join(format_values).lower()
    for extension, mapped_format in extension_map.items():
        for identifier in identifiers:
            if identifier.lower().endswith(extension):
                return mapped_format

    if "paper map" in format_text:
        return "TIFF"
    if "pdf" in format_text:
        return "PDF"
    if "jpeg" in format_text:
        return "JPEG"
    if "tiff" in format_text or "tif" in format_text:
        return "TIFF"
    return ""


def file_size_from_formats(format_values):
    for value in format_values:
        clean_value = normalize_space(value)
        if clean_value.isdigit():
            return clean_value
    return ""


def _parse_oai_record(record_el, set_row):
    header_el = record_el.find("oai:header", OAI_NS)
    if header_el is not None and header_el.attrib.get("status") == "deleted":
        return None

    metadata_el = record_el.find("oai:metadata", OAI_NS)
    if metadata_el is None:
        return None

    dc_root = metadata_el.find("oai_qdc:qualifieddc", OAI_NS)
    if dc_root is None:
        dc_root = metadata_el.find("dspace_qdc:qualifieddc", OAI_NS)
    if dc_root is None:
        dc_root = metadata_el.find("oai_dc:dc", OAI_NS)
    if dc_root is None:
        return None

    fields = {}
    for child in list(dc_root):
        key = _prefixed_tag(child.tag)
        if not key:
            continue
        text = normalize_space("".join(child.itertext()))
        if not text:
            continue
        fields.setdefault(key, []).append(text)

    return {
        "oai_identifier": _header_text(header_el, "oai:identifier"),
        "datestamp": _header_text(header_el, "oai:datestamp"),
        "set_spec": set_row["set_spec"],
        "set_title": set_row.get("set_title", ""),
        "source_xml_path": set_row.get("xml_path", ""),
        "fields": fields,
    }


def _header_text(parent, xpath):
    if parent is None:
        return ""
    child = parent.find(xpath, OAI_NS)
    if child is None or child.text is None:
        return ""
    return child.text.strip()


def _prefixed_tag(tag):
    if not tag.startswith("{"):
        return ""
    namespace, local_name = tag[1:].split("}", 1)
    prefix = NS_PREFIXES.get(namespace)
    if not prefix:
        return ""
    return f"{prefix}:{local_name}"


def _id_set_part(set_spec, prefixes_to_strip):
    raw_set_spec = normalize_space(set_spec)
    if not raw_set_spec:
        return ""

    for prefix in prefixes_to_strip:
        raw_set_spec = re.sub(
            rf"^{re.escape(prefix)}[:_\-\s]+",
            "",
            raw_set_spec,
            flags=re.IGNORECASE,
        )

    return slugify(raw_set_spec).replace("-", "_")


def _record_number(value):
    text = str(value or "").strip()
    if not text:
        return ""

    patterns = [
        r"/id/([A-Za-z0-9]+)\b",
        r"/node/([A-Za-z0-9-]+)\b",
        r":([A-Za-z]+-)?([A-Za-z0-9]+)$",
        r"\b([A-Za-z]+-)?([A-Za-z0-9]+)$",
    ]

    for pattern in patterns:
        match = re.search(pattern, text)
        if match:
            candidate = match.group(match.lastindex)
            return slugify(candidate).replace("-", "_")
    return ""


def _years_from_values(values):
    years = set()
    for value in values:
        for match in re.findall(r"\b(1[6-9]\d{2}|20\d{2}|2100)\b", value):
            years.add(match)
    return sorted(years)


def _bbox_from_value(value):
    clean_value = normalize_space(value)
    envelope_match = re.match(r"ENVELOPE\(([^)]+)\)", clean_value, flags=re.IGNORECASE)
    if envelope_match:
        coords = [part.strip() for part in envelope_match.group(1).split(",")]
        if len(coords) == 4:
            west, east, north, south = coords
            return f"{west},{south},{east},{north}"

    bbox_match = re.match(
        r"^\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*$",
        clean_value,
    )
    if not bbox_match:
        return ""

    west, south, east, north = [float(part) for part in bbox_match.groups()]
    if (
        -180 <= west <= 180
        and -90 <= south <= 90
        and -180 <= east <= 180
        and -90 <= north <= 90
    ):
        return f"{west},{south},{east},{north}"
    return ""


def _looks_like_scale(value):
    return bool(re.search(r"\b1\s*:\s*\d", value))
