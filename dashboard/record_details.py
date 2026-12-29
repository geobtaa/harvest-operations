"""Describe one Harvest record for the saved pages."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from dashboard.records import (
    build_display_name,
    clean_value,
    extract_identifier_values,
    first_non_empty,
    geoportal_resource_url,
    harvest_record_url,
    public_site_url,
)

if TYPE_CHECKING:
    pass

TITLE_MAX_LENGTH = 72


def describe_record(row: dict[str, Any]) -> dict[str, Any]:
    name = build_display_name(row)
    code = first_non_empty(row.get("Code", ""), row.get("Website Code", ""))
    return {
        "name": shorten(name, TITLE_MAX_LENGTH),
        "full_name": name,
        "identifiers": [
            {"label": value, "url": geoportal_resource_url(value)}
            for value in extract_identifier_values(row.get("Identifier", ""))
        ],
        "code": code,
        "code_url": public_site_url(code),
        "record_url": harvest_record_url(row["ID"]),
        "note": first_non_empty(
            row.get("Admin Note", ""), row.get("Admin Notes", ""), row.get("Website Admin Note", "")
        ),
    }


def harvest_record_links(row: dict[str, Any]) -> list[dict[str, Any]]:
    record_id, code = clean_value(row.get("ID")), clean_value(row.get("Code"))
    return [
        link("Harvest record", record_id, harvest_record_url(record_id), True),
        *(
            link("Identifier", value, geoportal_resource_url(value))
            for value in extract_identifier_values(row.get("Identifier", ""))
        ),
        link("Geoportal", code, public_site_url(code)),
    ]


def link(label: str, text: str, url: str | None, restricted: bool = False) -> dict[str, Any]:
    return {"label": label, "text": text, "url": url, "restricted": restricted}


def shorten(value: str, max_length: int) -> str:
    if len(value) <= max_length:
        return value

    candidate = value[: max_length - 1].rstrip()
    word_boundary = candidate.rfind(" ")
    if word_boundary >= max_length // 2:
        candidate = candidate[:word_boundary].rstrip()
    return f"{candidate}…"
