"""Look up how many items the Geoportal has for each code."""

from __future__ import annotations

from typing import Any

import requests

from dashboard.records import clean_value, normalize_code_value

GEO_API_FACET_PAGE_SIZE = 100


def fetch_item_counts(url: str, timeout: int) -> dict[str, int] | None:
    """Read the number of items for each code, or None if the Geoportal does not answer."""
    page = 1
    code_counts: dict[str, int] = {}

    try:
        while True:
            response = requests.get(
                url,
                params={"page": page, "per_page": GEO_API_FACET_PAGE_SIZE},
                timeout=timeout,
            )
            response.raise_for_status()
            response_data = response.json()

            for facet_value in response_data.get("data", []):
                attributes = facet_value.get("attributes", {})
                normalized_code = normalize_code_value(attributes.get("value", ""))
                hits = attributes.get("hits")
                if not normalized_code or not isinstance(hits, int):
                    continue
                code_counts[normalized_code] = hits

            meta = response_data.get("meta", {})
            total_pages = meta.get("totalPages", 0)
            if not isinstance(total_pages, int) or page >= total_pages:
                break
            page += 1
    except (requests.RequestException, ValueError):
        return None

    return code_counts


def item_count_for_code(
    code: Any,
    code_counts: dict[str, int] | None,
) -> int | None:
    cleaned_code = clean_value(code)
    if not cleaned_code:
        return None
    if code_counts is None:
        return None
    return code_counts.get(normalize_code_value(cleaned_code), 0)
