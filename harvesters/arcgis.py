import csv
import time
import os
import re
from urllib.parse import urlparse, parse_qs, urlsplit

import requests
import pandas as pd

from harvesters.base import BaseHarvester
from utils.distribution_writer import generate_secondary_table
from utils.arcgis_parent_context import prepare_parent_context
from utils.dataframe_cleaner import prioritize_rows_by_column
from utils.harvest_reports import build_harvest_report_run_row, write_harvest_report
from utils.harvester_helpers import (
    build_updated_harvest_record_rows,
    first_non_empty,
    load_metadata_lookup,
    match_metadata_defaults,
    required_config_path,
)
from utils.portal_review import (
    apply_moved_endpoints,
    is_retired_portal,
    load_portal_decisions,
    plan_portal_holds,
    reached_harvest_records,
)
from utils.registry_uploads import build_uploads_from_registry
from utils.resource_type_match import match_resource_type
from utils.temporal_fields import infer_temporal_coverage_from_title, create_date_range

class ArcGISHarvester(BaseHarvester):
    def __init__(self, config):
        # Initialize the ArcGIS harvester with the shared harvester configuration.
        config = dict(config)
        config.setdefault("build_uploads", True)
        config.setdefault("use_registry", True)
        config.setdefault("primary_registry_csv", "registry/arcgis_primary_registry.csv")
        config.setdefault(
            "distributions_registry_csv",
            "registry/arcgis_distributions_registry.csv",
        )
        super().__init__(config)
        self.workflow_input_path = required_config_path(self.config, "input_csv", "ArcGIS")
        self.hub_metadata_path = required_config_path(self.config, "hub_metadata_csv", "ArcGIS")
        self.report_output_path = required_config_path(self.config, "output_report_csv", "ArcGIS")
        self._hub_metadata_lookup = None
        self._harvest_report_rows = []
        self._portal_decisions = load_portal_decisions(
            self.config.get("portal_decisions_csv", ""), "arcgis"
        )
        self._hold_plan = None

    def load_reference_data(self):
        # Load shared lookup data and reference tables required by downstream transforms.
        super().load_reference_data()
        self._hub_metadata_lookup = load_metadata_lookup(self.hub_metadata_path)

    def fetch(self):
        # Request each configured ArcGIS Hub endpoint and yield the harvest record plus matched defaults.
        if not self.workflow_input_path or not os.path.exists(self.workflow_input_path):
            raise FileNotFoundError(
                f"[ArcGIS] Workflow input CSV not found: {self.workflow_input_path or '<unset>'}"
            )
        if self._hub_metadata_lookup is None:
            self._hub_metadata_lookup = load_metadata_lookup(self.hub_metadata_path)

        with open(self.workflow_input_path, newline='', encoding='utf-8-sig') as f:
            reader = csv.DictReader(f)
            harvest_records = apply_moved_endpoints(list(reader), self._portal_decisions)

        validate_unique_arcgis_endpoint_codes(harvest_records)

        for harvest_record in harvest_records:
            if is_retired_portal(harvest_record, self._portal_decisions):
                message = (
                    f"[ArcGIS] Skipped {harvest_record.get('Title', '')}: marked as retired. "
                    "Its records will be unpublished."
                )
                self._harvest_report_rows.append(
                    build_harvest_report_run_row(harvest_record, "retired", message, 0)
                )
                yield message
                continue

            hub_defaults = match_metadata_defaults(harvest_record, self._hub_metadata_lookup)
            website_id = first_non_empty(
                hub_defaults.get("ID", ""),
                hub_defaults.get("Code", ""),
                harvest_record.get("Code", ""),
                harvest_record.get("Identifier", ""),
                harvest_record.get("ID", ""),
            )
            endpoint_url = harvest_record.get('Endpoint URL', '')
            try:
                resp = requests.get(endpoint_url, timeout=30)
                resp.raise_for_status()
                json_api = resp.json()
            except Exception as e:
                self._harvest_report_rows.append(
                    build_harvest_report_run_row(
                        harvest_record,
                        "error",
                        f"[ArcGIS] Error fetching {website_id}: {e}",
                        0,
                    )
                )
                yield f"[ArcGIS] Error fetching {website_id}: {e}"
                continue

            hub_title = first_non_empty(
                hub_defaults.get("Title", ""),
                harvest_record.get("Title", ""),
            )
            datasets = json_api.get("dataset", [])
            total_found = len(datasets) if isinstance(datasets, list) else 0
            message = f"[ArcGIS] Fetched {website_id} — {hub_title or 'No Title'}"
            self._harvest_report_rows.append(
                build_harvest_report_run_row(
                    harvest_record,
                    "success",
                    message,
                    total_found,
                )
            )
            yield message
            yield {
                "workflow": harvest_record,
                "hub_defaults": hub_defaults,
                "fetched_catalog": json_api,
            }

    
    def flatten(self, harvested_records):
        # Expand each harvested hub record into one row per dataset resource.

        flattened_list = []

        for source_record in harvested_records:
            if not isinstance(source_record, dict):
                continue

            harvest_record = source_record.get("workflow", source_record)
            hub_defaults = source_record.get("hub_defaults") or harvest_record

            # Extract the list of datasets from within the fetched catalog
            resources = source_record.get("fetched_catalog", {}).get("dataset", [])
            if self.config.get("parent_sublayer_context", True):
                resources = prepare_parent_context(resources)
            

            # Creates a new, combined record for each individual dataset
            for resource in resources:
                flattened_list.append({
                    "workflow": harvest_record,  # The source harvest-record row
                    "hub_defaults": hub_defaults,  # The matched website defaults row
                    "resource": resource      # The record for each dataset
                })

        return flattened_list
    
    def build_dataframe(self, flattened_items):
        # Convert flattened records into a dataframe and apply ArcGIS-specific schema mapping steps.

        df = pd.DataFrame(flattened_items)

        df = (
            df.pipe(arcgis_filter_rows)
            .pipe(arcgis_map_to_schema)
            .pipe(arcgis_extract_distributions)
        )

        return df

    def derive_fields(self, df):
        # Populate derived metadata fields after the base harvester has applied shared derivations.
        df = super().derive_fields(df)
        df = (
            df.pipe(arcgis_parse_identifiers)
            .pipe(arcgis_temporal_coverage)
            .pipe(arcgis_format_date_ranges)
            .pipe(arcgis_compute_bbox_column)
            .pipe(arcgis_clean_creator_values)
            .pipe(arcgis_reformat_titles)
            .pipe(arcgis_set_resource_type)
        )

        return df

    def add_defaults(self, df):
        # Set ArcGIS defaults and apply matched website reference values.
        df = super().add_defaults(df)
        df = df.pipe(arcgis_apply_website_defaults)
        df["Display Note"] = "Tip: Check “Visit Source” link for download options."
        df["Language"] = "eng"
        df["Resource Class"] = "Web services"
        return df
    
    def add_provenance(self, df: pd.DataFrame) -> pd.DataFrame:
        # Add run-level provenance details and append updated harvest records.
        df = super().add_provenance(df)
        today = time.strftime("%Y-%m-%d")
        df["Provenance"] = df["Publisher"].apply(
            lambda publisher: arcgis_resource_provenance(publisher, today)
        )

        harvest_record_df = reached_harvest_records(
            build_updated_harvest_record_rows(self.workflow_input_path, today),
            self._harvest_report_rows,
            self._portal_decisions,
        )
        if not harvest_record_df.empty:
            df = pd.concat([df, harvest_record_df], ignore_index=True)

            print(f"[ArcGIS] Updated Last Harvested for {len(harvest_record_df)} harvest records "
                f"and appended them to the harvested metadata dataframe.")
        else:
            print("[ArcGIS] Workflow input CSV not found or produced no harvest records.")

        return df



    def clean(self, df):
        # Prefer configured series before shared cleanup keeps the first row per ID.
        df = df.pipe(
            prioritize_rows_by_column,
            "Code",
            self.config.get("duplicate_id_code_priority", []),
        )
        df = super().clean(df)
        return df

    def validate(self, df):
        # Run shared validation rules before writing ArcGIS output files.
        df = super().validate(df)
        return df

    def write_outputs(self, primary_df, distributions_df=None):
        # Generate the secondary distributions table and delegate final file writing to the base harvester.
        primary_df = drop_arcgis_output_columns(primary_df)
        distributions_df = generate_secondary_table(primary_df.copy(), self.distribution_types)
        results = super().write_outputs(primary_df, distributions_df)
        self._hold_plan = plan_portal_holds(
            self._harvest_report_rows,
            results["primary_csv"],
            self.config["primary_registry_csv"],
            self._portal_decisions,
            self.config.get("portal_decisions_csv", ""),
            check_unlisted=bool(self.config.get("build_uploads")),
        )
        results["report_csv"] = write_harvest_report(
            self._harvest_report_rows,
            results["primary_csv"],
            self.config["primary_registry_csv"],
            self.report_output_path,
            source_label="ArcGIS",
            hold_plan=self._hold_plan,
        )
        return results

    def build_uploads(self, results: dict) -> dict | None:
        # Build upload deltas from the shared ArcGIS registry when enabled.
        if self.config.get("use_registry", True):
            return build_uploads_from_registry(
                results,
                self.config,
                source_label="ArcGIS",
                default_source="arcgis",
                retired_resource_class="Web services",
                hold_plan=self._hold_plan,
            )
        return super().build_uploads(results)

# Custom functions for this harvester


def drop_arcgis_output_columns(df: pd.DataFrame) -> pd.DataFrame:
    # Remove fields that should never be written by the ArcGIS harvester outputs.
    return df.drop(columns=["Created At", "Updated At"], errors="ignore")


def normalize_endpoint_url(value: str) -> str:
    # Normalize endpoint URLs enough to catch duplicate ArcGIS harvest targets.
    return str(value or "").strip().lower().rstrip("/")


def validate_unique_arcgis_endpoint_codes(harvest_records: list[dict]) -> None:
    # Stop before fetching when one ArcGIS endpoint is assigned to multiple harvest codes.
    endpoint_rows: dict[str, list[dict]] = {}
    for row in harvest_records:
        endpoint_url = normalize_endpoint_url(row.get("Endpoint URL", ""))
        if not endpoint_url or endpoint_url == "none":
            continue
        endpoint_rows.setdefault(endpoint_url, []).append(row)

    duplicate_messages = []
    for endpoint_url, rows in endpoint_rows.items():
        codes = {
            first_non_empty(row.get("Code", ""), row.get("Identifier", ""), row.get("ID", ""))
            for row in rows
        }
        codes.discard("")
        if len(codes) <= 1:
            continue
        labels = "; ".join(
            f"{first_non_empty(row.get('Code', ''), row.get('Identifier', ''), row.get('ID', ''))}"
            f" ({row.get('Title', '')})"
            for row in rows
        )
        duplicate_messages.append(f"{endpoint_url}: {labels}")

    if duplicate_messages:
        raise ValueError(
            "[ArcGIS] Duplicate Endpoint URL assigned to multiple harvest codes: "
            + " | ".join(duplicate_messages)
        )


def arcgis_resource_provenance(publisher: str, today: str) -> str:
    # Build the provenance sentence for harvested ArcGIS dataset resources.
    publisher = first_non_empty(publisher)
    source = f"{publisher} ArcGIS Hub" if publisher else "ArcGIS Hub"
    return f"The metadata for this resource was last retrieved from {source} on {today}."


def arcgis_filter_rows(df):
    # Keep dataset rows with Shapefile distributions or ImageServer GeoService URLs.
    allowed_titles = {"Shapefile"}
    access_patterns = ["ImageServer"]

    def is_valid(row):
        # Check whether a resource has a usable title and at least one supported distribution entry.
        resource = row["resource"]
        title = str(resource.get("title", "")).strip()
        if not title or title.startswith("{{"):
            return False

        dists = resource.get("distribution", []) or []
        if not isinstance(dists, list):
            return False

        has_valid_title = any((dist.get("title") in allowed_titles) for dist in dists)
        has_valid_url = any(
            str(dist.get("title", "")) == "ArcGIS GeoService"
            and any(pattern in str(dist.get("accessURL", "")) for pattern in access_patterns)
            for dist in dists
        )
        return has_valid_title or has_valid_url

    return df[df.apply(is_valid, axis=1)].reset_index(drop=True)


def arcgis_map_to_schema(df: pd.DataFrame) -> pd.DataFrame:
    # Combine separately mapped harvest-record and resource fields, keeping website rows for add_defaults.
    harvest_records = df["workflow"] if "workflow" in df.columns else df["website"]
    hub_defaults = df["hub_defaults"] if "hub_defaults" in df.columns else df["website"]
    resources = df["resource"]

    mapped_parts = [
        arcgis_map_harvest_record_fields(harvest_records),
        arcgis_map_resource_fields(resources),
    ]
    mapped_df = pd.concat(mapped_parts, axis=1)
    mapped_df["_hub_defaults"] = hub_defaults
    return mapped_df


def arcgis_map_harvest_record_fields(harvest_records: pd.Series) -> pd.DataFrame:
    # Map values that come directly from harvest-record input rows.
    harvest_df = pd.DataFrame(harvest_records.tolist(), index=harvest_records.index).fillna("")
    fields = {
        "Endpoint URL": "Endpoint URL",
        "Website Platform": "Website Platform",
        "Endpoint Description": "Endpoint Description",
        "Accrual Method": "Accrual Method",
        "Accrual Periodicity": "Accrual Periodicity",
        "Harvest Workflow": "Harvest Workflow",
        "Provenance": "Provenance",
    }
    return pd.DataFrame(
        {
            output_column: harvest_df.get(source_column, "")
            for output_column, source_column in fields.items()
        },
        index=harvest_records.index,
    )


def arcgis_apply_website_defaults(df: pd.DataFrame) -> pd.DataFrame:
    # Apply matched website reference values from websites.csv to each dataset row.
    if "_hub_defaults" not in df.columns:
        return df

    hub_defaults = df["_hub_defaults"]
    website_df = pd.DataFrame(hub_defaults.tolist(), index=hub_defaults.index).fillna("")

    def first_non_empty_columns(*column_names: str) -> pd.Series:
        values = pd.Series("", index=website_df.index, dtype=object)
        for column_name in column_names:
            if column_name not in website_df.columns:
                continue
            column = website_df[column_name].astype(str).str.strip()
            values = values.mask(values.eq("") & column.ne(""), column)
        return values

    def get_first_spatial(website):
        spatial = website.get("Spatial Coverage", "")
        if isinstance(spatial, list):
            for val in spatial:
                if isinstance(val, str) and val.strip():
                    return val.strip()
            return ""
        return str(spatial).split("|")[0].strip()

    df["Is Part Of"] = first_non_empty_columns("ID", "Code")
    df["Code"] = first_non_empty_columns("Code", "ID")
    df["Publisher"] = website_df.get("Title", "")
    df["Provider"] = website_df.get("Provider", "")
    df["Spatial Coverage"] = website_df.get("Spatial Coverage", "")
    df["default_bbox"] = website_df.get("Bounding Box", "")
    df["Member Of"] = website_df.get("Member Of", "")
    df["titlePlace"] = hub_defaults.apply(get_first_spatial)
    return df


def arcgis_map_resource_fields(resources: pd.Series) -> pd.DataFrame:
    # Map fields from each ArcGIS DCAT dataset resource.
    def get_creator(resource):
        pub = resource.get("publisher")
        if isinstance(pub, dict):
            return pub.get("name") or next(iter(pub.values()), "")
        return pub or ""

    return pd.DataFrame(
        {
            "Alternative Title": resources.apply(lambda data: str(data.get("_context_title", data.get("title", ""))).strip()),
            "Description": resources.apply(lambda data: data.get("description", "")),
            "Creator": resources.apply(get_creator),
            "Keyword": resources.apply(
                lambda data: "|".join(
                    keyword.strip()
                    for keyword in data.get("keyword", [])
                    if isinstance(keyword, str)
                )
            ),
            "Date Issued": resources.apply(lambda data: str(data.get("issued", "")).split("T")[0]),
            "Date Modified": resources.apply(
                lambda data: str(data.get("modified", "")).split("T")[0]
            ),
            "Rights": resources.apply(lambda data: data.get("license", "")),
            "identifier_raw": resources.apply(lambda data: data.get("identifier", "")),
            "information": resources.apply(lambda data: data.get("landingPage", "")),
            "spatial": resources.apply(lambda data: data.get("spatial", "")),
            "distributions": resources.apply(lambda data: data.get("distribution", []) or []),
        },
        index=resources.index,
    )


def arcgis_extract_distributions(df):
    # Split distribution links into dedicated service columns and assign a matching format label.
    def derive_dist_fields(row):
        out = {
            "featureService": "",
            "mapService": "",
            "imageService": "",
            "tileService": "",
            "Format": "",
        }
        dists = row["distributions"]
        if not isinstance(dists, list):
            dists = []

        for dist in dists:
            title = str(dist.get("title", ""))
            access_url = str(dist.get("accessURL", ""))
            if title == "ArcGIS GeoService" and access_url:
                if "FeatureServer" in access_url:
                    out["featureService"] = arcgis_restore_service_layer(access_url, row["identifier_raw"])
                    out["Format"] = "ArcGIS FeatureLayer"
                elif "MapServer" in access_url:
                    out["mapService"] = arcgis_restore_service_layer(access_url, row["identifier_raw"])
                    out["Format"] = "ArcGIS DynamicMapLayer"
                elif "ImageServer" in access_url:
                    out["imageService"] = access_url
                    out["Format"] = "ArcGIS ImageMapLayer"
                elif "TileServer" in access_url:
                    out["tileService"] = access_url
                    out["Format"] = "ArcGIS TiledMapLayer"
        return pd.Series(out)

    dist_df = df.apply(derive_dist_fields, axis=1)
    return pd.concat([df, dist_df], axis=1)


def arcgis_compute_bbox_column(df):
    # Build a normalized bounding box from dataset spatial values, falling back to the hub default.
    def website_default_value(row, column_name: str) -> str:
        defaults = row.get("_hub_defaults", {})
        if isinstance(defaults, dict):
            return defaults.get(column_name, "")
        return ""

    def row_bbox(row):
        spatial = row.get("spatial", None)
        fallback = first_non_empty(
            row.get("default_bbox", ""),
            website_default_value(row, "Bounding Box"),
        )

        def use_fallback():
            return "" if pd.isna(fallback) else str(fallback).strip()

        if isinstance(spatial, str):
            parts = [part.strip() for part in spatial.split(",")]
            if len(parts) == 4:
                try:
                    xmin, ymin, xmax, ymax = [float(part) for part in parts]
                    if xmin > xmax:
                        xmin, xmax = xmax, xmin
                    if ymin > ymax:
                        ymin, ymax = ymax, ymin
                    if xmin == xmax or ymin == ymax:
                        return use_fallback()
                    return f"{xmin},{ymin},{xmax},{ymax}"
                except ValueError:
                    pass

        return use_fallback()

    df["Bounding Box"] = df.apply(row_bbox, axis=1)
    return df


def arcgis_harvest_identifier_and_id(identifier: str) -> tuple:
    # Derive a stable dataset URL and output ID from an ArcGIS identifier query string.
    parsed = urlparse(identifier)
    qs = parse_qs(parsed.query)

    if "id" in qs:
        resource_id = qs["id"][0]
        if "sublayer" in qs:
            resource_id = f"{resource_id}_{qs['sublayer'][0]}"

        cleaned = f"https://hub.arcgis.com/datasets/{resource_id}"
        return cleaned, resource_id

    return identifier, identifier


def arcgis_parse_identifiers(df):
    # Expand raw identifier values into normalized Identifier and ID columns.
    ids = df["identifier_raw"].apply(arcgis_harvest_identifier_and_id)
    df[["Identifier", "ID"]] = pd.DataFrame(ids.tolist(), index=df.index)
    return df


def arcgis_temporal_coverage(df):
    # Infer temporal coverage from resource titles using the shared temporal parser.
    df["Temporal Coverage"] = df.apply(infer_temporal_coverage_from_title, axis=1)
    return df


def arcgis_format_date_ranges(df):
    # Convert temporal coverage and date fields into a normalized date range string.
    df["Date Range"] = df.apply(
        lambda row: create_date_range(row, row.get("Temporal Coverage", "")),
        axis=1,
    )
    return df


def arcgis_reformat_titles(df):
    # Compose the final display title by combining the dataset title with its place label.
    def title_place(row):
        place = row.get("titlePlace", "")
        if first_non_empty(place):
            return first_non_empty(place)

        defaults = row.get("_hub_defaults", {})
        if not isinstance(defaults, dict):
            return ""

        spatial = defaults.get("Spatial Coverage", "")
        if isinstance(spatial, list):
            return first_non_empty(*spatial)
        return str(spatial).split("|")[0].strip()

    df["Title"] = df.apply(
        lambda row: (
            f"{row.get('Alternative Title', '')} [{title_place(row)}]"
            if first_non_empty(row.get("Alternative Title", "")) and title_place(row)
            else first_non_empty(row.get("Alternative Title", ""))
            or (f"[{title_place(row)}]" if title_place(row) else "")
        ),
        axis=1,
    )
    return df


def arcgis_clean_creator_values(df):
    # Normalize creator values that may arrive as dicts or stringified dict payloads.
    def clean_creator(value):
        if isinstance(value, dict) and "name" in value:
            return value["name"]
        if isinstance(value, str):
            cleaned = value.strip()
            if cleaned.startswith("{{") and cleaned.endswith("}}"):
                return ""
            match = re.match(r"\\{\\s*'name'\\s*:\\s*'(.+?)'\\s*\\}", value)
            if match:
                return match.group(1)
            return cleaned
        return value

    df["Creator"] = df["Creator"].apply(clean_creator)
    return df


def arcgis_set_resource_type(df):
    # Override resource types when ArcGIS metadata contains specific keyword-driven matches.
    keyword_map = {
        "lidar": "LiDAR",
        "polygon": "Polygon data",
    }

    def match_keywords(row):
        combined_text = (
            f"{row.get('Alternative Title', '')} "
            f"{row.get('Description', '')} "
            f"{row.get('Keyword', '')}"
        ).lower()
        for keyword, resource_type in keyword_map.items():
            if keyword in combined_text:
                return match_resource_type(resource_type)
        return match_resource_type(row.get("Resource Type", ""))

    df["Resource Type"] = df.apply(match_keywords, axis=1)
    return df


def arcgis_restore_service_layer(url, identifier):
    """Restore an explicit DCAT sublayer on a FeatureServer or MapServer root."""
    layers = parse_qs(urlsplit(identifier).query).get("sublayer", [])
    if len(layers) != 1 or not re.fullmatch(r"[0-9]+", layers[0]):
        return url

    # Match the service path before any query or fragment and preserve both verbatim.
    root = re.match(r"https?://[^/?#]+(?:/[^?#]*)?/(?:FeatureServer|MapServer)/*(?=[?#]|$)", url)
    if root is None:
        return url
    return f"{root[0].rstrip('/')}/{layers[0]}{url[root.end():]}"
