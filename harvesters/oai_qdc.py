import argparse
import re
import sys
import time
from pathlib import Path

import pandas as pd
import yaml

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from harvesters.base import BaseHarvester
from utils.distribution_writer import generate_secondary_table
from utils.dspace_bitstreams import (
    enrich_records_with_dspace_bitstreams,
    load_dspace_bitstream_inventory,
)
from utils.field_order import FIELD_ORDER, PRIMARY_FIELD_ORDER
from utils.field_values import (
    join_field_values,
    load_field_separators,
    normalize_space,
    unique_values,
)
from utils.local_ids import assign_persistent_ids, assign_reconciled_new_ids
from utils.metadata_reconciliation import handle_keys, read_csv, reconcile, umich_keys
from utils.oai_crosswalk import (
    append_values_by_title_prefix,
    apply_crosswalk,
    apply_hardcoded_values,
    build_target_aliases,
    clear_output_fields,
    load_crosswalk_csv,
    load_inline_crosswalk,
    route_identifier_values,
)
from utils.oai_pmh import load_configured_sets, resolve_repo_path, slugify
from utils.oai_records import build_record_context, parse_oai_page
from utils.resource_type_match import split_resource_type_values
from utils.umich_oai import collapse_umich_catalog_items
from utils.umd_oai_rdf import (
    filter_and_enrich_umd_records,
    load_umd_rdf_records,
)
from utils.spatial_match import (
    add_spatial_matches,
    derive_county_spatial_from_titles,
    load_city_spatial_lookup,
    load_county_spatial_lookup,
    load_plss_bbox_lookup,
    load_state_spatial_lookup,
    normalize_spatial_coverage,
)


class OaiQdcHarvester(BaseHarvester):
    """
    Harvester for standard or qualified Dublin Core OAI-PMH records that have
    already been downloaded to local XML files.
    """

    def __init__(self, config):
        super().__init__(config)
        self.project_root = Path(__file__).resolve().parents[1]
        self.field_separators = load_field_separators(
            self.project_root / "schemas" / "geobtaa_schema.csv"
        )
        self.distribution_fields = set()
        self.oai_base_url = self.config["oai_base_url"]
        self.metadata_prefix = self.config.get(
            "metadata_prefix",
            self.config.get("feed_type", "oai_qdc"),
        )
        self.source_name = self.config.get(
            "source_name",
            self.config.get("name", "the source"),
        )
        self.source_id_prefix = self.config.get(
            "source_id_prefix",
            slugify(self.config.get("name", "oai")).replace("-", "_"),
        )
        self.id_set_spec_prefixes_to_strip = [
            normalize_space(prefix)
            for prefix in self.config.get("id_set_spec_prefixes_to_strip", [])
            if normalize_space(prefix)
        ]
        self.provider = self.config.get("provider", "")
        self.publisher = self.config.get("publisher", "")
        self.harvest_workflow = self.config.get("harvest_workflow", "py_oai_qdc")
        self.spatial_match_state = self.config.get("spatial_match_state", "").strip()
        self.spatial_match_geometry = bool(
            self.config.get("spatial_match_geometry", True)
        )
        self.spatial_cities_csv = self.config.get(
            "spatial_cities_csv",
            "reference_data/spatial_cities.csv",
        )
        self.spatial_counties_csv = self.config.get(
            "spatial_counties_csv",
            "reference_data/spatial_counties.csv",
        )
        self.spatial_plss_csv = self.config.get(
            "spatial_plss_csv",
            "reference_data/spatial_plss.csv",
        )
        self.spatial_states_csv = self.config.get(
            "spatial_states_csv",
            "reference_data/spatial_us_states.csv",
        )
        self.spatial_plss_state_abbr = self.config.get(
            "spatial_plss_state_abbr",
            "",
        ).strip()
        self.spatial_default_when_blank = self.config.get(
            "spatial_default_when_blank",
            "",
        ).strip()
        self.spatial_append_state = self.config.get(
            "spatial_append_state",
            "",
        ).strip()
        self.spatial_normalization_replacements = {
            normalize_space(source): normalize_space(target)
            for source, target in self.config.get(
                "spatial_normalization_replacements",
                {},
            ).items()
            if normalize_space(source)
        }
        # Each pair holds the places by name, and their alternate names.
        self.city_spatial_lookups = ({}, {})
        self.county_spatial_lookups = ({}, {})
        self.state_spatial_lookups = ({}, {})
        self.plss_lookup = {}
        self.umich_item_membership = None
        self.local_id_assignments = None
        if (
            self.config.get("local_id_registry")
            and self.config.get("record_granularity") != "umich_catalog_item"
        ):
            raise ValueError(
                "local_id_registry currently requires umich_catalog_item grouping"
            )
        if self.config.get("record_granularity", "oai_record") not in {
            "oai_record",
            "umich_catalog_item",
        }:
            raise ValueError(
                "record_granularity must be oai_record or umich_catalog_item"
            )

        sets_csv_value = self.config.get("sets_csv", "")
        self.sets_csv = (
            resolve_repo_path(sets_csv_value, self.project_root)
            if sets_csv_value
            else None
        )
        self.set_column = self.config.get("sets_csv_set_column", "set")
        self.set_title_column = self.config.get("sets_csv_title_column", "title")
        self.download_dir = resolve_repo_path(
            self.config.get(
                "oai_download_dir",
                Path("inputs") / "oai-downloads" / self.config.get("name", "oai_qdc"),
            ),
            self.project_root,
        )
        self.rdf_companion = self.config.get("rdf_companion", {}) or {}
        self.rdf_companion_dir = (
            resolve_repo_path(self.rdf_companion["download_dir"], self.project_root)
            if self.rdf_companion
            else None
        )
        self.metadata_reconciliation = (
            self.config.get("metadata_reconciliation", {}) or {}
        )
        self.dspace_bitstream_companion = (
            self.config.get("dspace_bitstream_companion", {}) or {}
        )
        self.metadata_reconciliation_outputs = None

        self.crosswalk_csv = self.config.get("metadata_crosswalk_csv", "")
        self.crosswalk_config = self.config.get("metadata_crosswalk", [])
        self.crosswalk_has_header = bool(
            self.config.get("metadata_crosswalk_has_header", True)
        )
        self.crosswalk_source_column = self.config.get(
            "metadata_crosswalk_source_column",
            "source",
        )
        self.crosswalk_target_column = self.config.get(
            "metadata_crosswalk_target_column",
            "target",
        )
        self.hardcoded_values = self.config.get("hardcoded_values", {})
        self.clear_output_fields = self.config.get("clear_output_fields", [])
        self.title_prefix_append_values = self.config.get(
            "title_prefix_append_values",
            [],
        )
        self.identifier_prefix_field_map = self.config.get(
            "identifier_prefix_field_map",
            {},
        )
        self.crosswalk_mappings = []

    def load_reference_data(self):
        super().load_reference_data()
        self.distribution_fields = {
            variable
            for dist in self.distribution_types or []
            for variable in dist.get("variables", [])
        }
        cities_path = resolve_repo_path(self.spatial_cities_csv, self.project_root)
        self.city_spatial_lookups = load_city_spatial_lookup(
            cities_path, self.spatial_match_state
        )
        if self.spatial_match_state:
            print(
                f"[OAI_QDC] Loaded {len(self.city_spatial_lookups[0])} spatial city reference row(s) "
                f"for {self.spatial_match_state} from {cities_path}."
            )

        counties_path = resolve_repo_path(self.spatial_counties_csv, self.project_root)
        self.county_spatial_lookups = load_county_spatial_lookup(
            counties_path, self.spatial_match_state
        )
        if self.spatial_match_state:
            print(
                f"[OAI_QDC] Loaded {len(self.county_spatial_lookups[0])} spatial county reference row(s) "
                f"for {self.spatial_match_state} from {counties_path}."
            )

        states_path = resolve_repo_path(self.spatial_states_csv, self.project_root)
        self.state_spatial_lookups = load_state_spatial_lookup(states_path)
        print(
            f"[OAI_QDC] Loaded {len(self.state_spatial_lookups[0])} spatial state reference row(s) "
            f"from {states_path}."
        )

        plss_path = resolve_repo_path(self.spatial_plss_csv, self.project_root)
        self.plss_lookup = load_plss_bbox_lookup(
            plss_path, self.spatial_plss_state_abbr
        )
        if self.spatial_plss_state_abbr:
            print(
                f"[OAI_QDC] Loaded {len(self.plss_lookup)} PLSS lookup row(s) "
                f"for {self.spatial_plss_state_abbr.upper()} from {plss_path}."
            )
        target_aliases = build_target_aliases(
            self.distribution_types,
            self.config.get("metadata_crosswalk_target_aliases", {}),
        )
        if self.crosswalk_config:
            self.crosswalk_mappings = load_inline_crosswalk(
                self.crosswalk_config, target_aliases, set(FIELD_ORDER)
            )
        elif self.crosswalk_csv:
            self.crosswalk_mappings = load_crosswalk_csv(
                resolve_repo_path(self.crosswalk_csv, self.project_root),
                self.crosswalk_source_column,
                self.crosswalk_target_column,
                target_aliases,
                set(FIELD_ORDER),
                has_header=self.crosswalk_has_header,
            )

    def fetch(self):
        sets = load_configured_sets(self.config, self.project_root)
        sets_source = self.sets_csv or "inline YAML"
        print(
            f"[OAI_QDC] Loaded {len(sets)} set definitions from {sets_source} "
            f"for {self.oai_base_url}"
        )
        if not sets:
            return []

        raw_pages = []
        missing_sets = []

        for set_row in sets:
            local_files = sorted(
                path
                for path in (self.download_dir / slugify(set_row["set_spec"])).glob(
                    "*.xml"
                )
                if path.is_file()
            )
            if not local_files:
                missing_sets.append(set_row["set_spec"])
                continue

            for xml_path in local_files:
                raw_pages.append(
                    {
                        "set_spec": set_row["set_spec"],
                        "set_title": set_row.get("set_title", ""),
                        "xml_path": str(xml_path),
                        "xml_text": xml_path.read_text(encoding="utf-8"),
                    }
                )

        if missing_sets:
            missing_list = ", ".join(missing_sets)
            raise FileNotFoundError(
                "[OAI_QDC] Local XML files were not found for set(s): "
                f"{missing_list}. Expected files under {self.download_dir}/<set-spec>/ . "
                "Run scripts/oai_download.py first or set oai_download_dir in the job config."
            )

        print(
            f"[OAI_QDC] Loaded {len(raw_pages)} local XML page(s) from {self.download_dir}."
        )
        return raw_pages

    def parse(self, raw_data):
        parsed_pages = []
        set_page_counts = {}
        set_record_counts = {}

        for bundle in raw_data:
            page_records = parse_oai_page(bundle["xml_text"], bundle)
            parsed_pages.append(
                {
                    "set_spec": bundle["set_spec"],
                    "set_title": bundle.get("set_title", ""),
                    "xml_path": bundle["xml_path"],
                    "records": page_records,
                }
            )

            set_spec = bundle["set_spec"]
            set_page_counts[set_spec] = set_page_counts.get(set_spec, 0) + 1
            set_record_counts[set_spec] = set_record_counts.get(set_spec, 0) + len(
                page_records
            )

        for set_spec in sorted(set_record_counts):
            print(
                f"[OAI_QDC] Parsed {set_record_counts[set_spec]} records for set "
                f"{set_spec} from {set_page_counts[set_spec]} local XML page(s)."
            )

        return parsed_pages

    def flatten(self, harvested_metadata):
        flattened = []
        for parsed_page in harvested_metadata:
            flattened.extend(parsed_page.get("records", []))

        if self.rdf_companion:
            set_specs = list(
                dict.fromkeys(page["set_spec"] for page in harvested_metadata)
            )
            rdf_records = load_umd_rdf_records(
                self.rdf_companion_dir,
                set_specs,
            )
            unfiltered_count = len(flattened)
            flattened = filter_and_enrich_umd_records(
                flattened,
                rdf_records,
                aggregation_uri=self.rdf_companion["aggregation_uri"],
                manifest_base_url=self.rdf_companion["manifest_base_url"],
            )
            print(
                f"[OAI_QDC] Retained {len(flattened)} of {unfiltered_count} record(s) "
                f"using RDF aggregation {self.rdf_companion['aggregation_uri']}."
            )

        if self.dspace_bitstream_companion:
            inventory_path = resolve_repo_path(
                self.dspace_bitstream_companion["inventory_json"], self.project_root
            )
            inventory = load_dspace_bitstream_inventory(inventory_path)
            flattened = enrich_records_with_dspace_bitstreams(flattened, inventory)
            print(
                f"[OAI_QDC] Attached DSpace bitstreams to {len(flattened)} "
                f"record(s) from {inventory_path}."
            )

        print(
            f"[OAI_QDC] Prepared {len(flattened)} records across "
            f"{len(harvested_metadata)} XML page(s)."
        )
        return flattened

    def build_dataframe(self, record_rows):
        self.umich_item_membership = None
        self.local_id_assignments = None
        if not record_rows:
            print("[OAI_QDC] No local OAI records found. Returning an empty dataframe.")
            return pd.DataFrame(columns=oai_output_columns(self.crosswalk_mappings))

        context_df = pd.DataFrame(
            [
                build_record_context(
                    record, self.source_id_prefix, self.id_set_spec_prefixes_to_strip
                )
                for record in record_rows
            ]
        )
        df = (
            context_df.pipe(
                oai_map_to_schema,
                self.provider,
                self.field_separators,
                self.distribution_fields,
            )
            .pipe(
                apply_crosswalk,
                context_df,
                self.crosswalk_mappings,
                self.field_separators,
                self.distribution_fields,
            )
            .pipe(
                route_identifier_values,
                self.identifier_prefix_field_map,
                self.field_separators,
                self.distribution_fields,
            )
            .pipe(oai_ensure_output_columns, self.crosswalk_mappings)
        )
        if self.config.get("record_granularity") == "umich_catalog_item":
            df = df.pipe(
                collapse_umich_catalog_items,
                source_id_prefix=self.source_id_prefix,
                field_separators=self.field_separators,
            )
            self.umich_item_membership = df.attrs.pop("umich_item_membership", None)
            if self.config.get("local_id_registry"):
                df = df.pipe(
                    assign_persistent_ids,
                    registry_path=resolve_repo_path(
                        self.config["local_id_registry"], self.project_root
                    ),
                    identity_keys=umich_keys,
                    prefix=f"{self.source_id_prefix}_",
                )
                self.local_id_assignments = df.attrs.pop("local_id_assignments")
                id_map = self.local_id_assignments.set_index("previous_harvested_id")[
                    "ID"
                ]
                self.umich_item_membership["item_harvested_id"] = (
                    self.umich_item_membership["item_harvested_id"].map(id_map)
                )
        print(
            f"[OAI_QDC] Crosswalked {len(df)} Dublin Core records using "
            f"metadataPrefix={self.metadata_prefix}."
        )
        return df

    def derive_fields(self, df):
        df = super().derive_fields(df)
        if self.config.get("spatial_county_from_title", False):
            df = df.pipe(
                derive_county_spatial_from_titles,
                county_lookup=self.county_spatial_lookups[0],
            )
        return df.pipe(
            normalize_spatial_coverage,
            self.field_separators,
            state=self.spatial_match_state,
            append_state=self.spatial_append_state,
            default_when_blank=self.spatial_default_when_blank,
            replacements=self.spatial_normalization_replacements,
        ).pipe(
            add_spatial_matches,
            self.field_separators,
            city_lookups=self.city_spatial_lookups,
            county_lookups=self.county_spatial_lookups,
            state_lookups=self.state_spatial_lookups,
            plss_lookup=self.plss_lookup,
            use_geometry=self.spatial_match_geometry,
        )

    def add_defaults(self, df):
        df = super().add_defaults(df)
        if df.empty:
            return df

        optional_defaults = {
            "Provider": self.provider,
            "Publisher": self.publisher,
            "Language": self.config.get("language", ""),
            "Code": self.config.get("code", ""),
            "Member Of": self.config.get("member_of", ""),
            "Is Part Of": self.config.get("is_part_of", ""),
            "Spatial Coverage": self.config.get("spatial_coverage", ""),
            "Bounding Box": self.config.get("bounding_box", ""),
            "Resource Class": self.config.get("default_resource_class", ""),
            "Resource Type": self.config.get("default_resource_type", ""),
        }

        for field, value in optional_defaults.items():
            if not value:
                continue
            if field not in df.columns:
                df[field] = value
                continue
            df[field] = df[field].where(df[field].astype(str).str.strip() != "", value)

        return df

    def add_provenance(self, df):
        df = super().add_provenance(df)
        if df.empty:
            return df

        today = time.strftime("%Y-%m-%d")
        df["Website Platform"] = self.config.get("website_platform", "OAI-PMH")
        df["Accrual Method"] = "Automated retrieval"
        df["Harvest Workflow"] = self.harvest_workflow
        df["Endpoint Description"] = "OAI-PMH"
        df["Endpoint URL"] = self.oai_base_url

        harvest_statement = (
            f"The metadata for this resource was last retrieved from "
            f"{self.source_name} on {today}."
        )
        if "Provenance" in df.columns:
            df["Provenance"] = df["Provenance"].apply(
                lambda value: f"{value}|{harvest_statement}"
                if value
                else harvest_statement
            )
        else:
            df["Provenance"] = harvest_statement

        return (
            df.pipe(apply_hardcoded_values, self.hardcoded_values)
            .pipe(clear_output_fields, self.clear_output_fields)
            .pipe(
                append_values_by_title_prefix,
                self.title_prefix_append_values,
                self.field_separators,
                self.distribution_fields,
            )
        )

    def write_outputs(self, primary_df, distributions_df=None):
        distributions_df = oai_build_distributions(
            primary_df.copy(),
            self.config,
            self.distribution_types,
            self.source_id_prefix,
        )
        self.metadata_reconciliation_outputs = None
        if self.metadata_reconciliation:
            self.metadata_reconciliation_outputs = oai_reconcile_existing_metadata(
                primary_df,
                distributions_df,
                self.metadata_reconciliation,
                self.project_root,
            )
            if self.metadata_reconciliation.get("new_id_registry"):
                self.local_id_assignments = self.metadata_reconciliation_outputs[
                    "local_id_assignments"
                ]
            primary_df = self.metadata_reconciliation_outputs["reconciled_primary"]
            distributions_df = self.metadata_reconciliation_outputs[
                "reconciled_distributions"
            ]
            match_counts = self.metadata_reconciliation_outputs["crosswalk"][
                "match_status"
            ].value_counts()
            print(
                "[OAI_QDC] Reconciled existing metadata: "
                f"{match_counts.get('matched', 0)} matched, "
                f"{match_counts.get('new', 0)} new, "
                f"{len(self.metadata_reconciliation_outputs['enrichment_audit'])} "
                "nonblank existing values applied."
            )
        results = super().write_outputs(primary_df, distributions_df)
        if self.metadata_reconciliation_outputs is not None:
            primary_path = Path(results["primary_csv"])
            for output_name in (
                "crosswalk",
                "enrichment_audit",
                "new_items",
                "needs_review",
                "missing_existing",
                "ignored_enrichment_fields",
            ):
                output_path = primary_path.with_name(
                    f"{primary_path.stem}_{output_name}.csv"
                )
                self.metadata_reconciliation_outputs[output_name].to_csv(
                    output_path,
                    index=False,
                )
                results[f"reconciliation_{output_name}_csv"] = str(output_path)
        if self.umich_item_membership is not None:
            primary_path = Path(results["primary_csv"])
            membership_path = primary_path.with_name(
                f"{primary_path.stem}_item_membership.csv"
            )
            self.umich_item_membership.to_csv(membership_path, index=False)
            results["item_membership_csv"] = str(membership_path)
        if self.local_id_assignments is not None:
            primary_path = Path(results["primary_csv"])
            assignments_path = primary_path.with_name(
                f"{primary_path.stem}_id_assignments.csv"
            )
            self.local_id_assignments.to_csv(assignments_path, index=False)
            results["id_assignments_csv"] = str(assignments_path)
        return results


# Custom functions for this harvester


def oai_output_columns(crosswalk_mappings):
    """List the primary schema fields plus any extra fields the crosswalk fills."""
    return list(
        dict.fromkeys(
            [
                *PRIMARY_FIELD_ORDER,
                *(mapping["target"] for mapping in crosswalk_mappings),
            ]
        )
    )


def oai_ensure_output_columns(df, crosswalk_mappings):
    for column in oai_output_columns(crosswalk_mappings):
        if column not in df.columns:
            df[column] = ""
    return df


def oai_map_to_schema(df, provider, field_separators, distribution_fields):
    """Map the values collected for each OAI record to GeoBTAA fields."""

    def joined(field, values):
        return values.apply(
            lambda value: join_field_values(
                field, value, field_separators, distribution_fields
            )
        )

    alternative_titles = df.apply(
        lambda row: unique_values(
            row["title_values"][1:] + row["alternative_title_values"]
        ),
        axis=1,
    )
    resource_type_split = df["type_values"].apply(split_resource_type_values)
    resource_type_values = resource_type_split.apply(lambda pair: pair[0])
    keyword_values = resource_type_split.apply(lambda pair: pair[1])

    output_data = {
        "ID": df["record_id"],
        "Title": df["title_values"].apply(lambda values: values[0] if values else ""),
        "Alternative Title": joined("Alternative Title", alternative_titles),
        "Description": joined("Description", df["description_values"]),
        "Language": joined("Language", df["language_values"]),
        "Creator": joined("Creator", df["creator_values"]),
        "Creator ID": joined("Creator ID", df["creator_id_values"]),
        "Publisher": joined("Publisher", df["publisher_values"]),
        "Provider": provider,
        "Resource Class": df["resource_class"],
        "Resource Type": joined("Resource Type", resource_type_values),
        "Subject": joined("Subject", df["subject_values"]),
        "Keyword": joined("Keyword", keyword_values),
        "Local Collection": df["local_collection"],
        "Temporal Coverage": df["temporal_coverage"],
        "Date Issued": df["date_issued"],
        "Date Range": df["date_range"],
        "Spatial Coverage": joined("Spatial Coverage", df["spatial_coverage"]),
        "Bounding Box": df["bounding_box"],
        "Spatial Resolution as Text": joined(
            "Spatial Resolution as Text", df["scale_values"]
        ),
        "Provenance": joined("Provenance", df["provenance_values"]),
        "Identifier": joined("Identifier", df["all_identifiers"]),
        "WxS Identifier": joined("WxS Identifier", df["wxs_identifier_values"]),
        "Rights": joined("Rights", df["rights_values"]),
        "Format": df["format"],
        "File Size": df["file_size"],
        "B1G Image": df["thumbnail"],
        "Source": joined("Source", df["source_values"]),
        "Is Part Of": joined("Is Part Of", df["is_part_of_values"]),
        "information": df["landing_page"],
        "manifest": df["manifest"],
        "download": df["download"],
    }

    return pd.DataFrame(output_data)


def oai_build_distributions(df, config, distribution_types, source_id_prefix):
    if df.empty:
        return pd.DataFrame(
            columns=["friendlier_id", "reference_type", "distribution_url", "label"]
        )

    landing_base = config.get("distribution_landing_base", "").rstrip("/")
    iiif_base = config.get("distribution_iiif_base", "").rstrip("/")
    manifest_builder = config.get("distribution_manifest_builder", "").strip()

    if "information" not in df.columns:
        df["information"] = ""
    if "manifest" not in df.columns:
        df["manifest"] = ""

    if landing_base:
        df["information"] = df.apply(
            lambda row: row.get("information", "")
            or oai_build_distribution_url(
                row, landing_base, "landing", source_id_prefix
            ),
            axis=1,
        )

    if manifest_builder:
        builder = OAI_MANIFEST_BUILDERS.get(manifest_builder)
        if builder is None:
            raise ValueError(
                f"[OAI_QDC] Distribution builder '{manifest_builder}' is not defined."
            )
        df["manifest"] = df.apply(
            lambda row: row.get("manifest", "") or builder(row, "manifest"),
            axis=1,
        )
    elif iiif_base:
        df["manifest"] = df.apply(
            lambda row: row.get("manifest", "")
            or oai_build_distribution_url(row, iiif_base, "manifest", source_id_prefix),
            axis=1,
        )

    return generate_secondary_table(df, distribution_types)


def oai_build_distribution_url(row, base_url, distribution_type, source_id_prefix):
    set_slug, record_number = oai_distribution_parts(row, source_id_prefix)
    if not set_slug or not record_number:
        return ""

    if distribution_type == "landing":
        return f"{base_url}/{set_slug}/id/{record_number}"
    if distribution_type == "manifest":
        return f"{base_url}/{set_slug}:{record_number}/manifest.json"
    return ""


def oai_distribution_parts(row, source_id_prefix):
    identifier_values = str(row.get("Identifier", "")).split("|")
    for value in identifier_values:
        match = re.search(r"/collection/([^/]+)/id/([^/?#]+)", value)
        if match:
            return match.group(1), match.group(2)

    friendlier_id = str(row.get("ID", ""))
    prefix = f"{source_id_prefix}_"
    if friendlier_id.startswith(prefix):
        suffix = friendlier_id[len(prefix) :]
        if "_" in suffix:
            set_slug, record_number = suffix.rsplit("_", 1)
            return set_slug, record_number

    return "", ""


def oai_build_iowa_library_manifest_url(row, distribution_type):
    if distribution_type != "manifest":
        return ""

    node_number = oai_extract_iowa_library_node_number(row)
    if not node_number:
        return ""

    return f"https://digital.lib.uiowa.edu/node/{node_number}/iiif-p/manifest"


def oai_extract_iowa_library_node_number(row):
    candidates = [
        row.get("information", ""),
        row.get("Documentation (External)", ""),
        row.get("Identifier", ""),
        row.get("ID", ""),
    ]

    for candidate in candidates:
        for value in str(candidate or "").split("|"):
            match = re.search(
                r"https?://digital\.lib\.uiowa\.edu/node/(\d+)\b",
                value.strip(),
            )
            if match:
                return match.group(1)

    return ""


# Values allowed for distribution_manifest_builder in the job settings.
OAI_MANIFEST_BUILDERS = {
    "oai_build_iowa_library_manifest_url": oai_build_iowa_library_manifest_url,
}


def oai_reconcile_existing_metadata(
    primary_df, distributions_df, settings, project_root
):
    """Match harvested records to existing ones, keeping existing IDs and edits."""
    identity_name = settings.get("identity", "")
    identity_keys = {"handle": handle_keys}.get(identity_name)
    if identity_keys is None:
        raise ValueError("[OAI_QDC] metadata_reconciliation.identity must be 'handle'.")
    existing_primary_path = resolve_repo_path(
        settings["existing_primary_csv"], project_root
    )
    existing_distributions_path = resolve_repo_path(
        settings["existing_distributions_csv"], project_root
    )
    existing_primary = read_csv(existing_primary_path, ("ID",))
    existing_distributions = read_csv(
        existing_distributions_path,
        ("friendlier_id", "distribution_url"),
    )
    decisions_csv = settings.get("decisions_csv", "")
    decisions = (
        read_csv(
            resolve_repo_path(decisions_csv, project_root),
            ("harvested_id", "action", "canonical_id"),
        )
        if decisions_csv
        else None
    )
    outputs = reconcile(
        primary_df,
        existing_primary,
        existing_distributions,
        harvested_distributions=distributions_df,
        decisions=decisions,
        excluded_enrichment_fields=tuple(settings.get("exclude_fields", [])),
        identity_keys=identity_keys,
        ignore_unknown_enrichment_fields=bool(
            settings.get("ignore_unknown_fields", False)
        ),
    )
    needs_review = outputs["needs_review"]
    if not needs_review.empty:
        raise ValueError(
            "[OAI_QDC] Metadata reconciliation found "
            f"{len(needs_review)} ambiguous match(es); review is required "
            "before reconciled outputs can be written."
        )
    new_id_registry = settings.get("new_id_registry", "")
    if new_id_registry:
        outputs = assign_reconciled_new_ids(
            outputs,
            registry_path=resolve_repo_path(new_id_registry, project_root),
            identity_keys=identity_keys,
            prefix=settings.get("new_id_prefix", ""),
        )
    preserve_ids = set(settings.get("preserve_existing_ids", []))
    if preserve_ids:
        preserved_primary = existing_primary.loc[
            existing_primary["ID"].isin(preserve_ids)
        ]
        found_ids = set(preserved_primary["ID"])
        if found_ids != preserve_ids:
            raise ValueError(
                "[OAI_QDC] preserve_existing_ids not found in existing "
                f"primary CSV: {sorted(preserve_ids - found_ids)}"
            )
        outputs["reconciled_primary"] = pd.concat(
            [
                outputs["reconciled_primary"],
                preserved_primary,
            ],
            ignore_index=True,
        )
        preserved_distributions = existing_distributions.loc[
            existing_distributions["friendlier_id"].isin(preserve_ids)
        ]
        outputs["reconciled_distributions"] = pd.concat(
            [
                outputs["reconciled_distributions"],
                preserved_distributions,
            ],
            ignore_index=True,
        )
    return outputs


def build_arg_parser():
    parser = argparse.ArgumentParser(description="Run the OAI QDC harvester.")
    parser.add_argument(
        "config",
        help="Path to the YAML config file for the OAI QDC job.",
    )
    return parser


def load_config(config_path):
    with open(config_path, encoding="utf-8") as handle:
        return yaml.safe_load(handle) or {}


def main():
    args = build_arg_parser().parse_args()
    config = load_config(args.config)
    harvester = OaiQdcHarvester(config)
    harvester.harvest_pipeline()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
