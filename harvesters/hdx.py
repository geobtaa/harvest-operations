import json
import os
import time

import pandas as pd

from harvesters.base import BaseHarvester
from utils.distribution_writer import generate_secondary_table
from utils.spatial_match import (
    combine_bounding_boxes,
    load_nation_spatial_lookup,
    match_nation_spatial_values,
)


class HdxHarvester(BaseHarvester):
    def __init__(self, config):
        config = dict(config)
        config.setdefault("build_uploads", True)
        super().__init__(config)
        self.nation_lookup = {}

    def load_reference_data(self):
        super().load_reference_data()

        nations_csv_path = self.config.get("nations_csv", "reference_data/spatial_nations.csv")
        try:
            self.nation_lookup = load_nation_spatial_lookup(nations_csv_path)
            print(f"[HDX] Loaded {len(self.nation_lookup)} country names from {nations_csv_path}")
        except FileNotFoundError:
            print(
                f"[HDX] Warning: Nations CSV not found at {nations_csv_path}. "
                "Spatial fields will not be derived."
            )
        except Exception as e:
            print(f"[HDX] Error loading nations CSV: {e}")

    def fetch(self):
        """Load datasets from a local HDX JSON file and yield them individually."""
        input_json = self.config.get("input_json")
        if not input_json or not os.path.exists(input_json):
            raise FileNotFoundError(
                f"{input_json} is not on this computer. Download the metadata first."
            )

        with open(input_json, "r", encoding="utf-8") as f:
            resource_list = json.load(f)
        # Stop here, because an empty harvest would list every record to unpublish.
        if not resource_list:
            raise ValueError(f"{input_json} has no records. Download the metadata again.")

        yield f"[HDX] Loaded {len(resource_list)} records from {input_json}"
        yield from resource_list

    def flatten(self, resource_iterator):
        """Keep the dataset dictionaries and drop status messages."""
        return [resource for resource in resource_iterator if isinstance(resource, dict)]

    def build_dataframe(self, flattened_items):
        return pd.DataFrame(flattened_items).pipe(hdx_map_to_schema)

    def derive_fields(self, df):
        return (
            super().derive_fields(df)
            .pipe(hdx_add_landing_pages)
            .pipe(hdx_derive_spatial_fields, self.nation_lookup)
            .pipe(hdx_derive_date_fields)
        )

    def add_defaults(self, df):
        df = super().add_defaults(df)

        df['Display Note'] = "Tip: Check “Visit Source” link for download options."
        df['Resource Class'] = 'Datasets'
        df['Code'] = '99-1400'
        df['Member Of'] = 'b0153110-e455-4ced-9114-9b13250a7093'
        df['Is Part Of'] = '99-1400'
        df['Publisher'] = 'Humanitarian Data Exchange'

        return df

    def add_provenance(self, df: pd.DataFrame) -> pd.DataFrame:
        df = super().add_provenance(df)

        today = time.strftime("%Y-%m-%d")
        df["Website Platform"] = "CKAN"
        df["Accrual Method"] = "Automated retrieval"
        df["Harvest Workflow"] = "py_hdx"
        df["Endpoint URL"] = "https://data.humdata.org/api/3/"
        df["Endpoint Description"] = "CKAN API"
        df["Provenance"] = (
            "The metadata for this resource was last retrieved from "
            f"Humanitarian Data Exchange on {today}."
        )

        return df

    def write_outputs(self, primary_df, distributions_df=None):
        distributions_df = generate_secondary_table(primary_df.copy(), self.distribution_types)
        return super().write_outputs(primary_df, distributions_df)


# Custom functions for this harvester


def hdx_map_to_schema(df: pd.DataFrame) -> pd.DataFrame:
    """Map HDX dataset keys to the output schema."""
    df_out = pd.DataFrame()

    df_out['Creator'] = df.get('dataset_source', '')
    df_out['ID'] = df.get('id', '')
    df_out['Identifier'] = df.get('name', '')
    df_out['License'] = df.get('license_url', '')
    df_out['Description'] = df.get('notes', '')
    df_out['Title'] = df.get('title', '')

    # Keep only the date, which comes before the "T".
    df_out['Date Modified'] = (
        df.get('last_modified', pd.Series(dtype=str)).str.split('T', n=1).str[0]
    )
    df_out['Date Issued'] = (
        df.get('metadata_created', pd.Series(dtype=str)).str.split('T', n=1).str[0]
    )
    # Used by hdx_derive_date_fields, which then removes it.
    df_out['dataset_date_raw'] = df.get('dataset_date', '')

    df_out['Keyword'] = df['tags'].apply(hdx_keywords) if 'tags' in df.columns else ''
    df_out['Spatial Coverage'] = (
        df['solr_additions'].apply(hdx_countries) if 'solr_additions' in df.columns else ''
    )
    return df_out


def hdx_keywords(tags) -> str:
    """Join the display names from an HDX list of tags."""
    if not isinstance(tags, list):
        return ''
    return '|'.join(tag.get('display_name', '') for tag in tags)


def hdx_countries(solr_additions) -> str:
    """Join the country names from the JSON text in "solr_additions"."""
    if not isinstance(solr_additions, str):
        return ''
    try:
        countries = json.loads(solr_additions).get('countries', [])
        return '|'.join(countries) if isinstance(countries, list) else ''
    except (json.JSONDecodeError, TypeError):
        return ''


def hdx_add_landing_pages(df: pd.DataFrame) -> pd.DataFrame:
    df['information'] = "https://data.humdata.org/dataset/" + df['ID'].astype(str)
    return df


def hdx_derive_spatial_fields(df: pd.DataFrame, nation_lookup: dict[str, dict]) -> pd.DataFrame:
    """Fill the spatial fields from the countries, with one box around all of them."""
    for column, key in (
        ('Bounding Box', 'bounding_box'),
        ('Geometry', 'geometry'),
        ('GeoNames ID', 'geonames'),
    ):
        df[column] = df['Spatial Coverage'].apply(
            match_nation_spatial_values, nation_lookup=nation_lookup, key=key
        )
    df['Bounding Box'] = df['Bounding Box'].apply(combine_bounding_boxes)
    return df


def hdx_derive_date_fields(df: pd.DataFrame) -> pd.DataFrame:
    """Fill Date Range and Temporal Coverage from the HDX dataset date."""
    df['Date Range'] = df['dataset_date_raw'].apply(hdx_date_range)
    df['Temporal Coverage'] = df['dataset_date_raw'].apply(hdx_temporal_coverage)
    return df.drop(columns=['dataset_date_raw'])


def hdx_split_dates(value) -> list[str]:
    """Return the start and end of "[YYYY-MM-DD... TO YYYY-MM-DD...]", or an empty list."""
    if not isinstance(value, str) or not value.startswith('['):
        return []
    dates = value.strip('[]').split(' TO ')
    return dates if len(dates) == 2 else []


def hdx_date_range(value) -> str | None:
    """Return "YYYY-YYYY", even when both years are the same."""
    years = [date[:4] for date in hdx_split_dates(value)]
    if not years or not all(len(year) == 4 and year.isdigit() for year in years):
        return None
    return '-'.join(years)


def hdx_temporal_coverage(value) -> str | None:
    """Return "YYYY-MM-DD to YYYY-MM-DD", or one date when both are the same."""
    dates = [date[:10] for date in hdx_split_dates(value)]
    if not dates:
        return None
    start, end = dates
    return start if start == end else f"{start} to {end}"
