"""List the fields of the GeoBTAA schema in a CSV.

Needs:   schemas/geobtaa_schema.yaml
Creates: schemas/schema_fields.csv
Run:     uv run python scripts/yaml2csv.py
"""

import yaml
import pandas as pd

with open("schemas/geobtaa_schema.yaml", "r", encoding="utf-8") as f:
    schema = yaml.safe_load(f)

fields = schema.get("fields", [])
df = pd.DataFrame(fields)
df.to_csv("schemas/schema_fields.csv", index=False)
