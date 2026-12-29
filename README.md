# harvest-operations

`harvest-operations` is a Python project for running metadata harvests, related data-processing jobs, and supporting reports for GeoBTAA workflows.

At the center of the repository is a small FastAPI application that serves browser-based admin pages for launching harvesters and reviewing a few supporting tools. Around that app is a larger collection of reusable harvester modules plus many one-off scripts for source-specific maintenance, downloads, comparisons, transformations, and report generation.

## Project Structure

The repository includes:

1. A Python/FastAPI admin surface for running harvest jobs in the browser.
2. A library of reusable harvester classes and utilities.
3. A working repository of standalone scripts for one-off or periodic operational tasks.

### Main code structure

- `main.py` starts the FastAPI application, mounts the static admin pages, and exposes browser-triggered harvester endpoints.
- `routers/` contains FastAPI router modules for job execution and schema-related endpoints.
- `harvesters/` contains the source-specific harvester classes. Most harvesters inherit from `harvesters/base.py`, which defines the shared pipeline for fetching, parsing, flattening, building dataframes, cleaning, validating, and writing outputs.
- `utils/` contains shared Python helpers used by harvesters and scripts.
- `curation/` contains staged, YAML-driven dataset curation workflows and the
  retained one-off curation utilities. These workflows reuse the repository's
  harvester rules, schemas, and reference data while preserving manual review
  checkpoints.



### Directory guide

| Path | Purpose |
| --- | --- |
| `main.py` | FastAPI entry point. Serves the admin UI, and mounts `static/`. The run endpoints are in `routers/`. |
| `harvesters/` | Source-specific harvester implementations such as ArcGIS, CKAN, Socrata, PASDA, HDX, OAI-QDC, and others. |
| `harvesters/base.py` | Shared base class for the common harvest pipeline. |
| `routers/` | FastAPI routers, including job execution endpoints such as `/jobs/{job_id}/stream` and `/jobs/{job_id}/run`. |
| `static/` | Styles and scripts for the web pages. |
| `templates/` | The home page, the curation page, the one template used for every harvester page, and the options some of them offer. |
| `config/` | YAML job definitions. These connect a job id to a harvester type plus the input and output file paths it should use. A `page:` section holds the text for the harvester's page. |
| `schemas/` | Metadata schema files, schema maps, controlled value files, and other schema-support assets. |
| `utils/` | Reusable helpers for field derivation, cleaning, validation, file IO, spatial matching, and output writing. |
| `scripts/` | Standalone Python scripts for one-off jobs and operational tasks that are not all wired into FastAPI. This includes download helpers, comparison tools, report builders, and data transforms. |
| `inputs/` | Local working inputs used by harvesters and scripts, usually CSVs or other source files supplied before a run. |
| `reference_data/` | Lookup tables and enrichment data used during normalization and matching. |
| `curation/` | Dataset acquisition and derivative workflows, including the staged ArcGIS Hub curation pipeline. |
| `curation/run_records/` | Versioned portable run manifests, exact job YAML snapshots, and final metadata CSVs; large generated artifacts are excluded. |
| `reports/` | Generated dashboard reports and related HTML/CSV report outputs. |
| `tests/` | Pytest coverage for harvesters, scripts, report builders, and static admin pages. |
| `pyproject.toml` and `uv.lock` | The single dependency definition and lockfile for the harvester, curation workflows, and local launcher. |
| `start-fastapi.command` | Convenience launcher that starts the FastAPI app locally and sources `.secrets.local` if present. |

## How Harvesters Run

There are two common ways jobs are run in this repository.

### Browser-driven harvesters

The FastAPI app opens the Harvest Task Dashboard at `/`. From there, a user can open a harvester's page, such as `/harvesters/arcgis`, and start a run in the browser.

The page calls `/jobs/{job_id}/stream`, which runs the harvest in the background and shows its
messages as it goes. It ends with Completed or Failed, and links to the output files. Closing
the page stops the harvest, unless it has started saving files; then it finishes.

The same script works from the terminal. Use `--option` for the choices offered on the page:

```bash
uv run python scripts/run_harvest.py ckan
uv run python scripts/run_harvest.py arcgis --option test_run=true
```

The dashboard's own tasks, such as Triage and Reports, use `/jobs/{job_id}/run`.

**To add or change a harvester page,** edit the `page:` section of its file in `config/`. The
shared layout is in `templates/harvester.html`. For a new page, also add the
harvester to `HARVESTERS` in `dashboard/harvester_list.py`, which fills the home page's list. If the harvester has options, list them in `HARVEST_OPTIONS` in
`routers/jobs.py` and add a form in `templates/options/`.

The **Data Curation** page, such as `/curation/arcgis`, runs the staged ArcGIS, CKAN, and
Socrata curation workflows. It reads YAML jobs from `curation/jobs/`, runs each stage
separately, and keeps the manual metadata review as a required step. New YAML jobs can be
created from each source's template and edited on that page. The settings that differ
between sources are in `SOURCES` in `routers/curation.py`.

The **Check an ArcGIS Portal** page harvests one portal, or one extra list of portals,
without making upload files or changing the registry. It uses
`scripts/run_arcgis_review.py`.

The **OAI-PMH Harvester** page follows the same source-job model for university
repositories. It discovers every `type: oai_qdc` YAML in `config/`, creates new
settings files from `config/templates/oai_pmh.yaml`, and has a button for each step:
checking the settings and connection, listing collections, downloading, and building.
See `harvesters/oai_pmh_jobs.md` for the job schema and terminal commands.

The [Oregon Digital maps workflow](harvesters/oregon_digital_workflow.md)
reconstructs the existing JSON harvest and designs collection discovery,
companion OAI metadata, cache reuse, and IIIF verification.

In either case, the Python code reads the corresponding YAML in `config/`, creates the correct harvester class, runs the harvest pipeline, and writes outputs to the configured destination files.

For example, the ArcGIS browser workflow is:

1. Start the FastAPI app locally.
2. Open `http://localhost:8000/`.
3. Download both current CSVs and select **Generate Workflow Inputs**.
4. Open the ArcGIS harvester page and select **Run Harvester**.
5. When the run ends, follow the steps under **What to do next**.

### One-off scripts

Not every task belongs in the browser UI. The `scripts/` directory contains many standalone scripts for tasks such as:

- downloading source data for local processing,
- generating dashboard or upload files,
- comparing outputs,
- cleaning or transforming data,
- supporting one-time operational work.

Some scripts are recurring operational tools, and some are ad hoc utilities kept in the repository because they are useful for ongoing metadata work. The README in [`scripts/readme.md`](scripts/readme.md) documents several of the main ones.

### Retaining enrichments after a reharvest

The [enrichment reconciliation workflow](enrichments/README.md) matches Michigan
resource identities across changed source IDs, preserves canonical IDs and manual
metadata, and exports new-item and review queues alongside a reusable alias registry.

## Local Setup

### Requirements

- Python `3.12` is the expected local version in this repository (`.python-version`).
- `uv` manages Python dependencies and the shared repository environment.

### Set up a local environment

Create the repository environment from the committed lockfile:

```bash
uv sync --locked
```

This creates one `.venv` at the repository root for both the harvester and
`curation/`. Activation is optional; the commands below use `uv run`.

### Start the FastAPI app

The simplest way to start the project locally is:

```bash
./start-fastapi.command
```

That script:

- changes into the repository root,
- sources `.secrets.local` if the file exists,
- runs `uv run --locked uvicorn main:app --reload`.

After startup, the main local URLs are:

- `http://localhost:8000/` for the browser admin pages
- `http://localhost:8000/docs` for FastAPI's autogenerated API docs

If you prefer to start the app yourself, run:

```bash
uv run --locked uvicorn main:app --reload
```

## Configuration and Inputs

- Job definitions live in `config/*.yaml`.
- Those YAML files point to the harvester type plus the input and output paths for that job.
- Many harvesters expect local files in `inputs/` before they are run.
- Output locations vary by job and are usually defined directly in the job YAML, commonly under `outputs/` or `reports/`.

## Local Secrets

Some local workflows use environment variables, including the harvest task dashboard's optional GitHub issue lookup.

To provide local secrets:

1. Create `.secrets.local` in the repository root.
2. Add exports such as:

```zsh
export GEOBTAA_PROJECTS_TOKEN='YOUR_TOKEN_HERE'
```

3. Start the app with `./start-fastapi.command`.

Because `start-fastapi.command` sources `.secrets.local` before launching FastAPI, changes to that file require a full server restart.

## Development Notes

- Run tests with `uv run pytest`. See the [test guide](docs/tests.md) for the categories and how to run just one.
- Add new harvesters under `harvesters/` and define their job configuration in `config/`.
- If a task does not fit the reusable harvester model, it may belong in `scripts/` instead.
- See [`curation/README.md`](curation/README.md) for workflows that combine
  automated file processing with required manual metadata review.

## Publishing Dashboard Reports On GitHub Pages

This repository includes a GitHub Pages workflow that publishes generated dashboard HTML files from `reports/` as a static site.

How it works:

1. Generate dashboard reports locally so new dated `reports/*.html` files exist.
2. Commit and push those report files to `main`.
3. GitHub Actions runs `.github/workflows/publish-dashboard-pages.yml`.
4. The workflow publishes the latest views plus dated archives.

You can also build the site locally with:

```bash
uv run python -m dashboard.build_pages_site --reports-dir reports --output-dir site
```

That command writes a deployable static site into `site/`.

The dashboard homepage and its public **Current collection focus** page are generated from
`dashboard/collection_cycles.json`. To change it, select **Edit** beside the Collection Cycles
on the local dashboard. There you can check off items, change statuses, and add the next cycle.
The Pages workflow republishes the site when the file is pushed to `main`.
