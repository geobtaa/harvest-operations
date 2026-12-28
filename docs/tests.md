# Test guide

The tests check that harvests, uploads, and pages still work after a change. There
are 742, and all of them together take well under a minute.

## Categories

| Category | What it covers | Tests | Importance | On GitHub |
| --- | --- | --- | --- | --- |
| `harvests` | Regular harvests, held records, and upload files | 104 | Vital | Every pull request |
| `pasda` | PASDA records and its S3 files | 172 | Vital | Every pull request |
| `metadata` | Shared cleanup of dates, places, subjects, and creators | 104 | Vital | Every pull request |
| `dashboard` | Task dashboard reports and GitHub issue syncing | 40 | Useful | Every pull request |
| `occasional` | Harvesters that run once in a while, such as uMedia and OAI-PMH | 83 | Useful | Every pull request |
| `pages` | Web pages and the addresses their buttons call | 35 | Useful | Every pull request |
| `curation` | Everything in `curation/tests/` | 135 | Useful | Only when `curation/`, `harvesters/`, or `utils/` changes |
| `one_off` | One-off scripts in `scripts/` | 69 | Low | Never |

The counts are from 2026-12-28. The list of files in each category is in
[conftest.py](../conftest.py).

## Run the tests

| To run | Type this in the project folder |
| --- | --- |
| Everything | `uv run pytest` |
| One category | `uv run pytest -m pasda` |
| What GitHub runs on every pull request | `uv run pytest -m "not curation and not one_off"` |
| One file | `uv run pytest tests/test_ckan_harvester.py` |

Run `uv run pytest -m one_off` yourself after changing a one-off script, because
GitHub does not.

## On GitHub

- [tests.yml](../.github/workflows/tests.yml) runs on every pull request and every
  push to `main`. It also checks the code for mistakes with `ruff`.
- [curation-tests.yml](../.github/workflows/curation-tests.yml) runs the curation
  tests. Besides the three folders above, it runs when the project's dependencies or
  test setup change.
- A few curation tests need GDAL's command-line tools, which GitHub does not have, so
  they are skipped there.

## Add a test

1. Put it in the file for the code it checks, or create `tests/test_<name>.py`.
2. For a new file, add its name to a category in `conftest.py`. An unlisted file
   still runs on GitHub, but no category includes it.
3. Do not read from `inputs/` or `outputs/`. Those folders are not synced, so create a
   small sample inside the test.
4. Check what the code does, not the exact wording or styling of a page. If the
   harvesters share the code, testing it with one harvester is enough.
