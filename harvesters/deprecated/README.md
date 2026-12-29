# Deprecated harvesters

These harvesters are kept for reference. They no longer run from the dashboard, and
their code is not being updated.

| Harvester | Retired | Why | Use instead |
| --- | --- | --- | --- |
| `isgs.py` (Illinois State Geological Survey) | 2026-12-28 | ISGS website changed structure | Manual curation |
| `pasda_portal.py` (PASDA search results page) | 2026-12-28 | Replaced by the PASDA Metadata Directory harvester | `harvesters/pasda.py` |

Their web pages are in `pages/`, and their settings are in `config/deprecated/`.

## Known problems

`isgs.py` assigns themes before the title is filled in, so words in the title are
never checked. It also defines extra methods that `AGENTS.md` no longer allows.

## Bring one back

1. Move the harvester back to `harvesters/` and its settings back to `config/`.
2. Add it to `HARVESTER_REGISTRY` in `routers/jobs.py`.
3. Add a `page:` section to its settings file, using another harvester's as a model. Its
   page is then `/harvesters/<name of the settings file>`. The old page in `pages/` has the
   text.
4. Add it to `HARVESTERS` in `dashboard/harvester_list.py`, which lists it on the home page. For ISGS, also restore
   `py_isgs` in `HARVEST_WORKFLOW_STATIC_PAGES` in `dashboard/harvest_task_dashboard.py`.
