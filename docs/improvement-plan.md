# Improvement plan

Review date: 2026-12-28

## What is left

Everything else in this plan was finished by 2026-12-29.

| Work | Waiting for |
| --- | --- |
| [Portal outages](improvement-plan/bugs.md#1-a-portal-outage-is-treated-as-deleted-records) that look like deleted records | The GBL Admin replacement |
| [Second harvests on the same day](improvement-plan/bugs.md#2-a-second-run-on-the-same-day-replaces-the-upload-file) that replace the first upload files | The GBL Admin replacement |
| [The PASDA harvester](improvement-plan/harvesters.md#later-the-largest-files), which is 4,632 lines | The harvester refactor |
| [The PASDA registry file](improvement-plan/bugs.md#smaller-items), which is nearing GitHub's size limit | The harvester refactor, or sooner if it grows quickly |

## Where things stood

At the review, the basic design was working. Every harvester used the same base class,
the newer ones followed the template closely, and 713 of 719 tests passed. The clutter
came from three places:

- Code that was copied instead of shared.
- Older harvesters written before the current rules.
- Dashboard pages built one at a time.

The review also found a few bugs that could affect which records get published or
unpublished. Those came first.

## The plan

| Step | Goal | Size | Details |
| --- | --- | --- | --- |
| 1 | Fix the bugs that affect uploads | Medium | [Bugs](improvement-plan/bugs.md) |
| 2 | Make the tests trustworthy | Small | [Bugs](improvement-plan/bugs.md#failing-tests) |
| 3 | Tidy unused code and document scripts | Small | [Unused code](improvement-plan/unused-code.md) |
| 4 | Align the harvesters | Medium | [Harvesters](improvement-plan/harvesters.md) |
| 5 | Refresh the dashboard | Medium | [Dashboard](improvement-plan/dashboard.md) |
| 6 | Simplify the largest files | Large, optional | [Task dashboard](improvement-plan/task-dashboard.md), [other files](improvement-plan/harvesters.md#later-the-largest-files) |
| 7 | Refresh the live dashboard and Collection Cycles | Medium | [Live site](improvement-plan/live-site.md) |

Each step can be its own pull request, or several small ones. Harvests can
continue between steps.

### 1. Fix the bugs that affect uploads

**Status:** Partly on hold. The last three fixes below, and the shared upload and
report code, were finished on 2026-12-28. The first two are on hold until the
planned GBL Admin changes are settled, because GBL Admin may be a better place to
handle them. A working version is saved on the `unpublishing-review` branch.

- **A portal outage looks like deleted records.** If a site is down during a
  harvest, its records are marked "unpublished." *On hold.* Until this
  is settled, check the harvest report for errors before uploading.
- **Running a harvest twice in one day loses the first upload file.** The second
  run replaces it with a nearly empty one. *On hold.* Until this is settled, upload or
  rename the first files before running again.
- **An ArcGIS test run overwrites that day's real output and report.**
- **Themes ignore titles** in the ArcGIS, CKAN, and Socrata harvesters.
- **ArcGIS keywords lose their spaces.** "Inland Waters" is saved as
  "InlandWaters."

### 2. Make the tests trustworthy

**Status:** Done on 2026-12-28. The [test guide](tests.md) lists the test categories
and what GitHub runs.

Fix the 6 failing tests, then have GitHub run the tests on every pull request.

### 3. Tidy unused code and document scripts

**Status:** Done on 2026-12-28.

- Delete a short list of functions and files that nothing uses.
- Keep all of the one-off scripts, and document what each one does.
- Move the ISGS and PASDA Portal harvesters to `harvesters/deprecated/`.

### 4. Align the harvesters

**Status:** Done on 2026-12-28.

- Move the copied ArcGIS, CKAN, and Socrata code into `utils/`. *The upload,
  report, and lookup code moved in step 1.*
- Bring the older harvesters in line with the rules in `AGENTS.md`. *Done on
  2026-12-28.*
- Run every harvester through one shared path instead of separate copies in
  `main.py`. *Harvests now run in the background, so other pages stay usable.*

### 5. Refresh the dashboard

- Give every page the same header, styles, run button, and log window. *Done for the
  home and harvester pages on 2026-12-28, and the OAI-PMH page on 2026-12-29.*
- Turn the three nearly identical curation pages into one. *Done 2026-12-29.*
- Group the home page into harvesters, curation, and reports. *Done 2026-12-28.*
- Add pages for tasks that currently need the terminal. *Done 2026-12-29: PGC,
  Oregon Digital, and Check an ArcGIS Portal.*

### 6. Simplify the largest files (optional)

**Status:** The [task dashboard](improvement-plan/task-dashboard.md) was finished on
2026-12-29, and so were the shared curation steps. The PASDA harvester, the only
[large file](improvement-plan/harvesters.md#later-the-largest-files) left, is deferred.

1. Remove unused code. *Done 2026-12-29.*
2. Retire the pages that nothing links to. *Done 2026-12-29.*
3. Describe each page once, and have each button build only its own pages. *Done
   2026-12-29.*
4. Use one template and one set of styles, matching the rest of the dashboard. *Done
   2026-12-29.*
5. Split what is left into smaller files. *Done 2026-12-29.*
6. Move the steps that the curation pipelines share into one file. *Done 2026-12-29.*

The PASDA file is also large. It works, so it is deferred until the harvester refactor.

### 7. Refresh the live dashboard and Collection Cycles

**Status:** Done on 2026-12-29.

- Give the public homepage and the Collection Cycles page the look of the local
  dashboard, with one heading per box and no small capitals labels.
- Keep several cycles: current, next, and past.
- Add a page to the local dashboard for adding the next cycle and checking off items.
  *Done 2026-12-29.*

## Ground rules

- **Do not delete anything in `inputs/` or `outputs/`.** They are kept out of GitHub
  on purpose, because the spreadsheets and datasets get very large.
- **Expect each computer to have different files.** Harvests are run on more than
  one computer, so a file missing from one may be on another. A missing file is not
  a sign that something is unused or broken.
- **Keep shared information in GitHub.** Anything both people need belongs in
  `registry/` or `reports/`.
- **Explain missing files.** When the dashboard cannot find a local file, it should
  say the file may be on another computer.

## Decisions made

- **Unreachable portals:** On hold. Holding records in the harvesters was judged too
  complex, so harvests unpublish missing records as before. Revisit this with the GBL
  Admin changes. See
  [the saved version](improvement-plan/bugs.md#1-a-portal-outage-is-treated-as-deleted-records).
- **One-off scripts:** Keep them all for now and document them better. See
  [the list](improvement-plan/unused-code.md#one-off-scripts-to-document).
- **ArcGIS keywords:** Keep the spaces.
- **ISGS and PASDA Portal harvesters:** Do not delete them. Move them to a
  deprecated folder. See
  [the steps](improvement-plan/harvesters.md#deprecated-harvesters).

## Separate housekeeping: leftover Git data

**Status:** Done on 2026-12-28. The hidden `.git` folder on one computer had grown to
132 GB and is now 1.9 GB. See
[the details](improvement-plan/unused-code.md#leftover-git-data).
