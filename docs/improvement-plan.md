# Improvement plan

Review date: 2026-12-28

## Where things stand

The basic design is working. Every harvester uses the same base class, the newer
ones follow the template closely, and 713 of 719 tests pass. The clutter comes
from three places:

- Code that was copied instead of shared.
- Older harvesters written before the current rules.
- Dashboard pages built one at a time.

The review also found a few bugs that can affect which records get published or
unpublished. Those come first.

## The plan

| Step | Goal | Size | Details |
| --- | --- | --- | --- |
| 1 | Fix the bugs that affect uploads | Medium | [Bugs](improvement-plan/bugs.md) |
| 2 | Make the tests trustworthy | Small | [Bugs](improvement-plan/bugs.md#failing-tests) |
| 3 | Tidy unused code and document scripts | Small | [Unused code](improvement-plan/unused-code.md) |
| 4 | Align the harvesters | Medium | [Harvesters](improvement-plan/harvesters.md) |
| 5 | Refresh the dashboard | Medium | [Dashboard](improvement-plan/dashboard.md) |
| 6 | Split the largest files | Large, optional | [Harvesters](improvement-plan/harvesters.md#later-the-largest-files) |

Each step can be its own pull request, or several small ones. Harvests can
continue between steps.

### 1. Fix the bugs that affect uploads

**Status:** Done on the `housekeeping` branch on 2026-12-28, waiting for review.

- **A portal outage looks like deleted records.** If a site is down during a
  harvest, its records are marked "unpublished." The fix is to hold them and list
  the site for review if it keeps failing.
- **Running a harvest twice in one day loses the first upload file.** The second
  run replaces it with a nearly empty one.
- **An ArcGIS test run overwrites that day's real output and report.**
- **Themes ignore titles** in the ArcGIS, CKAN, and Socrata harvesters.
- **ArcGIS keywords lose their spaces.** "Inland Waters" is saved as
  "InlandWaters."

### 2. Make the tests trustworthy

**Status:** Done on the `housekeeping` branch on 2026-12-28. GitHub starts running
the tests once the workflow files are in a pull request. The [test guide](tests.md)
lists the test categories and what GitHub runs.

Fix the 6 failing tests, then have GitHub run the tests on every pull request.
Nothing runs them automatically today.

### 3. Tidy unused code and document scripts

**Status:** Done on the `housekeeping` branch on 2026-12-28.

- Delete a short list of functions and files that nothing uses.
- Keep all of the one-off scripts, and document what each one does.
- Move the ISGS and PASDA Portal harvesters to `harvesters/deprecated/`.

### 4. Align the harvesters

- Move the copied ArcGIS, CKAN, and Socrata code into `utils/`. *The upload,
  report, and lookup code moved in step 1.*
- Bring five older harvesters in line with the rules in `AGENTS.md`.
- Run every harvester through one shared path instead of separate copies in
  `main.py`.

### 5. Refresh the dashboard

- Give every page the same header, styles, run button, and log window.
- Turn the three nearly identical curation pages into one.
- Group the home page into Harvest, Curate, and Report.
- Add pages for tasks that currently need the terminal.

### 6. Split the largest files (optional)

The task dashboard, PASDA, and OAI files are 1,900 to 5,300 lines each. They
work, so leave them until the steps above are done.

## Ground rules

- **Do not delete anything in `inputs/` or `outputs/`.** They are kept out of GitHub
  on purpose, because the spreadsheets and datasets get very large.
- **Expect each computer to have different files.** Harvests are run on more than
  one computer, so a file missing from one may be on another. A missing file is not
  a sign that something is unused or broken.
- **Keep shared information in GitHub.** Anything both people need, such as failure
  counts and portal review decisions, belongs in `registry/` or `reports/`.
- **Explain missing files.** When the dashboard cannot find a local file, it should
  say the file may be on another computer.

## Decisions made

- **Unreachable portals:** Hold their records. List a site for review
  after 3 failed harvests in a row over at least 30 days, or when its record count
  drops by 25% or more. Only a person can retire a portal. See
  [the rules](improvement-plan/bugs.md#1-a-portal-outage-is-treated-as-deleted-records).
- **One-off scripts:** Keep them all for now and document them better. See
  [the list](improvement-plan/unused-code.md#one-off-scripts-to-document).
- **ArcGIS keywords:** Keep the spaces.
- **ISGS and PASDA Portal harvesters:** Do not delete them. Move them to a
  deprecated folder. See
  [the steps](improvement-plan/harvesters.md#deprecated-harvesters).

## Separate housekeeping: 130 GB of leftover Git data

The hidden `.git` folder on this computer is 132 GB, but the project history needs
only a tiny part of that. The rest is mostly TIFF and ZIP files that were staged
at some point and never committed. This affects only this computer, not GitHub.

It can be cleared with `git gc`. That is permanent, so first confirm the original
imagery is stored somewhere else. See
[the details](improvement-plan/unused-code.md#leftover-git-data).
