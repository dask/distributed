---
name: visual-retest-dashboards
description: Visually retest Dask Bokeh dashboards on Linux, macOS and Windows. Start a deterministic long-running task load, screenshot the Status and Workers dashboards with the first usable installed modern browser (Chrome/Chromium/Brave/Edge via CDP or Firefox via BiDi), and compare the four environments mindeps-optional, py314, nightly and py314 at the latest release tag. Use whenever the user asks to visually retest, screenshot, or compare Bokeh dashboards, check dashboard rendering across environments, or verify a dashboard fix visually. MUST be run proactively by an agent after it finishes any non-trivial maintenance on `distributed/dashboard/`, dashboard CSS, dashboard templates, Bokeh compatibility, or dashboard tests, before reporting completion.
---

# Visually retest Bokeh dashboards

Goal: catch dashboard regressions that unit tests miss — collapsed plots, missing axes,
empty canvases, wrong task data, JS exceptions — by rendering the same deterministic
workload in four dependency environments.

## Hard rules

- Run all four environments. Never silently skip one or substitute a different env.
- Use **one** browser only: the first installed browser that passes the headless smoke
  test. The scripts accept Chrome, Chromium, Brave, Edge, or Firefox and do not require
  Selenium, Playwright, geckodriver, or any network download. Do not retest on multiple
  browsers. On this project, test locally on Linux only; do not attempt Windows/macOS
  runs or a Windows/macOS CI matrix.
- The scripts work on Linux, macOS and Windows with Python's standard library plus
  `pixi`. The Linux validation uses whichever browser is found first; on Linux the
  `/snap` shims and other broken wrappers are skipped automatically.
- Screenshots are **uncommitted artifacts** in the `distributed` root. Never `git add`
  or commit them, never push them to a branch, and never embed base64/data URIs in a
  GitHub post.
- **Never create, edit or delete a GitHub post unless the user explicitly asked for
  exactly that action in the current conversation.** A proactive dashboard retest does
  not authorize a PR comment. If no explicit post request was made, stop after visual
  inspection and tell the user where the uncommitted screenshots are.
- Running on a PR requires a *new* comment, not editing an existing one.

## Run

From the repository root (default output directory is `<repo>/distributed`):

```bash
python .agents/skills/visual-retest-dashboards/scripts/retest.py
```

Useful overrides: `--tag 2026.11.0`, `--browser /path/to/firefox`,
`--settle 10`, `--task-seconds 180`, `--out-dir <dir>`, `--timeout <seconds>`.
Pass `--tag` only when the user asked for a specific tag; otherwise the script picks the
highest numeric release tag available on `upstream`/`origin` and locally, fetches it if
needed, and checks it out in a **temporary detached worktree**. The `py314-release` run
uses the `py314` pixi env with `PYTHONPATH` pointing at that worktree, so it exercises
the tagged dashboard sources without disturbing the current branch. The worktree is
removed afterwards.

The first `pixi run -e mindeps-optional` may take several minutes while pixi installs
the environment from `pixi.lock`; do not cancel it.

### What is generated

For each label `mindeps-optional`, `py314`, `nightly`, `py314-release`:

- `distributed/dashboard-retest-<label>.png` — the **contact sheet to attach**: Status
  dashboard on top, Workers dashboard below, with the environment and versions in the
  caption.
- `distributed/dashboard-retest-<label>-status.png` and
  `distributed/dashboard-retest-<label>-workers.png` — full-resolution raw captures.
- `distributed/dashboard-retest-<label>.png.json` — expected task data, versions, Bokeh
  readiness, DOM probes, and JS errors.
- `distributed/dashboard-retest-<label>.log` — the full pixi/capture log.

Also `distributed/dashboard-retest-report.json`: browser, release tag and commit, PR
context, all four results, automated anomaly findings, and the visual-inspection
checklist.

## Deterministic workload

`scripts/capture.py` starts `LocalCluster(n_workers=2, threads_per_worker=1)`,
completes six short `retest-warmup-*` tasks, then submits six long
`retest-burn-*` tasks. Both Status and Workers dashboards are captured **while the long
tasks are still running**, after Bokeh plots are ready and stream updates have flowed
in. A stop file lets tasks exit promptly at teardown. Do not replace this with an idle
cluster, a `.compute()`, a static HTML dump, or a screenshot of an empty dashboard.

## Compare visually — mandatory

1. Read `distributed/dashboard-retest-report.json`. It is not a pass/fail substitute.
2. Open **all four contact sheets** with an image-capable `read` (or image viewer).
   Also open raw captures when a detail is too small to judge.
3. In every screenshot verify:
   - Status: navigation bar/tabs; Task Stream with non-empty rectangles; Tasks
     Processing with bars; Task Progress reading `total: 12`, `errored: 0`;
     `retest-warmup` `6/6` finished; `retest-burn` still in flight, with
     queued/striped and/or processing segments; readable axes, tick labels, plot titles
     and legends.
   - Workers: two worker rows in the table, non-collapsed CPU/memory plots, and labels.
   - No blank/collapsed plots, clipped panels, missing axes, missing/duplicated task
     names, wrong counts, HTTP/JS error text, or wildly different layout geometry.
4. Compare the four outputs. Bokeh 3.1 (mindeps-optional), Bokeh 3.10 (py314),
   nightly Bokeh 4 dev and the tagged baseline can legitimately differ in styling,
   fonts and anti-aliasing. They must still show the **same task data and coherent
   plot geometry**. The tagged baseline uses released dashboard code; differences caused
   by the dashboard maintenance under review should be called out explicitly rather
   than treated as identical.

Anomalies include: any failed env/capture, missing or unreadable PNG, `bokeh_ready:
false`, JS console errors in the diagnostics, missing `retest-warmup`/`retest-burn`,
missing 2-worker table, collapsed/blank/mis-axed plots, or any unexplained
cross-environment divergence.

### Alert — make it impossible to miss

If there is **any** anomaly, begin your user-facing response with exactly:

```
🚨🚨🚨 DASHBOARD VISUAL ANOMALIES DETECTED 🚨🚨🚨
```

Then list which environment(s), which dashboard, what differs from the expected task
data, and the relevant screenshot/report paths. Do not bury the warning after a
success summary. If there are no anomalies, still state plainly
`No dashboard visual anomalies detected`, name the four inspected screenshots, and
list any expected version differences you excluded.

## PR comment (only when explicitly requested)

Determine the PR with `gh pr view --json number,url,headRefName` (or use the URL the
user supplied). If no PR is in scope, **do not post**; leave the screenshots
uncommitted and tell the user their paths.

The comment MUST begin with an AI-generated-content notice. Use this template, with
`<ANOMALY SECTION>` replaced as described below:

```markdown
> [!WARNING]
> **AI-GENERATED CONTENT:** this comment and the four attached screenshots were
> generated autonomously by an AI coding agent and have not been reviewed by a human.
> This is not a human review or approval.

Bokeh dashboard visual retest, same workload in `mindeps-optional`, `py314`, `nightly`,
and `py314` at release tag `<TAG>`. Browser: `<BROWSER>`. Status and Workers dashboards
are stacked in each contact sheet.

Expected load: six `retest-warmup` tasks finished, six `retest-burn` tasks in flight,
two workers, 12 tasks total, zero errors.

<ANOMALY SECTION>

![mindeps-optional](distributed/dashboard-retest-mindeps-optional.png)
![py314](distributed/dashboard-retest-py314.png)
![nightly](distributed/dashboard-retest-nightly.png)
![py314 at <TAG>](distributed/dashboard-retest-py314-release.png)
```

If anomalies exist, `<ANOMALY SECTION>` must start with a visibly loud heading:

```markdown
## 🚨🚨🚨 DASHBOARD VISUAL ANOMALIES DETECTED 🚨🚨🚨

- `<env>` / `<dashboard>`: ...
```

Otherwise use `## ✅ No visual anomalies detected` and a short note on expected
version differences.

Write the body to `distributed/dashboard-retest-comment.md` (ignored, never committed),
then create exactly **one new** comment. Run from the repository root so the relative
image references resolve, and let `gh` rewrite local paths to uploaded attachments:

```bash
gh pr comment <PR-NUMBER> --repo dask/distributed \
  --body-file distributed/dashboard-retest-comment.md \
  --attach 'distributed/dashboard-retest-mindeps-optional.png#mindeps-optional Status and Workers dashboards' \
  --attach 'distributed/dashboard-retest-py314.png#py314 Status and Workers dashboards' \
  --attach 'distributed/dashboard-retest-nightly.png#nightly Status and Workers dashboards' \
  --attach 'distributed/dashboard-retest-py314-release.png#py314 release-tag Status and Workers dashboards'
```

Verify with `gh pr view <PR-NUMBER> --json comments` that all four attachments appear
and the AI notice is the first line. If `gh --attach` is unsupported or the upload
fails, stop and tell the user; do not commit screenshots, edit an existing comment, or
post a second comment without checking. Confirm the four screenshots remain
uncommitted with `git status --short`.

## Trigger for proactive runs

Any non-trivial maintenance of `distributed/dashboard/`, Bokeh version compatibility,
dashboard templates/CSS, or dashboard test fixtures counts. After code changes and
their unit tests pass, run this skill before reporting completion — even if the user did
not ask for a visual retest. Mention the visual result in the final summary. If no
explicit GitHub-post request was made, do not post anything; leave the screenshots
uncommitted.
