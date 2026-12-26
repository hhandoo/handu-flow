---
title: "Load report: an HTML page and JSON for every run"
description: "The report handu-flow writes after each Spark run: a diagram of all feeds with changed rows, data quality checks, timing and errors."
---

# Load report

After every run, handu-flow writes a report to the project folder:

```text
<project>/outbound/<YYYY-MM-DD>/<run id>/
├── load_report.html    open it in a browser
└── load_report.json    the same facts for programs
```

The date is the day the run started, in the driver's time zone. The path is also in
`RunResult.report_path`, in `Orchestrator.report_path` (which is set when `run()` raises, too)
and in the run log.

The page is one file. It needs no server and loads nothing from the network, so you can mail it
or attach it to a ticket.

![A load report with 300 feeds, one of which failed](assets/load-report.png)

## What the page shows

**Top.** The result in one sentence, the totals, and the six stages of the run with their
durations. When a run stopped, the reason and the affected feeds follow.

**Diagram.** Each block is a feed: load type, result, source, target, checks passed before and
after the load, duration, and the rows inserted, updated and deleted. Feeds stand in waves from
left to right. A long chain, or a wave with many feeds, continues in further rows and columns.

| Line | Meaning |
|---|---|
| double, green | the feed reads the table the other feed writes |
| dashed, grey | the feed waits for the other one (`depends_on`) |

| Block | Meaning |
|---|---|
| green, ✓ Loaded | rows were written |
| grey, = Nothing new | the source had not changed; nothing was written |
| red, ✕ | the load failed, or a check of this feed failed |
| dashed border, – Not loaded | the run stopped before this feed |

It works for hundreds of feeds:

| To | Do |
|---|---|
| zoom | turn the mouse wheel, pinch, press `+` and `-`, or use the buttons |
| see everything | press `0`, or **Fit** |
| move | drag, or click in the overview map |
| find a feed | type a part of its name or table and press Enter |
| see only some results | choose one in the list beside the search |
| open the details | click a block, or press Enter on it |
| go from feed to feed | press the arrow keys |

Zoomed out, a block shows only its name and result, then only its result. The details list the
schema, keys, options, versions read and written, every check with its counts, and the full
error.

**Feeds** and **Checks** are tables you can sort and filter. **Timeline** shows when each stage
and feed ran. **System** lists the versions of Python, Spark, Delta Lake, Java and PyYAML in this
run beside the ones handu-flow supports, the main Spark settings and the project's settings.

## How rows are counted

| Load type | Inserted | Updated | Deleted |
|---|---|---|---|
| `FULL_LOAD` | rows the target was written with | – | – |
| `APPEND_LOAD` | rows appended | – | – |
| `INCREMENTAL_CDC` | new keys | changed keys | deleted keys |
| `SCD_TYPE_2` | new versions | versions replaced by a new one | versions ended because the key was deleted |

A failed load shows no row counts. That does not always mean that nothing was written:

- **Loaded, maintenance failed** (`HF-LOAD-007`, `-008`, `-027`): the data is in the target. Only
  `OPTIMIZE`, `VACUUM` or the partitioning after it failed.
- **Loaded, lease lost** (`HF-LOAD-024`): the data is in the target, but another run or an operator
  took the lease before the load had finished. Run again.
- **Interrupted, result unknown:** the run was stopped while this feed was loading. Its target
  has either the old or the new data. Run again; that is safe.

## Settings

Optional, in `config.ini`:

```ini
[OUTBOUND]
enabled = true
directory_name = outbound
```

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `true` | `false` writes no report. |
| `directory_name` | `outbound` | Folder below the project folder, such as `outbound` or `var/reports`. It must not be, contain or lie in the log folder or `feed_configuration`. |

A project that already logs to `outbound` gets `outbound_reports` when it does not name a
folder. An invalid section stops the run with `HF-CONFIGURATION-007`.

## What to know

- **A report never changes a run.** It is written after the loads are finished and the leases
  are released. If it cannot be written, the log has a warning and `report_path` is `None`.
- **Two cases have no report:** a `config.ini` that cannot be used, and a process that was
  killed.
- **Old reports are not deleted.** Remove date folders when you no longer need them.
  `log_retention_days` is only for logs.
- **It can hold confidential text:** table and column names, the SQL of your checks, and error
  messages, which can quote a value such as a duplicate key. Protect the folder like the logs.
  It never holds the Spark configuration as a whole, environment variables or rows of data.
- **Do not commit it.** Add `outbound/` to `.gitignore`.
- **You can rename the folder at any time.** Reports in the old one stay where they are.
- **Before you go back to an older handu-flow,** move the `outbound` folder away: versions
  without the report refuse folders they do not know.

## load_report.json

For dashboards and alerts. `schema_version` is `1`; it goes up when a field is removed or
changes its meaning. New fields may appear at any time.

| Field | Content |
|---|---|
| `run` | `id`, `system_name`, `environment`, `status` (`succeeded`, `stopped`, `failed`, `interrupted`), `stage`, `reason`, `error_code`, `restore_point_id`, times and duration |
| `totals` | feeds and checks by result; rows read, written and deleted |
| `stages` | each stage with its status and times |
| `validation` | each rule set, whether it passed, and its message |
| `feeds` | for each feed: configuration, wave, `status` (`loaded`, `unchanged`, `failed`, `not_run`), `load` (counts, versions, error) and `checks` |
| `settings`, `system` | what the **System** tab shows |

`stopped` means that a validation, a check, a held lease or a restore hold ended the run and `run()`
returned `success=False`. `failed` means that `run()` raised an error. `interrupted` means that
something other than an error ended it, such as Ctrl+C.

`load.data_written` is `true` when the load had something to do and committed it, also if no row was
new (`rows_written` is 0 then, for example when the source only deleted rows). It can be `true` for a
failed load: when the maintenance after the commit failed, or the lease was lost after it.

```python
import json
from pathlib import Path

report = json.loads(Path(result.report_path).with_suffix(".json").read_text(encoding="utf-8"))
for feed in report["feeds"]:
    if feed["status"] == "failed":
        print(feed["id"], (feed["load"] or {}).get("error"))
```
