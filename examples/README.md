# Examples

Small programs that show one thing each. Start at the top.

## On your computer

You need Python, Java 17 or 21, and `pip install "handu-flow[spark]"`. The first start downloads the
Delta Lake files. Each program makes its own tables in a temporary folder and deletes them at the end. Expect one
to three minutes for each.

| Program | Shows |
|---|---|
| [basics/01_first_load.py](basics/01_first_load.py) | The smallest complete project: copy one table to another |
| [basics/02_load_only_changes.py](basics/02_load_only_changes.py) | Load only the rows that were added, changed or deleted |
| [basics/03_keep_history.py](basics/03_keep_history.py) | Keep every version of a row (SCD Type 2) |
| [basics/04_stop_bad_data.py](basics/04_stop_bad_data.py) | A quality check that stops a run before it loads bad data |
| [basics/05_restore_the_system.py](basics/05_restore_the_system.py) | Put all tables back after a bad load, together |
| [run_example.py](run_example.py) | Three feeds that depend on each other, with the project in [handuflow_dir/](handuflow_dir) |

```bash
python examples/basics/01_first_load.py
```

## In the cloud

[cloud/](cloud/README.md) has one notebook for each platform: Azure Databricks, Databricks on Google
Cloud and on AWS, and Microsoft Fabric. Each attaches the storage, loads two tables, loads the changes,
shows the report and restores the system. **They have not been run on those platforms yet.**

The [tutorial](https://github.com/hhandoo/handu-flow/blob/main/docs/guides/tutorial.md) explains the
steps in more detail.
