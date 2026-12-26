---
title: "handu-flow on Databricks (Azure, GCP, AWS) and Fabric"
description: "Which Spark cloud platforms fit handu-flow, how to attach storage and run Delta Lake loads there, and what is not tested yet."
---

# Databricks on Azure, Google Cloud and AWS, and Microsoft Fabric

[handu-flow](../index.md) is an open-source Python library that loads Delta Lake tables from YAML. It
runs inside the Spark driver, so it needs a platform with the right Spark and Python versions. This page
says which platforms come close, and how to run a project there.

> **Not supported yet.** handu-flow has not been run on any cloud platform, and the Delta Lake versions
> there are older than the one it supports. Try it with tables you can afford to lose, not with
> production data.

## Which platforms fit

handu-flow supports Spark 4.1 or newer, Delta Lake 4.5 or newer and Python 3.12 or newer. Databricks
and Fabric have the right Spark and Python, but Delta Lake 4.2. The load report shows such a
version as *outside* the supported range.

What is known about Delta Lake 4.2: handu-flow's integration and restore tests were run on a local
Spark 4.1 with Delta Lake 4.2 and Python 3.12. They found one case of wrong data, which is corrected
(a source whose partitioning changed between two loads), and one difference that remains (see *Long
stages* below). Delta Lake 4.1, and the changes Databricks and Microsoft make to Delta Lake, were not
tested.

| Platform | It has (December 2026) | handu-flow |
|---|---|---|
| [Azure Databricks](https://github.com/hhandoo/handu-flow/blob/main/examples/cloud/azure_databricks.ipynb), Runtime 18 LTS and 19 | Spark 4.1 / 4.3, Python 3.12, Delta 4.2 | may work, not run yet (its Delta is older than 4.5) |
| [Databricks on Google Cloud](https://github.com/hhandoo/handu-flow/blob/main/examples/cloud/gcp_databricks.ipynb), Runtime 18 LTS and 19 | the same | may work, not run yet (its Delta is older than 4.5) |
| [Databricks on AWS](https://github.com/hhandoo/handu-flow/blob/main/examples/cloud/aws_databricks.ipynb), Runtime 18 LTS and 19 | the same | may work, not run yet (its Delta is older than 4.5) |
| [Microsoft Fabric](https://github.com/hhandoo/handu-flow/blob/main/examples/cloud/microsoft_fabric.ipynb), Runtime 2.0 | Spark 4.1, Python 3.13, Delta 4.2 | may work, not run yet (its Delta is older than 4.5) |
| Databricks standard access mode and serverless | Spark Connect | **does not work**: parts of Spark are missing |
| Azure Synapse Analytics | at most Spark 3.5 | **does not work**: needs Spark 4.1. Use Microsoft Fabric |

Platforms change their versions often. Look at their release notes:
[Azure Databricks](https://learn.microsoft.com/en-us/azure/databricks/release-notes/runtime/),
[Microsoft Fabric](https://learn.microsoft.com/en-us/fabric/data-engineering/runtime),
[Azure Synapse](https://learn.microsoft.com/en-us/azure/synapse-analytics/spark/apache-spark-version-support).

## The notebooks

Each notebook in
[examples/cloud](https://github.com/hhandoo/handu-flow/tree/main/examples/cloud) goes through the same
steps: attach the storage, describe two loads, run them, load only the changes, look at the report,
restore the system. Import it into your workspace, change the cell with the names, and run it from top
to bottom.

## How the parts fit together

| Part | Where it is kept |
|---|---|
| Your storage account or bucket | Attached once, by an administrator. No key goes into a notebook or into the project |
| Source and target tables | Delta tables in a catalog on that storage |
| Staging tables, restore points | Delta tables in the staging schema of the same catalog |
| Project folder (`config.ini`, feed files) | A volume (Databricks) or the lakehouse files (Fabric), or a Git folder |
| Logs and reports while a run writes them | The driver's own disk, copied to the project folder afterwards |

**Why the copy?** handu-flow appends to its log file. Databricks
[volumes](https://learn.microsoft.com/en-us/azure/databricks/files/) do not support appending. So the
notebooks copy the project to the driver's disk, run it there, and copy the logs and reports back, also
after an error. Nothing you need is only on that disk: the progress of each load is a property of its
target table, and restore points are tables.

## The catalog in the configuration

With Unity Catalog, name the catalog in three places: `catalog` of `[STAGING_LAYER]` in `config.ini`, and
`source.catalog` and `target.catalog` of every feed. The schemas have to exist before the first run.
In Fabric, the notebook uses `spark_catalog`, and the schemas of the default lakehouse.

## Check these first

1. **The cluster.** On Databricks use *dedicated* access mode. Standard access mode and serverless
   compute use Spark Connect, which does not offer all that handu-flow needs.
2. **One small feed.** Load it, compare the target with the source, change a few rows, load again and
   compare again.
3. **Two runs at once.** Start a second run while the first is loading. It must stop with `HF-LOAD-023`.
4. **A restore.** Practise it before you need it: [System restore](../restore.md).
5. **Retention.** Managed tables may be vacuumed by the platform as well. Know how long old versions
   are kept: [Source versions older than the retention](../load-types.md#source-versions-older-than-the-retention).
6. **Long stages.** A run renews the lease on its targets while it loads. With Delta 4.2 a renewal
   needs a few Spark tasks (with 4.5 it needs none), so it waits while one stage fills the whole
   cluster. If that lasts longer than the lease, the run stops and does not write. Set
   `duration_seconds` in [`[LOAD_LEASE]`](../CONFIGURATION.md#load_lease) above your longest stage.
7. **The report.** Its page on versions shows what the run used beside what handu-flow was tested with.

Please [tell us](https://github.com/hhandoo/handu-flow/issues) what worked and what did not. It decides
what can be called supported.
