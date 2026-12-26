# handu-flow in the cloud

One notebook for each platform, with the same steps: attach the storage, describe two loads, run them,
load only the changes, look at the report, restore the system.

> **None of these notebooks has been run on its platform yet.** handu-flow's tests run the cells marked
> `# library:` on a local Spark. The cells marked `# platform` follow the vendors' documentation. Start
> with tables you can afford to lose, and
> [tell us](https://github.com/hhandoo/handu-flow/issues) what you find.

| Platform | It has (December 2026) | handu-flow |
|---|---|---|
| [Azure Databricks](azure_databricks.ipynb), Runtime 18 LTS and 19 | Spark 4.1 / 4.3, Python 3.12, Delta 4.2 | may work, not run yet (its Delta is older than 4.5) |
| [Databricks on Google Cloud](gcp_databricks.ipynb), Runtime 18 LTS and 19 | the same | may work, not run yet (its Delta is older than 4.5) |
| [Databricks on AWS](aws_databricks.ipynb), Runtime 18 LTS and 19 | the same | may work, not run yet (its Delta is older than 4.5) |
| [Microsoft Fabric](microsoft_fabric.ipynb), Runtime 2.0 | Spark 4.1, Python 3.13, Delta 4.2 | may work, not run yet (its Delta is older than 4.5) |
| Databricks standard access mode and serverless | Spark Connect | **does not work**: parts of Spark are missing |
| Azure Synapse Analytics | at most Spark 3.5 | **does not work**: needs Spark 4.1. Use Microsoft Fabric |

How to use one: download the `.ipynb` file, import it into your workspace, change the cell with the
names, and run the cells from top to bottom.

What to expect, and what to check first:
[Cloud platforms](https://github.com/hhandoo/handu-flow/blob/main/docs/guides/cloud-platforms.md).
