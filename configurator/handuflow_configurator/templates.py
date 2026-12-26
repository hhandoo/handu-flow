"""The files a new project and a new feed start from."""

from __future__ import annotations

CONFIG_TEMPLATE = """\
# Settings of this handu-flow project (docs/CONFIGURATION.md of handu-flow).

[DEFAULT]
# Letters and digits only.
system_name = HanduFlow
environment = dev

# Where each feed's staging table is written.
[STAGING_LAYER]
catalog = spark_catalog
namespace_comma_separated = staging
table_prefix = stg__
table_suffix = __do_not_delete
format = delta

[LOGGING]
type = standard
log_directory_name = logs
log_file_name = hf_log
# 10 DEBUG, 20 INFO, 30 WARNING, 40 ERROR
default_log_level = 20
log_retention_days = 10
"""

FEED_TEMPLATE = """\
feed_meta:
  unique_identifier: "{identifier}"
  # How long old table versions are kept, in hours (168 = 7 days).
  vacuum_hours: 168

load_details:
  type: "FULL_LOAD"

# The table to read.
source:
  catalog:
  namespace: ["raw"]
  name: "{identifier}"
  format: "delta"

# The table to write. Each target belongs to one feed only.
target:
  catalog:
  namespace: ["curated"]
  name: "{identifier}"
  format: "delta"

feed_specs:
  primary_key: "id"

# At least one group of checks is required.
data_quality_checks:
  - check_group_identifier: "{identifier}_key"
    description: "The key is present"
    run_type: "PRE_LOAD"
    column: "id"
    checks:
      - name: "null_check"
"""
FIRST_FEED = ("example", "my_first_feed")
