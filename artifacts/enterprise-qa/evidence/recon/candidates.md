# Suspected defects from the read-only reconnaissance (deduplicated)

Source: 8 independent read-only audit agents, 133 raw findings
(`recon_findings.json` in this folder has every raw finding with file, line, code,
failure scenario and reproduction idea). Duplicates were merged by the lead. Severity is
the auditors' guess. **Nothing here is confirmed until a test reproduces it.**

Owner = the QA test area that must reproduce or refute it.

| ID | Guess | Owner | Suspected defect |
|---|---|---|---|
| C01 | P1 | validation | Feed YAML under any folder named like `LOGGING.log_directory_name` (default `logs`) inside feed_configuration is skipped by every validation rule but still loaded and DQ-checked (`_common.py:25-37`, `configurator.py:107-110`, `load_manager.py:219`) |
| C02 | P2 | validation | TARGET_WRITTEN_BY_SEVERAL_FEEDS treats catalog omitted vs `spark_catalog` (or catalog inside the namespace list) as different tables; two FULL_LOAD feeds then overwrite one target (`enforce_source_and_target.py:128`) |
| C03 | P2 | validation | Feeds inside symlinked sub-folders are validated but never loaded (`storage/providers/local.py:107`, rglob) |
| C04 | P2 | validation | Validation accepts a feed whose source and target are the same table |
| C05 | P2 | failure | target `format: Delta`/`DELTA` passes validation, the load commits, then maintenance raises ValueError on every run (`load_strategy/base.py:631`) |
| C06 | P3 | validation | depends_on cycles / self-dependency not rejected by validation, contrary to CONFIGURATION.md |
| C07 | P3 | validation | config.ini problems raise ConfigurationError before validation; STAGING_LAYER is never validated |
| C08 | P3 | validation | Validation reports only the first error, without file/field |
| C09 | P3 | validation | Misspelled optional keys (depends_on, composite_key, partition_columns, ...) silently ignored |
| C10 | P3 | security | Identifiers wrapped in backticks without escaping; CONFIGURATION.md claims backticks are removed (`dataclasses/address.py:24,104-107`) |
| C11 | P2 | concurrency | Configurator mutates the process-global logger named by system_name; two runs with one system_name capture each other's logs; `root` hijacks the root logger (`configurator.py:237`) |
| C12 | P2 | validation | DataQualityManager reads feed YAML with builtin `open()`, bypassing the StorageProvider (`data_quality/manager.py:42`) |
| C13 | P3 | validation | Feed files are re-read after validation (edited mid-run = loaded unvalidated) (`load_manager.py:197`) |
| C14 | P3 | dq | DataQualityManager.run() silently returns [] for an unknown run_type (`data_quality/manager.py:319`) |
| C15 | P2 | dq | custom_check passes whenever the full-dataset query returns 0 rows, discarding the failing-row count (`checks/custom_check.py:15`) |
| C16 | P2 | security | custom_check and custom_selection SQL run any statement (DDL/DML) eagerly; no read-only guard; trust model undocumented (`data_quality/base.py:161`, `load_strategy/base.py:361`) |
| C17 | P2 | dq | DQ table resolution can read a different table than the loader (environment `local` drops the catalog; multi-level namespaces) (`data_quality/base.py:96-99`) |
| C18 | P2 | dq | PRE_LOAD checks are not pinned to the source version the load pins; rows committed in between are loaded unchecked (`orchestrator.py:70`, `data_quality/base.py:134`) |
| C19 | P2 | dq | not_blank_check trims only ASCII spaces; tab/newline/NBSP-only values pass (`checks/not_blank_check.py:26`) |
| C20 | P2 | dq | range_check with spark_timestamp_format on native DATE/TIMESTAMP columns parses cast(col as string) and gives false failures (`checks/range_check.py:68`) |
| C21 | P3 | dq | Every check passes on an empty dataset (undocumented); an emptied source wipes a FULL_LOAD target with DQ green |
| C22 | P3 | dq | NULL/NaN semantics of duplicate_check, range_check, null_check undocumented / differ from README |
| C23 | P2 | concurrency | DQ never gates between waves: bad upstream data reaches dependent feeds before any POST_LOAD check (design; check docs say so) |
| C24 | P1 | cdc | Snapshot comparison (after a RESTORE in the source history) diffs source@L vs source@V, not target vs source@V: stale or lost rows after an interrupted run (`incremental.py:540`) |
| C25 | P2 | cdc | Duplicate business keys built up across commits (or a key change into an existing key) are not detected on the change-feed path; target diverges from source (`incremental.py:612`) |
| C26 | P2 | append | Dropped or renamed source column: change-feed read fails as CHANGE_FEED_UNAVAILABLE; APPEND_LOAD "removed column stays with NULLs" promise likely unreachable (`incremental.py:489-500`) |
| C27 | P2 | append | Every exception in the change-feed probe/old-snapshot read becomes CHANGE_FEED_UNAVAILABLE with "drop the target" advice, which destroys APPEND_LOAD/SCD2 history (`incremental.py:419-500`) |
| C28 | P2 | cdc | NULL_KEY / DUPLICATE_KEY from the change feed block the feed permanently (the bad commit never leaves L+1..V) (`incremental.py:603`) |
| C29 | P2 | adversarial | Row hash depends on session setting spark.sql.jsonGenerator.ignoreNullFields and on map entry order (`load_strategy/base.py:69,102`) |
| C30 | P1 | concurrency | No guard against overlapping runs of one feed/project: shared staging table dropped/recreated; APPEND_LOAD check-then-append duplicates rows (`append_load.py:51`, `base.py:485-490`) |
| C31 | P3 | cdc | Working column names `__hf_rank` / `__hf_is_upsert` collide with same-named source columns (`incremental.py:635`) |
| C32 | P3 | cdc | A key column named `count` can never load (groupBy(key).count()) (`incremental.py:580`) |
| C33 | P2 | scd2 | LoadResult counts come from history(1); a no-op MERGE / skipped empty commit reports another commit's metrics (`scd_type_2.py:124`, `base.py:570`) |
| C34 | P3 | scd2 | SCD2 validity timestamps come from the driver wall clock with no ordering check (clock skew -> overlaps) (`base.py:694`) |
| C35 | P3 | cdc | With spark.sql.files.ignoreMissingFiles=true vacuumed change data may be skipped silently (`incremental.py:437`) |
| C36 | P2 | spark_delta | Feeds whose source is another feed's target are refused with RESERVED_COLUMN although docs describe chaining (`incremental.py:156`) |
| C37 | P2 | full | FULL_LOAD of a recreated source (lower version) fails SOURCE_VERSION_REGRESSED instead of reloading (`full_load.py:145`) |
| C38 | P3 | full | FULL_LOAD initial load records handuflow.* properties in a separate ALTER commit, contrary to docs (`full_load.py:97-101`) |
| C39 | P3 | full | FULL_LOAD ignores target.format; a non-delta format string silently skips progress recording (`base.py:200`) |
| C40 | P2 | full | FULL_LOAD custom_selection SQL is not pinned to V and change detection only looks at the declared source; target goes stale (`base.py:283`, `full_load.py:48`) |
| C41 | P2 | spark_delta | partition_columns compared case-sensitively: every changed load rewrites the whole target (and downstream APPEND re-appends) (`base.py:648-653`) |
| C42 | P2 | append | APPEND_LOAD snapshot comparison drops rows inserted then deleted and appends updated rows, unlike the change-feed path (`append_load.py:119`) |
| C43 | P2 | append | Snapshot comparison fails with ENFORCE_SCHEMA_MISMATCH when an enforce_schema field was added after L (`incremental.py:423`) |
| C44 | P3 | append | APPEND_LOAD snapshot comparison fails on MAP/VARIANT columns with a raw AnalysisException (`append_load.py:119`) |
| C45 | P2 | failure | VACUUM/OPTIMIZE failure after data+progress commits fails the feed, blocks later waves, and is never retried (next run UNCHANGED) (`base.py:520`, `incremental.py:225`) |
| C46 | P3 | failure | Old-snapshot readability check reads only one row; can raise the wrong error code (`incremental.py:422-424`) |
| C47 | P2 | security | OPTIMIZE WHERE / ZORDER SQL built from unescaped YAML values; failure happens after the load commit (`base.py:597-616`) |
| C48 | P3 | spark_delta | FULL_LOAD reloads on metadata-only source commits / upstream partition change rewrites target as data-changing overwrite, so a downstream APPEND_LOAD re-appends everything (`full_load.py:163`, `base.py:653`) |
| C49 | P3 | adversarial | A nested struct field added to the source is reported SCHEMA_CHANGE_INCOMPATIBLE (`incremental.py:393`) |
| C50 | P3 | adversarial | With ANSI mode off, enforce_schema casts silently turn bad values into NULL (`base.py:383`) |
| C51 | P3 | spark_delta | Unbounded driver/cluster work per load (full history read, repeated scans) (`incremental.py:460`) |
| C52 | P3 | concurrency | A wave failure stops unrelated feeds; the error does not say which feeds committed; only one failed feed is chained as the cause (`load_dispatcher.py:55-57`) |
| C53 | P3 | concurrency | A strategy returning something other than a LoadResult is counted as success (`load_dispatcher.py:118`) |
| C54 | P3 | concurrency | Unbounded per-wave thread pool, no timeout; caller's Spark local properties lost in parallel waves (`load_dispatcher.py:85`) |
| C55 | P3 | concurrency | A feed whose source is another feed's target, without depends_on, runs in the same wave with no warning (`load_planner.py:22`) |
| C56 | P3 | concurrency | Staging table names can collide for two different targets because of the `__` separator (`dataclasses/staging_layer.py:33`) |
| C57 | P3 | concurrency | Public API exposes no per-feed LoadResults (Orchestrator discards PlanResult) |
| C58 | P2 | concurrency | Log handlers rewrite the whole log file per record (O(n^2) I/O) under a global lock; cross-filesystem move can truncate (`platform/logging/standard.py:146-150`) |
| C59 | P2 | security | Log retention purge rmtree's every expired dated folder (any content, through symlinks), before validation (`platform/logging/standard.py:90`) |
| C60 | P2 | security | Every log write goes through a shared predictable `/tmp/handuflow` directory (`storage/providers/local.py:122`) |
| C61 | P3 | security | sql_file not confined to the project directory; file contents echoed into logs via ParseException (`base.py:325`) |
| C62 | P3 | security | Unbounded YAML alias expansion through str() of optimize where values (`load_manager.py:149`) |
| C63 | P3 | security | SECURITY.md trust model does not cover what configuration authors can actually do |
| C64 | P2 | packaging | Dev CI skips the integration and packaging suites (`.github/workflows/ci-dev.yml:59`) |
| C65 | P3 | packaging | Release workflow publishes without running the tests on the released commit |
| C66 | P3 | packaging | Re-running the PyPI upload after a partial upload fails, contrary to RELEASE_PROCESS |
| C67 | P3 | packaging | Compatibility claims (PySpark 4.1-4.x, Java 17) untested / contradicted by delta-spark's pyspark<=4.3.0 cap |
| C68 | P3 | packaging | sdist ships tests that cannot run from the sdist |
| C69 | P3 | packaging | Packaging tests miss sdist leakage (artifacts/, uat_test/, build/, .claude/, reports) |
| C70 | P3 | packaging | Importing without delta-spark gives a bare ModuleNotFoundError |
| C71 | P3 | packaging | ValidationError documented as public API but not exported in `__all__` |
| C72 | P3 | packaging | Release accepts any unused version, including one lower than the latest |
| C73 | P3 | packaging | Mutable action refs (incl. the PyPI publisher with id-token) |
| C74 | P3 | architecture | Docs contradict implementation: atomicity, error reporting, staging, RELEASE_PROCESS, ARCHITECTURE, load-types test claims |
| C75 | P3 | architecture | Weak/tautological orchestrator tests (good-vs-failed validation passes because run_ids differ) |
| C76 | P2 | architecture | 10 of 11 load error codes untested; change-feed reduction rules, sourceTableId, single-commit guarantee, records_read, RELOAD, RunResult stage/reason untested in the regular suite |
