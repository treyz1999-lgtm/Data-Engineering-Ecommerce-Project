# Databricks — source evidence; workspace metrics deferred

December 2, 2026. User marked this project **lower priority** and requested workspace collection stay a TODO. No Databricks/Spark execution performed; no runtime volume/performance/quality metric inferred.

Run `python tools/audit_source.py` with a standard-library Python interpreter. It scans committed notebooks only and writes source-inventory.json. Current source base5a924f001b73205a4c470ed64319ee77256ff450.

Verified source inventory: **seven notebooks, six configured CSV input patterns, sixteen defined write targets, zero saved cell-output entries, zero input CSV files**. Existing source also defines Bronze/Silver/Gold, three Gold dimensions and one order-item fact, two timestamp formats, fixed lookup FX rates and key-based deduplication. Counts describe implementation scope, not successful cloud runs or rows processed. The Gold product SQL target lacks an explicit catalog, so effective catalog must be confirmed in the workspace.

## Deferred workspace TODO

- Retrieve existing input-file inventory/bytes and table/output counts before considering reruns.
- Record runtime/version, actual transaction date range, null/duplicate removals, join cardinality/unmatched keys and monetary reconciliation at order-item grain.
- Preserve successful run/revision evidence; stage timings, overwrite/rerun and orchestration claims require real outputs.

`tools/collect_workspace.py` is a **prepared, syntax-checked but cloud-unexecuted** read-only helper. It can profile current tables with an existing Spark session later; it does not modify tables or rerun ETL. Count/duplicate scans can be expensive, so run only when resuming the deferred workspace task. Candidate keys are labeled candidates, and product/customer IDs are not unique fact keys. Current-table counts do not reveal original rows removed by every rule or original stage duration. It does not replace source inventory, financial/join reconciliation or run history.

No source notebooks changed, no new dataset fabricated, no guided-project origin/independent architectural invention inferred, no cloud access requested now. Source evidence ready; actual cloud metrics pending by user choice. Live KB/context ingestion remains separate.
