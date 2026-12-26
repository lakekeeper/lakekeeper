---
description: "Lakekeeper table health measures the size of each Iceberg table and finds problems in its metadata, such as small files, small manifests and old snapshots."
---

# Table Health

Table health shows how large the current snapshot of each Iceberg table is, and which tables need maintenance. Lakekeeper measures each table in the background after it changes. For each table, it stores three sizes and a list of findings. A finding is a problem in the table's metadata, for example too many small data files or snapshots that are past their retention.

Table health is on for warehouses that you create with Lakekeeper 0.16.0 or later. For older warehouses, turn it on as described in [Turn Table Health On or Off](#turn-table-health-on-or-off).

## What Lakekeeper Measures

A measurement reads only Iceberg metadata: the metadata file, and the manifest list and the manifests of the current snapshot. It does not list files in storage, does not read data files, and does not estimate sizes.

Lakekeeper stores these sizes, in bytes, of the files that the current snapshot references (the live files):

- **Live data bytes**: the data files.
- **Live delete bytes**: the position-delete, equality-delete and deletion-vector files. A Puffin file that holds several deletion vectors counts once.
- **Live metadata bytes**: the metadata file, the manifest list, the manifests, and the statistics and partition statistics files.

The sizes do not include files of older snapshots or files that no snapshot references.

The sizes and findings, or the reason why Lakekeeper cannot measure the table, are the result of a measurement. Lakekeeper keeps only the latest result of each table.

## Findings

Each finding has a severity, `info` or `warning`. It also shows the numbers that Lakekeeper found, for example the number of small files, and the thresholds that it compared them with.

The findings compare the table with targets from these table properties. For a property that the table does not set, Lakekeeper uses the Iceberg default:

- `write.target-file-size-bytes`: the target size of data files, by default 512 MiB.
- `commit.manifest.target-size-bytes`: the target size of manifests, by default 8 MiB.
- `history.expire.max-snapshot-age-ms`, `history.expire.min-snapshots-to-keep` and `history.expire.max-ref-age-ms`: the retention of snapshots, branches and tags. By default, a snapshot is past retention after 5 days, and at least 1 snapshot stays. A retention below 24 hours counts as 24 hours, unless the table sets `lakekeeper.history.expire.disable-min-age-check=true`.

In Lakekeeper Plus, a table that does not set these properties is judged by the Optimize and Expire Snapshots settings of its warehouse, also while these tasks are off.

| Finding | Severity | What it means |
|---|---|---|
| `files-to-compact` | `info` | Data files are smaller than 75% or larger than 180% of the target file size. At least one partition has enough of them for a compaction to rewrite them. |
| `files-to-repartition` | `info` | Data files use an earlier partition spec and are smaller than 75% or larger than 180% of the target file size. There are enough of them for a compaction to write them again with the current spec. |
| `equality-deletes` | `info` or `warning` | The table has live equality-delete files. Every read of an older data file in the same partition applies them. The severity is `warning` when 3 or more commits added position-delete or equality-delete files since the last compaction. |
| `manifest-fragmentation` | `info` | At least 5 data manifests are smaller than half the target manifest size, and a manifest rewrite would merge them into fewer manifests. |
| `snapshots-past-retention` | `info` or `warning` | Snapshot expiry would remove snapshots, branches or tags under the retention properties of the table. The severity is `warning` when 20 or more snapshots are past retention. The table property `lakekeeper.history.expire.min-snapshots-to-expire` changes this number. Lakekeeper does not report this finding for a table with `gc.enabled=false` or `lakekeeper.history.expire.enabled=false`. |
| `table-properties-not-understood` | `warning` | A table property that table health reads has a value that Lakekeeper does not use as written. For example, `commit.manifest.target-size-bytes=8MB` is not a positive whole number, so Lakekeeper uses the default. |
| `inconsistent-snapshot-summary` | `info` | A total in the summary of the current snapshot is missing or is different from the manifests. |
| `manifest-length-mismatch` | `warning` | The manifest list records no size for a manifest, or a size that is different from the size of the file. |

Compaction fixes `files-to-compact`, `files-to-repartition` and `equality-deletes`. A manifest rewrite fixes `manifest-fragmentation`, and snapshot expiry fixes `snapshots-past-retention`. In Lakekeeper Plus<span class="lkp"></span>, [Optimize](./optimize.md) and [Expire Snapshots](./table-maintenance.md#expire-snapshots) run these operations. Both are off until you turn them on. Without Lakekeeper Plus, run them with your query engine.

### Tables That Cannot Be Measured

If Lakekeeper cannot measure a table, it stores a reason and no sizes. The reasons are:

- `encrypted`: the table uses Iceberg native encryption, so Lakekeeper cannot read its manifests.
- `time-limit`: the measurement took longer than `max-run-seconds` (see [Warehouse Settings](#warehouse-settings)).
- `missing-file-size`: a file in the metadata has no valid file size.
- `metadata-unreadable`: Lakekeeper cannot parse a manifest list or a manifest, or one of them is outside the table location. Lakekeeper reads only files inside the table location.
- `metadata-too-large`: a manifest list or a manifest contains a part, such as its schema, that is larger than Lakekeeper accepts. This does not mean that the file is broken.
- `metadata-missing`: the metadata file, the manifest list or a manifest does not exist.

## Turn Table Health On or Off

A warehouse switch and a table property control table health:

- **Warehouse switch**: `enable-table-health` in the table health settings of the warehouse (see [Warehouse Settings](#warehouse-settings)).
- **Table property**: `lakekeeper.health.enabled`. If a table has this property, it decides for that table, and Lakekeeper ignores the warehouse switch. The values `true`, `t`, `1` and `on`, in upper or lower case, turn table health on. All other values turn it off.

If you turn the warehouse switch off, Lakekeeper keeps the stored results but measures only the tables that set `lakekeeper.health.enabled` to on, so the other results get older. After you turn it on again, a table that has a result is measured at its next commit. If you set `lakekeeper.health.enabled=false` on a table, Lakekeeper deletes the stored result of that table.

There is no switch for the whole server. Lakekeeper turns the warehouse switch on in every warehouse that it creates. To turn table health off everywhere, turn the warehouse switch off in each warehouse, and remove `lakekeeper.health.enabled` from tables that turn it on.

### Warehouse Settings

Read and change the warehouse settings with these Management API endpoints:

- **GET** `/management/v1/warehouse/{warehouse_id}/task-queue/table_health/config`
- **POST** `/management/v1/warehouse/{warehouse_id}/task-queue/table_health/config`

For example, send `{"queue-config": {"enable-table-health": true, "max-run-seconds": 900}}` to the POST endpoint. The POST replaces the whole `queue-config`, and a field that it leaves out gets its default. So a POST without `enable-table-health` turns table health off for the warehouse.

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enable-table-health` | boolean | `false` | Measure the tables of the warehouse. Lakekeeper sets it to `true` when it creates a warehouse. A table can override it with `lakekeeper.health.enabled`. |
| `max-run-seconds` | integer | `900` | The maximum time of one measurement, in seconds. If a measurement takes longer, Lakekeeper stops it and reports the table as not measurable with the reason `time-limit`. |

## When Lakekeeper Measures a Table

Lakekeeper measures a table in these cases:

- **After you create or register a table.** Lakekeeper measures the table immediately.
- **After a commit.** Lakekeeper measures the table again as soon as 1 to 24 hours have passed since its last measurement, depending on how long that measurement took (see below). All commits during this wait lead to one measurement. If the table has no result yet, Lakekeeper measures it immediately.
- **After maintenance.** A commit that rewrites files without changing the data (the Iceberg operation `replace`) or that removes snapshots leads to a measurement within 1 hour, also during the wait. Compaction and snapshot expiry make such commits.
- **After you turn the warehouse switch on.** Lakekeeper measures all tables of the warehouse that have no result. It spreads these measurements over 1 hour.
- **After an upgrade that changes the measurement.** Some upgrades change how Lakekeeper measures tables. After such an upgrade, Lakekeeper measures all tables with table health on again. These measurements start 1 hour after the table health workers of the new version start, so that a rolling deployment can finish first.

The wait after a measurement grows with the time the measurement took: from 1 hour after a measurement of 10 seconds or less to 24 hours after a measurement of 4 minutes or more. Thus, Lakekeeper measures a large table less often than a small one. After a measurement that hit the time limit, the wait is 24 hours.

Lakekeeper does not measure tables on a fixed schedule. A table that does not change keeps its last result, even if its snapshots are past their retention by now. To check such a table, [measure it now](#measure-a-table-now).

If a measurement fails with an error that is not one of the [reasons above](#tables-that-cannot-be-measured), for example because Lakekeeper cannot reach the storage, the table keeps its last result. Lakekeeper tries again, with no limit on the number of tries. The wait between two tries grows to at most 24 hours. A commit does not shorten this wait, unless it is maintenance (see above).

### Measure a Table Now

To measure a table now, send this to **POST** `/management/v1/warehouse/{warehouse_id}/task-queue/table_health/schedule`, with the table's UUID (`table-uuid` in its metadata). Table health must be on for the table.

```json
{"entity": {"type": "table", "table-id": "<table uuid>"}}
```

If a measurement of the table already waits or runs, the call fails with status `409`. Its error message and [Get Table Health](#view-table-health) show the ID of that task. To run a waiting task now, send this to **POST** `/management/v1/warehouse/{warehouse_id}/task/control`:

```json
{"action": {"action-type": "run-now"}, "task-ids": ["<task id>"]}
```

## View Table Health

The Management API has three endpoints to view table health. The [Management API reference](./api/management.md) describes their requests and responses.

- **List Table Health**: the tables of a warehouse that have a result. By default, the list shows the highest severity first, then the most live data bytes. A table that cannot be measured comes after the tables with `warning` findings. The list leaves out soft-deleted tables unless you set `includeSoftDeleted=true`.
- **Get Warehouse Health Totals**: the number of tables and the sums of their sizes, including soft-deleted tables. The totals also show the number of tables with no sizes, and the state of the warehouse switch.
- **Get Table Health**: the sizes and findings of one table, the reason if it cannot be measured, and the earliest time at which a commit leads to its next measurement. For a user who may see the tasks of the table, it also shows the measurement task, for example whether its last try failed.

Findings contain no table data, such as partition values or the paths of data files. With OpenFGA, a user needs the `describe` grant on the table to see its health, and the `describe` grant on the warehouse or on its project to see the list and the totals. A `describe` grant on a namespace is not enough for the list or the totals. See [Describe](./authorization-openfga.md#describe).

With Cedar<span class="lkp"></span>, `GetTableHealth` ([Table Actions](./authorization-cedar.md#table-actions)) allows a user to see the health of one table. The list needs `ListWarehouseTableHealth`, and it shows only the tables with `GetTableHealth` unless the user also has `ListEverythingInWarehouse`. The totals need `GetWarehouseTableHealthTotals` and `ListEverythingInWarehouse` (see [Warehouse Actions](./authorization-cedar.md#warehouse-actions)).

## Workers

Each Lakekeeper process runs 2 table health workers by default. Set [`LAKEKEEPER__TASK_TABLE_HEALTH_WORKERS`](./configuration.md#task-queues) to change the number. With `0`, the process measures no tables. If no process has table health workers, the measurements wait and never run, so turn table health off as described in [Turn Table Health On or Off](#turn-table-health-on-or-off). A process with table health workers also runs one worker of the queue `table_health_enumeration`. This worker schedules the measurements of whole warehouses, for example after you turn the warehouse switch on or after an upgrade.

Measurements read manifests and use CPU and memory. To keep this load off the API pods, run the measurements on headless workers (`LAKEKEEPER__SERVE_HTTP_API=false`), and set `LAKEKEEPER__TASK_TABLE_HEALTH_WORKERS` to `0` on the API pods. If you start these workers only while tasks wait, for example with a KEDA ScaledJob (see [Task Workers on Kubernetes](./task-workers.md)), give the ScaledJob of `table_health` a second trigger for the demand of `table_health_enumeration`. In such a setup, the measurements after an upgrade that changes the measurement start about 1 hour after the first table health task falls due, for example after a commit or when you schedule a measurement.

If a Lakekeeper process stops during a measurement, for example because it runs out of memory, the metric `lakekeeper_task_queue_timed_out_attempts_total` with `queue_name="table_health"` counts it. The next worker of the queue also writes the log line "Task attempt timed out" with the ID and the name of the table (see [Task Queue Metrics](./monitoring.md#task-queue-metrics)). If the same table stops the process again and again, set `lakekeeper.health.enabled=false` on that table.
