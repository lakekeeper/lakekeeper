---
description: "Lakekeeper table health measures the size of each Iceberg table and finds problems in its metadata, such as small files, small manifests and old snapshots."
---

# Table Health

Table health shows how large your Iceberg tables are and which tables need maintenance. Lakekeeper measures each table in the background after it changes. For each table, it stores three sizes and a list of findings. A finding is a problem in the table's metadata, for example too many small data files or snapshots that are past their retention.

Use table health to find the tables that cost the most storage, or that need compaction or snapshot expiry.

## What Lakekeeper Measures

A measurement reads only the Iceberg metadata of the current snapshot: the metadata file, the manifest list and the manifests. It does not list files in storage. It does not read data files, and it does not estimate values.

Lakekeeper stores these sizes, in bytes, for the current snapshot of each table:

- **Live data bytes**: the data files.
- **Live delete bytes**: the position-delete, equality-delete and deletion-vector files. A Puffin file that holds several deletion vectors counts one time.
- **Live metadata bytes**: the metadata file, the manifest list, the manifests, and the statistics and partition statistics files.

The sizes do not include files of older snapshots or files that no snapshot references.

Lakekeeper also measures soft-deleted tables. They are not in the table list by default, but they are in the warehouse totals.

## Findings

Each finding has a severity: `info`, `warning` or `critical`. Each finding also has evidence, which shows the problem, and the thresholds that the decision used. The [Management API reference](./api/management.md) describes the fields of each finding.

| Finding | Severity | What it means |
|---|---|---|
| `files-to-compact` | `info` | Data files are smaller than the minimum or larger than the maximum file size. At least one partition has enough of them for a compaction to rewrite them. |
| `files-to-repartition` | `info` | Data files use an earlier partition spec and are smaller than the minimum or larger than the maximum file size. There are enough of them for a compaction to write them again with the current spec. |
| `equality-deletes` | `info` or `warning` | The table has live equality-delete files. Every read of an older data file in the same partition applies them. The severity is `warning` when 3 or more commits added delete files after the last rewrite. |
| `manifest-fragmentation` | `info` | The table has many small data manifests, and a manifest rewrite would merge them into fewer manifests. |
| `snapshots-past-retention` | `info` or `warning` | Snapshot expiry would remove snapshots or refs under the retention properties of the table. The severity is `warning` when 20 or more snapshots are past retention. |
| `table-properties-not-understood` | `warning` | A table property that table health reads has a value that Lakekeeper does not use as written. For example, `commit.manifest.target-size-bytes=8MB` is not a positive whole number, so Lakekeeper uses the default. |
| `inconsistent-snapshot-summary` | `info` | A total in the summary of the current snapshot is missing or is different from the manifests. |
| `manifest-length-mismatch` | `warning` | The length of a manifest in the manifest list is missing or is different from the size of the file. |

Findings do not contain table data. For example, they do not show partition values or the paths of data files.

### Tables That Cannot Be Measured

If Lakekeeper cannot measure a table, it stores a reason and no sizes. The table then ranks with the tables that have `warning` findings. The reasons are:

- `encrypted`: the table is encrypted.
- `time-limit`: the measurement took longer than `max-run-seconds` (see [Configuration](#configuration)).
- `missing-file-size`: a file in the metadata has no valid file size.
- `metadata-unreadable`: Lakekeeper cannot parse a manifest list or a manifest, or the file is not in the table location.
- `metadata-too-large`: a manifest list or a manifest is larger than Lakekeeper reads. The file can be valid.
- `metadata-missing`: the metadata file, the manifest list or a manifest does not exist.

## Turn Table Health On or Off

A warehouse switch and a table property control table health:

- **Warehouse switch**: `enable-table-health` in the `table_health` queue config of the warehouse. Lakekeeper turns it on for each new warehouse. For a warehouse that existed before your upgrade to the version that added table health, the switch is off.
- **Table property**: `lakekeeper.health.enabled`. If a table has this property, it decides for that table, and Lakekeeper ignores the warehouse switch. The values `true`, `t`, `1` and `on`, in upper or lower case, turn table health on. All other values turn it off.

If you turn the warehouse switch off, Lakekeeper keeps the stored results. If you set `lakekeeper.health.enabled=false` on a table, Lakekeeper deletes the stored result of that table.

### Configuration

Set the warehouse switch with these Management API endpoints:

- **GET** `/management/v1/warehouse/{warehouse_id}/task-queue/table_health/config`
- **POST** `/management/v1/warehouse/{warehouse_id}/task-queue/table_health/config`

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enable-table-health` | boolean | `false` | Measure the tables of the warehouse. A table can override it with `lakekeeper.health.enabled`. New warehouses start with `true`. |
| `max-run-seconds` | integer | `900` | The maximum time of one measurement, in seconds. If a measurement takes longer, Lakekeeper stops it and reports the table as not measurable with the reason `time-limit`. |

## When Lakekeeper Measures a Table

Lakekeeper measures a table in these cases:

- **After you create or register a table.** Lakekeeper measures the table immediately.
- **After a commit.** Lakekeeper measures the table at the earliest time of its next measurement (see below). All commits before that time cause one measurement. If the table has no result yet, Lakekeeper measures it immediately.
- **After maintenance.** A commit that replaces files or removes snapshots causes a measurement within 1 hour. Compaction and snapshot expiry make such commits.
- **After you turn the warehouse switch on.** Lakekeeper measures all tables of the warehouse that have no result. It spreads these measurements over 1 hour.
- **After an upgrade that changes the measurement.** If a new Lakekeeper version measures differently, it measures the tables of each warehouse again. It starts 1 hour after the server starts, so that a rolling deployment can finish first.

The time between two measurements of a table is 360 times the duration of its last measurement. This time is at least 1 hour and at most 24 hours. Thus, Lakekeeper measures a large table less frequently than a small one. After a measurement that hit the time limit, the next one comes after 24 hours.

Lakekeeper does not measure tables on a fixed schedule. It measures a table only in the cases above. If a measurement fails, Lakekeeper tries it again, with no limit on the number of tries. The wait between two tries increases to at most 24 hours.

To measure a table now, schedule a task with **POST** `/management/v1/warehouse/{warehouse_id}/task-queue/table_health/schedule`. Table health must be on for the table.

## View Table Health

The Management API has three endpoints for table health:

- **List the tables of a warehouse**, with the highest severity first and then the most live data bytes. The list contains only tables that have a result.
- **Get the totals of a warehouse**: the number of tables and the sums of their sizes. The totals also show the number of tables with no sizes, and the state of the warehouse switch.
- **Get the health of one table**: its sizes, its findings, the reason if it cannot be measured, and the time of the next measurement.

See the [Management API reference](./api/management.md) for the endpoints and their responses.

To see the health of one table, a user needs the `describe` grant on the table. To see the list and the totals of a warehouse, a user needs the `describe` grant on the warehouse or on its project. A `describe` grant on a namespace does not give access to the list or the totals. See [Authorization with OpenFGA](./authorization-openfga.md#describe).

## Workers

Each Lakekeeper process runs 2 table health workers by default. Set [`LAKEKEEPER__TASK_TABLE_HEALTH_WORKERS`](./configuration.md#task-queues) to change the number. With `0`, the process measures no tables.

To keep measurements apart from the API, run them on headless workers (`LAKEKEEPER__SERVE_HTTP_API=false`) and set `LAKEKEEPER__TASK_TABLE_HEALTH_WORKERS` to `0` on the API pods. `lakekeeper_task_queue_timed_out_attempts_total{queue_name="table_health"}` counts measurements whose process stopped, for example because it ran out of memory. See [Task Queue Metrics](./monitoring.md#task-queue-metrics).
