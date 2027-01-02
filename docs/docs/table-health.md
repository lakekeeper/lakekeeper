---
description: "Lakekeeper table health shows the size of each Iceberg table and finds problems in its metadata, such as small files, small manifests and old snapshots."
---

# Table Health

Table health shows how large the current snapshot of each Iceberg table is, and which tables need maintenance. Lakekeeper evaluates each table in the background after it changes. For each table, it stores three sizes and a list of findings. A finding is a problem in the table's metadata, for example too many small data files or snapshots that are past their retention.

Table health is on for warehouses that you create with Lakekeeper 0.16.0 or later. For older warehouses, turn it on as described in [Turn Table Health On or Off](#turn-table-health-on-or-off).

## What Lakekeeper Evaluates

An evaluation reads only Iceberg metadata: the metadata file, and the manifest list and the manifests of the current snapshot. It does not list files in storage, does not read data files, and does not estimate sizes.

Lakekeeper stores these sizes, in bytes, of the files that the current snapshot references (the live files):

- **Live data bytes**: the data files.
- **Live delete bytes**: the position-delete, equality-delete and deletion-vector files. A Puffin file that holds several deletion vectors counts once.
- **Live metadata bytes**: the metadata file, the manifest list, the manifests, and the statistics and partition statistics files.

The sizes do not include files of older snapshots or files that no snapshot references.

The sizes and findings, or the reason why the evaluation failed, are the result of an evaluation. Lakekeeper keeps only the latest result of each table.

## Findings

Each finding has a severity: `info`, `warning` or `critical`. For most findings, the severity grows with the problem, so that the tables that need maintenance most come first in the list. A finding also shows the numbers that Lakekeeper found, for example the number of small files, and the thresholds that it compared them with.

The findings compare the table with targets from these table properties. For a property that the table does not set, Lakekeeper uses the Iceberg default:

- `write.target-file-size-bytes`: the target size of data files, by default 512 MiB. Lakekeeper uses at least 32 MiB and at most 2 GiB.
- `commit.manifest.target-size-bytes`: the target size of manifests, by default 8 MiB.
- `history.expire.max-snapshot-age-ms`, `history.expire.min-snapshots-to-keep` and `history.expire.max-ref-age-ms`: the retention of snapshots, branches and tags. By default, a snapshot is past retention after 5 days, and at least 1 snapshot stays. A retention below 24 hours counts as 24 hours, unless the table sets `lakekeeper.history.expire.disable-min-age-check=true`.

In Lakekeeper Plus<span class="lkp"></span>, the warehouse settings of [Optimize](./optimize.md) and [Expire Snapshots](./table-maintenance.md#expire-snapshots) replace these defaults, even if both are turned off.

| Finding | Severity | What it means |
|---|---|---|
| `files-to-compact` | `info`, `warning` or `critical` | Data files are smaller than 75% or larger than 180% of the target file size. At least one partition has enough of them for a compaction to rewrite them. The severity is `warning` if compaction would merge the small files into at least 1,000 fewer files, and `critical` from 10,000. |
| `files-to-repartition` | `info`, `warning` or `critical` | Data files use a partition spec other than the current one and are smaller than 75% or larger than 180% of the target file size. There are enough of them for a compaction to write them again with the current spec. The severity is `warning` from 1,000 small files, and `critical` from 10,000. |
| `equality-deletes` | `info`, `warning` or `critical` | At least 3 equality-delete files apply to the same data file, which makes reads of it slower. An equality-delete file applies to older data files in the same partition, or to all older data files if it is not partitioned. The severity is `warning` when 100 or more of these files apply to one data file, and `critical` from 1,000. Some query engines skip delete files that cannot match any row of the data file, but Lakekeeper counts them too. |
| `manifest-fragmentation` | `info`, `warning` or `critical` | At least 5 data manifests of the current partition spec are smaller than half the target manifest size, and a manifest rewrite would merge them into fewer manifests. The severity is `warning` if it would leave at least 100 fewer manifests, and `critical` from 5,000. |
| `snapshots-past-retention` | `info`, `warning` or `critical` | Snapshot expiry would remove snapshots, branches or tags under the retention properties of the table. The severity is `warning` when 20 or more snapshots are past retention, and `critical` from 5,000. The table property `lakekeeper.history.expire.min-snapshots-to-expire` changes the number for `warning`, and in Lakekeeper Plus the Expire Snapshots settings of the warehouse do too. If it is above 5,000, `critical` starts at the same number. Lakekeeper does not report this finding for a table with `gc.enabled=false` or `lakekeeper.history.expire.enabled=false`, or if a retention property has an invalid value. In that case, `table-properties-not-understood` names the property. |
| `table-properties-not-understood` | `warning` | A table property that table health reads has a value that Lakekeeper does not use as written. For example, `commit.manifest.target-size-bytes=8MB` is not a positive whole number, so Lakekeeper uses the default. |
| `inconsistent-snapshot-summary` | `info` | A total in the summary of the current snapshot is missing or is different from the manifests. |
| `manifest-length-mismatch` | `warning` | The manifest list records no size for a manifest, or a size that is different from the size of the file. |

Compaction fixes `files-to-compact` and `files-to-repartition`, and compaction that applies delete files fixes `equality-deletes`. A manifest rewrite fixes `manifest-fragmentation`, and snapshot expiry fixes `snapshots-past-retention`. In Lakekeeper Plus, Optimize and Expire Snapshots run these operations. Both are off by default. Without Lakekeeper Plus, run them with your query engine. To fix `table-properties-not-understood`, correct the property.

### Failed Evaluations

If Lakekeeper cannot evaluate a table, it stores the status `evaluation-failed` with a reason, and no sizes. The reasons are:

- `encrypted`: the table uses Iceberg native encryption, so Lakekeeper cannot read its manifests.
- `time-limit`: the evaluation took longer than `max-run-seconds` (see [Warehouse Settings](#warehouse-settings)).
- `worker-lost`: the worker stopped twice while it evaluated the table. Often the process ran out of memory. A restart of the pod, a long database outage or another table evaluated at the same time can also be the cause.
- `missing-file-size`: a file in the metadata has no valid file size.
- `metadata-unreadable`: Lakekeeper cannot parse a manifest list or a manifest, or one of them is outside the table location. Lakekeeper reads only files inside the table location.
- `metadata-too-large`: a manifest list or a manifest, or a part of it such as its schema, is larger or nested deeper than Lakekeeper accepts. This does not mean that the file is broken.
- `metadata-missing`: the metadata file, the manifest list or a manifest does not exist.

Lakekeeper does not try again by itself after such a failure. It evaluates the table again after a later commit, or when you [start an evaluation](#evaluate-a-table-now), for example after you raise `max-run-seconds` or restore a missing file. After `worker-lost`, first check whether the pods were killed for lack of memory.

## Turn Table Health On or Off

A warehouse switch and a table property control table health:

- **Warehouse switch**: `enable-table-health` in the table health settings of the warehouse (see [Warehouse Settings](#warehouse-settings)).
- **Table property**: `lakekeeper.health.enabled`. If a table has this property, it decides for that table, and Lakekeeper ignores the warehouse switch. The values `true`, `t`, `1` and `on`, in upper or lower case, turn table health on. All other values turn it off.

If you turn the warehouse switch off, Lakekeeper keeps the stored results but evaluates only the tables that set `lakekeeper.health.enabled` to on, so the other results get older. After you turn it on again, Lakekeeper evaluates all tables of the warehouse where table health is on. If you set `lakekeeper.health.enabled=false` on a table, Lakekeeper deletes the stored result of that table.

There is no switch for the whole server. Lakekeeper turns the warehouse switch on in every warehouse that it creates. To turn table health off everywhere, turn the warehouse switch off in each warehouse, also in new ones, and remove `lakekeeper.health.enabled` from tables that turn it on.

### Warehouse Settings

Read and change the warehouse settings with these Management API endpoints:

- **GET** `/management/v1/warehouse/{warehouse_id}/task-queue/table_health/config`
- **POST** `/management/v1/warehouse/{warehouse_id}/task-queue/table_health/config`

For example, send `{"queue-config": {"enable-table-health": true, "max-run-seconds": 900}}` to the POST endpoint. The POST replaces the whole `queue-config`, and a field that it leaves out gets its default. So a POST without `enable-table-health` turns table health off for the warehouse. With OpenFGA, changing the settings needs the `modify` grant on the warehouse or on its project. With Cedar<span class="lkp"></span>, it needs `ModifyTaskQueueConfig` and `UseWarehouse`.

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enable-table-health` | boolean | `false` | Evaluate the tables of the warehouse. Lakekeeper sets it to `true` when it creates a warehouse. A table can override it with `lakekeeper.health.enabled`. |
| `max-run-seconds` | integer | `900` | The maximum time of one evaluation, in seconds. If an evaluation takes longer, Lakekeeper stops it, and it fails with the reason `time-limit`. |

## When Lakekeeper Evaluates a Table

Lakekeeper evaluates a table in these cases:

- **After you create or register a table.** Lakekeeper evaluates the table immediately.
- **After a commit.** Lakekeeper evaluates the table again as soon as 1 to 24 hours have passed since its last evaluation, depending on how long that evaluation took (see below). All commits during this wait lead to one evaluation. If the table has no result yet, Lakekeeper evaluates it immediately, unless an earlier try failed and waits to run again.
- **After maintenance.** A commit that rewrites files without changing the data (the Iceberg operation `replace`) or that removes snapshots leads to an evaluation within 1 hour, also during the wait. Compaction and snapshot expiry make such commits.
- **After you turn the warehouse switch on.** Lakekeeper evaluates all tables of the warehouse where table health is on. It spreads the start of these evaluations over 1 hour.
- **When you start an evaluation yourself.** You can [evaluate one table](#evaluate-a-table-now) or [all tables of a warehouse](#evaluate-all-tables-of-a-warehouse).

The wait after an evaluation grows with the time the evaluation took: from 1 hour after an evaluation of 10 seconds or less to 24 hours after an evaluation of 4 minutes or more. Thus, Lakekeeper evaluates a large table less often than a small one. After an evaluation that failed with `time-limit` or `worker-lost`, the wait is 24 hours.

Lakekeeper does not evaluate tables on a fixed schedule. A table that does not change keeps its last result, even if its snapshots are past their retention by now. To check such a table, [evaluate it now](#evaluate-a-table-now).

If an evaluation stops with an error that is not one of the [reasons above](#failed-evaluations), for example because Lakekeeper cannot reach the storage, the table keeps its last result. Lakekeeper tries up to 10 times, over about 3 hours. A commit does not shorten the wait between two tries, unless it is maintenance (see above). After the last try, Lakekeeper evaluates the table again after the next commit or when you [start an evaluation](#evaluate-a-table-now).

Lakekeeper skips evaluations that come due while a warehouse is deactivated. After you activate the warehouse again, [evaluate all its tables](#evaluate-all-tables-of-a-warehouse).

### Evaluate a Table Now

To evaluate a table now, send this to **POST** `/management/v1/warehouse/{warehouse_id}/task-queue/table_health/schedule`, with the table's UUID (`table-uuid` in its metadata). Table health must be on for the table.

```json
{"entity": {"type": "table", "table-id": "<table uuid>"}}
```

Each evaluation is a task. If a task for the table already waits or runs, the call fails with status `409`. The error message and [Get Table Health](#view-table-health) show its ID. To run a waiting task now, send this to **POST** `/management/v1/warehouse/{warehouse_id}/task/control`:

```json
{"action": {"action-type": "run-now"}, "task-ids": ["<task id>"]}
```

With OpenFGA, both calls need the `modify` grant on the table or on an object that contains it. With Cedar<span class="lkp"></span>, they need `UseWarehouse`, and either `ControlAllTasks` on the warehouse or `ControlTableTasks` and `GetTableMetadata` on the table.

### Evaluate All Tables of a Warehouse

To refresh the results of a whole warehouse, for example after an upgrade that adds findings or after you fix the storage credentials, send a request without a body to **POST** `/management/v1/warehouse/{warehouse_id}/table-health/schedule-evaluations`. Lakekeeper evaluates every table of the warehouse where table health is on, also tables that did not change since their last evaluation.

The evaluations start at random times during the next hour, and evaluations that already wait for a later time move into this hour. In a large warehouse, it can take longer than an hour until all of them have run. Evaluations of other warehouses can wait during this time, because all warehouses share the workers. More [workers](#workers) make this faster.

The response contains the ID of the task that schedules the evaluations. The task ends when all evaluations are scheduled, not when they have run. To see whether a table has a new result, compare `evaluated-at` in [Get Table Health](#view-table-health) with the time of your request. If such a task already waits or runs for the warehouse, the response contains the ID of that task.

With OpenFGA, this needs the `modify` grant on the warehouse or on its project. With Cedar<span class="lkp"></span>, it needs `ControlAllTasks` and `UseWarehouse` (see [Warehouse Actions](./authorization-cedar.md#warehouse-actions)).

## View Table Health

The Management API has three endpoints to view table health. The [Management API reference](./api/management.md) describes their requests and responses.

- **List Table Health**: the tables of a warehouse that have a result. By default, the list shows the highest severity first, then the most live data bytes. A table whose evaluation failed comes after the tables with `warning` findings. The list leaves out soft-deleted tables unless you set `includeSoftDeleted=true`.
- **Get Warehouse Health Totals**: the number of tables and the sums of their sizes, including soft-deleted tables. The totals also show the number of tables with no sizes, and the state of the warehouse switch.
- **Get Table Health**: the sizes and findings of one table, the reason if its evaluation failed, and the earliest time at which a commit leads to its next evaluation. For a user who may see the tasks of the table, it also shows the evaluation task, for example whether its last try failed.

Findings contain no table data, such as partition values or the paths of data files. With OpenFGA, a user needs the `describe` grant on the table to see its health, and the `describe` grant on the warehouse or on its project to see the list and the totals. A `describe` grant on a namespace is not enough for the list or the totals. See [Describe](./authorization-openfga.md#describe).

With Cedar<span class="lkp"></span>, a user needs `GetTableHealth` and `GetTableMetadata` to see the health of one table (see [Table Actions](./authorization-cedar.md#table-actions)). The list needs `ListWarehouseTableHealth` and `UseWarehouse`, and it shows only the tables with `GetTableHealth` unless the user also has `ListEverythingInWarehouse`. The totals need `GetWarehouseTableHealthTotals`, `ListEverythingInWarehouse` and `UseWarehouse` (see [Warehouse Actions](./authorization-cedar.md#warehouse-actions)).

## Workers

Each Lakekeeper process runs 2 table health workers by default. Set [`LAKEKEEPER__TASK_TABLE_HEALTH_WORKERS`](./configuration.md#task-queues) to change the number. With `0`, the process evaluates no tables. If no process has table health workers, the evaluations wait and never run, so turn table health off as described in [Turn Table Health On or Off](#turn-table-health-on-or-off).

Evaluations read manifests and use CPU and memory. To keep this load off the API pods, run the evaluations in separate worker pods. With the Lakekeeper Helm chart, add a group with the queue `table_health`, for example:

```yaml
taskWorkers:
  groups:
    table-health:
      mode: keda
      queues: [table_health]
      concurrencyPerQueue: 2
      resources: { cpu: "1", memory: 2Gi }
      keda: { maxJobs: 2 }
```

With `mode: keda`, KEDA starts the worker pods only when there is work. With `mode: standing`, they always run, and you do not need KEDA. Set `standing: { replicas: 1 }` in place of `keda` then. In both modes, the API pods stop evaluating tables.

Without the Helm chart, run headless workers (`LAKEKEEPER__SERVE_HTTP_API=false`) and set `LAKEKEEPER__TASK_TABLE_HEALTH_WORKERS` to `0` on the API pods. To start these workers with KEDA, see [Task Workers on Kubernetes](./task-workers.md).

If a Lakekeeper process stops during an evaluation, for example because it runs out of memory, the metric `lakekeeper_task_queue_timed_out_attempts_total` with `queue_name="table_health"` counts it. The next worker of the queue also writes the log line "Task attempt timed out" with the ID and the name of the table (see [Task Queue Metrics](./monitoring.md#task-queue-metrics)). If the same table stops the process again and again, set `lakekeeper.health.enabled=false` on that table.
