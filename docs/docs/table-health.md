---
description: "Lakekeeper table health shows which Iceberg tables need maintenance, and why: too many small files, delete files that slow down reads, small manifests and old snapshots."
---

# Table Health

Table health shows you which Iceberg tables need maintenance, and why. Over time, tables collect small files, delete files and old snapshots. These make queries slower and storage more expensive.

Lakekeeper checks each table in the background after it changes. It reports each problem as a finding with a severity. It also shows the size of each table. Table health reads only Iceberg metadata and never changes a table.

Table health is on for warehouses that you create with Lakekeeper 0.16.0 or later. For older warehouses, [turn it on](#turn-table-health-on-or-off).

## View Table Health

The Management API shows the results:

- **List Table Health**: the tables of a warehouse, those with the highest severity first. Tables with the same severity are sorted by the size of their data. Tables whose [evaluation failed](#failed-evaluations) come between the tables with `warning` and those with `info`. Start here to find the tables that need maintenance.
- **Get Table Health**: the findings and sizes of one table, and the state of its next evaluation.
- **Get Warehouse Health Totals**: the sum of the table sizes in a warehouse, and how many tables were evaluated.

A table that Lakekeeper has not evaluated yet has the status `not-evaluated`. It is missing from the list and from the sums, so an empty list does not mean that all tables are healthy.

The [Management API reference](./api/management.md) describes the requests and responses. The **health** tab of a table in the UI does not show these results. It runs its own checks.

The sizes are those of the data files, the delete files and the metadata files of the current snapshot, in bytes. They do not include files that only older snapshots use, or that no snapshot uses. A table can therefore use more storage.

## Findings

The severity tells you how urgent a finding is:

- `critical`: maintain these tables first.
- `warning`: plan a fix soon.
- `info`: the problem is small. You do not need to act now.

Lakekeeper reports these findings. For the exact limits, see [Thresholds](#thresholds).

| Finding | What it means | How to fix it |
|---|---|---|
| `files-to-compact` | Many data files are too small or too large. Queries open more files than they need to. | Compact the table. |
| `files-to-repartition` | After a change of the partitioning, data files that are too small or too large still use the old partitioning. | Compact the table. This writes the files again with the current partitioning. |
| `equality-deletes` | Several equality-delete files apply to the same data file. Each of them makes reads of it slower. | Compact the table, so that the deletes are applied to the data files. In Spark, set the option `delete-file-threshold` to `3`, because by default Spark skips data files of a good size. |
| `manifest-fragmentation` | The table has many small manifests, which makes query planning slower. | Rewrite the manifests. |
| `snapshots-past-retention` | The table has snapshots, branches or tags that are older than their retention. They keep old files in storage. | Expire snapshots. |
| `table-properties-not-understood` | Lakekeeper cannot use the value of a table property as written, for example `commit.manifest.target-size-bytes=8MB`, which is not a whole number. | Correct the property. |
| `manifest-length-mismatch` | The manifest list contains a wrong size for a manifest, or none. The usual cause is a bug in the program that wrote it. The data is not affected, but some readers rely on the size and can fail. | Update the program that writes the table, then rewrite the manifests. |
| `inconsistent-snapshot-summary` | Totals in the summary of the current snapshot, such as the number of records, are wrong or missing. The data is not affected. | No maintenance is needed. Update the engine that writes the table. The finding can stay, because new snapshots build on the old totals. |

In Lakekeeper Plus<span class="lkp"></span>, [Optimize](./optimize.md) compacts tables and rewrites manifests, and [Expire Snapshots](./table-maintenance.md#expire-snapshots) removes old snapshots. Both are off by default. Without Lakekeeper Plus, run the maintenance with your query engine, for example with the [Spark procedures](https://iceberg.apache.org/docs/latest/spark-procedures/) `rewrite_data_files`, `rewrite_manifests` and `expire_snapshots`.

## Turn Table Health On or Off

Turn table health on for a warehouse with the Management API:

- **GET** `/management/v1/warehouse/{warehouse_id}/task-queue/table_health/config`
- **POST** `/management/v1/warehouse/{warehouse_id}/task-queue/table_health/config`

Send this to the POST endpoint:

```json
{"queue-config": {"enable-table-health": true, "max-run-seconds": 900}}
```

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enable-table-health` | boolean | `false` | Evaluate the tables of the warehouse. In new warehouses, Lakekeeper sets it to `true`. |
| `max-run-seconds` | integer | `900` | Maximum time of one evaluation, in seconds. |

!!! warning
    The POST replaces all settings. If you leave out `enable-table-health`, table health is turned off for the warehouse.

After you turn table health on, Lakekeeper evaluates all tables of the warehouse. The evaluations start within 1 hour.

To turn table health on or off for one table, set the table property `lakekeeper.health.enabled` to `true` or `false`. It overrides the setting of the warehouse. With `false`, Lakekeeper also deletes the stored result of the table.

If you turn table health off for a warehouse, Lakekeeper keeps the stored results but does not update them. There is no switch for the whole server. To turn table health off everywhere, turn it off in each warehouse, also in new ones, and remove `lakekeeper.health.enabled` from tables that turn it on.

## When Lakekeeper Evaluates a Table

- **New tables**: immediately after you create or register the table.
- **After a commit**: when 1 to 24 hours have passed since the last evaluation. The wait is longer for tables that take longer to evaluate.
- **After maintenance**: within 1 hour after compaction, a manifest rewrite or snapshot expiry.

Lakekeeper does not evaluate tables on a fixed schedule. In a table that does not change, snapshots can pass their retention without a new finding. To check such a table, or to see the effect of a corrected table property sooner, [evaluate it now](#evaluate-a-table-now).

If an evaluation stops with a temporary error, for example because Lakekeeper cannot reach the storage, the table keeps its last result, and **Get Table Health** shows that the last try failed. Lakekeeper tries up to 10 times, over about 3 hours. After that, it evaluates the table again after the next commit.

### Evaluate a Table Now

Send the UUID of the table to **POST** `/management/v1/warehouse/{warehouse_id}/task-queue/table_health/schedule`. Table health must be on for the table.

```json
{"entity": {"type": "table", "table-id": "<table uuid>"}}
```

If an evaluation of the table already waits or runs, the call fails with status `409`, and the error message contains the task ID. To start a waiting evaluation now, send its ID to **POST** `/management/v1/warehouse/{warehouse_id}/task/control`:

```json
{"action": {"action-type": "run-now"}, "task-ids": ["<task id>"]}
```

### Evaluate All Tables of a Warehouse

Send a request without a body to **POST** `/management/v1/warehouse/{warehouse_id}/table-health/schedule-evaluations`. Do this, for example, after you fix the storage credentials, after an upgrade that adds findings, or after you activate a warehouse that was deactivated.

The evaluations start at random times during the next hour. In a large warehouse, it can take longer until all of them have run. More [workers](#workers) make this faster. A table has a new result when its `evaluated-at` is later than your request.

## Failed Evaluations

If Lakekeeper cannot evaluate a table, it shows the status `evaluation-failed` with a reason, and no sizes or findings. It evaluates the table again after a later commit, or when you [start an evaluation](#evaluate-a-table-now). If the problem is in a metadata file, the result contains its path.

| Reason | What it means | What to do |
|---|---|---|
| `time-limit` | The evaluation took longer than `max-run-seconds`. | Raise `max-run-seconds` and start an evaluation. |
| `worker-lost` | The worker stopped twice while it evaluated the table. Often the process ran out of memory. A restart of the pod, a long database outage or another table evaluated at the same time can also be the cause. | Check whether the pods were killed for lack of memory, and give the [workers](#workers) more memory if needed. Then start an evaluation. If the table stops the workers again and again, turn table health off for it. |
| `metadata-missing` | The metadata file, the manifest list or a manifest does not exist. | Restore the file in the storage, then start an evaluation. |
| `metadata-unreadable` | Lakekeeper cannot parse a manifest list or a manifest, or the file is outside the table location. Lakekeeper reads only files inside the table location. | Check whether the file is damaged and whether it is in the table location. |
| `metadata-too-large` | A manifest list or a manifest, or a part of it such as its schema, is larger or nested deeper than Lakekeeper accepts. The file can still be valid. | If you do not expect such a large file, check the program that wrote it. |
| `missing-file-size` | The metadata contains a file without a valid size. | Update the program that wrote the metadata. The evaluation fails as long as the table uses the wrong entry. |
| `encrypted` | The table uses Iceberg native encryption, so Lakekeeper cannot read its manifests. | Turn table health off for the table. |

## Permissions

| To do this | With OpenFGA | With Cedar<span class="lkp"></span> |
|---|---|---|
| View one table | `describe` on the table or on an object that contains it | `GetTableHealth` and `GetTableMetadata` |
| List the tables of a warehouse | `describe` on the warehouse or its project | `ListWarehouseTableHealth` and `UseWarehouse`. The list shows only the tables with `GetTableHealth`, unless the user has `ListEverythingInWarehouse`. |
| View the totals of a warehouse | `describe` on the warehouse or its project | `GetWarehouseTableHealthTotals`, `ListEverythingInWarehouse` and `UseWarehouse` |
| Evaluate one table now | `modify` on the table or on an object that contains it | `UseWarehouse`, and either `ControlAllTasks` on the warehouse or `ControlTableTasks` and `GetTableMetadata` on the table |
| Evaluate all tables of a warehouse | `modify` on the warehouse or its project | `ControlAllTasks` and `UseWarehouse` |
| Change the settings | `modify` on the warehouse or its project | `ModifyTaskQueueConfig` and `UseWarehouse` |

Findings contain no table data, such as partition values or the paths of data files.

## Workers

Each Lakekeeper process runs 2 table health workers by default. Set [`LAKEKEEPER__TASK_TABLE_HEALTH_WORKERS`](./configuration.md#task-queues) to change the number. At least one process needs table health workers, otherwise the evaluations wait and never run. If you do not want evaluations, [turn table health off](#turn-table-health-on-or-off).

Evaluations use CPU and memory. To keep this load off the API pods, run the evaluations in separate worker pods. With the Lakekeeper Helm chart, add a group with the queue `table_health`, for example:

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

The API pods then stop evaluating tables. With `mode: keda`, [KEDA](./task-workers.md) starts the worker pods only when there is work. To run the workers all the time and without KEDA, use `mode: standing` and `standing: { replicas: 1 }` in place of `keda`.

Without the Helm chart, see [Task Workers on Kubernetes](./task-workers.md).

For alerts on workers that stop during an evaluation, see [Task Queue Metrics](./monitoring.md#task-queue-metrics), or [Alerting](./task-workers.md#alerting) for workers that KEDA starts.

## Thresholds

The severity of the following findings grows with the problem. A data file is too small below 75% of the target size and too large above 180% of it.

| Finding | Reported from | The severity depends on | `warning` from | `critical` from |
|---|---|---|---|---|
| `files-to-compact` | 5 files of the wrong size in one partition. Fewer are enough if together they are larger than the target size. | Number of files that compaction would save | 1,000 | 10,000 |
| `files-to-repartition` | 5 files of the wrong size with the old partitioning. Fewer are enough if together they are larger than the target size. | Number of files that are too small | 1,000 | 10,000 |
| `equality-deletes` | 3 files that apply to one data file | Largest number of such files for one data file | 100 | 1,000 |
| `manifest-fragmentation` | 5 data manifests of the current partition spec that are smaller than half the target size | Number of manifests that a rewrite would save | 100 | 5,000 |
| `snapshots-past-retention` | 1 snapshot, branch or tag | Number of snapshots past retention | 20 | 5,000 |

`table-properties-not-understood` and `manifest-length-mismatch` are always `warning`, and `inconsistent-snapshot-summary` is always `info`.

These table properties set the targets. If a table does not set a property, Lakekeeper uses the default:

| Table property | Default | Used for |
|---|---|---|
| `write.target-file-size-bytes` | 512 MiB | Target size of data files. Lakekeeper uses at least 32 MiB and at most 2 GiB, and reports other values as `table-properties-not-understood`. |
| `commit.manifest.target-size-bytes` | 8 MiB | Target size of manifests |
| `history.expire.max-snapshot-age-ms` | 5 days | Retention of snapshots. Less than 24 hours counts as 24 hours, unless the table sets `lakekeeper.history.expire.disable-min-age-check=true`. |
| `history.expire.min-snapshots-to-keep` | 1 | Number of snapshots that always stay on each branch |
| `history.expire.max-ref-age-ms` | No limit | Retention of branches and tags except `main`, with the same minimum of 24 hours |
| `lakekeeper.history.expire.min-snapshots-to-expire` | 20 | Number of snapshots past retention for `warning` |

In Lakekeeper Plus<span class="lkp"></span>, the warehouse settings of Optimize and Expire Snapshots replace these defaults, even while Optimize and Expire Snapshots are turned off.

Lakekeeper does not report `snapshots-past-retention` for a table with `gc.enabled=false` or `lakekeeper.history.expire.enabled=false`, for a table that Apache Paimon mirrors, or if a retention property has an invalid value.
