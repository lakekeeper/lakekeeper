---
description: "Reference for Lakekeeper's environment variables: database, storage, authentication, authorization, logging, routing and server settings."
---

# Configuration

Lakekeeper is configured via environment variables. Settings listed in this page are shared between all projects and warehouses. Previous to Lakekeeper Version `0.5.0` please prefix all environment variables with `ICEBERG_REST__` instead of `LAKEKEEPER__`.

For most deployments, we recommend to set at least the following variables: `LAKEKEEPER__PG_DATABASE_URL_READ`, `LAKEKEEPER__PG_DATABASE_URL_WRITE`, `LAKEKEEPER__PG_ENCRYPTION_KEY`.

## Routing and Base-URL

Some Lakekeeper endpoints return links pointing at Lakekeeper itself. By default, these links are generated using the `x-forwarded-host`, `x-forwarded-proto`, `x-forwarded-port` and `x-forwarded-prefix` headers, if these are not present, the `host` header is used. If this is not working for you, you may set the `LAKEKEEPER_BASE_URI` environment variable to the base-URL where Lakekeeper is externally reachable. This may be necessary if Lakekeeper runs behind a reverse proxy or load balancer, and you cannot set the headers accordingly. In general, we recommend relying on the headers. To respect the `host` header but not the `x-forwarded-` headers, set `LAKEKEEPER__USE_X_FORWARDED_HEADERS` to `false`.

### General

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__BASE_URI` | `https://example.com:8181` | `None` | Optional base-URL where the catalog is externally reachable. Default: `None`. See [Routing and Base-URL](#routing-and-base-url). |
| `LAKEKEEPER__ENABLE_DEFAULT_PROJECT` | `true` | `true` | If `true`, a default Project ID is used when the user does not specify a project when connecting (via the `x-project-id` header). The value is `LAKEKEEPER__DEFAULT_PROJECT_ID` if set, otherwise the NIL Project ID ("00000000-0000-0000-0000-000000000000"). This option is enabled by default, which we recommend for all setups with one project (single-tenant). |
| `LAKEKEEPER__DEFAULT_PROJECT_ID` | _unset_ (uses NIL Project ID) | `None` | Project ID used as the default when a request does not specify one and `LAKEKEEPER__ENABLE_DEFAULT_PROJECT` is `true`. Example: `019fc668-050d-7491-8743-55b537c7c4af`. Set this to serve a single non-NIL project without requiring clients to send the `x-project-id` header (e.g. query engines addressing a warehouse by bare name). **Omit the variable** to keep the NIL Project ID as the default. |
| `LAKEKEEPER__SINGLE_PROJECT` | `true` | `false` | If `true`, the server creates no project other than the default project and refuses to delete the default project. It reports this in the server info, so that the UI can hide project selection. Projects that exist already keep working. Requires `LAKEKEEPER__ENABLE_DEFAULT_PROJECT`. |
| `LAKEKEEPER__RESERVED_NAMESPACES` | `system,examples,information_schema` | — | Reserved Namespaces that cannot be created via the REST interface |
| `LAKEKEEPER__METRICS__PORT` | `9000` | `9000` | Port where the Prometheus metrics endpoint is reachable. |
| `LAKEKEEPER__LISTEN_PORT` | `8181` | `8181` | Port Lakekeeper listens on. |
| `LAKEKEEPER__BIND_IP` | `0.0.0.0`, `::1`, `::` | `0.0.0.0` (listen to all incoming IPv4 packages) | IP Address Lakekeeper binds to. |
| `LAKEKEEPER__SERVE_HTTP_API` | `true` | `true` | If `true`, Lakekeeper serves the catalog & management HTTP API. Set to `false` to run a headless worker that only executes background [task-queue workers](#task-queues): metrics, health checks and task workers still run, and `/health` is served on `LAKEKEEPER__LISTEN_PORT` for probes, but the catalog API is not exposed. See [Task Queues](#task-queues). |
| `LAKEKEEPER__SECRET_BACKEND` | `postgres` | `postgres` | The secret backend to use. If `kv2` (Hashicorp KV Version 2) is chosen, you need to provide [additional parameters](#vault-kv-version-2) Default: `postgres`, one-of: [`postgres`, `kv2`] |
| `LAKEKEEPER__SERVE_SWAGGER_UI` | `true` | `true` | If `true`, Lakekeeper serves a swagger UI for management & catalog openAPI specs under `/swagger-ui` |
| `LAKEKEEPER__ALLOW_ORIGIN` | `*` | `None` | A comma separated list of allowed origins for CORS. |
| `LAKEKEEPER__USE_X_FORWARDED_HEADERS` | `false` | `true` (Headers are respected.) | If true, Lakekeeper respects the `x-forwarded-host`, `x-forwarded-proto`, `x-forwarded-port` and `x-forwarded-prefix` headers in incoming requests. This is mostly relevant for the `/config` endpoint. |

### Pagination

Lakekeeper has default values for `default` and `max` page sizes of paginated queries. These are safeguards against malicious requests and the problems related to large page sizes described below.

The REST catalog [spec](https://github.com/apache/iceberg/blob/404c8057275c9cfe204f2c7cc61114c128fbf759/open-api/rest-catalog-open-api.yaml#L2030-L2032) requires servers to return _all_ results if `pageToken` is not set in the request. To obtain that behavior, set `LAKEKEEPER__PAGINATION_SIZE_MAX` to 4294967295, which corresponds to `u32::MAX`. Larger page sizes would lead to practical problems. Things to keep in mind:

- Retrieving huge numbers of rows is expensive, which might be exploited by malicious requests.
- Requests may time out or responses may exceed size limits for huge numbers of results.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__PAGINATION_SIZE_DEFAULT` | `1024` | `100` | The default page size used for paginated queries. This value is used if the request's `pageToken` is set but empty. |
| `LAKEKEEPER__PAGINATION_SIZE_MAX` | `2048` | `1000` | The max page size used for paginated queries. This value is used if the request's `pageToken` is not set. |

### Storage

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__ENABLE_AWS_SYSTEM_CREDENTIALS` | `true` | `false` (AWS system credentials disabled) | Lakekeeper supports using AWS system identities (i.e. through `AWS_*` environment variables or EC2 instance profiles) as storage credentials for warehouses. This feature is disabled by default to prevent accidental access to restricted storage locations. To enable AWS system identities, set `LAKEKEEPER__ENABLE_AWS_SYSTEM_CREDENTIALS` to `true`. |
| `LAKEKEEPER__S3_ENABLE_DIRECT_SYSTEM_CREDENTIALS` | `true` | `false` (direct system credential access disabled) | By default, when using AWS system credentials, users must specify an `assume-role-arn` for Lakekeeper to assume when accessing S3. Setting this option to `true` allows Lakekeeper to use system credentials directly without role assumption, meaning the system identity must have direct access to warehouse locations. |
| `LAKEKEEPER__S3_REQUIRE_EXTERNAL_ID_FOR_SYSTEM_CREDENTIALS` | `true` | true (external ID required) | Controls whether an `external-id` is required when assuming a role with AWS system credentials. External IDs provide additional security when cross-account role assumption is used. |
| `LAKEKEEPER__ENABLE_AZURE_SYSTEM_CREDENTIALS` | `true` | `false` (Azure system credentials disabled) | Lakekeeper supports using Azure system identities (i.e. through `AZURE_*` environment variables or VM managed identities) as storage credentials for warehouses. This feature is disabled by default to prevent accidental access to restricted storage locations. To enable Azure system identities, set `LAKEKEEPER__ENABLE_AZURE_SYSTEM_CREDENTIALS` to `true`. |
| `LAKEKEEPER__ENABLE_GCP_SYSTEM_CREDENTIALS` | `true` | `false` (GCP system credentials disabled) | Lakekeeper supports using GCP system identities (the file named in the `GOOGLE_APPLICATION_CREDENTIALS` environment variable, the gcloud default credentials file, or the metadata server of Compute Engine and GKE) as storage credentials for warehouses. This feature is disabled by default to prevent accidental access to restricted storage locations. To enable GCP system identities, set `LAKEKEEPER__ENABLE_GCP_SYSTEM_CREDENTIALS` to `true`. |

### Persistence Store

Currently Lakekeeper supports only Postgres as a persistence store. You may either provide connection strings using `PG_DATABASE_URL_*` or use the `PG_*` environment variables. Connection strings take precedence. Postgres needs to be Version 15 or higher.

Lakekeeper supports configuring separate database URLs for read and write operations, allowing you to utilize read replicas for better scalability. By directing read queries to dedicated replicas via `LAKEKEEPER__PG_DATABASE_URL_READ`, you can significantly reduce load on your database primary (specified by `LAKEKEEPER__PG_DATABASE_URL_WRITE`), improving overall system performance as your deployment scales. This separation is particularly beneficial for read-heavy workloads. When using read replicas, be aware that replication lag may occur between the primary and replica databases depending on your Database setup. This means that immediately after a write operation, the changes might not be instantly visible when querying a read-only Lakekeeper endpoint (which uses the read replica). Consider this potential lag when designing applications that require immediate read-after-write consistency. For deployments where read-after-write consistency is critical, you can simply omit the `LAKEKEEPER__PG_DATABASE_URL_READ` setting, which will cause all operations to use the primary database connection.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__PG_DATABASE_URL_READ` | `postgres://postgres:password@localhost:5432/iceberg` | — | Postgres Database connection string used for reading. Defaults to `LAKEKEEPER__PG_DATABASE_URL_WRITE`. |
| `LAKEKEEPER__PG_DATABASE_URL_WRITE` | `postgres://postgres:password@localhost:5432/iceberg` | — | Postgres Database connection string used for writing. If `LAKEKEEPER__PG_DATABASE_URL_READ` is not specified, this connection is also used for reading. |
| `LAKEKEEPER__PG_ENCRYPTION_KEY` | `This is unsafe, please set a proper key` | — | If `LAKEKEEPER__SECRET_BACKEND=postgres`, this key is used to encrypt secrets. It is required to change this for production deployments. |
| `LAKEKEEPER__PG_READ_POOL_CONNECTIONS` | `10` | — | Number of connections in the read pool |
| `LAKEKEEPER__PG_WRITE_POOL_CONNECTIONS` | `5` | — | Number of connections in the write pool |
| `LAKEKEEPER__PG_HOST_R` | `localhost` | — | Hostname for read operations. Defaults to `LAKEKEEPER__PG_HOST_W`. |
| `LAKEKEEPER__PG_HOST_W` | `localhost` | — | Hostname for write operations |
| `LAKEKEEPER__PG_PORT` | `5432` | — | Port number |
| `LAKEKEEPER__PG_USER` | `postgres` | — | Username for authentication |
| `LAKEKEEPER__PG_PASSWORD` | `password` | — | Password for authentication |
| `LAKEKEEPER__PG_DATABASE` | `iceberg` | — | Database name |
| `LAKEKEEPER__PG_SCHEMA` | `lakekeeper` | — | Schema holding Lakekeeper's tables. Unset by default, meaning `public`. See [Using a non-`public` Postgres schema](#using-a-non-public-postgres-schema). |
| `LAKEKEEPER__PG_SSL_MODE` | `verify-full` | `prefer` | [SSL mode](https://www.postgresql.org/docs/current/libpq-ssl.html#LIBPQ-SSL-SSLMODE-STATEMENTS): `disable`, `allow`, `prefer`, `require`, `verify-ca` or `verify-full`. `disable` and `allow` connect without TLS. Only `verify-ca` and `verify-full` check the server's certificate, and only `verify-full` also checks its host name. Use `verify-ca` only together with `LAKEKEEPER__PG_SSL_ROOT_CERT`. With a connection string, set `sslmode` in it: this variable is then not used. |
| `LAKEKEEPER__PG_SSL_ROOT_CERT` | `/path/to/root/cert` | — | Path to a file with the CA certificates that sign the database's certificate. With `verify-ca` or `verify-full`, Lakekeeper then trusts only these certificates. If no root certificate is set, here or as `sslrootcert` in a connection string, these modes trust the public certificate authorities built into Lakekeeper. |
| `LAKEKEEPER__PG_ENABLE_STATEMENT_LOGGING` | `true` | — | Enable SQL statement logging |
| `LAKEKEEPER__PG_TEST_BEFORE_ACQUIRE` | `true` | — | Test connections before acquiring from the pool |
| `LAKEKEEPER__PG_CONNECTION_MAX_LIFETIME` | `1800` | `1800` | Seconds after which Lakekeeper closes a database connection and opens a new one. This frees memory that a connection keeps after reading large table metadata. `0` turns the limit off. |
| `LAKEKEEPER__PG_ACQUIRE_TIMEOUT` | `10` | `5` | Timeout to acquire a new postgres connection in seconds. |

#### Required Postgres extensions

Lakekeeper migrations require the following extensions: `uuid-ossp`, `pgcrypto`, `pg_trgm`, `btree_gin`, `btree_gist`. They are part of the standard `postgresql-contrib` package and are pre-installed on most managed Postgres offerings (AWS RDS, Cloud SQL, Azure Database, etc.).

If the role Lakekeeper connects as has `CREATE` privilege on the database, the migrations will create the extensions automatically. Otherwise — for example, when running Lakekeeper as a low-privilege role (see below) — an administrator must pre-create them once per database:

```sql
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pgcrypto";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";
CREATE EXTENSION IF NOT EXISTS "btree_gin";
CREATE EXTENSION IF NOT EXISTS "btree_gist";
```

#### Using a non-`public` Postgres schema

Set `LAKEKEEPER__PG_SCHEMA=lakekeeper` to keep Lakekeeper's tables in a dedicated schema instead of `public`. Lakekeeper sets `search_path` to `"lakekeeper", public` on every connection, and `lakekeeper migrate` creates the schema when the role has `CREATE` on the database. Otherwise create it first: `CREATE SCHEMA lakekeeper AUTHORIZATION lakekeeper;`

`public` stays on the path so extension functions and operator classes installed there keep resolving. The schema name is quoted, so it is case-sensitive, and both the read and the write role need `USAGE` on it.

Create the [required extensions](#required-postgres-extensions) in `public` before the first migration. `CREATE EXTENSION` without a `SCHEMA` clause installs into the first entry of `search_path`, so they would land in the Lakekeeper schema. Another Lakekeeper in the same DB can't reach them, and dropping the schema drops them too. They're all relocatable, so an existing install can be fixed with `ALTER EXTENSION <name> SET SCHEMA public;`

Pointing an existing deployment at a new schema shows an empty catalog: the data stays where it is, so move it yourself with `ALTER TABLE ... SET SCHEMA` or a dump and restore.

Behind a connection pooler in transaction or statement pooling mode a session-level `search_path` is not kept. Leave `LAKEKEEPER__PG_SCHEMA` unset there and set it on the role instead, for both the read and the write role if they differ:

```sql
ALTER ROLE lakekeeper SET search_path = lakekeeper, public;
```

A role setting applies only to new connections. Connections the pooler already holds keep the old path, so restart the pooler after the change.

`lakekeeper migrate` refuses to run against the wrong schema, so a misconfigured `search_path` is caught before any data is written. If queries instead start failing with `relation ... does not exist` after a migration that succeeded, the pooler stopped applying the `search_path`: switch it to session pooling, or set the path on the role as above.

Do not set `search_path` through the `options` parameter of the connection URL. It has to be percent-encoded inside the URL, and poolers reject or ignore the parameter, so it fails silently.

### Vault KV Version 2

Configuration parameters if a Vault KV version 2 (i.e. Hashicorp Vault) compatible storage is used as a backend. Currently, we only support the `userpass` authentication method. Configuration may be passed as single values like `LAKEKEEPER__KV2__URL=http://vault.local` or as a compound value:
`LAKEKEEPER__KV2='{url="http://localhost:1234", user="test", password="test", secret_mount="secret"}'`

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__KV2__URL` | `https://vault.local` | — | URL of the KV2 backend |
| `LAKEKEEPER__KV2__USER` | `admin` | — | Username to authenticate against the KV2 backend |
| `LAKEKEEPER__KV2__PASSWORD` | `password` | — | Password to authenticate against the KV2 backend |
| `LAKEKEEPER__KV2__SECRET_MOUNT` | `kv/data/iceberg` | — | Path to the secret mount in the KV2 backend |

### Task Queues

Lakekeeper uses task queues internally to remove soft-deleted tabulars and purge tabular files.

Every Lakekeeper process runs the built-in task-queue workers by default, including instances that serve the HTTP API. You do not need dedicated worker pods to process background tasks.

To scale workers independently of the API, run additional headless instances with `LAKEKEEPER__SERVE_HTTP_API=false` (see [General](#general)). They need the same configuration as the API pods, including `LAKEKEEPER__PG_ENCRYPTION_KEY`, and process tasks without serving the API. To start them only when tasks wait, see [Task Queue Demand](./monitoring.md#task-queue-demand).

A task that fails is tried up to ten times in total; a try whose worker stops responding counts as failed. Each new try waits twice as long as the one before, starting at about 30 seconds and at most about an hour, so a task keeps being retried for about three hours.

Some jobs run on a fixed cadence, such as the cleanup of old task logs. Every Lakekeeper instance that serves the HTTP API queues these jobs when they are due, including instances that run no task-queue workers. Headless workers do not queue them. A job never runs twice at the same time: if its previous run has not finished when the next one is due, the next one starts once the previous run has finished. Runs that fall due in the meantime are combined into that one run.

To stop an instance from running a queue's workers, set the corresponding `LAKEKEEPER__TASK_*_WORKERS` to `0`. To dedicate task processing entirely to headless workers, set all built-in worker counts to `0` on your API pods: `LAKEKEEPER__TASK_SOFT_DELETION_WORKERS`, `LAKEKEEPER__TASK_TABULAR_PURGE_WORKERS` and `LAKEKEEPER__TASK_LOG_CLEANUP_WORKERS`, and in Lakekeeper Plus also `LAKEKEEPER__TASK_EXPIRE_SNAPSHOTS_WORKERS`, `LAKEKEEPER__TASK_REMOVE_ORPHAN_FILES_WORKERS` and `LAKEKEEPER__TASK_OPTIMIZE_WORKERS` (0 by default).

The following global configuration options are available:

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__TASK_POLL_INTERVAL` | 3600ms/30s | 10s | Interval between polling for new tasks. Default: 10s. Supported units: ms (milliseconds) and s (seconds), leaving the unit out is deprecated, it'll default to seconds but is due to be removed in a future release. |
| `LAKEKEEPER__TASK_SOFT_DELETION_WORKERS` | 2 | `2` | Number of workers spawned to finalize soft-deleted tables and views once their expiration elapses. |
| `LAKEKEEPER__TASK_TABULAR_PURGE_WORKERS` | 2 | `2` | Number of workers spawned to purge table files after dropping a table with the purge option. |
| `LAKEKEEPER__TASK_LOG_CLEANUP_WORKERS` | 2 | `2` | Number of workers spawned to delete task-log entries once they exceed their retention period. |
| `LAKEKEEPER__TASK_EXPIRE_SNAPSHOTS_WORKERS`<span class="lkp"></span> | 2 | `2` | Number of workers spawned that work on expire Snapshots tasks. See [Expire Snapshots Docs](./table-maintenance.md#expire-snapshots) for more information. |
| `LAKEKEEPER__TASK_REMOVE_ORPHAN_FILES_WORKERS`<span class="lkp"></span> | 2 | `2` | Number of workers spawned that work on remove orphan files tasks. See [Remove Orphan Files](./table-maintenance.md#remove-orphan-files). |
| `LAKEKEEPER__TASK_OPTIMIZE_WORKERS`<span class="lkp"></span> | 1 | `0` | Number of workers that run optimize tasks. With `0`, this process runs none. The workers of a process share its memory, cores and spill disk equally. See [Optimize Workers](./optimize-workers.md). |
| `LAKEKEEPER__TASK_DRAIN_TIMEOUT` | 300s | 0s | How long running tasks may continue after a stop signal (SIGTERM or SIGINT) before Lakekeeper stops the workers. `0s` does not wait. Supported units: ms (milliseconds) and s (seconds). See [Stopping Task Workers](#stopping-task-workers). |
| `LAKEKEEPER__TASK_IDLE_EXIT_AFTER` | 180s | — | Stop the process after it ran no task for this long. Only for headless workers (`LAKEKEEPER__SERVE_HTTP_API=false`) that run as Jobs. The value must be greater than 0. Leave it unset to turn it off. Supported units: ms (milliseconds) and s (seconds). See [Stopping Task Workers](#stopping-task-workers). |
| `LAKEKEEPER__TASK_MAX_LIFETIME` | 3600s | — | Stop the process this long after it started. Only for headless workers (`LAKEKEEPER__SERVE_HTTP_API=false`) that run as Jobs. The value must be greater than 0. Leave it unset to turn it off. Supported units: ms (milliseconds) and s (seconds). See [Stopping Task Workers](#stopping-task-workers). |

#### Stopping Task Workers

When Lakekeeper stops, it stops taking new tasks. If `LAKEKEEPER__TASK_DRAIN_TIMEOUT` is longer than 0s, it first lets running tasks finish. While it waits, the HTTP API, health checks, metrics and task heartbeats keep running. When no task runs any more, or the wait ends, Lakekeeper stops the workers and exits with code 0. A task that did not finish may be tried again later, depending on its retry limit.

A stop signal (SIGTERM or SIGINT) waits up to `LAKEKEEPER__TASK_DRAIN_TIMEOUT`. If you set it longer than 0s, give the pod a longer grace period: set `terminationGracePeriodSeconds` in Kubernetes to the drain timeout plus about 30 seconds, plus the time of a preStop hook. Otherwise Kubernetes kills the process before it stops cleanly. A second stop signal stops the workers at once. A long drain timeout makes node drains and cluster-autoscaler scale-down slower. The cluster autoscaler waits at most 600 seconds for a pod by default.

Headless workers can also stop on their own, for example when an autoscaler starts them for a backlog of tasks:

- `LAKEKEEPER__TASK_IDLE_EXIT_AFTER` stops the worker after it ran no task for this long.
- `LAKEKEEPER__TASK_MAX_LIFETIME` stops the worker this long after it started. This is the time when it stops taking tasks. A task picked just before can keep the worker running until that task ends.

These two wait for running tasks without a time limit. A stop signal during this wait limits it to `LAKEKEEPER__TASK_DRAIN_TIMEOUT` from the signal. Lakekeeper refuses to start if either is set on a process that serves the HTTP API, because the API would stop with the workers.

Use these two settings only for workers that run as Jobs, for example from a KEDA ScaledJob. Kubernetes restarts the container of a Deployment even when it exits with code 0, so a Deployment would restart the worker again and again. The idle time counts the tasks of every queue the worker runs. Each built-in queue runs 2 workers by default, so on autoscaled workers set the `LAKEKEEPER__TASK_*_WORKERS` of all other queues to 0.

### Optimize Settings { #optimize-settings .lkp }

These settings control [optimize](./optimize.md) in Lakekeeper Plus. The memory, CPU and spill disk limits are totals for all optimize workers of one process. See [Optimize Workers](./optimize-workers.md).

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__OPTIMIZE__AVAILABLE` | `true` | `false` | Whether this server offers optimize. Set it to `true` on the API pods and on every optimize worker; the Helm chart does this when `optimizeWorkers` is enabled. See [Turning Optimize On and Off](#turning-optimize-on-and-off). |
| `LAKEKEEPER__OPTIMIZE__MEMORY_LIMIT_BYTES` | `8589934592` | detected | Memory of all optimize runs of this process. If it is not set, Lakekeeper uses the memory limit of the container. A value above the detected memory is lowered with a warning. |
| `LAKEKEEPER__OPTIMIZE__CPU_LIMIT` | `4` | detected | Cores of all optimize runs of this process. If it is not set, Lakekeeper uses the CPU limit of the container, and each run gets at most one core per 4 GiB of its memory. A value above the detected cores is lowered with a warning. |
| `LAKEKEEPER__OPTIMIZE__SPILL_DISK_LIMIT_BYTES` | `53687091200` | 100 GiB | Disk space for the spill files of all optimize runs of this process. Spill files go to the temporary directory: `TMPDIR`, or `/tmp` if it is not set. Set this a little below the size of the volume there. A run that needs more fails. |
| `LAKEKEEPER__OPTIMIZE__SIZE_CLASSES` | `{"small": {"cpu": "2", "memory": "8Gi"}, "large": {"cpu": "8", "memory": "32Gi"}}` | — | The [size classes](./optimize-workers.md#size-classes) as JSON, with CPU and memory written as in Kubernetes. Class names use lower case letters, digits and `-`. Set the same value on the API pods and on every worker. Invalid classes stop the process at startup. |
| `LAKEKEEPER__OPTIMIZE__SIZE_CLASS` | `small` | — | The size class of this process's optimize workers. They take only the tasks of this class. If it is not set, they take every task. A name that is not in `LAKEKEEPER__OPTIMIZE__SIZE_CLASSES` stops the process at startup. |

A variable that starts with `LAKEKEEPER__OPTIMIZE__` and that Lakekeeper does not know stops the process at startup, so that a typo does not go unnoticed.

#### Turning Optimize On and Off

Optimize is off until `LAKEKEEPER__OPTIMIZE__AVAILABLE` is `true` on the API pods and on every optimize worker. To remove optimize from a deployment, remove the setting or set it to `false`, and do the same for [`LAKEKEEPER__MAINTENANCE__OPTIMIZE__ENABLED`](#table-maintenance-defaults). The server then runs no optimize task, and no warehouse setting or table property can turn it on. The management API answers that the `optimize` queue does not exist. Expire snapshots and remove orphan files keep working. A process with `LAKEKEEPER__TASK_OPTIMIZE_WORKERS` above 0 does not start unless `LAKEKEEPER__OPTIMIZE__AVAILABLE` is `true`.

Optimize tasks that were scheduled before stay in the queue, and a warehouse with such tasks cannot be deleted. Cancel them with the task endpoints of the management API. When you set `LAKEKEEPER__OPTIMIZE__AVAILABLE` to `true` again, the optimize settings of each warehouse apply again.

### Table Maintenance Defaults { #table-maintenance-defaults .lkp }

Set to `true`, these settings turn table maintenance on for every warehouse that does not set the switch named in the row. These warehouses follow later changes of the setting. A warehouse that sets the switch keeps its choice, and table properties override both. Lakekeeper checks each table at its next commit.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__MAINTENANCE__EXPIRE_SNAPSHOTS__ENABLED` | `true` | `false` | Turns [expire snapshots](./table-maintenance.md#expire-snapshots) on for warehouses that do not set `enable-expire-snapshots`. |
| `LAKEKEEPER__MAINTENANCE__REMOVE_ORPHAN_FILES__ENABLED` | `true` | `false` | Turns [remove orphan files](./table-maintenance.md#remove-orphan-files) on for warehouses that do not set `enable-remove-orphan-files`. |
| `LAKEKEEPER__MAINTENANCE__OPTIMIZE__ENABLED` | `true` | `false` | Turns [optimize](./optimize.md) on for warehouses that do not set `enable-optimize`. Needs `LAKEKEEPER__OPTIMIZE__AVAILABLE=true`, or the API pods do not start. |

Set the same values on the API pods and on every worker. An unknown `LAKEKEEPER__MAINTENANCE__` variable stops the process at startup.

### NATS

Lakekeeper can publish change events to NATS. The following configuration options are available:

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__NATS_ADDRESS` | `nats://localhost:4222` | — | The URL of the NATS server to connect to |
| `LAKEKEEPER__NATS_TOPIC` | `iceberg` | — | The subject to publish events to |
| `LAKEKEEPER__NATS_USER` | `test-user` | — | User to authenticate against NATS, needs `LAKEKEEPER__NATS_PASSWORD` |
| `LAKEKEEPER__NATS_PASSWORD` | `test-password` | — | Password to authenticate against nats, needs `LAKEKEEPER__NATS_USER` |
| `LAKEKEEPER__NATS_CREDS_FILE` | `/path/to/file.creds` | — | Path to a file containing NATS credentials |
| `LAKEKEEPER__NATS_TOKEN` | `xyz` | — | NATS token to use for authentication |

### Kafka

Lakekeeper uses [rust-rdkafka](https://github.com/fede1024/rust-rdkafka) to enable publishing events to Kafka.

The following features of rust-rdkafka are enabled:

- tokio
- zstd
- curl-static
- ssl-vendored
- libz-static

Lakekeeper can connect to Kafka in these ways:

- Without authentication (`security.protocol` `PLAINTEXT`).
- With TLS, including client certificates (`SSL`).
- With SASL, also over TLS (`SASL_PLAINTEXT` or `SASL_SSL`), using the mechanisms `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` or `OAUTHBEARER`. For `OAUTHBEARER`, set `sasl.oauthbearer.method` to `oidc`, so that the Kafka client fetches tokens from your identity provider.

Kerberos (SASL mechanism `GSSAPI`) is not supported.

All necessary dependencies are statically linked and cannot be disabled. If you want to use dynamic linking or disable a feature, you'll have to fork Lakekeeper and change the features accordingly. Please refer to the documentation of rust-rdkafka for details on how to enable dynamic linking or disable certain features.

To publish events to Kafka, set the following environment variables:

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__KAFKA_TOPIC` | `lakekeeper` | — | The topic to which events are published |
| `LAKEKEEPER__KAFKA_CONFIG` | `{"bootstrap.servers"="host1:port,host2:port","security.protocol"="SSL"}` | — | [librdkafka Configuration](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) as "Dictionary". Note that you cannot use "JSON-Style-Syntax". Also see notes below |
| `LAKEKEEPER__KAFKA_CONFIG_FILE` | `/path/to/config_file` | — | [librdkafka Configuration](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) to be loaded from a file. Also see notes below |

#### Notes

`LAKEKEEPER__KAFKA_CONFIG` and `LAKEKEEPER__KAFKA_CONFIG_FILE` are mutually exclusive and the values are not merged, if both variables are set. In case that both are set, `LAKEKEEPER__KAFKA_CONFIG` is used.

A `LAKEKEEPER__KAFKA_CONFIG_FILE` could look like this:

```
{
  "bootstrap.servers"="host1:port,host2:port",
  "security.protocol"="SASL_SSL",
  "sasl.mechanisms"="PLAIN",
}
```

Checking configuration parameters is deferred to `rdkafka`

### Logging Cloudevents

Cloudevents can also be logged, if you do not have Nats or Kafka up and running. This feature can be enabled by setting

`LAKEKEEPER__LOG_CLOUDEVENTS=true`

### Authentication

To prohibit unwanted access to data, we recommend to enable Authentication.

Authentication is enabled if:

- `LAKEKEEPER__OPENID_PROVIDER_URI` is set OR
- `LAKEKEEPER__OPENID_PROVIDERS` has at least one configured provider OR
- `LAKEKEEPER__ENABLE_KUBERNETES_AUTHENTICATION` is set to true

Lakekeeper Plus<span class="lkp"></span> refuses to start when no Authenticator is configured, so that a forgotten IdP configuration cannot silently expose the catalog to anonymous access. To run without Authentication — for example in local development — set `LAKEKEEPER__INSECURE_ALLOW_UNAUTHENTICATED=true`. _Since Lakekeeper 0.14: deployments that previously ran Plus without Authentication must now set this variable to keep starting._

In Lakekeeper multiple Authentication mechanisms can be enabled together, for example OpenID + Kubernetes. Lakekeeper builds an internal Authenticator chain of up to three identity providers. Incoming tokens need to be JWT tokens - Opaque tokens are not yet supported. Incoming tokens are introspected, and each Authentication provider checks if the given token can be handled by this provider. If it can be handled, the token is authenticated against this provider, otherwise the next Authenticator in the chain is checked.

The following Authenticators are available. Enabled Authenticators are checked in order:

1. **OpenID / OAuth2**<br>
   **Enabled if:** `LAKEKEEPER__OPENID_PROVIDER_URI` is set<br>
    **Validates Token with:** Locally with JWKS Keys fetched from the well-known configuration.<br>
   **Accepts JWT if** (both must be true):<br>
    - Issuer matches the issuer provided in the `.well-known/openid-configuration` of the `LAKEKEEPER__OPENID_PROVIDER_URI` OR issuer matches any of the `LAKEKEEPER__OPENID_ADDITIONAL_ISSUERS`.<br>
    - If `LAKEKEEPER__OPENID_AUDIENCE` is specified, any of the configured audiences must be present in the token<br>
1. **Kubernetes**<br>
   **Enabled if:** `LAKEKEEPER__ENABLE_KUBERNETES_AUTHENTICATION` is true<br>
   **Validates Token with:** Kubernetes `TokenReview` API
   **Accepts JWT if:**<br>
    - Token audience matches any of the audiences provided in `LAKEKEEPER__KUBERNETES_AUTHENTICATION_AUDIENCE`<br>
    - If `LAKEKEEPER__KUBERNETES_AUTHENTICATION_AUDIENCE` is not set, all tokens proceed to validation! We highly recommend to configure audiences, for most deployments `https://kubernetes.default.svc` works.<br>
1. **Kubernetes Legacy Tokens**<br>
   **Enabled if:** `LAKEKEEPER__ENABLE_KUBERNETES_AUTHENTICATION` is true and `LAKEKEEPER__KUBERNETES_AUTHENTICATION_ACCEPT_LEGACY_SERVICEACCOUNT` is true<br>
   **Validates Token with:** Kubernetes `TokenReview` API<br>
   **Accepts JWT if:**<br>
    - Tokens issuer is `kubernetes/serviceaccount` or `https://kubernetes.default.svc.cluster.local`

If `LAKEKEEPER__OPENID_PROVIDER_URI` is specified, Lakekeeper will  verify access tokens against this provider. The provider must provide the `.well-known/openid-configuration` endpoint and the openid-configuration needs to have `jwks_uri` and `issuer` defined.

Typical values for `LAKEKEEPER__OPENID_PROVIDER_URI` are:

- Keycloak: `https://keycloak.local/realms/{your-realm}`
- Entra-ID: `https://login.microsoftonline.com/{your-tenant-id-here}/v2.0/`

Please check the [Authentication Guide](./authentication.md) for more details.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__OPENID_PROVIDER_URI` | `https://keycloak.local/realms/{your-realm}` | `None` | OpenID Provider URL. Lakekeeper expects to find `<LAKEKEEPER__OPENID_PROVIDER_URI>/.well-known/openid-configuration` and load JWKS tokens from there. Do not include the `/.well-known/openid-configuration` in the provided URL. |
| `LAKEKEEPER__OPENID_AUDIENCE` | `the-client-id-of-my-app` | `None` | Strongly recommended. If set, the token's `aud` claim must contain at least one of the configured audiences. Multiple audiences can be provided as a comma-separated list; a token is accepted if its `aud` matches any one of them (OR). If unset, audience validation is **skipped** — tokens for any audience are accepted as long as signature and issuer validate. Set this in production. |
| `LAKEKEEPER__OPENID_ADDITIONAL_ISSUERS` | `https://sts.windows.net/<Tenant>/` | `None` | A comma separated list of additional issuers to trust. The issuer defined in the `issuer` field of the `.well-known/openid-configuration` is always trusted. `LAKEKEEPER__OPENID_ADDITIONAL_ISSUERS` has no effect if `LAKEKEEPER__OPENID_PROVIDER_URI` is not set. |
| `LAKEKEEPER__OPENID_SCOPE` | `lakekeeper` | `None` | A single scope that must be present in provided tokens — one word, no whitespace (startup fails otherwise). Read from the `scope` claim, or `scp` if `scope` is absent or carries no scopes; both a whitespace-delimited string and an array of strings are accepted; values must be strings. A [required-claim rule](#required-claims) on `scope` can require several scopes, but splits only on the `SEPARATOR` you set (`SEPARATOR=whitespace` gives the same splitting) and reads only the one named claim, with no `scp` fallback. |
| `LAKEKEEPER__OPENID_REQUIRED_CLAIMS__<RULE>__CLAIM` <br> `…__ANY_OF` / `…__ALL_OF` / `…__NONE_OF` / `…__EXISTS` <br> `…__SEPARATOR` | `…__ORG__CLAIM=organizations` <br> `…__ORG__ANY_OF='[tenant-a, tenant-b]'` | `None` | Rules a verified token must satisfy, keyed by rule name. See [Required Claims](#required-claims). |
| `LAKEKEEPER__OPENID_SUBJECT_CLAIM` | `sub` or `oid,sub` | `None` | Specify the claim(s) in the user's JWT used to identify a User. Accepts a single claim path or a comma-separated list of them; the first one that resolves to a non-blank string is used. A path nests on every dot (`resource_access.account.id`) or, when it contains `/` or `:`, names one claim outright — the same grammar as `OPENID_ROLES_CLAIM` and required-claim rules. By default Lakekeeper tries `oid` first, then falls back to `sub`. We strongly recommend setting this configuration explicitly in production deployments. Entra-ID users want to use `oid`; users from all other IdPs most likely want to use `sub`. |
| `LAKEKEEPER__OPENID_ROLES_CLAIM` | `resource_access.lakekeeper.roles` | `None` | Specify the claim to use in provided JWT tokens to extract roles. The field should contain an array of strings or a single string. Supports nested claims using dot notation, e.g., "resource_access.account.roles". Used by authorizers that consume token roles, including Cedar and custom implementations. The default OpenFGA implementation does not use token roles. The roles hold in every project. |
| `LAKEKEEPER__OPENID_DISPLAY_NAME_TEMPLATE` | `Service Account {email}` | `None` | Fallback display name for tokens that carry no name claim (typically machine / service-account tokens). Placeholders `{claim.path}` are substituted from the token's claims using dot notation; write a literal brace by doubling it (`{{`/`}}`). A real name claim always takes precedence; if a referenced claim is absent or not a string the template is skipped and the user keeps the `Nameless App with ID <user-id>` placeholder. A structurally malformed template (unbalanced or empty braces) aborts startup. Applies to the single-provider `LAKEKEEPER__OPENID_PROVIDER_URI` setup. |
| `LAKEKEEPER__ENABLE_KUBERNETES_AUTHENTICATION` | true | `false` | If true, kubernetes service accounts can authenticate to Lakekeeper. This option is compatible with `LAKEKEEPER__OPENID_PROVIDER_URI` - multiple IdPs (OIDC and Kubernetes) can be enabled simultaneously. |
| `LAKEKEEPER__KUBERNETES_AUTHENTICATION_AUDIENCE` | `https://kubernetes.default.svc` | `None` | Audiences that are expected in Kubernetes tokens. Only has an effect if `LAKEKEEPER__ENABLE_KUBERNETES_AUTHENTICATION` is true. |
| `LAKEKEEPER__KUBERNETES_AUTHENTICATION_ACCEPT_LEGACY_SERVICEACCOUNT` | `false` | `false` | Add an authenticator that handles tokens with no audiences and the issuer set to `kubernetes/serviceaccount`. Only has an effect if `LAKEKEEPER__ENABLE_KUBERNETES_AUTHENTICATION` is true. |
| `LAKEKEEPER__INSECURE_ALLOW_UNAUTHENTICATED`<span class="lkp"></span> | `false` | — | Lakekeeper Plus only. If `false` (default), the server refuses to start unless an Authenticator is configured, preventing accidental anonymous exposure of the catalog. Set to `true` to permit starting without Authentication (e.g. local development). |
| `LAKEKEEPER__KUBERNETES_AUTHENTICATION_SUBJECT_SOURCE` | `uid` | — | Which `TokenReview` field becomes the user's subject in the user ID (`kubernetes~<subject>`). `uid` (default) uses the service account's Kubernetes UID, which differs per cluster. `username` uses `system:serviceaccount:<namespace>:<name>`, which is stable across clusters and suitable for pre-provisioning users and roles. Changing this after users exist changes their IDs and orphans existing role assignments — choose it at initial setup. One-of: [`uid`, `username`]. |

#### Multiple OIDC Providers

For advanced scenarios requiring multiple OIDC providers (e.g., Okta for users + EKS OIDC for Kubernetes workloads), configure providers under `LAKEKEEPER__OPENID_PROVIDERS__<IDP_ID>__`. These providers are added in addition to `LAKEKEEPER__OPENID_PROVIDER_URI` (the primary provider, `idp_id = "oidc"`).

The `<IDP_ID>` key is the identity-provider ID used in user IDs like `<idp_id>~<subject>`. Each `<IDP_ID>` must match `[a-z0-9-]+` — lowercase letters, digits, and hyphens. Figment lowercases env var segments and uses `__` as a nesting separator, so `LAKEKEEPER__OPENID_PROVIDERS__MY-PROVIDER__URI=...` yields `idp_id = "my-provider"`; use a single `-` to separate words (a `__` in the IDP segment would create a nested key, not part of the name). `oidc` and `kubernetes` are reserved.

**Chain order.** Tokens are tried against authenticators in this order: the primary provider from `LAKEKEEPER__OPENID_PROVIDER_URI` (if set), then providers from `LAKEKEEPER__OPENID_PROVIDERS` in **alphabetical order of `idp_id`**, then Kubernetes (if enabled).

A token is routed to the **first** authenticator whose `iss` set contains the token's `iss` claim **and** whose `aud` set intersects the token's `aud` claim (an unset issuer or audience matches everything). Once routed, that authenticator performs full signature + issuer + audience + required-claim validation; if validation fails the request is rejected — the chain does **not** fall through to the next link. As a consequence, if two providers' (issuer, audience) criteria overlap, the first chain link owns the overlap and the later provider's settings (scope, required claims, roles claim, …) never apply. Disjoint `AUDIENCE` lists do not separate them, since one token may name both audiences. Lakekeeper therefore **refuses to start** when two providers share a **published** issuer (the one in their discovery document, plus any `ADDITIONAL_ISSUERS` — not the configured `URI`) and the **later** one enforces a scope or required claims — its rules would never run. Guarding only the earlier provider is allowed: it enforces its rules on everything it takes.

**Provider Fields:**

| Variable suffix | Required | Example | Description |
|-----------------|----------|---------|-------------|
| `__URI` | Yes | `https://company.okta.com` | OIDC provider URI (must expose `.well-known/openid-configuration`). |
| `__AUDIENCE` | No (strongly recommended) | `lakekeeper,warehouse` | Expected audience(s) for tokens. If set, the token's `aud` must contain at least one of the configured audiences; provide multiple as a comma-separated list and a token is accepted if its `aud` matches any one of them (OR). If unset, audience validation is **skipped** — tokens for any audience are accepted as long as signature and issuer validate. Set this in production. |
| `__ADDITIONAL_ISSUERS` | No | `https://sts.windows.net/tenant/` | Additional issuers to trust (comma-separated). |
| `__SCOPE` | No | `lakekeeper` | Scope that must be present in tokens (`scope` claim, or `scp` if `scope` is absent or carries no scopes; string or array). |
| `__REQUIRED_CLAIMS__<RULE>__…` | No | `__REQUIRED_CLAIMS__ORG__CLAIM=organizations` <br> `__REQUIRED_CLAIMS__ORG__ANY_OF='[tenant-a]'` | Rules a verified token must satisfy for this provider. See [Required Claims](#required-claims). |
| `__SUBJECT_CLAIMS` | No | `sub` or `oid,sub` | Claim paths to use as user ID (comma-separated, in order of preference). Dot notation nests, as for `ROLES_CLAIM`. Defaults to `oid,sub`. |
| `__ROLES_CLAIM` | No | `resource_access.lakekeeper.roles` | Claim to use in provided JWT tokens to extract roles. |
| `__DISPLAY_NAME_TEMPLATE` | No | `Service Account {email}` | Fallback display name for this provider's tokens that carry no name claim. Same syntax and precedence as `LAKEKEEPER__OPENID_DISPLAY_NAME_TEMPLATE` in the OpenID table above (dot-notation `{claim.path}` placeholders, `{{`/`}}` for literal braces, a real name claim wins, malformed templates abort startup). |
| `__REQUIRE_CONNECTED_ON_STARTUP` | No | `true` | When `true` (default), Lakekeeper refuses to start if this provider's OIDC/JWKS configuration cannot be loaded. Set to `false` to skip this provider while continuing startup. |

**Example: Okta + EKS OIDC**

```bash
LAKEKEEPER__OPENID_PROVIDERS__OKTA__URI=https://company.okta.com
LAKEKEEPER__OPENID_PROVIDERS__OKTA__AUDIENCE=https://company.okta.com
LAKEKEEPER__OPENID_PROVIDERS__OKTA__SUBJECT_CLAIMS=sub
LAKEKEEPER__OPENID_PROVIDERS__OKTA__ROLES_CLAIM=resource_access.lakekeeper.roles

LAKEKEEPER__OPENID_PROVIDERS__EKSPROD__URI=https://oidc.eks.us-east-1.amazonaws.com/id/ABC123DEF456
LAKEKEEPER__OPENID_PROVIDERS__EKSPROD__AUDIENCE=sts.amazonaws.com
LAKEKEEPER__OPENID_PROVIDERS__EKSPROD__SUBJECT_CLAIMS=sub
LAKEKEEPER__OPENID_PROVIDERS__EKSPROD__REQUIRE_CONNECTED_ON_STARTUP=false
```

!!! note
    Providers fail startup by default if their OIDC endpoint cannot be loaded. Set `REQUIRE_CONNECTED_ON_STARTUP=false` for providers that should be skipped while Lakekeeper continues starting.

#### Required Claims

Audience validation proves a token was issued _for_ Lakekeeper, not that the caller belongs to your tenant — a shared identity provider mints the right `aud` for every user it knows. Required-claim rules add a check Lakekeeper enforces itself: after signature, issuer and audience are verified, every rule must hold, or the request gets a generic `401 AuthenticationFailed` that reveals nothing about the rule.

```bash
# Only tokens of one organization, carrying the `catalog` scope.
LAKEKEEPER__OPENID_PROVIDERS__CORP__URI=https://accounts.example.com
LAKEKEEPER__OPENID_PROVIDERS__CORP__AUDIENCE=lakekeeper
LAKEKEEPER__OPENID_PROVIDERS__CORP__REQUIRED_CLAIMS__ORG__CLAIM=organizations
LAKEKEEPER__OPENID_PROVIDERS__CORP__REQUIRED_CLAIMS__ORG__ANY_OF='[f6481c2e-0000-0000-0000-000000000000]'
LAKEKEEPER__OPENID_PROVIDERS__CORP__REQUIRED_CLAIMS__SCOPES__CLAIM=scope
LAKEKEEPER__OPENID_PROVIDERS__CORP__REQUIRED_CLAIMS__SCOPES__SEPARATOR=whitespace
LAKEKEEPER__OPENID_PROVIDERS__CORP__REQUIRED_CLAIMS__SCOPES__ALL_OF='[catalog]'
```

For the primary provider use `LAKEKEEPER__OPENID_REQUIRED_CLAIMS__<RULE>__…`. `<RULE>` is your own name matching `[a-z0-9-]+`; it appears in logs as `<idp_id>/<rule>` and nowhere else.

| Suffix | Description |
|---|---|
| `__CLAIM` | Required. Nests on every dot (`realm_access.roles`), or names one claim whole when it contains `/` or `:` (`https://myapp.example.com/org`). No array indexing. |
| `__ANY_OF=[a, b]` | At least one claim value is listed. |
| `__ALL_OF=[a, b]` | Every listed value is a claim value. |
| `__NONE_OF=[a, b]` | No claim value is listed. |
| `__EXISTS=true` / `false` | The claim carries something / is absent or `null`. |
| `__SEPARATOR` | Optional. Read the claim as a delimited list: a literal (`,`, `::`), or `whitespace` for any whitespace. Environment values are trimmed, so a literal space is written `SEPARATOR='" "'`; quoted values also decode escapes, so `SEPARATOR='"\t"'` is a real tab. A literal matches byte for byte, so `NONE_OF` with a whitespace literal is refused — write `whitespace`. |

Exactly one operator per rule, and `EXISTS` takes no `SEPARATOR`. All rules of a provider must hold. Matching is byte-exact and case-sensitive; rules run in alphabetical order and the first failure is the one logged.

**How values are read.** A string, number or boolean is one value; an array of them is a set of values. A missing, `null`, object or mixed-array claim fails every rule except `EXISTS=false`. The two `EXISTS` polarities are not opposites — `[]`, `""`, `"   "` and `{}` satisfy neither. With a `SEPARATOR`, `ANY_OF`/`ALL_OF` split a lone string but leave array elements whole, so `["x,admin"]` never grants `admin`; `NONE_OF` instead looks for a banned value at every delimited position in every element, so no way of joining values hides one from it.

**Lists** use brackets even for one value and separate on unquoted commas. Quote the whole assignment — `ANY_OF='[a, b]'` — since a space ends the shell word and `[a]` is a glob. Quote any value containing a comma, or looking like a number or boolean: `["a,b", "42", "0644"]`. An unquoted `[0644]` becomes the number `644` and aborts startup rather than matching something you did not write.

!!! warning "Two ways a rule can fail open"
    `EXISTS=false` asks for a claim to be **absent**, so a misspelled path is satisfied by every token, and no startup check can tell a typo from a claim your provider genuinely never sends. Prefer `ANY_OF` where you can.

    A `NONE_OF` whose `SEPARATOR` does not match the claim's real format finds nothing. Startup refuses the whitespace case, since `whitespace` finds everything a space literal finds and more — but it cannot check the rest: a deny split on `,` does not see `"finance, admin"`, because the value it compares is `" admin"`. A missing comma does the same: `[a b]` is the single value `a b`, which nothing matches.

    Always confirm a new deny actually rejects a token that should fail it.

**Startup refuses** a malformed rule (no or several operators, an empty list, a blank value, an empty separator, a grant value containing the separator, an unknown field), and any configuration that cannot enforce what it appears to:

- rules or a scope naming no provider;
- a provider that enforces something while `REQUIRE_CONNECTED_ON_STARTUP=false` — one skipped at boot enforces nothing;
- two providers publishing the same issuer where the later one enforces something, since a token naming both audiences reaches only the first (checked against published issuers, so one provider reached through two URLs is caught);
- Kubernetes authentication without `KUBERNETES_AUTHENTICATION_AUDIENCE` beside a provider that enforces something, since it accepts every token the OIDC providers decline.

Rules apply to every token the provider accepts, trusted engines and instance admins included, but not to Kubernetes service-account tokens. Changing a rule requires a restart.

!!! tip "Binding tokens to one client"
    Audience validation accepts a token whose `aud` merely intersects the configured list. To require one client, add a rule on the authorized party: `__REQUIRED_CLAIMS__AZP__CLAIM=azp`, `__REQUIRED_CLAIMS__AZP__ANY_OF='[<client-id>]'`.

**In Helm**, a YAML value is not shell-quoted:

```yaml
extraEnv:
  - name: LAKEKEEPER__OPENID_PROVIDERS__CORP__REQUIRED_CLAIMS__ORG__ANY_OF
    value: "[f6481c2e-0000-0000-0000-000000000000]"   # a string, not a YAML list
  - name: LAKEKEEPER__OPENID_PROVIDERS__CORP__REQUIRED_CLAIMS__SCOPES__SEPARATOR
    value: '" "'                                       # the quotes are part of the value
```

**Debugging a rejection.** The 401 body says nothing beyond an `Error ID`. The server log carries the reason at `INFO`, tagged `event_source="error_response"`, with the failing rule in the error source chain and the same error id the client received (abbreviated here — the emitted line is JSON):

```text
error.type="AuthenticationFailed"  error.error_id=<uuid>
error.source=["Token rejected: required-claim rule `corp/org` failed", ...]
```

Rule evaluation logs rule names only, never the claim values it compared. Each provider also logs its rule count at startup — `Requiring 2 claim rule(s) for OIDC provider corp: ["corp/org", "corp/scopes"]` — so check that line first if rules appear not to apply. A count of zero is how a misspelled primary-provider container shows up: `LAKEKEEPER__OPENID_REQUIRED_CLAMIS__…` reaches no field and is dropped silently, while the same typo under `LAKEKEEPER__OPENID_PROVIDERS__<IDP_ID>__` aborts startup. `RUST_LOG=limes=debug` adds the configured audiences and issuers.

### Authorization

Authorization is only effective if [Authentication](#authentication) is enabled.

We strongly recommend bootstrapping new deployments with authorization already enabled. Switching the configured `AUTHZ_BACKEND` after bootstrap is supported when moving to (or replacing the OpenFGA store behind) the OpenFGA backend — see [Switching to OpenFGA](./authorization-openfga.md#switching-to-openfga-or-replacing-the-store) for the procedure and its limitations (structural hierarchy is rebuilt from the catalog; ownership, grants, and role assignments are not). For other backends, create a new Lakekeeper instance and migrate your tables.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__AUTHZ_BACKEND` | `allowall` | `allowall` | The authorization backend to use. If `openfga` or `cedar` is chosen, additional parameters are required (see below). The `allowall` backend disables authorization - authenticated users can access all endpoints. Default: `allowall`, one-of: [`openfga`, `allowall`, `cedar`] |
| `LAKEKEEPER__INSTANCE_ADMINS` | `["kubernetes~eb952f26-3a1a-4020-bcb4-3f7d43049284","oidc~alice"]` | `[]` | TOML inline array of user IDs (`<idp_id>~<subject>`) that are granted instance-admin privileges via deployment config. For Kubernetes the subject is the service account's `uid`. Even a single admin must be wrapped in brackets. See [Instance Admins](./instance-admins.md) for scope and rationale. |

#### OpenFGA

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__OPENFGA__ENDPOINT` | `http://localhost:35081` | — | OpenFGA Endpoint (gRPC). |
| `LAKEKEEPER__OPENFGA__STORE_NAME` | `lakekeeper` | `lakekeeper` | The OpenFGA Store to use. |
| `LAKEKEEPER__OPENFGA__API_KEY` | `my-api-key` | — | The API Key used for [Pre-shared key authentication](https://openfga.dev/docs/getting-started/setup-openfga/configure-openfga#pre-shared-key-authentication) to OpenFGA. If `LAKEKEEPER__OPENFGA__CLIENT_ID` is set, the API Key is ignored. If none of API Key, Client ID and Token File is set, no authentication is used. |
| `LAKEKEEPER__OPENFGA__CLIENT_ID` | `12345` | — | The Client ID to use for Authenticating if OpenFGA is secured via [OIDC](https://openfga.dev/docs/getting-started/setup-openfga/configure-openfga#oidc). |
| `LAKEKEEPER__OPENFGA__CLIENT_SECRET` | `abcd` | — | Client Secret for the Client ID. |
| `LAKEKEEPER__OPENFGA__TOKEN_ENDPOINT` | `https://keycloak.example.com/realms/master/protocol/openid-connect/token` | — | Token Endpoint to use when exchanging client credentials for an access token for OpenFGA. Required if Client ID is set. The URL must use `https`. `http` works only if the host is `localhost` or a loopback address (`127.0.0.0/8`, `::1`), or if `LAKEKEEPER__OPENFGA__ALLOW_HTTP_TOKEN_ENDPOINT` is `true`. |
| `LAKEKEEPER__OPENFGA__ALLOW_HTTP_TOKEN_ENDPOINT` | `true` | `false` | Allow an `http` Token Endpoint on any host. Over `http`, Lakekeeper sends the client secret and receives the access token without TLS. Set it only if the network already encrypts and authenticates this connection, for example a service mesh that enforces mutual TLS between Lakekeeper and the identity provider, or for local development. See [Gotchas](./gotchas.md#lakekeeper-does-not-start-because-the-openfga-token-endpoint-uses-http). |
| `LAKEKEEPER__OPENFGA__SCOPE` | `openfga` | — | Additional scopes to request in the Client Credential flow. |
| `LAKEKEEPER__OPENFGA__TOKEN_FILE` | `/var/run/secrets/tokens/openfga` | — | Path to a file that holds the bearer token Lakekeeper sends to OpenFGA. Cannot be combined with the other OpenFGA authentication settings. See [Authenticating to OpenFGA with a token file](./authorization-openfga.md#authenticating-to-openfga-with-a-token-file). |
| `LAKEKEEPER__OPENFGA__TOKEN_FILE_REFRESH_INTERVAL` | `PT30S` | `PT60S` | Lakekeeper reads `LAKEKEEPER__OPENFGA__TOKEN_FILE` again at the latest after this ISO-8601 duration. Must be at least `PT2S`. See [Authenticating to OpenFGA with a token file](./authorization-openfga.md#authenticating-to-openfga-with-a-token-file). |
| `LAKEKEEPER__OPENFGA__AUTHORIZATION_MODEL_PREFIX` | `collaboration` | — | Explicitly set the Authorization model prefix. Defaults to `collaboration` if not set. We recommend to use this setting only in combination with `LAKEKEEPER__OPENFGA__AUTHORIZATION_MODEL_VERSION`. |
| `LAKEKEEPER__OPENFGA__AUTHORIZATION_MODEL_VERSION` | `<major>.<minor>` | — | Version of the OpenFGA authorization model that the server uses. If it is not set, the server uses the model version that `lakekeeper migrate` of the same release installs. If it is set, `lakekeeper migrate` does not change OpenFGA, and the server uses the model with this version. With the default model prefix `collaboration`, this is one of Lakekeeper's own models, and the version must be the one that your Lakekeeper release installs. To use a model that you manage outside of Lakekeeper, also set `LAKEKEEPER__OPENFGA__AUTHORIZATION_MODEL_PREFIX`. Such a model must contain every type and relation that the server checks or writes, with the names of the model version that your release installs. It can contain more. The server compares only the names, not the definitions. The model must already exist in the store. If any of this is not true, the server does not start, and the error says what is wrong. |
| `LAKEKEEPER__OPENFGA__MAX_BATCH_CHECK_SIZE` | `50` | — | The maximum number of checks than can be handled by a batch check request. This is a [configuration option](https://openfga.dev/docs/getting-started/setup-openfga/configuration#OPENFGA_MAX_CHECKS_PER_BATCH_CHECK) of the `OpenFGA` server with default value 50. |

#### Cedar { .lkp }

Please check the [Authorization User Guide](./authorization-cedar.md#authorization-with-cedar) for more information on Cedar.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__CEDAR__POLICY_SOURCES__LOCAL_FILES` | `[/path/to/policies1.cedar,/path/to/policies2.cedar]` | — | List of local file paths containing Cedar policies in Cedar format (not JSON). |
| `LAKEKEEPER__CEDAR__ENTITY_JSON_SOURCES__LOCAL_FILES` | `[/path/to/entities1.json,/path/to/entities2.json]` | — | List of local JSON file paths containing additional Cedar entities (typically roles). |
| `LAKEKEEPER__CEDAR__POLICY_SOURCES__K8S_CM` | `[my-cm-1, my-cm-2]` | — | List of Kubernetes ConfigMap names in the same namespace as Lakekeeper. Every key ending with `.cedar` is treated as a policy source in Cedar format (not JSON). |
| `LAKEKEEPER__CEDAR__ENTITY_JSON_SOURCES__K8S_CM` | `[my-cm-1, my-cm-2]` | — | List of Kubernetes ConfigMap names in the same namespace as Lakekeeper. Every key ending with `.cedarentities.json` is treated as an entity source. |
| `LAKEKEEPER__CEDAR__REFRESH_INTERVAL_SECS` | `5` | `5` | Refresh interval in seconds for reloading policies and entities from Kubernetes ConfigMaps and local files. Default: `5` seconds. See [Cedar Authorization](./authorization-cedar.md#authorization-with-cedar) for more information. |
| `LAKEKEEPER__CEDAR__REFRESH_DISABLED` | `false` | `false` | When set to `true`, disables periodic reloading of policies and entities entirely. Useful in environments where Cedar configuration is known to be static and the polling overhead is undesirable. |
| `LAKEKEEPER__CEDAR__EXTERNALLY_MANAGED_USER_AND_ROLES` | `false` | — | When set to `true`, Lakekeeper expects all roles and users to be managed externally via entities.json and provides no `Lakekeeper::Role` or `Lakekeeper::User` entities of its own. When set to `false` (default), Lakekeeper provides the `Lakekeeper::User` entity from the user's token and, at actions inside a project, a `Lakekeeper::Role` entity for every role the user holds: from the token (`LAKEKEEPER__OPENID_ROLES_CLAIM`), from configured role providers, and roles managed in Lakekeeper. See [Role scope at server actions](./authorization-cedar.md#role-scope-at-server-actions). |
| `LAKEKEEPER__CEDAR__SCHEMA_FILE` | `/path/to/custom/schema.cedarschema` | — | Path to a custom Cedar schema file that replaces the embedded default schema entirely. Use this only when you need complete control over the schema definition. Your custom schema must maintain compatibility with all Lakekeeper-provided entities (Server, Project, Warehouse, Namespace, Table, View, and optionally User & Role). For most use cases, prefer `LAKEKEEPER__CEDAR__SCHEMA_FRAGMENT_FILE` to extend the built-in schema. |
| `LAKEKEEPER__CEDAR__SCHEMA_FRAGMENT_FILE` | `/path/to/schema-fragment.cedarschema` | — | Path to a Cedar schema fragment file that extends the embedded default schema. This is the recommended approach for adding custom entity types or grouped actions while preserving compatibility with Lakekeeper's built-in schema. The fragment is merged with the default schema at startup. |
| `LAKEKEEPER__CEDAR__PROPERTY_PARSE_PREFIXES` | `["access_", "access-"]` | `["access_", "access-"]` | List of property key prefixes that trigger entity-reference parsing for ABAC. Table, Namespace, and View properties whose key starts with one of these prefixes are parsed as JSON arrays of `role:` / `role-full:` / `user:` references. Parsed values are exposed in Cedar as `roles: Set<Role>` and `users: Set<User>` on each `ResourcePropertyValue`. Set to `[]` to disable parsing entirely. Default: `["access_", "access-"]`. See [Property-Based Access Control](./authorization-cedar.md#property-based-access-control). |
| `LAKEKEEPER__CEDAR__GLOBAL_ROLE_IDS_ENABLED` | `false` | — | When `true`, the `global_role_ids: Set<String>` attribute on every `Lakekeeper::User` entity is populated with the `source_id` of every role the user's identity and role providers assign (token claims, LDAP, Entra ID, Okta). Roles managed in Lakekeeper are not included. This enables simpler policies such as `principal.global_role_ids.contains("admins")` without needing to specify a `provider_id`. Only meaningful when group names are unique across your providers (i.e. no two providers assign the same `source_id` to different roles). When `false` (default), `global_role_ids` is always an empty set. |
| `LAKEKEEPER__CEDAR__USER_DERIVATIONS__<NAME>__SOURCE` | `source_id` | — | Source field for a user identity derivation rule. Supported values: `source_id` (the user's subject in the IdP) or `provider_id` (e.g. `oidc`, `kubernetes`). `<NAME>` is a human-readable key (e.g. `EMAIL_PARTS`) used in error messages. See [User Identity Derivations](./authorization-cedar.md#user-identity-derivations). |
| `LAKEKEEPER__CEDAR__USER_DERIVATIONS__<NAME>__PATTERN` | `^(?<username>[^@]+)`<br>`@(?<domain>.+)$` | — | Regex pattern with named capture groups for a user identity derivation rule. Each named group that matches a non-empty substring becomes a string tag on the `UserDerivedAttributes` entity, accessible in policies via `principal.derived_attributes.hasTag("…")` / `principal.derived_attributes.getTag("…")`. Invalid patterns cause a startup error. See [User Identity Derivations](./authorization-cedar.md#user-identity-derivations). |
| `LAKEKEEPER__CEDAR__USER_DERIVATIONS__<NAME>__TRANSFORM` | `lowercase` | — | Optional transformation applied to all captured values before they become Cedar tags. Supported values: `none` (default — keep as-is), `lowercase`, `uppercase`. Because Cedar string comparison is case-sensitive, use `lowercase` to normalize captured values so policies can compare against a known-case literal (e.g. `getTag("domain") == "example.com"`). If different capture groups need different transforms, use separate derivation entries with distinct regexes. See [User Identity Derivations](./authorization-cedar.md#user-identity-derivations). |

**Debug configurations for Cedar**

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__CEDAR__DEBUG__LOG_ENTITIES` | `false` | `false` | If `true`, logs all internal entities (excluding externally managed entities) for each authorization request at debug level. This is useful for debugging authorization issues but can be verbose and impacts performance. Logging only occurs when both this flag is `true` AND debug logging is enabled (`RUST_LOG=debug`). |

### UI

When using the built-in UI which is hosted as part of the Lakekeeper binary, most values are pre-set with the corresponding values of Lakekeeper itself. Customization is typically required if Authentication is enabled. Please check the [Authentication guide](./authentication.md) for more information.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__UI__OPENID_PROVIDER_URI` | `https://keycloak.local/realms/{your-realm}` | — | OpenID provider URI used for login in the UI. Defaults to `LAKEKEEPER__OPENID_PROVIDER_URI`. Set this only if the IdP is reachable under a different URI from the users browser and lakekeeper. |
| `LAKEKEEPER__UI__OPENID_CLIENT_ID` | `lakekeeper-ui` | — | Client ID to use for the Authorization Code Flow of the UI. Required if Authentication is enabled. Defaults to `lakekeeper` |
| `LAKEKEEPER__UI__OPENID_REDIRECT_PATH` | `/callback` | — | Path where the UI receives the callback including the tokens from the users browser. Defaults to: `/callback` |
| `LAKEKEEPER__UI__OPENID_SCOPE` | `openid email` | — | Scopes to request from the IdP. Defaults to `openid profile email`. |
| `LAKEKEEPER__UI__OPENID_RESOURCE` | `lakekeeper-api` | — | Resources to request from the IdP. If not specified, the `resource` field is omitted (default). |
| `LAKEKEEPER__UI__OPENID_POST_LOGOUT_REDIRECT_PATH` | `/logout` | — | Path the UI calls when users are logged out from the IdP. Defaults to `/logout` |
| `LAKEKEEPER__UI__OPENID_POST_LOGOUT_REDIRECT_URL` | `https://portal.cloud.example/login` | — | Absolute URL sent as `post_logout_redirect_uri` on logout, overriding the value derived from `LAKEKEEPER__UI__OPENID_POST_LOGOUT_REDIRECT_PATH`. Use for IdPs that only allow pre-registered post-logout URLs (e.g. a cloud portal's own login page). If unset, the redirect is derived from the logout path. |
| `LAKEKEEPER__UI__OPENID_POST_LOGOUT_REDIRECT_DISABLED` | `false` | — | If `true`, the UI omits the `post_logout_redirect_uri` parameter entirely on logout (it is optional per the OIDC RFC). Use for IdPs that reject any non-registered post-logout URL. Defaults to `false`. |
| `LAKEKEEPER__UI__LAKEKEEPER_URL` | `https://example.com/lakekeeper` | — | URI where the users browser can reach Lakekeeper. Defaults to the value of `LAKEKEEPER__BASE_URI`. If neither is set, the UI uses the same host and path prefix it was loaded from. |
| `LAKEKEEPER__UI__OPENID_TOKEN_TYPE` | `access_token` | — | The token type to use for authenticating to Lakekeeper. The default value `access_token` works for most IdPs. Some IdPs, such as the Google Identity Platform, recommend the use of the OIDC ID Token instead. To use the ID token instead of the access token for Authentication, specify a value of `id_token`. Possible values are `access_token` and `id_token`. |
| `LAKEKEEPER__UI__BRANDING`<span class="lkp"></span> | `eyJ0aGVtZXMiOns...` | — | Base64-encoded JSON that white-labels the UI with custom theme colors and partner logos. See [UI Branding](./ui-branding.md). Lakekeeper Plus only. |
| `LAKEKEEPER__UI__STORAGE_PROVIDERS_ORDER`<span class="lkp"></span> | `stackit,aws` | — | Comma-separated storage providers that lead the list offered when adding a warehouse, in the order given. Providers not listed follow in their built-in order. Valid names: `aws`, `stackit`, `adls`, `onelake`, `s3_compat`, `gcs`, `r2`, `aliyun_oss`. Unknown names are ignored. Lakekeeper Plus only. |
| `LAKEKEEPER__UI__STORAGE_PROVIDERS_HIDDEN`<span class="lkp"></span> | `r2,aliyun_oss` | — | Comma-separated storage providers to hide from the list offered when adding a warehouse. Same names as `LAKEKEEPER__UI__STORAGE_PROVIDERS_ORDER`. Cosmetic only: a hidden provider can still be configured through the API, and the setting never hides the provider an existing warehouse already uses. Hiding every provider is ignored. Lakekeeper Plus only. |
| `LAKEKEEPER__UI__SUPPORT_DOCS_URL`<span class="lkp"></span> | `https://docs.example.com/lakehouse` | — | Target of the **Documentation** entry in the UI's support menu. Give an ordinary URL. Unset keeps the Lakekeeper documentation. A value that is not an absolute `http(s)` URL is ignored. Lakekeeper Plus only. |
| `LAKEKEEPER__UI__SUPPORT_ISSUE_URL`<span class="lkp"></span> | `https://support.example.com/new-ticket` | — | Target of the **Create an Issue** entry in the UI's support menu. Same rules as `LAKEKEEPER__UI__SUPPORT_DOCS_URL`. Lakekeeper Plus only. |
| `LAKEKEEPER__UI__SUPPORT_CONTACT_URL`<span class="lkp"></span> | `https://support.example.com` | — | Target of the **Contact Support** entry in the UI's support menu. Same rules as `LAKEKEEPER__UI__SUPPORT_DOCS_URL`. Lakekeeper Plus only. |

### Caching

Lakekeeper uses in-memory caches to speed up certain operations.

Most cache entries' time-to-live is jittered downward by a small random fraction (up to 10%), so an entry lives 90–100% of the configured TTL. This desynchronizes expiry across instances that warmed the same key at the same time, preventing a fleet-wide refresh stampede on the TTL boundary. The configured `..._TIME_TO_LIVE_SECS` remains the upper bound — jitter only ever shortens an entry's life, never extends it.

**Cache Invalidation Across Instances**
{: #cache-invalidation }

When several Lakekeeper instances share one database, a change made through one instance reaches the caches of all instances within one poll interval, about a second with the default settings. This covers the warehouse, namespace, secrets, role, user assignments and role ancestors caches. The short-term credentials cache, the user cache and the authentication cache are not covered: their entries stay until their time-to-live ends.

The instance that makes a change removes the changed entries from its own caches at once. Every write that changes a cached entry also writes a change record to the database, in the same transaction. Each instance reads the new change records from the primary database every `LAKEKEEPER__CACHE__INVALIDATION__POLL_INTERVAL` (default 1 second), through `LAKEKEEPER__PG_DATABASE_URL_WRITE`, and removes the changed entries. After `LAKEKEEPER__CACHE__INVALIDATION__REEVICT_GRACE` (default 10 seconds), it removes them a second time: a read replica that is behind the primary can return old data, and the cache can store it again. If an instance cannot know which changes it missed, for example after a database failover, it empties all the caches listed above.

If an instance cannot read the change records for a while, for example while it cannot reach the database, it removes the changed entries when it can read the change records again. Until then, an entry stays at most until its time-to-live ends. So the time-to-live, plus the delay of your read replicas, is the longest time a change needs to reach every instance. If a removed role assignment or role membership must not apply that long, lower `LAKEKEEPER__CACHE__USER_ASSIGNMENTS__TIME_TO_LIVE_SECS` and `LAKEKEEPER__CACHE__ROLE_ANCESTORS__TIME_TO_LIVE_SECS` together, for example to `30`.

| Configuration Key | Type | Default | Description |
|-------------------|------|---------|-------------|
| `LAKEKEEPER__CACHE__INVALIDATION__ENABLED` | boolean | `true` | Read the change records and remove the entries that other instances changed. If `false`, this instance keeps entries that other instances changed until their time-to-live ends. |
| `LAKEKEEPER__CACHE__INVALIDATION__RECORDING_ENABLED` | boolean | `true` | Write a change record for every write that changes a cached entry. If `false`, other instances keep the entries this instance changed until their time-to-live ends. Set it to `false` only if writing the change records causes problems in the database. |
| `LAKEKEEPER__CACHE__INVALIDATION__POLL_INTERVAL` | ISO-8601 duration | `PT1S` | How often each instance reads the change records. A value outside 100 ms to 60 s is changed to the nearest limit, with a warning at startup. |
| `LAKEKEEPER__CACHE__INVALIDATION__REEVICT_GRACE` | ISO-8601 duration | `PT10S` | Time between the first and the second removal of a changed entry. Set it higher than the delay of your read replicas. A value above 60 s is lowered to 60 s, with a warning at startup. |

See [Monitoring](./monitoring.md#cache-invalidation-metrics) for the metrics and [Production](./production.md) for database recommendations.

**Short-Term Credentials (STC) Cache**

When Lakekeeper vends short-term credentials for cloud storage access (S3 STS, Azure SAS tokens, or GCP access tokens), these credentials can be cached to reduce load on cloud identity services and improve response times. These settings also apply to a separate cache for the credentials Lakekeeper signs S3 requests with when it assumes a role or uses its system identity, so it does not load new credentials for every signed request. Static keys of the system identity have no expiry; this cache keeps them for 5 minutes. Whether or not this cache is enabled, a new request or background task may use what Lakekeeper read from the AWS profile files up to 5 minutes earlier. So if Lakekeeper uses static keys from the profile files directly, without assuming a role, requests and background tasks that start at least 10 minutes after you change the keys use the new keys.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__CACHE__STC__ENABLED` | `true` | `true` | Enable or disable the short-term credentials cache. |
| `LAKEKEEPER__CACHE__STC__CAPACITY` | `10000` | `10000` | Maximum number of credential entries to cache, **per cache** — S3 vended credentials, S3 signing credentials, Azure, and GCP each maintain a separate cache. A deployment can hold up to this many entries in each cache it uses. |

_Expiry Mechanism_: Cached credentials automatically expire based on the validity period of the underlying cloud credentials. Lakekeeper caches credentials for half their lifetime (e.g., if GCP STS returns credentials valid for 1 hour, they're cached for 30 minutes) with a maximum cache duration of 1 hour. This ensures credentials remain fresh while reducing unnecessary identity service calls.

_Metrics_: The STC cache exposes Prometheus metrics for monitoring:

- `lakekeeper_cache_size{cache_type="stc"}`: Current number of entries in the cache
- `lakekeeper_cache_hits_total{cache_type="stc"}`: Total number of cache hits
- `lakekeeper_cache_misses_total{cache_type="stc"}`: Total number of cache misses

**Warehouse Cache**

Caches warehouse metadata to reduce database queries for warehouse lookups.

| Configuration Key                                             | Type    | Default | Description |
|---------------------------------------------------------------|---------|---------|-----|
| `LAKEKEEPER__CACHE__WAREHOUSE__ENABLED`           | boolean | `true`  | Enable/disable warehouse caching. Default: `true` |
| `LAKEKEEPER__CACHE__WAREHOUSE__CAPACITY`          | integer | `1000`  | Maximum number of warehouses to cache. Default: `1000` |
| `LAKEKEEPER__CACHE__WAREHOUSE__TIME_TO_LIVE_SECS` | integer | `60`    | Time-to-live for cache entries in seconds. Default: `60` |

Warehouse metadata is guaranteed to be fresh for load table & view operations also when several instances run.

_Metrics_: The Warehouse cache exposes Prometheus metrics for monitoring:

- `lakekeeper_cache_size{cache_type="warehouse"}`: Current number of entries in the cache
- `lakekeeper_cache_hits_total{cache_type="warehouse"}`: Total number of cache hits
- `lakekeeper_cache_misses_total{cache_type="warehouse"}`: Total number of cache misses

**Namespace Cache**

Caches namespace metadata and hierarchies to reduce database queries for namespace lookups. Namespace lookups are also required for table & view operations.

| Configuration Key                                             | Type    | Default | Description |
|---------------------------------------------------------------|---------|---------|-----|
| `LAKEKEEPER__CACHE__NAMESPACE__ENABLED`           | boolean | `true`  | Enable/disable namespace caching. Default: `true` |
| `LAKEKEEPER__CACHE__NAMESPACE__CAPACITY`          | integer | `1000`  | Maximum number of namespaces to cache. Default: `1000` |
| `LAKEKEEPER__CACHE__NAMESPACE__TIME_TO_LIVE_SECS` | integer | `60`    | Time-to-live for cache entries in seconds. Default: `60` |

The namespace cache stores both individual namespaces and their parent hierarchies for efficient lookups.

_Metrics_: The Namespace cache exposes Prometheus metrics for monitoring:

- `lakekeeper_cache_size{cache_type="namespace"}`: Current number of entries in the cache
- `lakekeeper_cache_hits_total{cache_type="namespace"}`: Total number of cache hits
- `lakekeeper_cache_misses_total{cache_type="namespace"}`: Total number of cache misses

**Secrets Cache**

Caches storage secrets to reduce load on the secret store. Since Lakekeeper never updates secrets, long TTLs can significantly increase resilience against secret store outages, especially when the secret store is external to the main database backend.

| Configuration Key                                           | Type    | Default | Description |
|-------------------------------------------------------------|---------|---------|-----|
| `LAKEKEEPER__CACHE__SECRETS__ENABLED`           | boolean | `true`  | Enable/disable secrets caching. Default: `true` |
| `LAKEKEEPER__CACHE__SECRETS__CAPACITY`          | integer | `500`   | Maximum number of secrets to cache. Default: `500` |
| `LAKEKEEPER__CACHE__SECRETS__TIME_TO_LIVE_SECS` | integer | `600`   | Time-to-live for cache entries in seconds. Default: `600` (10 minutes) |

_Metrics_: The Secrets cache exposes Prometheus metrics for monitoring:

- `lakekeeper_cache_size{cache_type="secrets"}`: Current number of entries in the cache
- `lakekeeper_cache_hits_total{cache_type="secrets"}`: Total number of cache hits
- `lakekeeper_cache_misses_total{cache_type="secrets"}`: Total number of cache misses

**Role Cache**

Caches role metadata to reduce database queries for role lookups. The role cache uses a two-tier caching mechanism: a primary cache indexed by role ID and a secondary index by project ID and role identifier, enabling efficient lookups from both identifiers. Note that this cache only stores role definitions and does not include any information about role assignments to users or principals.

| Configuration Key                                        | Type    | Default | Description |
|----------------------------------------------------------|---------|---------|-----|
| `LAKEKEEPER__CACHE__ROLE__ENABLED`           | boolean | `true`  | Enable/disable role caching. Default: `true` |
| `LAKEKEEPER__CACHE__ROLE__CAPACITY`          | integer | `10000` | Maximum number of roles to cache. Default: `10000` |
| `LAKEKEEPER__CACHE__ROLE__TIME_TO_LIVE_SECS` | integer | `120`   | Time-to-live for cache entries in seconds. Default: `120` (2 minutes) |

_Metrics_: The Role cache exposes Prometheus metrics for monitoring:

- `lakekeeper_cache_size{cache_type="role"}`: Current number of entries in the cache
- `lakekeeper_cache_hits_total{cache_type="role"}`: Total number of cache hits
- `lakekeeper_cache_misses_total{cache_type="role"}`: Total number of cache misses

**User Assignments Cache**

Caches the set of roles assigned to each user (`UserId → role assignments`). Only authorizers that resolve role assignments from Lakekeeper's own role store read this cache, such as [Cedar](./authorization-cedar.md)<span class="lkp"></span>, which checks it on every authorization request. It is also the in-memory layer of the cached role providers (LDAP, Entra ID, Okta)<span class="lkp"></span>. The OpenFGA backend keeps role membership in its own tuples, so under OpenFGA this cache is never populated and these settings have no effect. The TTL must not exceed `LAKEKEEPER__CACHE__ROLE__TIME_TO_LIVE_SECS` to bound the window in which a deleted role can still appear in assignment results; a larger value stops Lakekeeper at startup.

| Configuration Key                                                    | Type    | Default | Description |
|----------------------------------------------------------------------|---------|---------|-----|
| `LAKEKEEPER__CACHE__USER_ASSIGNMENTS__ENABLED`           | boolean | `true`  | Enable/disable user-assignments caching. Default: `true` |
| `LAKEKEEPER__CACHE__USER_ASSIGNMENTS__CAPACITY`          | integer | `50000` | Maximum number of users whose assignments are held in memory. Default: `50000` |
| `LAKEKEEPER__CACHE__USER_ASSIGNMENTS__TIME_TO_LIVE_SECS` | integer | `120`   | Time-to-live for cache entries in seconds. Must not exceed `LAKEKEEPER__CACHE__ROLE__TIME_TO_LIVE_SECS`; a larger value stops Lakekeeper at startup. Default: `120` (2 minutes) |

These changes update the affected users' entries on all instances within one poll interval (default 1 second), see [Cache Invalidation Across Instances](#cache-invalidation):

- adding a user to a role or removing them
- adding or removing a member role
- deleting a role or rebinding its source system
- deleting a user or a project
- a role provider sync that changed a user's roles

To read from the database every time, set `LAKEKEEPER__CACHE__USER_ASSIGNMENTS__ENABLED=false`. A TTL of `0` leaves the cache enabled with every entry already expired.

To remove a user's access on every instance without depending on cache invalidation, add a Cedar `forbid` policy for them, which applies on every instance within `LAKEKEEPER__CEDAR__REFRESH_INTERVAL_SECS` (default 5 seconds), or restart the instances, which empties all caches. Cedar grants are not cached, so revoking a grant takes effect on every instance after read-replica lag.

_Metrics_: The User Assignments cache exposes Prometheus metrics for monitoring:

- `lakekeeper_cache_size{cache_type="user_assignments"}`: Current number of entries in the cache
- `lakekeeper_cache_hits_total{cache_type="user_assignments"}`: Total number of cache hits
- `lakekeeper_cache_misses_total{cache_type="user_assignments"}`: Total number of cache misses
- `lakekeeper_cache_fenced_total{cache_type="user_assignments"}`: Total number of loaded or synced entries left uncached because a change or a role provider sync overlapped them, of the same user or of another user that shares its invalidation counter. The next request for that user reads the database.

**Role Members Cache (deprecated)**

Lakekeeper reads role member lists from the database on every request. The options below are deprecated and have no effect. Setting any of them logs a warning at startup.

| Configuration Key                                                | Type    | Default | Description |
|------------------------------------------------------------------|---------|---------|-----|
| `LAKEKEEPER__CACHE__ROLE_MEMBERS__ENABLED`           | boolean | —       | Deprecated, no effect. |
| `LAKEKEEPER__CACHE__ROLE_MEMBERS__CAPACITY`          | integer | —       | Deprecated, no effect. |
| `LAKEKEEPER__CACHE__ROLE_MEMBERS__TIME_TO_LIVE_SECS` | integer | —       | Deprecated, no effect. |

**Role Ancestors Cache**

Caches which roles a role is nested inside, transitively (`RoleId → the roles it is a member of`). Read when a request is authorized for a role rather than a user — a caller who set the `x-assume-role` header, or a role named as the recipient of a grant — so a policy written for a parent role also covers the roles nested in it. Most entries are empty, since most roles are nested in nothing. An entry holds every role above the one it is keyed on, which a role with several parents per level can make much larger than `LAKEKEEPER__ROLE__MAX_NESTING_DEPTH` (see [Roles](#roles)) — that setting bounds how deep nesting goes, not how many roles a level holds.

Only authorizers that resolve role nesting from Lakekeeper's own role store use this cache, such as [Cedar](./authorization-cedar.md)<span class="lkp"></span>. The OpenFGA backend keeps role membership in its own tuples and resolves nesting there, so under OpenFGA this cache is never populated and these settings have no effect.

| Configuration Key                                                  | Type    | Default | Description |
|--------------------------------------------------------------------|---------|---------|-----|
| `LAKEKEEPER__CACHE__ROLE_ANCESTORS__ENABLED`           | boolean | `true`  | Enable/disable role-ancestors caching. Default: `true` |
| `LAKEKEEPER__CACHE__ROLE_ANCESTORS__CAPACITY`          | integer | `10000` | Maximum number of roles whose ancestor sets are held in memory. Default: `10000` |
| `LAKEKEEPER__CACHE__ROLE_ANCESTORS__TIME_TO_LIVE_SECS` | integer | `120`   | Time-to-live for cache entries in seconds. A value above `LAKEKEEPER__CACHE__ROLE__TIME_TO_LIVE_SECS` is lowered to it, with a warning at startup. Default: `120` (2 minutes) |

Adding or removing a member role, deleting a role, or rebinding a role's source system empties this cache on all instances within one poll interval (default 1 second), see [Cache Invalidation Across Instances](#cache-invalidation). It empties every entry, not only the role named, since one membership change changes the ancestors of every role nested below it. To read from the database every time, set `LAKEKEEPER__CACHE__ROLE_ANCESTORS__ENABLED=false`.

_Metrics_: The Role Ancestors cache exposes Prometheus metrics for monitoring:

- `lakekeeper_cache_size{cache_type="role_ancestors"}`: Current number of entries in the cache
- `lakekeeper_cache_hits_total{cache_type="role_ancestors"}`: Total number of cache hits
- `lakekeeper_cache_misses_total{cache_type="role_ancestors"}`: Total number of cache misses

**User Cache**

Caches each user's email (`UserId → email`). Read only when audit records carry emails (`LAKEKEEPER__AUDIT__TRACING__INCLUDE_USER_EMAIL`, see [Logging](./logging.md)), for a user whose token does not provide one. Unlike the other caches, it also keeps a user without a row and a user without an email, so a service account named on every request costs one database read per TTL.

| Configuration Key                                        | Type    | Default | Description |
|----------------------------------------------------------|---------|---------|-----|
| `LAKEKEEPER__CACHE__USER__ENABLED`           | boolean | `true`  | Enable/disable user caching. With the cache disabled, every lookup reads the database. Default: `true` |
| `LAKEKEEPER__CACHE__USER__CAPACITY`          | integer | `10000` | Maximum number of users held in memory. Default: `10000` |
| `LAKEKEEPER__CACHE__USER__TIME_TO_LIVE_SECS` | integer | `600`   | Time-to-live for cache entries in seconds. Default: `600` (10 minutes) |

Creating, updating or deleting a user updates its entry on the instance that handled the change, including users written by first login and by role provider syncs. Other instances keep their entries until they expire, so an email set, changed or removed elsewhere reaches their audit records within the TTL.

_Metrics_: The User cache exposes Prometheus metrics for monitoring:

- `lakekeeper_cache_size{cache_type="user"}`: Current number of entries in the cache
- `lakekeeper_cache_hits_total{cache_type="user"}`: Total number of cache hits
- `lakekeeper_cache_misses_total{cache_type="user"}`: Total number of cache misses
- `lakekeeper_cache_fenced_total{cache_type="user"}`: Total number of loaded entries left uncached because a user write overlapped the load

**Authentication Cache**
{: #authentication-cache }

This cache remembers the tokens that Lakekeeper accepted. A request that brings the same token again within `LAKEKEEPER__CACHE__AUTHENTICATION__TIME_TO_LIVE_SECS` is not verified again. For a Kubernetes service account token, this saves a `TokenReview` request to the Kubernetes API server. For a token of an OpenID provider, it saves the signature check.

An entry ends when the time-to-live has passed or when the token expires, whichever comes first. Only accepted tokens are kept. The cache holds a hash of each token, never the token itself, and the result of its check: all claims of an OpenID token, or the user name, UID, groups and extra fields that the Kubernetes `TokenReview` returned. Each instance removes expired entries every 10 seconds.

Each instance has its own cache. While a client keeps using a token, each instance verifies it about once per time-to-live. A longer time-to-live saves more verifications. A shorter time-to-live ends access sooner after you delete a Kubernetes service account, a pod, or the Secret of a legacy service account token: a token that an instance accepted before keeps working on that instance until its entry ends. To verify every request, disable the cache.

| Configuration Key                                        | Type    | Default | Description |
|----------------------------------------------------------|---------|---------|-----|
| `LAKEKEEPER__CACHE__AUTHENTICATION__ENABLED`           | boolean | `true`  | Enable/disable the authentication cache. With the cache disabled, every request verifies its token. Default: `true` |
| `LAKEKEEPER__CACHE__AUTHENTICATION__TIME_TO_LIVE_SECS` | integer | `30`    | How long an accepted token is reused, in seconds. A value above `300` is lowered to `300`, with a warning at startup. A value of `0` turns the cache off. Default: `30` |
| `LAKEKEEPER__CACHE__AUTHENTICATION__MEMORY_LIMIT_BYTES` | integer | `67108864` | The memory the cache may use for its entries, in bytes. A value of `0` turns the cache off. The cache can use about 20% more than this value. It needs room for the tokens that clients send within one time-to-live. An entry takes about 2 KB for a Kubernetes token, about 6 KB for a typical OpenID token, and up to 30 KB for an Entra ID token with 200 groups, so 64 MiB holds about 11,000 typical OpenID tokens. Default: `67108864` (64 MiB) |

_Metrics_: The Authentication cache exposes Prometheus metrics for monitoring. Lakekeeper updates them every 10 seconds. While the cache is off, Lakekeeper reports none of them.

- `lakekeeper_cache_size{cache_type="authentication"}`: Current number of entries in the cache
- `lakekeeper_cache_hits_total{cache_type="authentication"}`: Total number of requests whose token was found in the cache
- `lakekeeper_cache_misses_total{cache_type="authentication"}`: Total number of requests whose token was not found in the cache
- `lakekeeper_cache_evictions_total{cache_type="authentication"}`: Total number of entries of tokens in repeated use that were removed to make room before they expired. If it keeps rising, raise `LAKEKEEPER__CACHE__AUTHENTICATION__MEMORY_LIMIT_BYTES`.

### Endpoint Statistics

Lakekeeper collects statistics about the usage of its endpoints. Every Lakekeeper instance accumulates endpoint calls for a certain duration in memory before writing them into the database. The following configuration options are available:

| Variable                                               | Example | Description |
|--------------------------------------------------------|---------|-----------|
| `LAKEKEEPER__ENDPOINT_STAT_FLUSH_INTERVAL` | 30s     | Interval in seconds to write endpoint statistics into the database. Default: 30s, valid units are (s\|ms) |

### SSL Dependencies

Lakekeeper validates outbound TLS connections against two root stores combined:

- **Mozilla root CAs** bundled into the binary via `webpki-roots` / `webpki-root-certs`. Public endpoints (AWS, Azure, OIDC providers) work out of the box, including on minimal images with no system CA bundle (scratch, `distroless`, `ubi-micro`).
- **System / custom CAs** loaded via `rustls-native-certs`, which respects `SSL_CERT_FILE` and `SSL_CERT_DIR`. Point these at a PEM bundle or directory to trust self-signed certificates (e.g. for MinIO, internal IdPs). When unset, the standard host paths are consulted (`/etc/ssl/certs/...`, `/etc/pki/tls/certs/...`, etc.).

The certificate presented by an endpoint cannot itself be a CA — it must be an end-entity certificate, otherwise TLS handshakes fail with `CaUsedAsEndEntity`.

These code paths do _not_ use the bundled webpki roots and therefore require a system CA bundle at `/etc/ssl/certs/ca-certificates.crt` (or one of the other standard locations):

- **Google Cloud Storage** (via Google's Rust SDK).
- **Vault** integration (via `vaultrs` → `rustls-platform-verifier`). You can also pass a PEM bundle explicitly through the Vault client configuration.
- **Kafka** integration (via `librdkafka` / OpenSSL).

The official `distroless` and `ubi` images ship a CA bundle, so these work without extra configuration. If you roll your own minimal image and use Google Cloud Storage, Vault or Kafka, install `ca-certificates` or copy a bundle to `/etc/ssl/certs/ca-certificates.crt`.

### Request Limits

Lakekeeper allows you to configure limits on incoming requests to protect against resource exhaustion and denial-of-service attacks.

| Variable                                         | Example   | Description   |
|--------------------------------------------------|-----------|---------------|
| `LAKEKEEPER__MAX_REQUEST_BODY_SIZE` | `33554432` | Maximum request body size in bytes. Default: `33554432` (32 MB) |
| `LAKEKEEPER__MAX_REQUEST_TIME`      | `30s`     | Maximum time allowed for a request to complete. Accepts format `{number}{ms\|s}`. Default: `30s` |

### Roles

Limits applied to the role model.

`LAKEKEEPER__ROLE__MAX_NESTING_DEPTH` bounds how deeply roles may be nested in one another (role→role membership). The depth is the number of role→role edges in a chain; direct user assignments do not count. Adding a membership edge that would make any chain longer than this limit is rejected with `RoleMembershipDepthExceeded` (HTTP 409).

This bound is enforced on the catalog (Postgres) write path. When using the OpenFGA authorization backend, nesting depth is governed by OpenFGA's own resolution limits rather than this setting — the same asymmetry as role-membership cycle prevention.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__ROLE__MAX_NESTING_DEPTH` | `10` | `10` | Maximum number of role→role edges in any nesting chain. |

### Referenced-By Chains

Bounds the view chain a client may declare on a load request.

`LAKEKEEPER__REFERENCED_BY__MAX_NESTING_DEPTH` caps how many views a client may list in the `referenced-by` parameter of `loadTable` / `loadView` / `loadCredentials`, including the generic-table credentials endpoint. Every entry widens the authorization work for that single request — each view is resolved, authorized and ordered alongside the target — so the chain a client supplies is bounded. A deeper chain is rejected with `ReferencedByDepthExceeded` (HTTP 400): the request is malformed, not unauthorized. The error message carries both the supplied depth and the configured maximum. Each entry is also held to the same identifier rules as the target of the request, so the bound covers the size of a chain and not only its depth.

The bound is applied to the raw list the client sent, before Lakekeeper decides whether the chain is honoured at all. It therefore applies regardless of whether a [trusted engine](./view-security.md) matched: an untrusted caller whose `referenced-by` would have been ignored still gets a `400` for an over-deep chain.

| Variable                                                    | Example | Description |
|-------------------------------------------------------------|---------|-------------|
| `LAKEKEEPER__REFERENCED_BY__MAX_NESTING_DEPTH` | `10`    | Maximum number of views accepted in a `referenced-by` chain. Default: `10` |

### Maintenance Mode

`LAKEKEEPER__MAINTENANCE_MODE` sets the mode when Lakekeeper starts. An instance admin can also switch a running Lakekeeper process into or out of read-only with `POST /management/v1/server/maintenance-mode` and a body of `{"mode": "read-only"}` or `{"mode": "off"}`. Switching back to `off` works only when `LAKEKEEPER__MAINTENANCE_MODE` is not `read-only` at startup. The call changes only the process that serves it, so call each pod on its own address, not through the Service. When the host name of the process is known, the response includes it in `hostname`; on Kubernetes this is usually the pod name. A restarted process starts in the mode the variable sets again. Pods that serve no API (`LAKEKEEPER__SERVE_HTTP_API=false`) cannot be switched this way: scale them down or restart them with `LAKEKEEPER__MAINTENANCE_MODE=read-only`.

While `read-only`:

- Mutating requests (anything other than `GET`/`HEAD`/`OPTIONS`) on `/catalog/v1` and `/management/v1` return `503` with `Retry-After: 60` and `error.type = "MaintenanceModeError"`. Two exceptions: `POST /management/v1/server/maintenance-mode`, so read-only can be switched off again, and the `POST` requests below that only read. `/health` is unaffected.
- Requests that only read keep working, even when they are sent as `POST`: searches, task listings, permission checks, endpoint statistics, table metrics reports and S3 request signing.
- No new background tasks start. Tasks already running finish. With `LAKEKEEPER__MAINTENANCE_MODE=read-only`, built-in task queue workers are not started at all.
- `GET /v1/config` skips user auto-registration.
- `GET /health` exposes the current mode as `maintenance_mode` for operator fan-out checks.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__MAINTENANCE_MODE` | `read-only` | `off` | `off` or `read-only`. Applies from startup. |

### Idempotency

Lakekeeper supports the [Iceberg REST Catalog Idempotency](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml) specification. When enabled, clients can send an `Idempotency-Key` header on mutation requests to guarantee at-most-once execution. The server advertises support via the `idempotency-key-lifetime` field in the `GET /v1/config` response.

Generate a fresh key per logical operation and never reuse one. Reusing a key on a different endpoint returns `400 IdempotencyKeyReused`. Reusing it on the _same_ endpoint against a different table or namespace is not detected — the server replays the earlier outcome and the second operation does not run.

Any UUID version is accepted, though the specification asks for UUIDv7.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__IDEMPOTENCY__ENABLED` | `true` | `true` | Enable idempotency key support. When enabled, `idempotency-key-lifetime` is advertised in `getConfig`. |
| `LAKEKEEPER__IDEMPOTENCY__LIFETIME` | `PT30M` | `PT30M` (30 minutes) | How long idempotency records are kept, in ISO-8601 duration format. This value is advertised to clients. |
| `LAKEKEEPER__IDEMPOTENCY__GRACE_PERIOD` | `PT5M` | `PT5M` (5 minutes) | Grace period added on top of lifetime for clock skew and transit delays, in ISO-8601 duration format. |
| `LAKEKEEPER__IDEMPOTENCY__CLEANUP_TIMEOUT` | `PT30S` | `PT30S` (30 seconds) | Maximum time a background cleanup task may run before being considered dead. If exceeded, the next attempt takes over. |

### Audit Logging

Lakekeeper can generate detailed audit logs for all authorization events. Audit logs are written to the standard logging output and can be filtered by the `event_source = "audit"` field. For more information, see the [Logging Guide](./logging.md).

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__AUDIT__TRACING__ENABLED` | `false` | `true` | Enable audit logging for authorization events. When enabled, all authorization checks (both successful and failed) are logged at the `INFO` level with `event_source = "audit"`. Audit logs include the actor, action, resource, and outcome. |
| `LAKEKEEPER__AUDIT__TRACING__INCLUDE_USER_EMAIL` | `true` | `false` | Put the email of the users an audit record names on it: the actor, the subjects of its checks, the recipients of its grants. Best-effort, from the token or the [user cache](#caching); absent when not known. See [User Emails on Audit Records](./logging.md#audit-user-emails), including the note on personal data. |
| `LAKEKEEPER__AUDIT__TRACING__INCLUDE_ROLE_SOURCE_ID` | `false` | `true` | Put a role's `source_id` next to its id and `provider_id` on audit records, read through the [role cache](#caching). Some providers let a source id be a free-form name, so it might hold personal data. See [Role Sources on Audit Records](./logging.md#audit-role-sources). |

### Trusted Engines

Trusted engines enable Lakekeeper to make context-aware authorization decisions for views with delegated execution (DEFINER security model). A trusted engine:

1. **Can write its owner property** — only requests from a matched engine can set, change or remove the view property that controls delegated execution (e.g. `trino.run-as-owner`), or change the current version of a view that has this property.
2. **Has `referenced-by` chains evaluated** — when a trusted engine sends the `referenced-by` query parameter on `loadTable` / `loadView`, Lakekeeper resolves the full view chain and checks permissions for the correct user at each step.
3. **Can skip authorization** — if you set `SKIP_AUTHORIZATION` for the engine, Lakekeeper allows its catalog requests without asking the authorizer. See [Skipping Authorization for a Trusted Engine](#skipping-authorization-for-a-trusted-engine).

The protection applies only if [authentication](./authentication.md) is enabled; Lakekeeper logs a warning at startup if trusted engines are configured without authentication. Lakekeeper reserves `trino.run-as-owner` for a trusted engine even if no trusted engine is configured. If no trusted engine is configured, no request can write it, and Trino can create views only with `SECURITY INVOKER`: a `CREATE VIEW` with `SECURITY DEFINER`, which is Trino's default, fails with `403 ProtectedPropertyModification`. Views that already have the property cannot get a new view version. Configure Trino as a trusted engine for any Trino that creates or changes `SECURITY DEFINER` views. See [Property Protection](./view-security.md#property-protection) for all rules.

For a detailed explanation of DEFINER vs INVOKER views, see the [View Security](./view-security.md) guide.

Trusted engines are configured as a map under `LAKEKEEPER__TRUSTED_ENGINES`. Each entry has a logical name (the map key), a type, the owner property name, and one or more identities that define which tokens are trusted.

#### Configuration

| Variable | Example | Default | Description |
|---|---|---|---|
| <code>LAKEKEEPER__TRUSTED_ENGINES__<wbr>&lt;NAME&gt;__TYPE</code> | `trino` | — | Engine type. Currently only `trino` is supported. |
| <code>LAKEKEEPER__TRUSTED_ENGINES__<wbr>&lt;NAME&gt;__OWNER_PROPERTY</code> | `trino.run-as-owner` | — | The view property in which the engine stores the owner of a DEFINER view. For `trino`, set `trino.run-as-owner`: Trino always stores the owner there, and only an engine with exactly this owner property can write it. Lakekeeper logs a warning at startup for a `trino` engine with another value. |
| <code>LAKEKEEPER__TRUSTED_ENGINES__<wbr>&lt;NAME&gt;__SKIP_AUTHORIZATION</code> | `true` | `false` | If `true`, Lakekeeper allows the catalog requests of this engine without asking the authorizer. See [Skipping Authorization for a Trusted Engine](#skipping-authorization-for-a-trusted-engine). |

Each engine requires one or more **identities** — keyed by Identity Provider ID (e.g. `oidc`, `kubernetes` as configured in [Authentication](./authentication.md)) — that define which tokens are trusted. A token matches an identity if the Identity Provider ID matches and the token meets **every** condition the identity configures: one of its audiences is listed in `AUDIENCES`, its subject is listed in `SUBJECTS`, and it satisfies every rule in `CLAIMS`. Configure at least one condition. Startup refuses an identity without conditions, an unknown field and a malformed rule. Multiple engines can match a single token. List values use bracket syntax: `[value1, value2]` — even for a single value: `[value]`.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__TRUSTED_ENGINES__<NAME>__`<br>`IDENTITIES__<IDP_ID>__SUBJECTS` | `[<engine-service-account-subject>]` | — | List of JWT subjects. A token meets this condition if its subject appears in this list. Use the subject of the service account with which the engine authenticates. |
| `LAKEKEEPER__TRUSTED_ENGINES__<NAME>__`<br>`IDENTITIES__<IDP_ID>__CLAIMS__<RULE>__…` | `…__CLAIMS__ROLE__CLAIM=roles` <br> `…__CLAIMS__ROLE__ANY_OF='[lakekeeper-engine]'` | — | Rules the token must satisfy, keyed by rule name, in the grammar of [Required Claims](#required-claims). Every rule must hold. Choose claims that only the engine's own credential carries and that users cannot change. For Kubernetes tokens, the claims are the `extra` fields of the TokenReview. |
| `LAKEKEEPER__TRUSTED_ENGINES__<NAME>__`<br>`IDENTITIES__<IDP_ID>__AUDIENCES` | `[lakekeeper-engine]` | — | List of JWT audiences. A token meets this condition if any of its audiences appears in this list. If the identity configures no other condition, every token from this Identity Provider that carries a listed audience is treated as the engine. List an audience only if no user can obtain a token with it. For Kubernetes tokens, Lakekeeper sees only the audiences of the token that are also listed in `LAKEKEEPER__KUBERNETES_AUTHENTICATION_AUDIENCE`, so list each audience there as well. See [Setting Up Trusted Engines](./view-security.md#setting-up-trusted-engines). |

**Example:** Trust an engine that authenticates with its service account at the `oidc` provider:

```bash
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__TYPE=trino
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__OWNER_PROPERTY=trino.run-as-owner
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__IDENTITIES__OIDC__SUBJECTS=["<engine-service-account-subject>"]
```

**Example with multiple IdPs:** Trust an engine from both an OIDC service account and a Kubernetes service account (the Kubernetes subject is shown for `LAKEKEEPER__KUBERNETES_AUTHENTICATION_SUBJECT_SOURCE=username`):

```bash
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__TYPE=trino
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__OWNER_PROPERTY=trino.run-as-owner
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__IDENTITIES__OIDC__SUBJECTS=["<engine-service-account-subject>"]
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__IDENTITIES__KUBERNETES__SUBJECTS=["system:serviceaccount:<namespace>:<service-account>"]
```

**Example with a claim rule:** Trust every token from the `oidc` provider that carries a role your identity provider assigns only to engine service accounts:

```bash
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__TYPE=trino
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__OWNER_PROPERTY=trino.run-as-owner
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__IDENTITIES__OIDC__CLAIMS__ROLE__CLAIM=roles
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__IDENTITIES__OIDC__CLAIMS__ROLE__ANY_OF='[lakekeeper-engine]'
```

#### Skipping Authorization for a Trusted Engine

Use `SKIP_AUTHORIZATION` for an engine that enforces access to namespaces, tables and views with its own access control. Lakekeeper then does not decide the same access a second time. You manage the permissions of the users of that engine only in the engine. Clients that are not matched as this engine are authorized as before.

If a request matches an engine with `SKIP_AUTHORIZATION=true`, Lakekeeper allows the request without asking the authorizer. Authentication and the conditions of the engine's identities still apply.

- The setting covers the catalog API: the Iceberg REST API, the generic table API and S3 remote signing. Requests to the management API are authorized as before.
- The setting covers reading and writing data. A matching request receives storage credentials and signed storage requests for every table in every project.
- Lakekeeper does not evaluate `referenced-by` chains for such an engine. The engine enforces the security model of its views. The rules for the owner property are unchanged.
- If the engine adds the owner property to an existing view and the property names a user other than the caller, the authorizer still decides whether that user may switch the security mode of the view. That user needs the `change_security_mode` permission on the view in Lakekeeper. See [Property Protection](./view-security.md#property-protection).
- Lakekeeper still tells the authorizer about each namespace, table and view the engine creates or drops, and about each table or view the engine moves to another namespace, so that the permissions of other clients keep working. The authorizer must therefore stay reachable for the engine. For example, a request of the engine that creates an object fails if the authorizer cannot be reached.
- If a request of the engine names a role in the `x-assume-role` header, the authorizer still decides whether the caller may assume that role.
- The [audit log](./logging.md#audit-logs) records such a request with `privilege_source` set to `trusted_engine`.

Lakekeeper identifies the engine only by its token. Every token that meets the conditions of the engine's identities skips authorization. Configure the identities so that only the engine can send such a token to Lakekeeper:

- Match a credential that only the engine holds, for example the subject of the service account with which the engine authenticates.
- If users can obtain a token that meets the conditions, for example because the engine forwards the token of its user, block such tokens from every other client in your network layer.

Lakekeeper logs a warning at startup for each engine with this setting. The warning lists the audiences and subjects of each identity of the engine, and the names of its claim rules. It does not list the values of the claim rules. An engine without identities matches no token, so the setting has no effect for it. Lakekeeper logs a warning for such an engine as well.

An engine entry must not use this setting if a client other than the engine can send Lakekeeper a token that meets its conditions. If other clients also send tokens that meet the conditions of an entry, add a second engine entry with a narrower identity and enable the setting only for the second entry. A request can match both entries.

**Example:** Skip authorization for an engine that authenticates with its service account:

```bash
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__TYPE=trino
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__OWNER_PROPERTY=trino.run-as-owner
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__IDENTITIES__OIDC__SUBJECTS=["<engine-service-account-subject>"]
LAKEKEEPER__TRUSTED_ENGINES__MY_ENGINE__SKIP_AUTHORIZATION=true
```

### Role Provider { .lkp }

Authorizers such as `Cedar` support pluggable role providers that resolve a user's group memberships from an external directory (e.g. LDAP / Active Directory). Multiple providers can be configured in parallel, each with a unique identifier. `OpenFGA` does not use role providers — roles are stored directly in OpenFGA.

Roles in a provider's namespace are the provider's to manage — see [Provider-managed roles](./authorization.md#provider-managed-roles) for what the management API rejects and how membership becomes visible.

Role providers that resolve groups over HTTPS — the Microsoft Graph (Entra ID) provider — honor the standard `HTTPS_PROXY`, `HTTP_PROXY`, and `NO_PROXY` environment variables for outbound requests. There is no per-provider proxy setting.

#### Chain settings

| Variable                                                             | Default | Description |
|----------------------------------------------------------------------|---------|-----|
| `LAKEKEEPER__ROLE_PROVIDER_CHAIN__LOG_UNHANDLED_USERS`  | `true`  | When `true`, an audit event is emitted whenever a user is not matched by any configured role provider. Useful for detecting misconfigured domain filters. Set to `false` to suppress these events for deployments where some users are intentionally not covered by any provider. |
| `LAKEKEEPER__ROLE_PROVIDER_CHAIN__LOG_ROLE_ASSIGNMENTS` | `false` | When `true`, an audit event listing every resolved role name is emitted after each successful role resolution. Very noisy — intended for debugging role-provider configuration only. See [Logging — Operational Audit Events](./logging.md) for the event schema. |
| `LAKEKEEPER__ROLE_PROVIDER_CHAIN__PERSIST_TOKEN_ROLES`  | `false` | When `true`, roles extracted from OIDC tokens are persisted to the catalog database so they can be reused when the user is not the live caller — see [Token role provider](#token-role-provider) below. |

#### Token role provider

When `LAKEKEEPER__OPENID_ROLES_CLAIM` is set, Lakekeeper extracts roles directly from the authenticated user's JWT. A built-in token role provider is added to the chain **automatically** — no additional configuration is required.

The token role provider only applies to OIDC-authenticated users (those whose identity was established via the configured OpenID Connect provider). It is a no-op for users authenticated through other mechanisms (e.g. Kubernetes service accounts).

The provider uses the reserved identifier `oidc`. If you declare a role provider with this identifier in your configuration, the automatic provider is suppressed and your custom provider takes its place.

By default, token roles live only for the duration of the request — they are read from the JWT and never stored. This means they are unavailable for authorization decisions about a user who is **not** the current caller, most notably [DEFINER views](./view-security.md), where access is evaluated as the view's owner rather than the querying user.

Set `LAKEKEEPER__ROLE_PROVIDER_CHAIN__PERSIST_TOKEN_ROLES=true` to store each user's token roles in the catalog database. Lakekeeper then uses the stored roles when it decides about a user who is not the caller, such as a DEFINER view's owner or a grant's grantee.

Stored token roles are a snapshot of the user's last token in a project, and they go stale while the user is not signed in. To decide about users who are not signed in, such as DEFINER view owners and grantees, use a role provider ([LDAP](#ldap-role-provider), [Entra ID](#microsoft-graph-entra-id-role-provider) or [Okta](#okta-role-provider)), which asks the directory. When a decision about another user is made at a server action, or in a project where they have made no request, their newest stored roles from any project apply.

On each request, Lakekeeper compares the caller's token roles with the stored set and writes them when they differ. Each Lakekeeper instance writes an unchanged set again at most every 120 seconds. A token without roles clears the caller's stored roles in the request's project; most identity providers leave the roles claim out when a user has none. Entra ID also leaves out the `groups` claim for users in more than 200 groups, so those users have no token roles; resolve their groups with the Entra ID role provider.

#### Caching for LDAP, Entra ID and Okta

The LDAP, Entra ID and Okta providers share one two-layer cache, so a request rarely waits for the directory:

1. **In-memory layer** — role assignments are held in a per-node moka cache (see [User Assignments Cache](#caching) above). Reads that hit this layer incur no I/O at all.
2. **Database layer** — on an in-memory miss, role assignments are read from (and re-populate) the database. The database record includes a `synced_at` timestamp that is compared against the provider's `SYNC_INTERVAL_SECS` to decide whether the data is still fresh.

Groups do not depend on the project, so a fresh record in any project answers every project. If the request's project lacks one of the groups in that record, for example after the role was deleted there, Lakekeeper asks the directory and stores the answer in that project. When no project holds a record younger than `SYNC_INTERVAL_SECS`, Lakekeeper asks the directory and writes the answer to the request's project and the in-memory cache. Only a user's own requests store anything: when Lakekeeper looks up someone else's groups, such as a grantee in a grant check, the subject of a permission check or the owner of a DEFINER view, it uses a fresh stored record or asks the directory, keeps the answer in memory for `SYNC_INTERVAL_SECS`, and writes nothing. A server action, such as creating a project or listing users, uses a fresh record from any project or asks the directory, and stores nothing. A user that the directory does not know, such as a deleted user, gets none of its groups. Lakekeeper caches this answer like any other answer. If the directory is unreachable or answers with an error, Lakekeeper serves the newest stored record from any project and emits an audit warning. A user with no stored record for the provider in any project, such as a user the directory has not been asked about yet, gets errors until the directory is reachable again.

#### LDAP role provider

Each LDAP provider is configured under a unique `<ID>` of your choosing. All variables below use the prefix `LAKEKEEPER__ROLE_PROVIDER__<ID>__`.

**Required fields:**

| Variable | Example | Default | Description |
|---|---|---|---|
| `…__TYPE` | `ldap` | — | Provider type. Must be `ldap`. |
| `…__URL` | `ldaps://ldap.example.com:636` | — | LDAP server URL. Use `ldap://` for plain-text or STARTTLS, `ldaps://` for TLS. |
| `…__DOMAINS` | `["example.com","*.corp.example.com"]` | — | JSON array of domain patterns. Only users whose login name ends with one of these domains are resolved via this provider. Supports `*` (any number of characters) and `?` (exactly one character). |
| `…__USER_BASE_DN` | `ou=people,dc=example,dc=com` | — | Base DN for the LDAP user search. |

**Authentication:**

| Variable                        | Default     | Description                  |
|---------------------------------|-------------|------------------------------|
| `…__BIND_DN`       | (anonymous) | Distinguished name of the service account used to bind. Omit for anonymous bind. |
| `…__BIND_PASSWORD` |             | Password for the service account. Required when `…__BIND_DN` is set; can also be supplied via `…__BIND_PASSWORD_FILE`. |

**User search:**

| Variable                             | Default         | Description         |
|--------------------------------------|-----------------|---------------------|
| `…__USER_SEARCH_FILTER` | `(uid=${USER})` | LDAP filter used to locate a user entry. The literal `${USER}` is replaced with the subject portion of the user's login name (the part before `@`). |
| `…__USER_SEARCH_SCOPE`  | `sub`           | Search scope: `sub` (entire subtree), `one` (one level below base), or `base`. |

**Group / role mapping:**

The LDAP role provider supports three resolution modes, selected via `__GROUP_RESOLUTION_MODE`:

| Mode | When to use |
|------|-------------|
| `attribute` _(default)_ | Read group DNs directly from a `memberOf`-style attribute on the user entry. Correct for Active Directory / ADFS, OpenLDAP with the `memberof` overlay, and most setups where every user-of-interest has a populated `memberOf`. |
| `search` | Run a paged subtree LDAP search to find groups whose member attribute references the user. Useful for directories without `memberOf`, for filtering to a specific group name prefix (e.g. `ACME-*`) at the directory level instead of post-filtering, and for AD transitive resolution via `LDAP_MATCHING_RULE_IN_CHAIN`. |
| `branching` _(since 0.12.2)_ | Per-user-DN branching: a regex tested against the user's DN selects between a Search-style filter (with named captures available as `${name}` placeholders) and an explicit `else` branch. |

The selector and shared fields:

| Variable                              | Default     | Description                                                                                            |
|---------------------------------------|-------------|--------------------------------------------------------------------------------------------------------|
| `…__GROUP_RESOLUTION_MODE` | `attribute` | One of `attribute`, `search`, or `branching`. The remaining fields depend on the mode you choose.    |
| `…__GROUP_BASE_DN`         |             | Base DN for the group search. Required by `search` and `branching`; ignored by `attribute`.            |
| `…__GROUP_CASE`            | `keep`      | Case transformation applied to the resolved group name before it is stored as a role. One of `keep`, `upper`, or `lower`. |

**Attribute mode (`group_resolution_mode = "attribute"`):**

| Variable                                   | Default    | Description        |
|--------------------------------------------|------------|--------------------|
| `…__USER_MEMBER_OF_ATTRIBUTE` | `memberOf` | Multi-valued attribute on the user entry that lists the groups the user belongs to. |
| `…__GROUP_NAME_SOURCE`        | `dn_cn`    | How to derive the role name from a group entry. `dn_cn` extracts the `CN=` component from the group's distinguished name (recommended for AD/ADFS). |

**Search mode (`group_resolution_mode = "search"`)** — _available since 0.12.2 with `${USER}` / `${DOMAIN}` placeholder support and the composed default filter_:

| Variable                                | Default                       | Description                                                                                            |
|-----------------------------------------|-------------------------------|--------------------------------------------------------------------------------------------------------|
| `…__GROUP_SEARCH_FILTER`     | `({GROUP_MEMBER_ATTRIBUTE}=${USER_DN})` | LDAP filter for the group search. May reference `${USER_DN}`, `${USER}`, and `${DOMAIN}` placeholders. When omitted, composed from `…__GROUP_MEMBER_ATTRIBUTE` — works on AD (`objectClass=group`), OpenLDAP (`groupOfNames` with `member`, or `groupOfUniqueNames` with `uniqueMember`), and 389-DS. For AD transitive resolution, set to `(member:1.2.840.113556.1.4.1941:=${USER_DN})`. |
| `…__GROUP_MEMBER_ATTRIBUTE`  | `member`                      | Attribute on the group entry that references members; drives the default filter when `…__GROUP_SEARCH_FILTER` is unset. Use `uniqueMember` for `groupOfUniqueNames` directories. |
| `…__GROUP_NAME_ATTRIBUTE`    | `cn`                          | Attribute on each returned group entry used as the role name. Use `sAMAccountName` for AD if you want the short name instead of the CN. |

**Branching mode (`group_resolution_mode = "branching"`)** — _available since 0.12.2_ — per-user-DN dispatch between a Search-style `then` branch and an explicit `else` branch:

| Variable                                                 | Description |
|----------------------------------------------------------|-------------|
| `…__BRANCH_IF_USER_DN_MATCHES`                | Regex tested against the user's DN (case-insensitive by default; prepend `(?-i)` for strict casing). Named captures `(?<name>…)` become `${name}` placeholders in the `then` filter. Reserved names `USER`, `DOMAIN`, `USER_DN` are rejected. |
| `…__BRANCH_THEN__GROUP_SEARCH_FILTER`         | LDAP filter for the `then` branch. May reference `${USER_DN}`, `${USER}`, `${DOMAIN}`, and any named capture from `…__BRANCH_IF_USER_DN_MATCHES`. Every placeholder must resolve at startup (unknown placeholders are rejected). |
| `…__BRANCH_THEN__GROUP_MEMBER_ATTRIBUTE`      | Same role as in Search mode — drives the default filter when `…__BRANCH_THEN__GROUP_SEARCH_FILTER` is unset. Defaults to `member`. |
| `…__BRANCH_THEN__GROUP_NAME_ATTRIBUTE`        | Attribute used as the role name for groups returned by the `then` branch. Defaults to `cn`. |
| `…__BRANCH_ELSE__MODE`                        | **Required.** One of `attribute` (run Attribute-mode resolution against the user entry) or `none` (return empty roles, emit `outcome = "dn_no_match"` to audit). No implicit default — pick explicitly so audit logs distinguish "no roles" from "no match". |
| `…__BRANCH_ELSE__USER_MEMBER_OF_ATTRIBUTE`    | When `…__BRANCH_ELSE__MODE=attribute`: the `memberOf`-style attribute to read. Defaults to `memberOf`. |
| `…__BRANCH_ELSE__GROUP_NAME_SOURCE`           | When `…__BRANCH_ELSE__MODE=attribute`: how to derive the role name. Defaults to `dn_cn`. |

!!! note "Capture-driven filters and cross-scope memberships"
    A capture-driven filter (e.g. `sAMAccountName=${tenant}*ABC-*`) constrains resolution to the captured value; memberships outside that scope are not returned. For cross-scope memberships, add another role provider in the chain with a broader filter.

!!! note "AD primary group is never returned"
    Active Directory's primary group (typically `Domain Users`, identified by `primaryGroupID` rather than a `member` link) is not returned by any mode — `memberOf` omits it and `LDAP_MATCHING_RULE_IN_CHAIN` does not walk it. To expose it as a Lakekeeper role, add explicit `member` entries in the directory.

!!! note "Regex is case-insensitive; `${USER_DN}` preserves directory casing"
    `…__BRANCH_IF_USER_DN_MATCHES` is compiled case-insensitive by default (prepend `(?-i)` to make it strict). The DN substituted into `${USER_DN}` is escaped per RFC 4515 and inserted with the casing the directory returned. DN-typed attribute predicates (`member=`, `memberOf=`, …) match server-side regardless of case.

!!! note "`group_base_dn` is always required in branching mode"
    Set `…__GROUP_BASE_DN` even if you expect every user to take the `else.mode = attribute` branch — the validator can't know which branch a given user will hit. Use the same value you would use in Search mode.

!!! warning "Role cache persists across restarts; changing modes does not invalidate it"
    Role assignments are cached in the catalog database, not just in process memory. Restarting Lakekeeper with a new `group_resolution_mode` does **not** invalidate the DB cache — users keep their previously-resolved roles for up to `…__SYNC_INTERVAL_SECS`. During a config rollout, either lower `…__SYNC_INTERVAL_SECS` temporarily or flush the role-assignments table for the affected provider.

**Example — Search mode with AD transitive resolution:**

```bash
LAKEKEEPER__ROLE_PROVIDER__CORP_AD__GROUP_RESOLUTION_MODE=search
LAKEKEEPER__ROLE_PROVIDER__CORP_AD__GROUP_BASE_DN=dc=corp,dc=example,dc=com
LAKEKEEPER__ROLE_PROVIDER__CORP_AD__GROUP_SEARCH_FILTER='(&(sAMAccountName=ACME-*)(member:1.2.840.113556.1.4.1941:=${USER_DN}))'
LAKEKEEPER__ROLE_PROVIDER__CORP_AD__GROUP_NAME_ATTRIBUTE=sAMAccountName
```

**Example — Branching mode (tenant users → tenant-scoped search; service accounts → `memberOf`):**

```bash
LAKEKEEPER__ROLE_PROVIDER__CORP_AD__GROUP_RESOLUTION_MODE=branching
LAKEKEEPER__ROLE_PROVIDER__CORP_AD__GROUP_BASE_DN=dc=corp,dc=example,dc=com

# Extract the tenant code from the user's DN (the OU directly below OU=Tenants)
LAKEKEEPER__ROLE_PROVIDER__CORP_AD__BRANCH_IF_USER_DN_MATCHES='OU=(?<tenant>[^,]+),OU=Tenants,'

# THEN branch — tenant users get tenant-scoped, transitively-resolved roles
LAKEKEEPER__ROLE_PROVIDER__CORP_AD__BRANCH_THEN__GROUP_SEARCH_FILTER='(&(sAMAccountName=${tenant}-ACME-*)(member:1.2.840.113556.1.4.1941:=${USER_DN}))'
LAKEKEEPER__ROLE_PROVIDER__CORP_AD__BRANCH_THEN__GROUP_NAME_ATTRIBUTE=sAMAccountName

# ELSE branch — service accounts under OU=Service fall back to memberOf
LAKEKEEPER__ROLE_PROVIDER__CORP_AD__BRANCH_ELSE__MODE=attribute
LAKEKEEPER__ROLE_PROVIDER__CORP_AD__BRANCH_ELSE__USER_MEMBER_OF_ATTRIBUTE=memberOf
```

**Connection and TLS:**

| Variable                               | Default | Description               |
|----------------------------------------|---------|---------------------------|
| `…__STARTTLS`             | `false` | Upgrade a plain TCP connection with STARTTLS before binding. Only applies to `ldap://` URLs. |
| `…__ALLOW_INSECURE`       | `false` | Skip TLS certificate verification. **Do not use in production.** |
| `…__CONNECT_TIMEOUT_SECS` | `30`    | Seconds to wait when establishing the initial connection. |
| `…__READ_TIMEOUT_SECS`    | `60`    | Seconds to wait for an LDAP response. |

**Caching & performance:** see [Caching for LDAP, Entra ID and Okta](#caching-for-ldap-entra-id-and-okta).

| Variable                             | Default | Description                 |
|--------------------------------------|---------|-----------------------------|
| `…__SYNC_INTERVAL_SECS` | `300`   | Maximum age (in seconds) of a cached role-assignment record before Lakekeeper re-fetches from LDAP. Increase to reduce LDAP traffic; decrease when group membership changes must propagate more quickly. Also controls the TTL of the corresponding database record. |

**Startup and resilience:**

| Variable                                       | Default | Description       |
|------------------------------------------------|---------|-------------------|
| `…__REQUIRE_CONNECTED_ON_STARTUP` | `false` | When `true`, Lakekeeper refuses to start if this provider cannot connect. Useful for catching misconfiguration early. When `false`, the provider starts in a disconnected state and reconnects automatically on first use. |
| `…__RECONNECT_COOLDOWN_SECS`      | `30`    | Minimum seconds between reconnection attempts after a failure. |

**IDP filtering (optional):**

| Variable                  | Default      | Description                       |
|---------------------------|--------------|-----------------------------------|
| `…__IDP_IDS` | _(the only IdP)_ | JSON array of the identity provider IDs whose users this provider resolves: the default OIDC provider's reserved id `oidc`, a [multi-OIDC](./authentication.md#multiple-oidc-providers) provider's configured id, or `kubernetes`. **Required when Lakekeeper authenticates more than one identity provider** (Kubernetes authentication counts as one): the server refuses to start without it, and also when an entry names an identity provider it does not authenticate. With a single identity provider, an omitted value binds this provider to it. |

**Example — minimal LDAP provider (env vars):**

```bash
LAKEKEEPER__ROLE_PROVIDER__MY_LDAP__TYPE=ldap
LAKEKEEPER__ROLE_PROVIDER__MY_LDAP__URL=ldaps://ldap.corp.example.com:636
LAKEKEEPER__ROLE_PROVIDER__MY_LDAP__DOMAINS=["corp.example.com"]
LAKEKEEPER__ROLE_PROVIDER__MY_LDAP__USER_BASE_DN=ou=people,dc=corp,dc=example,dc=com
LAKEKEEPER__ROLE_PROVIDER__MY_LDAP__BIND_DN=cn=svc-lakekeeper,ou=service-accounts,dc=corp,dc=example,dc=com
LAKEKEEPER__ROLE_PROVIDER__MY_LDAP__BIND_PASSWORD_FILE=/run/secrets/ldap-password
```

#### Microsoft Graph (Entra ID) role provider

_Available since Lakekeeper Plus 0.13.0_

Resolves the **transitive** Microsoft Entra ID group memberships of users and service principals via the Microsoft Graph API and maps each group to a role — keyed by the group's object id, with the group `displayName` as the role name. A service principal is an application, such as a query engine, or a managed identity, that signs in as itself. Each provider is configured under a unique `<ID>` of your choosing; all variables use the prefix `LAKEKEEPER__ROLE_PROVIDER__<ID>__`.

The app registration this provider authenticates as needs the Microsoft Graph **application** permissions `GroupMember.Read.All`, `User.Read.All` and `Application.Read.All`, admin-consented. Without `Application.Read.All`, requests of service principals fail, and Lakekeeper does not detect a deleted user: the user keeps the groups that Lakekeeper stored last.

The provider looks up each user and service principal by its Entra object id, which is the `oid` claim of the token. By default, Lakekeeper uses the `oid` claim as the subject. If you set `LAKEKEEPER__OPENID_SUBJECT_CLAIM`, or `LAKEKEEPER__OPENID_PROVIDERS__<IDP_ID>__SUBJECT_CLAIMS` for an [additional OIDC provider](#multiple-oidc-providers), set it to `oid`. Do not use `sub`, `appid` or `azp`. For users, `sub` is a different id for each application. `appid` and `azp` hold the client id of the calling application, not an object id. A user or service principal that Microsoft Graph does not know gets no groups from this provider. A new service principal can be unknown to Microsoft Graph for a short time. If it calls Lakekeeper in that time, it gets no groups until Lakekeeper asks Microsoft Graph again after `SYNC_INTERVAL_SECS`.

When a service principal makes a request, Lakekeeper stores it as a user of type `application`.

!!! warning "Choose which applications may sign in to Lakekeeper"
    By default, Entra ID gives a token for Lakekeeper to every application in your tenant that asks for one. This includes managed identities and applications of other organizations that a user or an administrator in your tenant has consented to. A service principal that is in no group still gets every permission that your policies give to all signed-in users and applications. To allow only the applications you choose, add an app role to the Lakekeeper API app (App 2 in the [Entra ID setup](./authentication.md#app-2-lakekeeper-application)). Assign the app role to each of these applications directly. If you assign the app role to a group, Entra ID does not put it in the tokens of service principals in that group. Then do one of the following:

    - Turn on "Assignment required" for the enterprise application of the Lakekeeper API app. Entra ID then gives tokens only to users and applications that are assigned to it, so also assign your users or their groups. Users can then no longer consent to applications that use Lakekeeper, so an administrator must grant consent for the whole organization.
    - Add a [required-claim rule](#required-claims) that requires this app role in the `roles` claim. The rule also checks the tokens of users, so set "Allowed member types" of the app role to both users/groups and applications, and you must also assign it to your users or their groups.

    To assign the app role to groups of users, you need Microsoft Entra ID P1 or P2. Only direct members of the group get the app role. Members of nested groups do not.

**Required fields:**

| Variable | Example | Default | Description |
|---|---|---|---|
| `…__TYPE` | `entra-graph` | — | Provider type. Must be `entra-graph` (aliases: `entra_graph`, `azure-ad`). |
| `…__CREDENTIAL__METHOD` | `secret` | — | Azure credential type — one of `secret`, `certificate`, `managed_identity`, `workload_identity`. Selects the remaining `…__CREDENTIAL__*` fields below. |

**Credential** — the `…__CREDENTIAL__*` fields depend on `…__CREDENTIAL__METHOD`:

| Method | Fields |
|--------|--------|
| `secret`            | `…__CREDENTIAL__TENANT_ID`, `…__CREDENTIAL__CLIENT_ID`, `…__CREDENTIAL__CLIENT_SECRET` (all required) |
| `certificate`       | `…__CREDENTIAL__TENANT_ID`, `…__CREDENTIAL__CLIENT_ID`, `…__CREDENTIAL__CERTIFICATE_PATH` (PKCS#12 / PFX, read at startup); optional `…__CREDENTIAL__CERTIFICATE_PASSWORD` |
| `managed_identity`  | Omit `…__CREDENTIAL__USER_ASSIGNED_ID` for the system-assigned identity. For a user-assigned identity set `…__CREDENTIAL__USER_ASSIGNED_ID__KIND` (`client_id`, `object_id`, or `resource_id`) and `…__CREDENTIAL__USER_ASSIGNED_ID__VALUE`. |
| `workload_identity` | Optional `…__CREDENTIAL__TENANT_ID`, `…__CREDENTIAL__CLIENT_ID`, `…__CREDENTIAL__TOKEN_FILE_PATH`; each falls back to the standard `AZURE_*` environment variables when omitted. |

**Cloud / endpoints:**

| Variable | Default | Description |
|----------|---------|-------------|
| `…__CLOUD`          | `public`       | Sovereign cloud: `public`, `us_government`, `china`, or `custom`. Drives the default Graph endpoint and the token authority. |
| `…__GRAPH_BASE`     | _(per cloud)_  | Microsoft Graph endpoint base. Overrides the cloud default; **required** for `custom`. |
| `…__AUTHORITY_HOST` | _(per cloud)_  | Entra ID token authority. Overrides the cloud default (e.g. a national-cloud proxy); **required** for `custom`. |

Built-in cloud endpoints:

| Cloud | Graph base | Authority |
|-------|------------|-----------|
| `public`        | `https://graph.microsoft.com`              | `https://login.microsoftonline.com` |
| `us_government` | `https://graph.microsoft.us`               | `https://login.microsoftonline.us`  |
| `china`         | `https://microsoftgraph.chinacloudapi.cn`  | `https://login.chinacloudapi.cn`    |
| `custom`        | _(none — set `…__GRAPH_BASE`)_             | _(none — set `…__AUTHORITY_HOST`)_  |

**HTTP timeouts:**

| Variable | Default | Description |
|----------|---------|-------------|
| `…__CONNECT_TIMEOUT_SECS` | `10` | Seconds to wait when establishing a connection to Graph. |
| `…__REQUEST_TIMEOUT_SECS` | `30` | Seconds to wait for a Graph response. |

Transient failures (`429` honoring `Retry-After`, transient `5xx`, and connection/timeout errors) are retried a few times with exponential backoff before the request fails and the cache falls back to the last good result. Outbound requests honor the standard `HTTPS_PROXY` / `HTTP_PROXY` / `NO_PROXY` environment variables.

**Caching:**

| Variable | Default | Description |
|----------|---------|-------------|
| `…__SYNC_INTERVAL_SECS` | `300` | Maximum age of a cached role-assignment record before Lakekeeper re-fetches from Graph. Uses the shared cache, including stale-fallback on a Graph outage; see [Caching for LDAP, Entra ID and Okta](#caching-for-ldap-entra-id-and-okta). |

**Startup:**

| Variable | Default | Description |
|----------|---------|-------------|
| `…__REQUIRE_CONNECTED_ON_STARTUP` | `false` | When `true`, Lakekeeper refuses to start if it cannot acquire a Graph token on startup. |

**IDP filtering (optional):**

| Variable | Default | Description |
|----------|---------|-------------|
| `…__IDP_IDS` | _(the only IdP)_ | JSON array of the identity provider IDs whose users this provider resolves: the default OIDC provider's reserved id `oidc`, a [multi-OIDC](./authentication.md#multiple-oidc-providers) provider's configured id, or `kubernetes`. **Required when Lakekeeper authenticates more than one identity provider** (Kubernetes authentication counts as one): the server refuses to start without it, and also when an entry names an identity provider it does not authenticate. With a single identity provider, an omitted value binds this provider to it. |

**Example — client-secret credential (env vars):**

```bash
LAKEKEEPER__ROLE_PROVIDER__ENTRA__TYPE=entra-graph
LAKEKEEPER__ROLE_PROVIDER__ENTRA__CREDENTIAL__METHOD=secret
LAKEKEEPER__ROLE_PROVIDER__ENTRA__CREDENTIAL__TENANT_ID=<tenant-guid>
LAKEKEEPER__ROLE_PROVIDER__ENTRA__CREDENTIAL__CLIENT_ID=<app-client-id>
LAKEKEEPER__ROLE_PROVIDER__ENTRA__CREDENTIAL__CLIENT_SECRET=<app-client-secret>
# Only resolve users who logged in via the OIDC provider with id `oidc`
# (the default provider's reserved id; a multi-OIDC provider uses its own id).
LAKEKEEPER__ROLE_PROVIDER__ENTRA__IDP_IDS=["oidc"]
```

#### Okta role provider

_Available since Lakekeeper Plus 0.13.1_

Resolves a user's Okta group memberships via the Okta management API and maps each group to a role — keyed by the group's immutable `id`, with the group `profile.name` as the role name and `profile.description` as the description. Okta groups are flat, so a single call returns the user's effective membership (direct plus group-rule assignments). Each provider is configured under a unique `<ID>` of your choosing; all variables use the prefix `LAKEKEEPER__ROLE_PROVIDER__<ID>__`.

Lakekeeper looks up each user by the subject of the token, which must be the user's Okta id or login. By default, a custom authorization server of Okta puts the user's login in the `sub` claim. A subject that Okta does not know gets no groups from this provider. A service app is one example: its token carries the app's client id as the subject, and Okta has no user with that id. Okta keeps the groups of a deactivated user, so Lakekeeper gives a deactivated user the roles of these groups until you delete the user in Okta.

Authentication uses OAuth 2.0 client-credentials with a **private-key-JWT** client assertion — the only client-auth method Okta supports for org-scoped service apps. No static client secret is stored.

**Okta setup:** In the Admin Console, create an **API Services** app integration. Under General → Client Credentials, set Client authentication to **Public key / Private key** and **Save keys in Okta**, then **Generate new key** and copy the private key (Okta shows a JWK by default; click **PEM** for PEM) — this is your only chance to save it. Grant the app the `okta.users.read` scope (admin-consented), and under **Admin roles** assign a **read-only admin role** (e.g. Read-only Administrator).

**Required fields:**

| Variable | Example | Default | Description |
|---|---|---|---|
| `…__TYPE` | `okta` | — | Provider type. Must be `okta`. |
| `…__ORG_URL` | `https://acme.okta.com` | — | Okta org base URL. Must use `https`. Base for both the token endpoint and the API. |
| `…__CLIENT_ID` | `0oa…` | — | The service app's client id. |

**Signing key** — supply the service app's private key via exactly one of:

| Variable | Description |
|----------|-------------|
| `…__PRIVATE_KEY`      | Inline private key — the JWK (Okta's default "Copy to clipboard") **or** a PEM block. |
| `…__PRIVATE_KEY_FILE` | Path to a file holding the private key (JWK or PEM), read at startup. |
| `…__KEY_ID`           | Public key id. **Required** when the key is PEM; a JWK carries its own `kid`. |

**Scopes (optional):**

| Variable | Default | Description |
|----------|---------|-------------|
| `…__SCOPES` | `["okta.users.read"]` | JSON array of OAuth scopes requested for the token. |

**HTTP timeouts:**

| Variable | Default | Description |
|----------|---------|-------------|
| `…__CONNECT_TIMEOUT_SECS` | `10` | Seconds to wait when establishing a connection to Okta. |
| `…__REQUEST_TIMEOUT_SECS` | `30` | Seconds to wait for an Okta response. |

Transient failures (`429` honoring `Retry-After`, transient `5xx`, and connection/timeout errors) are retried a few times with exponential backoff before the request fails and the cache falls back to the last good result. Outbound requests honor the standard `HTTPS_PROXY` / `HTTP_PROXY` / `NO_PROXY` environment variables.

**Caching:**

| Variable | Default | Description |
|----------|---------|-------------|
| `…__SYNC_INTERVAL_SECS` | `300` | Maximum age of a cached role-assignment record before Lakekeeper re-fetches from Okta. Uses the shared cache, including stale-fallback on an Okta outage; see [Caching for LDAP, Entra ID and Okta](#caching-for-ldap-entra-id-and-okta). |

**Startup:**

| Variable | Default | Description |
|----------|---------|-------------|
| `…__REQUIRE_CONNECTED_ON_STARTUP` | `false` | When `true`, Lakekeeper refuses to start if it cannot acquire an Okta token on startup. |

**DPoP:**

| Variable | Default | Description |
|----------|---------|-------------|
| `…__DPOP` | `true` | Sender-constrain the access token with [DPoP](https://datatracker.ietf.org/doc/html/rfc9449) (RFC 9449): each token and API request carries an ES256 proof signed by an ephemeral in-memory key, so a leaked token is useless without it. Okta accepts DPoP whether or not the app has _Require DPoP_ set, so leave it on. Set `false` only if an org rejects DPoP. |

**IDP filtering (optional):**

| Variable | Default | Description |
|----------|---------|-------------|
| `…__IDP_IDS` | _(the only IdP)_ | JSON array of the identity provider IDs whose users this provider resolves: the default OIDC provider's reserved id `oidc`, a [multi-OIDC](./authentication.md#multiple-oidc-providers) provider's configured id, or `kubernetes`. **Required when Lakekeeper authenticates more than one identity provider** (Kubernetes authentication counts as one): the server refuses to start without it, and also when an entry names an identity provider it does not authenticate. With a single identity provider, an omitted value binds this provider to it. |

**Example — inline JWK key (env vars):**

```bash
LAKEKEEPER__ROLE_PROVIDER__OKTA__TYPE=okta
LAKEKEEPER__ROLE_PROVIDER__OKTA__ORG_URL=https://acme.okta.com
LAKEKEEPER__ROLE_PROVIDER__OKTA__CLIENT_ID=<service-app-client-id>
# The JWK Okta shows on "Generate new key" (carries its own kid):
LAKEKEEPER__ROLE_PROVIDER__OKTA__PRIVATE_KEY='{"kty":"RSA","kid":"…","n":"…","e":"AQAB","d":"…","p":"…","q":"…"}'
# Only resolve users who logged in via the OIDC provider with id `oidc`:
LAKEKEEPER__ROLE_PROVIDER__OKTA__IDP_IDS=["oidc"]
```

For a PEM key, click **PEM** when copying the key, then supply it plus its Key ID:

```bash
LAKEKEEPER__ROLE_PROVIDER__OKTA__PRIVATE_KEY_FILE=/run/secrets/okta-key.pem
LAKEKEEPER__ROLE_PROVIDER__OKTA__KEY_ID=<public-key-id>
```

#### File-based configuration

All providers can alternatively be configured through a single TOML file. This is convenient when secrets management or config management tools produce a single artefact (e.g. Vault agent, Kubernetes projected volumes, Ansible templates).

Point `LAKEKEEPER__ROLE_PROVIDER_FILE` at a standard TOML file. Each provider is a section `[role_provider.<id>]` where `<id>` is the provider ID you choose. Multiple providers can be defined in the same file.

**Example — two LDAP providers in one file:**

`/etc/lakekeeper/role-providers.toml`:

```toml
[role_provider.corporate]
type = "ldap"
url = "ldaps://ldap.corp.example.com:636"
domains = ["corp.example.com"]
user_base_dn = "ou=people,dc=corp,dc=example,dc=com"
bind_dn = "cn=svc-lakekeeper,ou=service-accounts,dc=corp,dc=example,dc=com"
bind_password = "s3cr3t"

[role_provider.subsidiary]
type = "ldap"
url = "ldaps://ldap.subsidiary.example.com:636"
domains = ["subsidiary.example.com"]
user_base_dn = "ou=users,dc=subsidiary,dc=example,dc=com"
bind_dn = "cn=svc-lakekeeper,ou=service-accounts,dc=subsidiary,dc=example,dc=com"
bind_password = "s3cr3t"
```

Then set the single environment variable:

```bash
LAKEKEEPER__ROLE_PROVIDER_FILE=/etc/lakekeeper/role-providers.toml
```

> **Combining file and environment variables:** The file and env-var approaches can be combined. The file is loaded first and env vars are merged on top — env vars override individual fields for the same provider while unset fields are preserved from the file. This makes it easy to store non-sensitive configuration in the file and inject secrets via env vars:
>
> ```toml
> # /etc/lakekeeper/role-providers.toml (checked in, no secrets)
> [role_provider.corporate]
> type = "ldap"
> url = "ldaps://ldap.corp.example.com:636"
> domains = ["corp.example.com"]
> user_base_dn = "ou=people,dc=corp,dc=example,dc=com"
> bind_dn = "cn=svc-lakekeeper,ou=service-accounts,dc=corp,dc=example,dc=com"
> ```
>
> ```bash
> # Injected at runtime (e.g. from a secrets manager)
> LAKEKEEPER__ROLE_PROVIDER_FILE=/etc/lakekeeper/role-providers.toml
> LAKEKEEPER__ROLE_PROVIDER__CORPORATE__BIND_PASSWORD=s3cr3t
> ```

### Tokio Runtime Metrics

Lakekeeper emits [Tokio Runtime Metrics](https://github.com/tokio-rs/tokio-metrics?tab=readme-ov-file#runtime-metrics) with a default report interval of 30 seconds. If necessary, this interval can be fine-tuned.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__METRICS__TOKIO__REPORT_INTERVAL` | `30s` | `30s` | Length of interval for which Tokio Runtime Metrics are collected and emitted. |

### Debug

Lakekeeper provides debugging options to help troubleshoot issues during development. These options should **not** be enabled in production environments as they can expose sensitive data and impact performance.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__DEBUG__LOG_REQUEST_BODIES` | `true` | `false` | If set to `true`, Lakekeeper will log all incoming and outgoing request bodies at debug level. This is useful for debugging API interactions but should **never** be enabled in production as it can expose sensitive data (credentials, tokens, etc.) and significantly impact performance. |
| `LAKEKEEPER__DEBUG__MIGRATE_BEFORE_SERVE` | `true` | `false` | If set to `true`, Lakekeeper waits for the DB (30s) and runs migrations when `serve` is called. |
| `LAKEKEEPER__DEBUG__AUTO_SERVE` | `true` | `false` | If set to `true`, Lakekeeper will automatically start the server when no subcommand is provided (i.e., when running the binary without arguments). This is useful for development environments to quickly start the server without explicitly specifying the `serve` command. |
| `LAKEKEEPER__DEBUG__EXTENDED_LOGS` | `false` | `false` | Controls whether file names and line numbers are included in JSON log output. When set to `false`, these fields are omitted for cleaner logs. When set to `true`, each log entry includes `filename` and `line_number` fields for easier debugging. |
| `LAKEKEEPER__DEBUG__LOG_AUTHORIZATION_HEADER` | `false` | `false` | If set to `true`, the `Authorization` header is included in request trace spans for the `/catalog/v1/config` and `/management/v1/info` endpoints. This exposes sensitive credentials (tokens, passwords) and should **never** be enabled in production. |

**Warning**: Debug options can expose sensitive information in logs and should only be used in secure development environments.

### Test Configurations

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__SKIP_STORAGE_VALIDATION` | true | false | If set to true, Lakekeeper does not validate the provided storage configuration & credentials when creating or updating Warehouses. This is not suitable for production. |

### License Configuration

Lakekeeper Plus<span class="lkp"></span> requires a License to operate. The license can be provided via either of the following environment variables. If both are set, `LAKEKEEPER__LICENSE__KEY` takes precedence.

| Variable | Example | Default | Description |
|---|---|---|---|
| `LAKEKEEPER__LICENSE__KEY` | `<license-key>` | — | License key as a string. Takes precedence over `LAKEKEEPER__LICENSE__KEY_PATH` if both are set. |
| `LAKEKEEPER__LICENSE__KEY_PATH` | `/path/to/license.lic` | — | Path to a file containing the license key. |
