---
description: "Checklist for running Lakekeeper in production: database, storage, identity provider, authorization and high-availability recommendations."
---

# Production Checklist

Lakekeeper is the heart of your data platform and needs to integrate deeply with your existing infrastructure such as IdPs. The easiest way to get Lakekeeper to production is our enterprise support. Please find more information on our commercial offerings at [lakekeeper.io](https://lakekeeper.io)

Please find following some general recommendations for productive setups:

* Use an external high-available database as a catalog backend. We recommend using a managed service in your preferred Cloud or host a high available cluster on Kubernetes yourself using your preferred operator. We are using the amazing [CloudNativePG](https://cloudnative-pg.io) internally. Make sure the Database is backed-up regularly.
* Ensure sure both `LAKEKEEPER__PG_DATABASE_URL_READ` and `LAKEKEEPER__PG_DATABASE_URL_WRITE` are set for ideal load distribution. Most postgres deployments specify separate URLs for reading and writing to channel writes to the master while distributing reads across replicas.
* `LAKEKEEPER__PG_DATABASE_URL_WRITE` must always connect to the primary database, because [cache invalidation](./configuration.md#cache-invalidation) reads the change records there. Do not use a connection pooler on the write URL that sends read-only queries to read replicas, such as the load balancing of pgpool-II or the query routing of pgcat or Odyssey. PgBouncer in transaction mode works.
* The read replicas that `LAKEKEEPER__PG_DATABASE_URL_READ` connects to must stay less than `LAKEKEEPER__CACHE__INVALIDATION__REEVICT_GRACE` (default 10 seconds) behind the primary. Monitor their replay lag, for example `replay_lag` in `pg_stat_replication` on the primary. Queries on a replica can hold back replay: `hot_standby_feedback = on` avoids most of these conflicts, and a `max_standby_streaming_delay` of at most that value limits how long they can hold it back. Do not connect the read URL to a delayed replica (`recovery_min_apply_delay`).
* Set `statement_timeout` and `idle_in_transaction_session_timeout` for the database users Lakekeeper connects with, for the read and the write user if they differ, for example with the default `LAKEKEEPER__MAX_REQUEST_TIME` of 30 seconds:

    ```sql
    ALTER ROLE lakekeeper SET statement_timeout = '5min';
    ALTER ROLE lakekeeper SET idle_in_transaction_session_timeout = '10min';
    ```

    Each user can set these for itself without extra rights. They apply to new database sessions. To apply them at once, restart Lakekeeper. Behind a connection pooler, also make it open new server connections, for PgBouncer with `RECONNECT` on its admin console. A query whose request ran past `LAKEKEEPER__MAX_REQUEST_TIME` keeps running on the database and holds one of Lakekeeper's database connections until it ends or the statement timeout stops it. An open, idle transaction stops vacuum from removing deleted change records, so the table of change records grows. Choose values well above `LAKEKEEPER__MAX_REQUEST_TIME`. Migrations set their own, longer limits. Without a connection pooler, `PGOPTIONS="-c statement_timeout=5min -c idle_in_transaction_session_timeout=10min"` works as well.

* Give all Lakekeeper instances the same cache settings. Each instance deletes old change records based on its own longest cache time-to-live.
* For medium or large deployments, ensure the `LAKEKEEPER__PG_READ_POOL_CONNECTIONS` and `LAKEKEEPER__PG_WRITE_POOL_CONNECTIONS` are set to a higher value to allow Lakekeeper to use more connections to the database.
* Keep the clocks of all Lakekeeper instances, including task workers, and all query engines synchronized, for example with NTP. Lakekeeper stores its own clock as the table's last-updated time on each commit that writes new metadata for the table. Snapshot times come from the query engine. Lakekeeper refuses a new snapshot on the main branch from a writer whose clock is more than one minute ahead of Lakekeeper's. A writer whose clock is more than one minute behind can fail to commit to the main branch if another commit changed the main branch shortly before.
* For high-available setups, ensure that multiple Lakekeeper instances are running on different nodes. We recommend our [helm chart](https://github.com/lakekeeper/lakekeeper-charts/tree/main/charts/lakekeeper) for production deployments.
* Ensure that Authentication is enabled, typically by setting `LAKEKEEPER__OPENID_PROVIDER_URI` and / or `LAKEKEEPER__ENABLE_KUBERNETES_AUTHENTICATION`. Check our [Authentication Guide](./authentication.md) for more information.
* If `LAKEKEEPER__OPENID_PROVIDER_URI` is set, we recommend to set `LAKEKEEPER__OPENID_AUDIENCE` as well.
* If Authorization is desired, follow our [Authorization Guide](./authorization.md). Ensure that OpenFGA is hosted in close proximity to Lakekeeper - ideally on the same VM or Kubernetes node. In our Helm-Chart we use `PodAffinity` to achieve this.
* When using OpenFGA, make sure that Caching is enabled. Check the [OpenFGA in Production](./authorization-openfga.md#openfga-in-production) section for more information.
* When using OpenFGA, deploy **v1.11 or later** — earlier versions lack the idempotent-write semantics that re-bootstrap, `openfga reconcile` and permission writes rely on, and fail with `cannot write a tuple which already exists`. See [Minimum OpenFGA version](./authorization-openfga.md#authorization-with-openfga).
* If Lakekeeper authenticates to OpenFGA with client credentials, use an `https` URL for `LAKEKEEPER__OPENFGA__TOKEN_ENDPOINT`. Set `LAKEKEEPER__OPENFGA__ALLOW_HTTP_TOKEN_ENDPOINT` only if the network already encrypts and authenticates the connection to the identity provider, for example a service mesh that enforces mutual TLS between Lakekeeper and the identity provider.
* If the default Postgres secret backend is used, ensure that `LAKEKEEPER__PG_ENCRYPTION_KEY` is set to a long random string. To change it, follow [Rotating the Postgres encryption key](#rotating-the-postgres-encryption-key).
* Ensure that all Warehouses use distinct storage locations / prefixes and distinct credentials that only grant access to the prefix used for a Warehouse.
* Ensure that SSL / TLS is enabled. Lakekeeper does not terminate connections natively. Please use a reverse proxy like Nginx or Envoy to secure the connection to Lakekeeper. On Kubernetes, any Ingress controller can be used. For high-availability, failover should be handled by the reverse proxy. Lakekeeper exposes a database-dependent `/health` endpoint that returns `200 OK` when healthy and `503 Service Unavailable` when unhealthy or unknown. Use it for Kubernetes readiness probes, and for liveness probes when pods should restart after sustained database-dependent health failures. If you are using our helm-chart, probes are already built-in.
* When using our helm-chart with the default postgres secret store, we recommend to set `secretBackend.postgres.encryptionKeySecret` to use a pre-created secret to reduce the risk of overwriting the secret created by the helm-chart.
* If a trusted query engine, such as a centrally managed trino, uses Lakekeeper's OPA bridge, ensure that no users have root access to trino or OPA as those contain credentials to Lakekeeper with very high permissions.
* Specify the `LAKEKEEPER__OPENID_SUBJECT_CLAIM` configuration value if `LAKEKEEPER__OPENID_PROVIDER_URI` is set. Accepts a single claim name or a comma-separated list (e.g. `oid,sub`); the first claim present in the token is used. By default Lakekeeper tries `oid` first, then falls back to `sub`. We strongly recommend setting this configuration explicitly in production deployments. Entra-ID users want to use `oid`; users from all other IdPs most likely want to use `sub`.
* Create regular Backups of your Lakekeeper database (Postgres) and OpenFGA (if used). Test your backup and restore process regularly. Always backup the Lakekeeper database before upgrading Lakekeeper or OpenFGA.
* Set up monitoring and observability. See the [Monitoring Guide](./monitoring.md) for details.

## Rotating the Postgres encryption key

You can change `LAKEKEEPER__PG_ENCRYPTION_KEY` without re-entering warehouse credentials. Lakekeeper decrypts secrets with the current key or the previous key, encrypts new secrets with the current key, and re-encrypts secrets stored with the previous key on startup. The procedure needs no database migration and works with several Lakekeeper instances. The re-encryption pass needs at least two connections from the write pool, so keep `LAKEKEEPER__PG_WRITE_POOL_CONNECTIONS` at least 2.

1. Set `LAKEKEEPER__PG_ENCRYPTION_KEY` to the current key and `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS` to the new key on all instances, then restart them. All instances accept both keys and keep storing secrets with the current key; nothing is re-encrypted.
2. Set `LAKEKEEPER__PG_ENCRYPTION_KEY` to the new key and `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS` to the old key on all instances, then restart them. All instances accept both keys and store new secrets with the new key. Each restarted instance may already re-encrypt secrets stored with the old key at startup, and instances that still run with the old key during the rollout can store further secrets with the old key.
3. Restart one instance after all instances run with the new key. On startup it re-encrypts any remaining secrets stored with the old key and logs the number of re-encrypted secrets; check that its log reports the re-encryption pass finished before you continue. Run this step even if an earlier restart already logged a finished pass, because old-key instances may have stored further secrets with the old key during the rollout.
4. Remove `LAKEKEEPER__PG_ENCRYPTION_KEY_PREVIOUS` from all instances and restart them.
