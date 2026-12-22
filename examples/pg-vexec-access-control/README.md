# Control access to Iceberg from a shared PostgreSQL server

Run the same sales report as Peter and Anna on PostgreSQL 19. Both users can read a local customer directory. Only Peter can read the sales in Iceberg until he grants Anna access in Lakekeeper. Revoke her grant and see when her open connection picks up the change.

## Run the example

Use Docker Compose 2.24.4 or newer. The example reuses the Keycloak realm and OpenFGA services from [Access Control Simple](../access-control-simple/) and the Silo warehouse settings from [Minimal](../minimal/). Stop other examples using ports 8181, 8888 or 30080 first.

```bash
cd examples/pg-vexec-access-control
docker compose up --build -d --wait
```

Open [AccessControl.ipynb in JupyterLab](http://localhost:8888/lab/tree/AccessControl.ipynb) and select **Run → Run All Cells**. The notebook bootstraps Lakekeeper as Peter, creates the `demo` warehouse and writes four sales with PyIceberg. Let the notebook bootstrap the server before you open the [Lakekeeper UI](http://localhost:8181).

You can also run the notebook from the terminal.

```bash
docker compose exec -T jupyter jupyter execute AccessControl.ipynb
./check-logs.sh
```

Use this setup only for local testing. The notebook controls both demo accounts. Jupyter has no authentication, and the local Keycloak client uses the password grant with the example users `peter` and `anna` and password `iceberg`.

## Recover from an interrupted run

Anna's Lakekeeper grant survives a closed PostgreSQL connection. If the notebook stops during step 4 or revocation fails, check access before reusing the stack.

1. Restart the Jupyter kernel and run only steps 1–3. Step 1 removes any existing `select` grant for Anna on `sales`. Step 2 opens fresh PostgreSQL connections.
2. Confirm that step 3 returns Peter's report and shows HTTP 404 for Anna. Step 4 grants access again.
3. If you cannot verify the denial, run `docker compose down -v` to remove the stack and its data. Start the example again with a fresh stack.

## What changes when Peter grants access

The report joins `customers` in PostgreSQL with `sales.transactions` in Iceberg. Both logins keep PostgreSQL `SELECT` on both tables throughout the example. Anna can describe the empty `shared` namespace so she can discover the warehouse. Peter changes only her `select` grant on the `sales` namespace.

| When the report runs | Peter | Anna |
| --- | --- | --- |
| Before the grant | 4 orders | Lakekeeper hides the table (HTTP 404) |
| After the grant | 4 orders | 4 orders |
| After revocation, inside Anna's open transaction | No query | 4 orders |
| In the next transaction | 4 orders | Lakekeeper hides the table (HTTP 404) |

The first read in a transaction selects the Iceberg snapshot and obtains temporary S3 credentials from Lakekeeper. Anna can finish reading that snapshot in the open transaction. Her next transaction needs a fresh table load. The example disables OpenFGA's check caches so each new load sees the latest grant change.

## How PostgreSQL identifies each user

The simplest way to enable [pg_vexec v0.7.0](https://github.com/igor-suhorukov/pg_vexec/releases/tag/v0.7.0) for every connection is to start PostgreSQL with `-c vexec.mode=auto`, as this example does. You do not need to set it in SQL.

The [token provider](identities.py) signs each demo user in to Keycloak and writes a private token file named after the PostgreSQL login's role OID in a memory-backed volume. PostgreSQL mounts the volume read-only.

The provider refreshes each token independently halfway through its lifetime. If renewal fails, the provider keeps the last token for that login and retries after five seconds. The health check passes only while both token files exist and neither token has expired.

The [Iceberg client](https://github.com/igor-suhorukov/pg_vexec/blob/v0.7.0/modules/vexec_parquet/README.md?plain=1#L225-L239) uses the session login's token even inside the function that imports the table schema. Each user needs a separate database login. Switching roles with `SET ROLE` keeps the original login's identity.

## Trace the report

After running the notebook, run `./check-logs.sh`. It reads the logs for the latest completed notebook run and checks three things.

1. Each table request ID from PostgreSQL matches a Lakekeeper [audit record](../../docs/docs/logging.md#authorization-events) for the correct user, table and decision.
2. The allowed requests use the snapshot that PyIceberg wrote. A denied request shows `-1` because PostgreSQL received no snapshot.
3. The PostgreSQL backend and query ID link each completed report to an [OpenLineage](https://openlineage.io/) event with both input tables and the Iceberg snapshot ID.

You should see six table requests and five completed reports. Anna's two successful queries share one table request inside her transaction. Her two denied queries produce no completed reports.

PostgreSQL emits the OpenLineage event when the SQL statement completes. The transaction can still roll back.

## Clean up

Remove the containers and their example data.

```bash
docker compose down -v
```
