# DataFusion

Run a SQL query on an Iceberg table from Lakekeeper with [Apache DataFusion](https://datafusion.apache.org/python/). PyIceberg loads the table metadata location and short-lived storage credentials from the REST catalog. The native Iceberg provider uses them to let DataFusion read the table from S3.

Use Docker Compose 2.24.0 or later. The Compose overlay uses `!reset` to clear the port mappings inherited from the minimal example. Run the following command from the repository root. The query container installs its Python wheels from PyPI.

```bash
cd examples/datafusion
docker compose -p lakekeeper-datafusion -f ../minimal/docker-compose.yaml -f docker-compose.yaml run --rm datafusion
```

The command starts Lakekeeper, PostgreSQL and Silo on a private Docker network. The catalog in this demo runs without authentication. Compose keeps its ports inside the network.

Compose sets `LAKEKEEPER_URL=http://lakekeeper:8181` for the private network.
The client requires HTTPS for any other address. To use another catalog, pass
`-e LAKEKEEPER_URL=https://catalog.example.com` to `docker compose run`.

An alternate catalog must allow unauthenticated management and Iceberg REST requests and reach
the S3 and STS endpoint in [the demo warehouse settings](../minimal/create-default-warehouse.json).
The default storage endpoint is http://silo:9000 on the Compose network. If the
demo warehouse already exists, its storage type, endpoint, bucket and key prefix
must match the demo settings. Warehouse names are case-insensitive.

Use the direct catalog address without redirects. The example requires Lakekeeper to advertise the same `<LAKEKEEPER_URL>/catalog` URI and use its default REST prefix (`{warehouse_id}`). Before creating the namespace, the client checks that the prefix matches the warehouse ID returned by the management API.

The client uses the configured project ID and warehouse name for both management and Iceberg REST requests. It creates `datafusion_demo.trips` with the table property `lakekeeper.example=datafusion`. If an existing table lacks this marker, the client stops before writing or querying rows. Use a fresh demo warehouse in that case.

The client adds three rows only when the demo table has no current snapshot. Running the command again queries the same rows. The result contains two rows.

```text
+----+-------------+
| id | destination |
+----+-------------+
| 2  | Berlin      |
| 3  | Lisbon      |
+----+-------------+
```

If an external catalog uses the local Silo instance, keep the volumes until the catalog owner confirms that no registered objects depend on them. Coordinate removal of the demo table and any dedicated demo namespace and warehouse with the owner while Silo is available. Keep shared resources intact. Removing the volumes deletes the Iceberg files but leaves external registrations in place. Recreating the bucket cannot restore those files.

For the disposable local stack, the following command removes the demo containers and their data volumes.

```bash
docker compose -p lakekeeper-datafusion -f ../minimal/docker-compose.yaml -f docker-compose.yaml down --volumes
```

To check the example, run the integration test from `examples/datafusion`.
It uses a separate Compose project and the same Python dependencies as the
example. It runs the query twice, checks that the rows are not duplicated,
and verifies that the client rejects unrelated tables, a mismatched warehouse
and an external HTTP catalog.

```bash
docker compose -p lakekeeper-datafusion-test -f ../minimal/docker-compose.yaml -f docker-compose.yaml run --rm datafusion python /example/test_query.py
docker compose -p lakekeeper-datafusion-test -f ../minimal/docker-compose.yaml -f docker-compose.yaml down --volumes
```
