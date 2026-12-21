# Join PostgreSQL and Iceberg with Lakekeeper

Calculate revenue by country in PostgreSQL 19. The query joins a local directory of 10,000 customers with a million sales in an Iceberg table. PyIceberg writes the sales and [pg_vexec](https://github.com/igor-suhorukov/pg_vexec/releases/tag/v0.7.0) reads them through Lakekeeper.

## Run the example

Use Docker Compose 2.24.4 or newer. Run this example locally. Lakekeeper and Jupyter have no authentication.

```bash
cd examples/pg-vexec
docker compose up --build -d
```

Open [PostgreSQL.ipynb in JupyterLab](http://localhost:8888/lab/tree/PostgreSQL.ipynb) and select **Run → Run All Cells**. Jupyter works on a copy inside the container. You can also run the notebook from the terminal in the same directory.

```bash
docker compose run --rm --build -T jupyter jupyter execute PostgreSQL.ipynb
```

Each run replaces the data in `sales.transactions` in the example's `demo` warehouse. You can inspect the table and its snapshots in the [Lakekeeper UI](http://localhost:8181).

## What to look for

The `pg-vexec` service runs the analytics database. The separate `db` service stores Lakekeeper's catalog. Both PyIceberg and PostgreSQL use temporary S3 credentials from Lakekeeper to access the files in Silo. Importing the Iceberg schema creates a read-only PostgreSQL table and leaves the files in Silo.

PostgreSQL shares Lakekeeper's network namespace so it can reach the catalog over HTTP on `127.0.0.1:8181`. Jupyter connects to PostgreSQL through the `pg-vexec` alias on port `5432`. To verify that both names resolve to the same IP address from Jupyter, run `docker compose exec jupyter getent hosts pg-vexec lakekeeper`.

The easiest way to enable automatic vectorization for every connection is to start PostgreSQL with `-c vexec.mode=auto`, as in [docker-compose.yaml](docker-compose.yaml). Applications can use ordinary SQL without running `SET`. The notebook compares the automatic plan with a plan that disables vectorization for one transaction. Look for operations with `Vec` in their names.

The notebook adds a sale while a PostgreSQL transaction is reading the report. Germany's order count stays at 250,000 in that transaction. The next transaction sees 250,001 orders and 1,250 more cents in revenue.

After running the notebook, you can repeat the report in `psql`.

```bash
docker compose exec pg-vexec psql -U postgres -d analytics
```

```sql
SELECT c.country, count(*) AS orders, sum(t.amount_cents) AS revenue_cents
FROM transactions AS t
JOIN customers AS c ON c.id = t.customer_id
GROUP BY c.country
ORDER BY revenue_cents DESC;
```

## Clean up

Stop the services and remove the example data.

```bash
docker compose down -v
```
