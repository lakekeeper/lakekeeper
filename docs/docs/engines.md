---
description: "Connect Spark, Trino, StarRocks, DuckDB, PostgreSQL, Athena, Flink, PyIceberg and other query engines, and ingestion tools such as OLake Go, to Lakekeeper's Iceberg REST Catalog with per-user permissions."
---

# Query Engines

In this page we document how query engines can be configured to connect to Lakekeeper. Please also check the documentation of your query engine to obtain additional information. All Query engines that support the Apache Iceberg REST Catalog (IRC) also support Lakekeeper.

The page also covers tools that load data into Lakekeeper: [OLake Go](#olake) replicates databases with change data capture, and [RisingWave](#risingwave) and [Apache Fluss](#apache-fluss) write streaming data into Iceberg tables.

If Lakekeeper Authorization is enabled, Lakekeeper enforces permissions based on the `sub` field in the received tokens. For query engines used by a single user, the user should use its own credentials to log-in to Lakekeeper.

For query engines shared by multiple users, Lakekeeper supports two architectures that allow a shared query engine to enforce permissions for individual users:

1. OAuth2 enabled query engines should use standard OAuth2 Token-Exchange to exchange the user's token of the query engine for a Lakekeeper token (RFC8693). The Catalog then receives a token that has the `sub` field set to the user using the query engine, instead of the technical user that is used to configure the catalog in the query engine itself.
2. Query engines flexible enough to connect to external permission management systems such as Open Policy Agent (OPA), can directly enforce the same permissions on Data that Lakekeeper uses. Please find more information and a complete docker compose example with trino in the [Open Policy Agent Guide](opa.md).

Shared query engines must use the same Identity Provider as Lakekeeper in both scenarios unless user-ids are mapped, for example in OPA.

We are tracking open issues and missing features in query engines in a [Tracking Issue on GitHub](https://github.com/lakekeeper/lakekeeper/issues/399).

## Generic Iceberg REST Clients

All Apache Iceberg REST clients are compatible with Lakekeeper, as Lakekeeper fully implements the standard Iceberg REST Catalog API specification. This page only contains some exemplary tools and configurations to help you get started. For tools not listed here, please refer to their documentation for specific configuration details and best practices when connecting to an Iceberg REST Catalog. Always check with your tool provider for the most up-to-date information regarding supported features and configuration options.

A request is decided in the project that `x-project-id` names. A catalog request that sends no `x-project-id` is decided in the project of the warehouse it addresses, and a request that addresses no warehouse in the default project. Requests that address a warehouse therefore need no header. The config request `GET /catalog/v1/config?warehouse=<name>` for a warehouse outside the default project needs `x-project-id` — for example `header.x-project-id` in PyIceberg and in Spark's `spark.sql.catalog.<name>.header.x-project-id` — or a warehouse argument that names the project: `warehouse=<project-id>/<name>`. Under Cedar, a request whose `x-project-id` names a project other than the warehouse's is refused.

When using Lakekeeper with authentication enabled, remember that you can follow the approaches described at the beginning of this page: either use credentials specific to individual users or leverage OAuth2 token exchange for shared query engines. The authentication parameters typically include credential pairs, OAuth2 server URIs, and scopes as shown in the examples above.

<!-- Aliases for the section's former ids. Released docs and anything already
     linking to `engines/#duckdb-wasm` or `engines/#loqe` must keep landing here. -->
<a id="duckdb-wasm"></a>
<a id="loqe"></a>

## SQL in the Lakekeeper UI (DuckDB WASM) { #sql .engine data-icon="lakekeeper" }

The **SQL** page is Lakekeeper's built-in SQL console. It runs DuckDB WASM inside your browser, so you can browse a Warehouse and query it straight from the Lakekeeper UI — nothing to install, no engine to deploy. It ships pre-configured with the Lakekeeper UI and is part of the open-source console.

<figure markdown="span">
  ![The SQL page in the Lakekeeper UI, running a query against a Warehouse](../../assets/sql-page.png){ width="100%" }
  <figcaption>The SQL page: browse namespaces and tables, run SQL, then view the result as a table or download it as CSV.</figcaption>
</figure>

Because the queries execute in your browser rather than on the server, your object storage (S3, STACKIT, Google Cloud Storage or ADLS) must return a CORS policy that allows requests from the Lakekeeper origin. The SQL page reads and writes S3, STACKIT and Google Cloud Storage, and only reads ADLS. It needs vended credentials, because DuckDB does not support remote signing. See [CORS](storage.md#cors) for setup instructions.

## DuckDB { .engine data-icon="duckdb" }

Basic setup in DuckDB:

```python
import duckdb

CATALOG_URL = "http://localhost:8181/catalog"
WAREHOUSE = "my_warehouse"

# Required if OAuth2 authentication is enabled for Lakekeeper
CLIENT_ID = "your-client-id"
CLIENT_SECRET = "your-client-secret"
KEYCLOAK_TOKEN_ENDPOINT = "http://your-idp/realms/iceberg/protocol/openid-connect/token"

# Install and load Iceberg extension
duckdb.sql("INSTALL ICEBERG;")
duckdb.sql("LOAD ICEBERG;")

# Create secret for authentication
duckdb.sql(f"""
    CREATE SECRET lakekeeper_secret (
        TYPE ICEBERG,
        CLIENT_ID '{CLIENT_ID}',
        CLIENT_SECRET '{CLIENT_SECRET}',
        OAUTH2_SCOPE 'lakekeeper',
        OAUTH2_SERVER_URI '{KEYCLOAK_TOKEN_ENDPOINT}'
    )
""")

# Attach catalog
duckdb.sql(f"""
    ATTACH '{WAREHOUSE}' AS my_datalake (
        TYPE ICEBERG,
        ENDPOINT '{CATALOG_URL}',
        SECRET lakekeeper_secret
    )
""")

# Query tables
duckdb.sql("SELECT * FROM my_datalake.my_namespace.my_table").show()
```

DuckDB requests vended credentials by default and does not support remote signing. If your warehouse has `sts-enabled: false`, add an S3 secret so DuckDB can reach the storage itself:

```python
duckdb.sql("""
    CREATE SECRET storage_secret (
        TYPE S3,
        KEY_ID 'my-access-key',
        SECRET 'my-secret-key',
        ENDPOINT 's3.my-domain.com',
        URL_STYLE 'path'
    )
""")
```

For a local or test storage that only serves plaintext HTTP, add `USE_SSL false` to the secret.

## PostgreSQL (pg_vexec) { #postgresql }

With [pg_vexec](https://github.com/igor-suhorukov/pg_vexec), you can join local PostgreSQL 19 tables with Iceberg tables in Lakekeeper. The [Docker Compose example](https://github.com/lakekeeper/lakekeeper/tree/main/examples/pg-vexec) shows how to calculate revenue by country and read a new Iceberg snapshot on the same connection.

The example uses `ghcr.io/igor-suhorukov/pg_vexec:v0.7.0-parquet`. This image preloads `vexec` and `vexec_parquet` when it initializes a new database cluster. The easiest way to enable automatic vectorization for all connections is to start PostgreSQL with `-c vexec.mode=auto`. Applications can run their queries without setting the mode in SQL.

Configure the [Iceberg REST client](https://github.com/igor-suhorukov/pg_vexec/blob/v0.7.0/modules/vexec_parquet/README.md#iceberg-snapshots) on the PostgreSQL server. Set the catalog URL, warehouse name, allowed storage location and S3 region to match your deployment. For S3-compatible storage, also set the storage endpoint. Enable [vended credentials](storage.md#how-clients-access-data) so PostgreSQL reads the files directly with temporary credentials from Lakekeeper.

```ini
vexec_parquet.iceberg_catalog_url = 'https://lakekeeper.example.com/catalog/v1'
vexec_parquet.iceberg_catalog_name = 'demo'
vexec_parquet.iceberg_warehouse = 's3://examples/initial-warehouse'
vexec_parquet.iceberg_vending = on
vexec_parquet.s3_endpoint = 'https://s3.example.com'
vexec_parquet.s3_region = 'us-east-1'
```

As a database administrator, enable the extensions in the analytics database and import the schema of an existing Iceberg table.

```sql
CREATE EXTENSION IF NOT EXISTS vexec;
CREATE EXTENSION IF NOT EXISTS vexec_parquet;
SELECT vexec_parquet.import_iceberg('sales.transactions', 'public', 'transactions');
SELECT * FROM public.transactions LIMIT 5;
```

The imported table is read-only. PostgreSQL uses the snapshot it gets on the first access to the table in each transaction. The next transaction can read new data without importing the schema again.

## Trino { .engine data-icon="trino" }

The following docker compose examples are available for trino:

- [`Minimal`](https://github.com/lakekeeper/lakekeeper/tree/main/examples/minimal): No authentication
- [`Access-Control-Simple`](https://github.com/lakekeeper/lakekeeper/tree/main/examples/access-control-simple): Lakekeeper secured with OAuth2, single technical User for trino
- [`Access-Control-Advanced`](https://github.com/lakekeeper/lakekeeper/tree/main/examples/access-control-advanced): Single trino instance secured by OAuth2 shared by multiple users. Lakekeeper Permissions for each individual user enforced by trino via the Open Policy Agent bridge.

If [Soft-Deletion](./concepts.md#soft-deletion) is enabled in Lakekeeper, make sure to set `"iceberg.unique-table-location" = 'true'`, to ensure that tables can be recreated in new locations while their dropped counterparts are waiting for expiration.

As Lakekeeper supports nesting of namespaces, we recommend to set `"iceberg.rest-catalog.nested-namespace-enabled" = 'true'`.

Basic setup in trino:

=== "S3-Compatible"

    Trino supports vended-credentials from Iceberg REST Catalogs for S3, so that no S3 credentials are required when creating the Catalog.

    ```sql
    CREATE CATALOG lakekeeper USING iceberg
    WITH (
        "iceberg.catalog.type" = 'rest',
        "iceberg.rest-catalog.uri" = '<Lakekeeper Catalog URI, i.e. http://localhost:8181/catalog>',
        "iceberg.rest-catalog.warehouse" = '<Name of the Warehouse in Lakekeeper>',
        "iceberg.rest-catalog.nested-namespace-enabled" = 'true',
        "iceberg.rest-catalog.vended-credentials-enabled" = 'true',
        "iceberg.unique-table-location" = 'true',
        "s3.region" = '<AWS Region to use. For S3-compatible storage use a non-existent AWS region, such as local>',
        "fs.s3.enabled" = 'true'
        -- Required for some S3-compatible storages:
        "s3.path-style-access" = 'true',
        "s3.endpoint" = '<Custom S3 endpoint>',
        -- Required Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.rest-catalog.security" = 'OAUTH2',
        "iceberg.rest-catalog.oauth2.credential" = '<Client-ID>:<Client-Secret>',
        "iceberg.rest-catalog.oauth2.server-uri" = '<Token Endpoint of your IdP, i.e. http://keycloak:8080/realms/iceberg/protocol/openid-connect/token>',
        -- Optional Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.rest-catalog.oauth2.scope" = '<Scopes to request from the IdP, i.e. lakekeeper>'
    )
    ```

=== "Azure"

    Trino supports vended-credentials from Iceberg REST Catalogs for Azure, so that no Storage Account credentials are required when creating the Catalog.

    Please find additional configuration Options in the [Trino docs](https://trino.io/docs/current/object-storage/file-system-azure.html#object-storage-file-system-azure--page-root).

    ```sql
    CREATE CATALOG lakekeeper USING iceberg
    WITH (
        "iceberg.catalog.type" = 'rest',
        "iceberg.rest-catalog.uri" = '<Lakekeeper Catalog URI, i.e. http://localhost:8181/catalog>',
        "iceberg.rest-catalog.warehouse" = '<Name of the Warehouse in Lakekeeper>',
        "iceberg.rest-catalog.nested-namespace-enabled" = 'true',
        "iceberg.unique-table-location" = 'true',
        "fs.azure.enabled" = 'true',
        "azure.auth-type" = 'OAUTH',
        "azure.oauth.client-id" = '<Client-ID for an Application with Storage Account access>',
        "azure.oauth.secret" = '<Client-Secret>',
        "azure.oauth.tenant-id" = '<Tenant-ID>',
        "azure.oauth.endpoint" = 'https://login.microsoftonline.com/<Tenant-ID>/v2.0',
        -- Required Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.rest-catalog.security" = 'OAUTH2',
        "iceberg.rest-catalog.oauth2.credential" = '<Client-ID>:<Client-Secret>', -- Client-ID used to access Lakekeeper. Typically different to `azure.oauth.client-id`.
        "iceberg.rest-catalog.oauth2.server-uri" = '<Token Endpoint of your IdP, i.e. http://keycloak:8080/realms/iceberg/protocol/openid-connect/token>',
        -- Optional Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.rest-catalog.oauth2.scope" = '<Scopes to request from the IdP, i.e. lakekeeper>'
    )
    ```

=== "GCS"

    Trino supports vended-credentials from Iceberg REST Catalogs for GCS, so that no GCS credentials are required when creating the Catalog.

    Please find additional configuration Options in the [Trino docs](https://trino.io/docs/current/object-storage/file-system-gcs.html).


    ```sql
    CREATE CATALOG lakekeeper USING iceberg
    WITH (
        "iceberg.catalog.type" = 'rest',
        "iceberg.rest-catalog.uri" = '<Lakekeeper Catalog URI, i.e. http://localhost:8181/catalog>',
        "iceberg.rest-catalog.warehouse" = '<Name of the Warehouse in Lakekeeper>',
        "iceberg.rest-catalog.nested-namespace-enabled" = 'true',
        "iceberg.unique-table-location" = 'true',
        "fs.gcs.enabled" = 'true',
        "gcs.project-id" = '<Identifier for the project on Google Cloud Storage>',
        "gcs.json-key" = '<Your Google Cloud service account key in JSON format>',
        -- Required Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.rest-catalog.security" = 'OAUTH2',
        "iceberg.rest-catalog.oauth2.credential" = '<Client-ID>:<Client-Secret>', -- Client-ID used to access Lakekeeper. Typically different to `azure.oauth.client-id`.
        "iceberg.rest-catalog.oauth2.server-uri" = '<Token Endpoint of your IdP, i.e. http://keycloak:8080/realms/iceberg/protocol/openid-connect/token>',
        -- Optional Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.rest-catalog.oauth2.scope" = '<Scopes to request from the IdP, i.e. lakekeeper>'
    )
    ```

## Starburst { .engine data-icon="starburst" }

If [Soft-Deletion](./concepts.md#soft-deletion) is enabled in Lakekeeper, make sure to set `"iceberg.unique-table-location" = 'true'`, to ensure that tables can be recreated in new locations while their dropped counterparts are waiting for expiration.

As Lakekeeper supports nesting of namespaces, we recommend to set `"iceberg.rest-catalog.nested-namespace-enabled" = 'true'`.

Basic setup in Starburst:

=== "S3-Compatible"

    Starburst supports vended-credentials from Iceberg REST Catalogs for S3, so that no S3 credentials are required when creating the Catalog.

    Please find additional configuration Options in the [Starburst docs](https://docs.starburst.io/latest/object-storage/file-system-s3.html).    

    ```sql
    CREATE CATALOG lakekeeper USING iceberg
    WITH (
        "iceberg.catalog.type" = 'rest',
        "iceberg.rest-catalog.uri" = '<Lakekeeper Catalog URI, i.e. http://localhost:8181/catalog>',
        "iceberg.rest-catalog.warehouse" = '<Name of the Warehouse in Lakekeeper>',
        "iceberg.rest-catalog.nested-namespace-enabled" = 'true',
        "iceberg.rest-catalog.vended-credentials-enabled" = 'true',
        "iceberg.unique-table-location" = 'true',
        "s3.region" = '<AWS Region to use. For S3-compatible storage use a non-existent AWS region, such as local>',
        "fs.s3.enabled" = 'true'
        -- Required for some S3-compatible storages:
        "s3.path-style-access" = 'true',
        "s3.endpoint" = '<Custom S3 endpoint>',
        -- Required Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.rest-catalog.security" = 'OAUTH2',
        "iceberg.rest-catalog.oauth2.credential" = '<Client-ID>:<Client-Secret>',
        "iceberg.rest-catalog.oauth2.server-uri" = '<Token Endpoint of your IdP, i.e. http://keycloak:8080/realms/iceberg/protocol/openid-connect/token>',
        -- Optional Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.rest-catalog.oauth2.scope" = '<Scopes to request from the IdP, i.e. lakekeeper>'
    )
    ```

=== "Azure"

    Starburst supports vended-credentials from Iceberg REST Catalogs for Azure, so that no Storage Account credentials are required when creating the Catalog.

    Please find additional configuration Options in the [Starburst docs](https://docs.starburst.io/latest/object-storage/file-system-azure.html).

    ```sql
    CREATE CATALOG lakekeeper USING iceberg
    WITH (
        "iceberg.catalog.type" = 'rest',
        "iceberg.rest-catalog.uri" = '<Lakekeeper Catalog URI, i.e. http://localhost:8181/catalog>',
        "iceberg.rest-catalog.warehouse" = '<Name of the Warehouse in Lakekeeper>',
        "iceberg.rest-catalog.nested-namespace-enabled" = 'true',
        "iceberg.unique-table-location" = 'true',
        "fs.azure.enabled" = 'true',
        "azure.auth-type" = 'OAUTH',
        "azure.oauth.client-id" = '<Client-ID for an Application with Storage Account access>',
        "azure.oauth.secret" = '<Client-Secret>',
        "azure.oauth.tenant-id" = '<Tenant-ID>',
        "azure.oauth.endpoint" = 'https://login.microsoftonline.com/<Tenant-ID>/v2.0',
        -- Required Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.rest-catalog.security" = 'OAUTH2',
        "iceberg.rest-catalog.oauth2.credential" = '<Client-ID>:<Client-Secret>', -- Client-ID used to access Lakekeeper. Typically different to `azure.oauth.client-id`.
        "iceberg.rest-catalog.oauth2.server-uri" = '<Token Endpoint of your IdP, i.e. http://keycloak:8080/realms/iceberg/protocol/openid-connect/token>',
        -- Optional Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.rest-catalog.oauth2.scope" = '<Scopes to request from the IdP, i.e. lakekeeper>'
    )
    ```

=== "GCS"

    Starburst supports vended-credentials from Iceberg REST Catalogs for GCS, so that no GCS credentials are required when creating the Catalog.

    Please find additional configuration Options in the [Starburst docs](https://docs.starburst.io/latest/object-storage/file-system-gcs.html).


    ```sql
    CREATE CATALOG lakekeeper USING iceberg
    WITH (
        "iceberg.catalog.type" = 'rest',
        "iceberg.rest-catalog.uri" = '<Lakekeeper Catalog URI, i.e. http://localhost:8181/catalog>',
        "iceberg.rest-catalog.warehouse" = '<Name of the Warehouse in Lakekeeper>',
        "iceberg.rest-catalog.nested-namespace-enabled" = 'true',
        "iceberg.unique-table-location" = 'true',
        "fs.gcs.enabled" = 'true',
        "gcs.project-id" = '<Identifier for the project on Google Cloud Storage>',
        "gcs.json-key" = '<Your Google Cloud service account key in JSON format>',
        -- Required Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.rest-catalog.security" = 'OAUTH2',
        "iceberg.rest-catalog.oauth2.credential" = '<Client-ID>:<Client-Secret>', -- Client-ID used to access Lakekeeper. Typically different to `azure.oauth.client-id`.
        "iceberg.rest-catalog.oauth2.server-uri" = '<Token Endpoint of your IdP, i.e. http://keycloak:8080/realms/iceberg/protocol/openid-connect/token>',
        -- Optional Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.rest-catalog.oauth2.scope" = '<Scopes to request from the IdP, i.e. lakekeeper>'
    )
    ```

## Spark { .engine data-icon="spark" }

The following docker compose examples are available for spark:

- [`Minimal`](https://github.com/lakekeeper/lakekeeper/tree/main/examples/minimal): No authentication
- [`Access-Control-Simple`](https://github.com/lakekeeper/lakekeeper/tree/main/examples/access-control-simple): Lakekeeper secured with OAuth2, single technical User for spark

Basic setup in spark:

=== "S3-Compatible / Azure / GCS"

    Spark supports credential vending for all storage types, so that no credentials need to be specified in spark when creating the catalog.

    ```python
    import pyspark
    import pyspark.sql

    pyspark_version = pyspark.__version__
    pyspark_version = ".".join(pyspark_version.split(".")[:2]) # Strip patch version
    iceberg_version = "1.10.1"

    # Disable the jars which are not needed
    spark_jars_packages = (
        f"org.apache.iceberg:iceberg-spark-runtime-{pyspark_version}_2.12:{iceberg_version},"
        f"org.apache.iceberg:iceberg-aws-bundle:{iceberg_version},"
        f"org.apache.iceberg:iceberg-azure-bundle:{iceberg_version},"
        f"org.apache.iceberg:iceberg-gcp-bundle:{iceberg_version}"
    )

    catalog_name = "lakekeeper"
    configuration = {
        "spark.jars.packages": spark_jars_packages,
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.defaultCatalog": catalog_name,
        f"spark.sql.catalog.{catalog_name}": "org.apache.iceberg.spark.SparkCatalog",
        f"spark.sql.catalog.{catalog_name}.catalog-impl": "org.apache.iceberg.rest.RESTCatalog",
        f"spark.sql.catalog.{catalog_name}.uri": "<Lakekeeper Catalog URI, i.e. http://localhost:8181/catalog>",
        # Required Parameters if OAuth2 authentication is enabled for Lakekeeper:
        f"spark.sql.catalog.{catalog_name}.credential": "<Client-ID>:<Client-Secret>", # Client-ID used to access Lakekeeper
        f"spark.sql.catalog.{catalog_name}.oauth2-server-uri": "<Token Endpoint of your IdP, i.e. http://keycloak:8080/realms/iceberg/protocol/openid-connect/token>",
        f"spark.sql.catalog.{catalog_name}.warehouse": "<Name of the Warehouse in Lakekeeper>",
        # Optional Parameters if OAuth2 authentication is enabled for Lakekeeper:
        f"spark.sql.catalog.{catalog_name}.scope": "<Scopes to request from the IdP, i.e. lakekeeper>",
        # Optional Parameter to configure which kind of vended-credential to use for S3:
        f"spark.sql.catalog.{catalog_name}.header.X-Iceberg-Access-Delegation": "vended-credentials" # Alternatively "remote-signing"
    }

    spark_conf = pyspark.SparkConf().setMaster("local[*]")

    for k, v in configuration.items():
        spark_conf = spark_conf.set(k, v)
    
    spark = pyspark.sql.SparkSession.builder.config(conf=spark_conf).getOrCreate()
    spark.sql(f"USE {catalog_name}")
    ```

    With Iceberg 1.12 and newer, also set `spark.sql.catalog.<catalog-name>.rest-catalog-purge` to `true`, so that Lakekeeper handles `DROP TABLE … PURGE`. See [Spark and `DROP TABLE … PURGE`](./concepts.md#spark-and-drop-table-purge).

## PyIceberg { .engine data-icon="python" }

```python
import pyiceberg.catalog
import pyiceberg.catalog.rest
import pyiceberg.typedef

catalog = pyiceberg.catalog.rest.RestCatalog(
    name="my_catalog_name",
    uri="<Lakekeeper Catalog URI, i.e. http://localhost:8181/catalog>",
    warehouse="<Name of the Warehouse in Lakekeeper>",
    #  Required Parameters if OAuth2 authentication is enabled for Lakekeeper:
    credential="<Client-ID>:<Client-Secret>",
    **{
        "oauth2-server-uri": "http://localhost:30080/realms/<keycloak realm name>/protocol/openid-connect/token"
    },
    # Optional Parameters if OAuth2 authentication is enabled for Lakekeeper:
    scope="<Scopes to request from the IdP, i.e. lakekeeper>",
)

print(catalog.list_namespaces())
```

## AWS Athena (Spark) { .engine data-icon="athena" }

Amazon Athena is a serverless query service that allows you to use SQL or PySpark to query data in Lakekeeper without provisioning infrastructure. The following steps demonstrate how to connect Athena PySpark with Lakekeeper.

**1. Create an Apache Spark workgroup in the AWS Athena console:**

- Go to the Athena console > Administration > Workgroups
- Create a workgroup with Apache Spark as the analytics engine

**2. Create a new PySpark notebook:**

- Give your notebook a name
- Select your Spark workgroup
- Configure JSON properties with Lakekeeper catalog settings

    ```json
    {
        "spark.sql.catalog.lakekeeper": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lakekeeper.type": "rest",
        "spark.sql.catalog.lakekeeper.uri": "<Lakekeeper Catalog URI>",
        "spark.sql.catalog.lakekeeper.warehouse": "<Name of the Warehouse in Lakekeeper>",
        "spark.sql.defaultCatalog": "lakekeeper",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lakekeeper.credential": "<Client-ID>:<Client-Secret>", 
        "spark.sql.catalog.lakekeeper.oauth2-server-uri": "<Token Endpoint of your IdP>"
    }
    ```

**3. Verify the connection in your notebook:**

```python
# Verify connectivity to your Lakekeeper catalog
spark.sql("select count(*) from lakekeeper.<namespace>.<table>").show()
```

Amazon Athena has Iceberg pre-installed, so no additional package installations are required.

## Starrocks { .engine data-icon="starrocks" }

Starrocks is improving the Iceberg REST support quickly. This guide is written for Starrocks 3.3, which does not support vended-credentials for AWS S3 with custom endpoints.

The following docker compose examples are available for starrocks:

- [`Minimal`](https://github.com/lakekeeper/lakekeeper/tree/main/examples/minimal): No authentication
- [`Access-Control`](https://github.com/lakekeeper/lakekeeper/tree/main/examples/access-control): Lakekeeper secured with OAuth2, single technical user for starrocks

**Note:** If you are using an IdP like Keycloak, in order for Starrocks to be able to authenticate with Lakekeeper you must ensure the client you are connecting to has "Standard Token Exchange" (or equivalent) enabled. Otherwise Starrocks will be unable to refresh access tokens and you will get authentication errors when the initial access token created by the `CREATE EXTERNAL CATALOG` command expires.

=== "S3-Compatible"

    ```sql
    CREATE EXTERNAL CATALOG rest_catalog
    PROPERTIES
    (
        "type" = "iceberg",
        "iceberg.catalog.type" = "rest",
        "iceberg.catalog.uri" = "<Lakekeeper Catalog URI, i.e. http://localhost:8181/catalog>",
        "iceberg.catalog.warehouse" = "<Name of the Warehouse in Lakekeeper>",
        -- Required Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.catalog.security" = "OAUTH2",
        "iceberg.catalog.oauth2-server-uri" = "<Token Endpoint of your IdP, i.e. http://keycloak:8080/realms/iceberg/protocol/openid-connect/token>",
        "iceberg.catalog.credential" = "<Client-ID>:<Client-Secret>",
        -- Optional Parameters if OAuth2 authentication is enabled for Lakekeeper:
        "iceberg.catalog.scope" = "<Scopes to request from the IdP, i.e. lakekeeper>",
        -- S3 specific configuration, probably not required anymore in version 3.4.1 and newer.
        "aws.s3.region" = "<AWS Region to use. For S3-compatible storage use a non-existent AWS region, such as local>",
        "aws.s3.access_key" = "<S3 Access Key>",
        "aws.s3.secret_key" = "<S3 Secret Access Key>",
        -- Required for some S3-compatible storages:
        "aws.s3.endpoint" = "<Custom S3 endpoint>",
        "aws.s3.enable_path_style_access" = "true"
    )

    -- You must set your catalog in the current session before you can query Iceberg data
    SET CATALOG rest_catalog;

    -- Starrocks uses MySQL compatible terminology. This is equivalent to Namespaces
    SHOW DATABASES;

    -- Starrocks will let you create resources in Lakekeeper
    CREATE DATABASE testing;

    -- You must use your namespace like a SQL database
    USE `testing`;

    -- In this case Tables is the same between MySQL and Iceberg.
    SHOW TABLES;

    -- You can also create tables, INSERT INTO them, and query them just like you would any other SQL database.
    ```

## OLake Go { #olake .engine data-icon="olake" }

[OLake Go](https://olake.io/) is an open-source tool for replicating databases to Apache Iceberg or data lakehouses. OLake Go has a dedicated `lakekeeper` catalog type. For S3 warehouses with STS enabled, OLake Go uses the credentials that Lakekeeper vends, so it needs no storage credentials of its own.

For a hands-on setup, the [OLake Go quickstart](https://olake.io/docs/getting-started/quickstart) starts the OLake UI with Docker Compose.

Configure Lakekeeper as the destination in the OLake UI, or in the `destination.json` file of the OLake CLI. `iceberg_s3_path` holds the name of the Lakekeeper warehouse. For a warehouse outside the default project, use the `<project-id>/<warehouse-name>` form:

=== "Without Authentication"

    ```json
    {
      "type": "ICEBERG",
      "writer": {
        "catalog_type": "lakekeeper",
        "rest_auth_type": "none",
        "rest_catalog_url": "<Lakekeeper Catalog URI, i.e. http://lakekeeper:8181/catalog>",
        "iceberg_s3_path": "<Name of the Warehouse in Lakekeeper>"
      }
    }
    ```

=== "OAuth2"

    ```json
    {
      "type": "ICEBERG",
      "writer": {
        "catalog_type": "lakekeeper",
        "rest_auth_type": "oauth2",
        "rest_catalog_url": "<Lakekeeper Catalog URI, i.e. http://lakekeeper:8181/catalog>",
        "iceberg_s3_path": "<Name of the Warehouse in Lakekeeper>",
        "oauth2_uri": "<Token Endpoint of your IdP, i.e. http://keycloak:8080/realms/iceberg/protocol/openid-connect/token>",
        "credential": "<Client-ID>:<Client-Secret>",
        "scope": "<Scopes to request from the IdP, i.e. lakekeeper>"
      }
    }
    ```

=== "Token"

    ```json
    {
      "type": "ICEBERG",
      "writer": {
        "catalog_type": "lakekeeper",
        "rest_auth_type": "token",
        "rest_catalog_url": "<Lakekeeper Catalog URI, i.e. http://lakekeeper:8181/catalog>",
        "iceberg_s3_path": "<Name of the Warehouse in Lakekeeper>",
        "token": "<Access token for Lakekeeper>"
      }
    }
    ```

When running OLake with Docker Compose, `localhost` resolves to the OLake container, not a separate Lakekeeper service. Use the Lakekeeper service hostname reachable from the OLake container, and make sure both services are on the same Docker network.

The OLake UI asks for the same settings. For all options, see the [OLake Go Lakekeeper documentation](https://olake.io/docs/writers/iceberg/catalog/rest?rest-catalog=lakekeeper).

## RisingWave { .engine data-icon="risingwave" }

[RisingWave](https://www.risingwave.com/) is a distributed SQL streaming database that is wire-compatible with PostgreSQL, designed for real-time data ingestion, processing, and querying. Unlike many other query engines that use a `CATALOG` abstraction, RisingWave connects to Lakekeeper through a `CONNECTION` object, which allows it to use Iceberg tables for sources, sinks, and internal tables.

For a hands-on example, a Docker Compose setup is available in the [RisingWave repository](https://github.com/risingwavelabs/risingwave). You can find detailed deployment instructions in the [official RisingWave documentation](https://docs.risingwave.com/iceberg/catalogs/lakekeeper#deploy-with-docker).

Once you have both services running, you can create a `CONNECTION` in RisingWave to connect to Lakekeeper. The following is an example configuration. As parameters may change over time, please refer to the [official RisingWave documentation](https://docs.risingwave.com/iceberg/catalogs/lakekeeper) for the most up-to-date and complete configuration options.

```sql
CREATE CONNECTION lakekeeper_catalog_conn
WITH (
    type = 'iceberg',
    catalog.type = 'rest',
    catalog.uri = 'http://lakekeeper:8181/catalog/',
    warehouse.path = 'risingwave-warehouse',
    s3.access.key = 'hummockadmin',
    s3.secret.key = 'hummockadmin',
    s3.path.style.access = 'true',
    s3.endpoint = 'http://minio-0:9301',
    s3.region = 'us-east-1'
);
```

After creating the connection, you must set it as the default for your session to create and query internal Iceberg tables. The `SET` command applies the change to the current session only, while `ALTER SYSTEM` makes it persistent across restarts.

```sql
-- Set for the current session
SET iceberg_engine_connection = 'public.lakekeeper_catalog_conn';

-- Set persistent for the system
ALTER SYSTEM SET iceberg_engine_connection = 'public.lakekeeper_catalog_conn';
```

## Apache Fluss { .engine data-icon="fluss" }

[Apache Fluss](https://fluss.apache.org/) is a streaming storage system that can tier streaming data into Iceberg tables via its [Streaming Lakehouse](https://fluss.apache.org/docs/streaming-lakehouse/overview/) feature. Lakekeeper can be used as the Iceberg REST catalog for this tiering, so that tiered data is immediately queryable by any Iceberg-compatible engine through Lakekeeper. For details on how Fluss integrates with Iceberg specifically, see the [Fluss Iceberg integration docs](https://fluss.apache.org/docs/streaming-lakehouse/integrate-data-lakes/iceberg/).

To point Fluss at Lakekeeper, set the following properties in `server.yaml`. Fluss strips the `datalake.iceberg.` prefix and passes the remainder as native Iceberg REST catalog properties. The snippet below assumes Lakekeeper is running without authentication; if authentication is enabled, additional properties need to be set (see f. ex. [Spark](#spark)).

```yaml
datalake.format: iceberg
datalake.iceberg.type: rest
datalake.iceberg.uri: http://<lakekeeper-host>:<lakekeeper-port>/catalog
datalake.iceberg.warehouse: <warehouse-name>
```

A Docker Compose example including Fluss, the tiering service, and Lakekeeper is available in the `examples/fluss` directory of the Lakekeeper repository.

## Firebolt { .engine data-icon="firebolt" }

[Firebolt](https://www.firebolt.io/) is a high-performance, scale-out analytical database. [Firebolt Core](https://github.com/firebolt-db/firebolt-core) is the free, self-hosted edition packaged as a single Docker image. Both connect to Lakekeeper through the same `CREATE LOCATION` syntax.

Firebolt supports vended-credentials from Iceberg REST Catalogs for S3, so no S3 credentials need to be configured on Firebolt. This works for both AWS S3 and self-hosted S3-compatible object stores (e.g. MinIO, RustFS).

=== "S3-Compatible"

    ```sql
    CREATE LOCATION lakekeeper
    WITH
        SOURCE = ICEBERG
        CATALOG = REST
        CATALOG_OPTIONS = (
            URL = '<Lakekeeper Catalog URI, i.e. https://lakekeeper.example.com/catalog>'
            WAREHOUSE = '<Name of the Warehouse in Lakekeeper>'
            NAMESPACE = '<Namespace identifier>'
            TABLE = '<Table name>'
        )
        -- Required Parameters if OAuth2 authentication is enabled for Lakekeeper:
        CREDENTIALS = (
            OAUTH_CLIENT_ID = '<Client-ID>'
            OAUTH_CLIENT_SECRET = '<Client-Secret>'
            OAUTH_SERVER_URL = '<Token Endpoint of your IdP, i.e. https://keycloak.example.com/realms/iceberg/protocol/openid-connect/token>'
            -- Optional:
            OAUTH_SCOPE = '<Scopes to request from the IdP, i.e. lakekeeper>'
        );

    -- Read the table
    SELECT * FROM READ_ICEBERG(LOCATION => 'lakekeeper');
    ```

Refer to the [Firebolt CREATE LOCATION (Iceberg) docs](https://docs.firebolt.io/reference-sql/commands/data-definition/create-location-iceberg) for additional options.
