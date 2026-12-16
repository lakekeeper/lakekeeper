import time
import urllib.parse
import uuid

import boto3
import botocore.config
import conftest
import fsspec
import pandas as pd
import pyiceberg.exceptions
import pyiceberg.io as io
import pytest
import requests


def test_create_namespace(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_create_namespace_spark")
    assert (
        "test_create_namespace_spark",
    ) in warehouse.pyiceberg_catalog.list_namespaces()


def test_list_namespaces(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_list_namespaces_spark_1")
    spark.sql("CREATE NAMESPACE test_list_namespaces_spark_2")
    pdf = spark.sql("SHOW NAMESPACES").toPandas()
    assert "test_list_namespaces_spark_1" in pdf["namespace"].values
    assert "test_list_namespaces_spark_2" in pdf["namespace"].values


def test_namespace_create_if_not_exists(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_namespace_create_if_not_exists")
    try:
        spark.sql("CREATE NAMESPACE test_namespace_create_if_not_exists")
    except Exception as e:
        assert "SCHEMA_ALREADY_EXISTS" in str(e)

    spark.sql("CREATE NAMESPACE IF NOT EXISTS test_namespace_create_if_not_exists")


def test_drop_namespace(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_drop_namespace")
    assert ("test_drop_namespace",) in warehouse.pyiceberg_catalog.list_namespaces()
    spark.sql("DROP NAMESPACE test_drop_namespace")
    assert ("test_drop_namespace",) not in warehouse.pyiceberg_catalog.list_namespaces()


def test_create_table(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_create_table_spark")
    spark.sql(
        "CREATE TABLE test_create_table_spark.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    loaded_table = warehouse.pyiceberg_catalog.load_table(
        ("test_create_table_spark", "my_table")
    )
    assert len(loaded_table.schema().fields) == 3


def test_create_table_with_data(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_create_table_pyspark")
    data = pd.DataFrame([[1, "a-string", 2.2]], columns=["id", "strings", "floats"])
    sdf = spark.createDataFrame(data)
    sdf.writeTo(f"test_create_table_pyspark.my_table").createOrReplace()


def test_replace_table(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_replace_table_pyspark")
    data = pd.DataFrame([[1, "a-string", 2.2]], columns=["id", "strings", "floats"])
    sdf = spark.createDataFrame(data)
    sdf.writeTo(f"test_replace_table_pyspark.my_table").createOrReplace()
    sdf.writeTo(f"test_replace_table_pyspark.my_table").createOrReplace()


def test_create_view(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_create_view")
    spark.sql(
        "CREATE TABLE test_create_view.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(
        "CREATE VIEW test_create_view.my_view AS SELECT my_ints, my_floats FROM test_create_view.my_table"
    )
    spark.sql("SELECT * from test_create_view.my_view")


def test_create_replace_view(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_create_replace_view_spark")
    spark.sql(
        "CREATE TABLE test_create_replace_view_spark.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(
        "CREATE VIEW test_create_replace_view_spark.my_view AS SELECT my_ints, my_floats FROM test_create_replace_view_spark.my_table"
    )

    df = spark.sql("SELECT * from test_create_replace_view_spark.my_view").toPandas()
    assert list(df.columns) == ["my_ints", "my_floats"]
    spark.sql(
        "CREATE OR REPLACE VIEW test_create_replace_view_spark.my_view AS SELECT my_floats, my_ints FROM test_create_replace_view_spark.my_table"
    )
    df = spark.sql("SELECT * from test_create_replace_view_spark.my_view").toPandas()
    assert list(df.columns) == ["my_floats", "my_ints"]


def test_rename_view(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_rename_view_spark")
    spark.sql(
        "CREATE TABLE test_rename_view_spark.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(
        "CREATE VIEW test_rename_view_spark.my_view AS SELECT my_ints, my_floats FROM test_rename_view_spark.my_table"
    )

    spark.sql("SELECT * from test_rename_view_spark.my_view")
    df = spark.sql("SHOW VIEWS IN test_rename_view_spark").toPandas()
    assert df.shape[0] == 1
    assert df["viewName"].values[0] == "my_view"

    spark.sql(
        "ALTER VIEW test_rename_view_spark.my_view RENAME TO test_rename_view_spark.my_view_renamed"
    )
    df = spark.sql("SHOW VIEWS IN test_rename_view_spark").toPandas()
    assert df.shape[0] == 1
    assert df["viewName"].values[0] == "my_view_renamed"


def test_create_drop_view(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_create_drop_view_spark")
    spark.sql(
        "CREATE TABLE test_create_drop_view_spark.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(
        "CREATE VIEW test_create_drop_view_spark.my_view AS SELECT my_ints, my_floats FROM test_create_drop_view_spark.my_table"
    )

    spark.sql("SELECT * from test_create_drop_view_spark.my_view")
    df = spark.sql("SHOW VIEWS IN test_create_drop_view_spark").toPandas()
    assert df.shape[0] == 1

    spark.sql("DROP VIEW test_create_drop_view_spark.my_view")
    df = spark.sql("SHOW VIEWS IN test_create_drop_view_spark").toPandas()
    assert df.shape[0] == 0


def test_view_exists(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_view_exists_spark")
    spark.sql(
        "CREATE TABLE test_view_exists_spark.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(
        "CREATE VIEW IF NOT EXISTS test_view_exists_spark.my_view AS SELECT my_ints, my_floats FROM test_view_exists_spark.my_table"
    )
    assert spark.sql("SHOW VIEWS IN test_view_exists_spark").toPandas().shape[0] == 1

    spark.sql(
        "CREATE VIEW IF NOT EXISTS test_view_exists_spark.my_view AS SELECT my_ints, my_floats FROM test_view_exists_spark.my_table"
    )
    assert spark.sql("SHOW VIEWS IN test_view_exists_spark").toPandas().shape[0] == 1


def test_merge_into(spark):
    spark.sql("CREATE NAMESPACE test_merge_into")
    spark.sql(
        "CREATE TABLE test_merge_into.my_table (id INT, strings STRING, floats DOUBLE) USING iceberg"
    )
    spark.sql(
        "INSERT INTO test_merge_into.my_table VALUES (1, 'a-string', 2.2), (2, 'b-string', 3.3)"
    )
    spark.sql(
        "MERGE INTO test_merge_into.my_table USING (SELECT 1 as id, 'c-string' as strings, 4.4 as floats) as new_data ON my_table.id = new_data.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    pdf = (
        spark.sql("SELECT * FROM test_merge_into.my_table").toPandas().sort_values("id")
    )
    assert len(pdf) == 2
    assert pdf["id"].tolist() == [1, 2]
    assert pdf["strings"].tolist() == ["c-string", "b-string"]
    assert pdf["floats"].tolist() == [4.4, 3.3]


def test_drop_table(
    spark,
    warehouse: conftest.Warehouse,
    io_fsspec: fsspec.AbstractFileSystem,
):
    spark.sql("CREATE NAMESPACE test_drop_table")
    spark.sql(
        "CREATE TABLE test_drop_table.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    assert warehouse.pyiceberg_catalog.load_table(("test_drop_table", "my_table"))
    log_entries = spark.sql(
        f"SELECT * FROM test_drop_table.my_table.metadata_log_entries"
    ).toPandas()
    table_location = log_entries.iloc[0, :]["file"].rsplit("/", 2)[0]
    # Check files exist
    if table_location.startswith("s3") or table_location.startswith("abfs"):
        n_files = len([f for f in io_fsspec.ls(table_location)])
        assert io_fsspec.exists(table_location)
        assert n_files > 0
    spark.sql("DROP TABLE test_drop_table.my_table")
    with pytest.raises(Exception) as e:
        warehouse.pyiceberg_catalog.load_table(("test_drop_table", "my_table"))
    # Files should be deleted for managed tables

    if table_location.startswith("s3") or table_location.startswith("abfs"):
        exists = True

        for i in range(15):
            io_fsspec.invalidate_cache()
            time.sleep(1)
            exists = io_fsspec.exists(table_location)
            if not exists:
                break

        assert not exists, (
            f"Table location {table_location} still exists after waiting for {i} seconds"
        )


def test_drop_table_purge_spark(spark, warehouse: conftest.Warehouse, storage_config):
    if storage_config["storage-profile"]["type"] in ("adls", "onelake"):
        # For ADLS / OneLake with vended credentials enabled, Spark tries to
        # refresh the credentials for purge after the table is dropped, which
        # fails as the table no longer exists. Set
        # f"spark.sql.catalog.{catalog_name}.adls.refresh-credentials-enabled":
        # "false" in the catalog session to make client side purge work.
        pytest.skip(
            "ADLS / Onelake currently don't work with spark PURGE and refresh credentials."
        )
    spark.sql("CREATE NAMESPACE test_drop_table_purge_spark")
    spark.sql(
        "CREATE TABLE test_drop_table_purge_spark.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    assert (
        spark.sql("SELECT * FROM test_drop_table_purge_spark.my_table")
        .toPandas()
        .shape[0]
        == 0
    )

    spark.sql("DROP TABLE test_drop_table_purge_spark.my_table PURGE;")
    with pytest.raises(Exception) as e:
        warehouse.pyiceberg_catalog.load_table(
            ("test_drop_table_purge_spark", "my_table")
        )


@pytest.fixture(scope="function")
def hard_delete_warehouse(
    server: conftest.Server, project, storage_config
) -> conftest.Warehouse:
    if storage_config["storage-profile"]["type"] != "s3":
        pytest.skip("S3FileIO batch deletes run against S3 only.")
    test_id = uuid.uuid4().hex
    warehouse_name = f"warehouse-hard-delete-{test_id}"
    # Next to the session warehouse, below the same configured root, so the
    # locations do not overlap.
    root = storage_config["storage-profile"].get("key-prefix", "").rstrip("/")
    root = root.rsplit("/", 1)[0] if "/" in root else ""
    warehouse_id = server.create_warehouse(
        warehouse_name,
        project_id=project,
        storage_config={
            **storage_config,
            "storage-profile": {
                **storage_config["storage-profile"],
                "key-prefix": f"{root}/hard-delete-spark-test/{test_id}".lstrip("/"),
            },
        },
        overrides={"delete-profile": {"type": "hard"}},
    )
    return conftest.Warehouse(
        access_token=server.access_token,
        server=server,
        project_id=project,
        warehouse_id=warehouse_id,
        warehouse_name=warehouse_name,
    )


def test_expire_snapshots_deletes_files_in_several_batches(
    spark, hard_delete_warehouse: conftest.Warehouse, storage_config
):
    # Expiring a snapshot deletes its files on the client, through the table's
    # FileIO, while the table still exists. S3FileIO sends at most 250 keys per
    # batch delete (`s3.delete.batch-size`), all to the same URL, and each batch
    # must be signed for its own body. This test sends batches in two delete
    # calls a few seconds apart: one with 300 files, so two batches, then one
    # more. A client that caches the signature of the first call sends the
    # second batch with it, and the store refuses it.
    for key, value in conftest.spark_catalog_configuration(
        hard_delete_warehouse, storage_config
    ).items():
        spark.conf.set(key, value)
    catalog = hard_delete_warehouse.normalized_catalog_name
    namespace = "test_expire_snapshots_deletes_files_in_several_batches"
    spark.sql(f"CREATE NAMESPACE {catalog}.{namespace}")
    spark.sql(
        f"CREATE TABLE {catalog}.{namespace}.my_table (id BIGINT) USING iceberg "
        "TBLPROPERTIES ('write.distribution-mode'='none')"
    )

    write_and_expire(spark, catalog, f"{namespace}.my_table", 300)
    data_dir = write_and_expire(spark, catalog, f"{namespace}.my_table", 1)

    # Spark logs a failed batch delete and carries on; the deleted file counts
    # above already exclude the failed files. With access keys, also check the
    # storage itself. A system identity cannot list the bucket from here.
    if "aws-access-key-id" in storage_config["storage-credential"]:
        assert s3_files(storage_config, data_dir) == []
    assert spark.sql(f"SELECT * FROM {catalog}.{namespace}.my_table").count() == 0


def write_and_expire(spark, catalog: str, table: str, n_files: int) -> str:
    """Write `n_files` data files to `table` in `catalog`, remove them from the
    current snapshot, expire the snapshot that still references them, and
    return the data directory."""
    # One row per partition and no shuffle: one data file per partition.
    spark.range(0, n_files, 1, n_files).writeTo(f"{catalog}.{table}").append()
    data_files = [
        row.file_path
        for row in spark.sql(f"SELECT file_path FROM {catalog}.{table}.files").collect()
    ]
    assert len(data_files) == n_files
    spark.sql(f"DELETE FROM {catalog}.{table}")
    expire_before = spark.sql(
        "SELECT CAST(current_timestamp() + INTERVAL 1 MINUTE AS STRING)"
    ).collect()[0][0]
    result = spark.sql(
        f"CALL {catalog}.system.expire_snapshots(table => '{table}', "
        f"older_than => TIMESTAMP '{expire_before}', retain_last => 1)"
    ).collect()[0]
    assert result.deleted_data_files_count == n_files
    return data_files[0].rsplit("/", 1)[0] + "/"


def s3_files(storage_config, location: str) -> list[str]:
    """The keys of every object under the `s3://` or `s3a://` `location`, listed with the
    warehouse's own S3 credentials, so the result does not depend on remote
    signing."""
    credential = storage_config["storage-credential"]
    profile = storage_config["storage-profile"]
    s3 = boto3.client(
        "s3",
        aws_access_key_id=credential["aws-access-key-id"],
        aws_secret_access_key=credential["aws-secret-access-key"],
        region_name=profile.get("region"),
        endpoint_url=profile.get("endpoint"),
        config=botocore.config.Config(
            s3={"addressing_style": "path" if profile.get("path-style-access") else "auto"}
        ),
    )
    parsed = urllib.parse.urlparse(location)
    assert parsed.scheme in ("s3", "s3a") and parsed.netloc, f"not an S3 location: {location}"
    bucket, prefix = parsed.netloc, parsed.path.lstrip("/")
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(item["Key"] for item in page.get("Contents", []))
    return sorted(keys)


@pytest.mark.skipif(
    conftest.settings.spark_supports_rest_catalog_purge is not True,
    reason="rest-catalog-purge requires Iceberg 1.12 or newer",
)
def test_drop_table_purge_spark_rest_catalog_purge(
    spark, hard_delete_warehouse: conftest.Warehouse, storage_config
):
    # Without `rest-catalog-purge`, Spark drops the table and then checks
    # whether its metadata file exists. On a hard-delete warehouse with remote
    # signing, the table is gone, so that check cannot be signed and fails.
    if "aws-access-key-id" not in storage_config["storage-credential"]:
        pytest.skip("Listing the table location requires S3 access keys.")
    for key, value in conftest.spark_catalog_configuration(
        hard_delete_warehouse, storage_config
    ).items():
        spark.conf.set(key, value)
    catalog = hard_delete_warehouse.normalized_catalog_name
    spark.conf.set(f"spark.sql.catalog.{catalog}.rest-catalog-purge", "true")
    namespace = "test_drop_table_purge_spark_rest_catalog_purge"
    spark.sql(f"CREATE NAMESPACE {catalog}.{namespace}")
    spark.sql(f"CREATE TABLE {catalog}.{namespace}.my_table (id BIGINT) USING iceberg")
    spark.sql(f"INSERT INTO {catalog}.{namespace}.my_table VALUES (1), (2)")
    location = (
        hard_delete_warehouse.pyiceberg_catalog.load_table((namespace, "my_table"))
        .location()
        .rstrip("/")
        + "/"
    )
    assert s3_files(storage_config, location) != []

    spark.sql(f"DROP TABLE {catalog}.{namespace}.my_table PURGE")

    with pytest.raises(pyiceberg.exceptions.NoSuchTableError):
        hard_delete_warehouse.pyiceberg_catalog.load_table((namespace, "my_table"))
    # Lakekeeper deletes the files in a background task.
    files = s3_files(storage_config, location)
    for _ in range(30):
        if files == []:
            break
        time.sleep(1)
        files = s3_files(storage_config, location)
    assert files == []


def test_drop_table_purge_http(spark, warehouse: conftest.Warehouse, storage_config):
    namespace = "test_drop_table_purge_http"
    spark.sql(f"CREATE NAMESPACE {namespace}")
    dfs = []
    for n in range(2):
        data = pd.DataFrame(
            [[1 + n, "a-string", 2.2 + n]], columns=["id", "strings", "floats"]
        )
        dfs.append(data)
        sdf = spark.createDataFrame(data)
        sdf.writeTo(f"{namespace}.my_table_{n}").create()

    for n, df in enumerate(dfs):
        table = warehouse.pyiceberg_catalog.load_table((namespace, f"my_table_{n}"))
        assert table
        assert table.scan().to_pandas().equals(df)

    drop_table_name = "my_table_0"
    drop_table_and_assert_that_table_is_gone(
        dfs, drop_table_name, namespace, storage_config, warehouse
    )


def drop_table_and_assert_that_table_is_gone(
    dfs, drop_table_name, namespace, storage_config, warehouse
):
    table_0 = warehouse.pyiceberg_catalog.load_table((namespace, drop_table_name))
    purge_uri = (
        warehouse.server.catalog_url.strip("/")
        + "/"
        + "/".join(
            [
                "v1",
                str(warehouse.warehouse_id),
                "namespaces",
                namespace,
                "tables",
                f"{drop_table_name}?purgeRequested=True",
            ]
        )
    )
    requests.delete(
        purge_uri, headers={"Authorization": f"Bearer {warehouse.access_token}"}
    ).raise_for_status()
    with pytest.raises(Exception) as e:
        warehouse.pyiceberg_catalog.load_table((namespace, drop_table_name))
    if storage_config["storage-profile"]["type"] == "s3":
        if "aws-access-key-id" not in storage_config["storage-credential"]:
            pytest.skip(
                "S3 purge test requires s3 credentials to be set in the storage profile."
            )
        # We use s3 credentials from the config, as fileio configured for
        # remote signing can't work after the table is deleted. We want to check
        # that the location is deleted after the table is purged.
        properties = dict()
        properties["s3.access-key-id"] = storage_config["storage-credential"][
            "aws-access-key-id"
        ]
        properties["s3.secret-access-key"] = storage_config["storage-credential"][
            "aws-secret-access-key"
        ]
        if "endpoint" in storage_config["storage-profile"]:
            properties["s3.endpoint"] = storage_config["storage-profile"]["endpoint"]
        if "region" in storage_config["storage-profile"]:
            properties["s3.region"] = storage_config["storage-profile"]["region"]
    else:
        properties = table_0.io.properties
    file_io = io._infer_file_io_from_scheme(table_0.location(), properties)
    # On filesystems with hierarchies like HDFS and ADLS/Onelake we might leave
    # empty directories. This is a known issue:
    # https://github.com/lakekeeper/lakekeeper/issues/1064
    location = table_0.location().rstrip("/") + "/"
    inp = file_io.new_input(location)
    if storage_config["storage-profile"]["type"] not in ("adls", "onelake"):
        # The purge runs as a background task. Its duration depends on the
        # server: an emulated architecture takes several times longer.
        deadline = time.monotonic() + 60
        while inp.exists() and time.monotonic() < deadline:
            time.sleep(1)
        assert not inp.exists(), f"Table location {location} still exists"
    tables = warehouse.pyiceberg_catalog.list_tables(namespace)
    assert len(tables) == 1
    for n, ((_, table), df) in enumerate(zip(sorted(tables), dfs[1:]), 1):
        assert table == f"my_table_{n}"
        table = warehouse.pyiceberg_catalog.load_table((namespace, table))
        assert table.scan().to_pandas().equals(df)
        purge_uri = (
            warehouse.server.catalog_url.strip("/")
            + "/"
            + "/".join(
                [
                    "v1",
                    str(warehouse.warehouse_id),
                    "namespaces",
                    namespace,
                    "tables",
                    f"my_table_{n}?purgeRequested=True",
                ]
            )
        )
        requests.delete(
            purge_uri, headers={"Authorization": f"Bearer {warehouse.access_token}"}
        ).raise_for_status()
        time.sleep(5)


def test_undrop_table_purge_http(spark, warehouse: conftest.Warehouse, storage_config):
    namespace = "test_undrop_table_purge_http"
    spark.sql(f"CREATE NAMESPACE {namespace}")
    dfs = []
    for n in range(2):
        data = pd.DataFrame(
            [[1 + n, "a-string", 2.2 + n]], columns=["id", "strings", "floats"]
        )
        dfs.append(data)
        sdf = spark.createDataFrame(data)
        sdf.writeTo(f"{namespace}.my_table_{n}").create()

    for n, df in enumerate(dfs):
        table = warehouse.pyiceberg_catalog.load_table((namespace, f"my_table_{n}"))
        assert table
        assert table.scan().to_pandas().equals(df)

    table_0 = warehouse.pyiceberg_catalog.load_table((namespace, "my_table_0"))

    purge_uri = (
        warehouse.server.catalog_url.strip("/")
        + "/"
        + "/".join(
            [
                "v1",
                str(warehouse.warehouse_id),
                "namespaces",
                namespace,
                "tables",
                "my_table_0?purgeRequested=True",
            ]
        )
    )
    requests.delete(
        purge_uri, headers={"Authorization": f"Bearer {warehouse.access_token}"}
    ).raise_for_status()
    with pytest.raises(Exception) as e:
        warehouse.pyiceberg_catalog.load_table((namespace, "my_table_0"))

    undrop_table(table_0, warehouse)

    tables = warehouse.pyiceberg_catalog.list_tables(namespace)

    assert len(tables) == 2
    for n, ((_, table), df) in enumerate(zip(sorted(tables), dfs)):
        assert table == f"my_table_{n}"
        table = warehouse.pyiceberg_catalog.load_table((namespace, table))
        assert table.scan().to_pandas().equals(df)


def undrop_table(table_0, warehouse):
    undrop_uri = (
        warehouse.server.management_url.strip("/")
        + "/"
        + "/".join(
            [
                "v1",
                "warehouse",
                str(warehouse.warehouse_id),
                "deleted-tabulars",
                "undrop",
            ]
        )
    )
    resp = requests.post(
        undrop_uri,
        json={"targets": [{"type": "table", "id": str(table_0.metadata.table_uuid)}]},
        headers={"Authorization": f"Bearer {warehouse.access_token}"},
    )
    resp.raise_for_status()


def test_undropped_table_can_be_purged_again_http(
    spark, warehouse: conftest.Warehouse, storage_config
):
    namespace = "test_undropped_table_can_be_purged_again_http"
    spark.sql(f"CREATE NAMESPACE {namespace}")
    dfs = []
    for n in range(2):
        data = pd.DataFrame(
            [[1 + n, "a-string", 2.2 + n]], columns=["id", "strings", "floats"]
        )
        dfs.append(data)
        sdf = spark.createDataFrame(data)
        sdf.writeTo(f"{namespace}.my_table_{n}").create()

    for n, df in enumerate(dfs):
        table = warehouse.pyiceberg_catalog.load_table((namespace, f"my_table_{n}"))
        assert table
        assert table.scan().to_pandas().equals(df)

    drop_table = "my_table_0"
    table_0 = warehouse.pyiceberg_catalog.load_table((namespace, drop_table))

    purge_uri = (
        warehouse.server.catalog_url.strip("/")
        + "/"
        + "/".join(
            [
                "v1",
                str(warehouse.warehouse_id),
                "namespaces",
                namespace,
                "tables",
                f"{drop_table}?purgeRequested=True",
            ]
        )
    )
    requests.delete(
        purge_uri, headers={"Authorization": f"Bearer {warehouse.access_token}"}
    ).raise_for_status()
    with pytest.raises(Exception) as e:
        warehouse.pyiceberg_catalog.load_table((namespace, drop_table))

    undrop_table(table_0, warehouse)

    tables = warehouse.pyiceberg_catalog.list_tables(namespace)

    assert len(tables) == 2
    for n, ((_, table), df) in enumerate(zip(sorted(tables), dfs)):
        assert table == f"my_table_{n}"
        table = warehouse.pyiceberg_catalog.load_table((namespace, table))
        assert table.scan().to_pandas().equals(df)
    drop_table_and_assert_that_table_is_gone(
        dfs, drop_table, namespace, storage_config, warehouse
    )


def test_query_empty_table(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_query_empty_table")
    spark.sql(
        "CREATE TABLE test_query_empty_table.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    pdf = spark.sql("SELECT * FROM test_query_empty_table.my_table").toPandas()
    assert pdf.empty
    assert len(pdf.columns) == 3


def test_table_properties(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_table_properties")
    spark.sql(
        "CREATE TABLE test_table_properties.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(
        "ALTER TABLE test_table_properties.my_table SET TBLPROPERTIES ('key1'='value1', 'key2'='value2', 'write.metadata.metrics.max-inferred-column-defaults' = 100)"
    )
    pdf = (
        spark.sql("SHOW TBLPROPERTIES test_table_properties.my_table")
        .toPandas()
        .set_index("key")
    )
    assert pdf.loc["key1"]["value"] == "value1"
    assert pdf.loc["key2"]["value"] == "value2"
    assert (
        pdf.loc["write.metadata.metrics.max-inferred-column-defaults"]["value"] == "100"
    )


def test_write_read_table(spark):
    spark.sql("CREATE NAMESPACE test_write_read_table")
    spark.sql(
        "CREATE TABLE test_write_read_table.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(
        "INSERT INTO test_write_read_table.my_table VALUES (1, 1.2, 'foo'), (2, 2.2, 'bar')"
    )

    pdf = spark.sql("SELECT * FROM test_write_read_table.my_table").toPandas()
    assert len(pdf) == 2
    assert pdf["my_ints"].tolist() == [1, 2]
    assert pdf["my_floats"].tolist() == [1.2, 2.2]
    assert pdf["strings"].tolist() == ["foo", "bar"]


def test_list_tables(spark, warehouse: conftest.Warehouse):
    spark.sql("CREATE NAMESPACE test_list_tables")
    spark.sql(
        "CREATE TABLE test_list_tables.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    pdf = spark.sql("SHOW TABLES IN test_list_tables").toPandas()
    assert len(pdf) == 1
    assert pdf["tableName"].values[0] == "my_table"


def test_single_partition_table(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg PARTITIONED BY (my_ints)"
    )
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo'), (2, 2.2, 'bar')"
    )
    pdf = spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table").toPandas()
    assert len(pdf) == 2
    assert pdf["my_ints"].tolist() == [1, 2]
    assert pdf["my_floats"].tolist() == [1.2, 2.2]
    assert pdf["strings"].tolist() == ["foo", "bar"]
    partitions = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table.partitions"
    ).toPandas()
    assert len(partitions) == 2


def test_partition_with_space_in_column_name(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, `my floats` DOUBLE, strings STRING) USING iceberg PARTITIONED BY (`my floats`)"
    )
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo'), (2, 2.2, 'bar')"
    )


def test_partition_with_special_chars_in_name(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, `m/y fl !? -_ä oats` DOUBLE, strings STRING) USING iceberg PARTITIONED BY (`m/y fl !? -_ä oats`)"
    )
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo'), (2, 2.2, 'bar')"
    )


def test_change_partitioning(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg PARTITIONED BY (my_ints)"
    )
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo'), (2, 2.2, 'bar')"
    )
    spark.sql(
        f"ALTER TABLE {namespace.spark_name}.my_table DROP PARTITION FIELD my_ints"
    )

    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (3, 3.2, 'baz')")
    pdf = (
        spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table")
        .toPandas()
        .sort_values(by="my_ints")
    )
    assert len(pdf) == 3
    assert pdf["my_ints"].tolist() == [1, 2, 3]
    assert pdf["my_floats"].tolist() == [1.2, 2.2, 3.2]
    assert pdf["strings"].tolist() == ["foo", "bar", "baz"]
    partitions = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table.partitions"
    ).toPandas()
    assert len(partitions) == 3


def test_partition_bucket(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg PARTITIONED BY (bucket(16, my_ints))"
    )
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo'), (2, 2.2, 'bar')"
    )
    pdf = spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table").toPandas()
    assert len(pdf) == 2


def test_alter_schema(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo')")
    spark.sql(f"ALTER TABLE {namespace.spark_name}.my_table ADD COLUMN my_bool BOOLEAN")
    spark.sql(f"ALTER TABLE {namespace.spark_name}.my_table DROP COLUMN my_ints")

    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (1.2, 'bar', true)")
    pdf = spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table").toPandas()
    assert len(pdf) == 2


def test_alter_partitioning(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo'), (2, 2.2, 'bar')"
    )
    spark.sql(
        f"ALTER TABLE {namespace.spark_name}.my_table ADD PARTITION FIELD bucket(16, my_ints) as int_bucket"
    )
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table VALUES (3, 3.2, 'baz'), (4, 4.2, 'qux')"
    )
    pdf = spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table").toPandas()
    assert len(pdf) == 4
    assert sorted(pdf["my_ints"].tolist()) == [1, 2, 3, 4]

    spark.sql(
        f"ALTER TABLE {namespace.spark_name}.my_table DROP PARTITION FIELD int_bucket"
    )
    spark.sql(
        f"ALTER TABLE {namespace.spark_name}.my_table ADD PARTITION FIELD truncate(4, strings) as string_bucket"
    )
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table VALUES (5, 5.2, 'foo'), (6, 6.2, 'bar')"
    )
    pdf = spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table").toPandas()
    assert len(pdf) == 6
    assert sorted(pdf["strings"].tolist()) == ["bar", "bar", "baz", "foo", "foo", "qux"]


def test_tag_create(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo')")
    spark.sql(f"ALTER TABLE {namespace.spark_name}.my_table CREATE TAG first_insert")
    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo')")
    pdf = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table VERSION AS OF 'first_insert'"
    ).toPandas()
    pdf2 = spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table").toPandas()
    assert len(pdf) == 1
    assert len(pdf2) == 2


def test_tag_create_retain_365_days(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo')")
    spark.sql(
        f"ALTER TABLE {namespace.spark_name}.my_table CREATE TAG first_insert RETAIN 365 DAYS"
    )
    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo')")
    pdf = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table VERSION AS OF 'first_insert'"
    ).toPandas()
    pdf2 = spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table").toPandas()
    assert len(pdf) == 1
    assert len(pdf2) == 2


def test_branch_create(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo')")
    spark.sql(
        f"ALTER TABLE {namespace.spark_name}.my_table CREATE BRANCH test_branch RETAIN 7 DAYS"
    )
    pdf = spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table.refs").toPandas()
    assert len(pdf) == 2


def test_branch_load_data(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo')")
    spark.sql(
        f"ALTER TABLE {namespace.spark_name}.my_table CREATE BRANCH test_branch RETAIN 7 DAYS"
    )
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table.branch_test_branch VALUES (2, 1.2, 'bar')"
    )
    pdf = spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table").toPandas()
    pdf_b = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table.`branch_test_branch`"
    ).toPandas()
    assert len(pdf) == 1
    assert len(pdf_b) == 2


def test_table_maintenance_optimize(spark, namespace, warehouse: conftest.Warehouse):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo'), (2, 2.2, 'bar')"
    )

    for i in range(5):
        spark.sql(
            f"INSERT INTO {namespace.spark_name}.my_table VALUES ({i}, 5.2, 'foo')"
        )

    number_files_begin = spark.sql(
        f"SELECT file_path FROM {namespace.spark_name}.my_table.files"
    ).toPandas()

    rewrite_result = spark.sql(
        f"CALL {warehouse.normalized_catalog_name}.system.rewrite_data_files(table=>'{namespace.spark_name}.my_table', options=>map('rewrite-all', 'true'))"
    ).toPandas()
    print(rewrite_result)

    number_files_end = spark.sql(
        f"SELECT file_path FROM {namespace.spark_name}.my_table.files"
    ).toPandas()

    assert len(number_files_begin) > 1
    assert len(number_files_end) == 1


def test_drop_with_shared_prefix(spark, namespace, warehouse: conftest.Warehouse):
    # Create a table without a custom location to get the default location
    table_id = str(uuid.uuid4()).replace("-", "_")
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.{table_id} (my_ints INT) USING iceberg"
    )
    default_location = warehouse.pyiceberg_catalog.load_table(
        (*namespace.name, str(table_id))
    ).location()

    # Sibling of the default table location, kept unique per test namespace.
    # The default layout is flat (no per-namespace directory), so the parent is
    # the shared (session-scoped) warehouse root — a constant segment would
    # collide across namespaces.
    custom_location = (
        default_location.rstrip("/").rsplit("/", 1)[0]
        + f"/{namespace.name[-1]}-custom-location"
    )

    # Create a table with a custom location
    first_table_id = str(uuid.uuid4()).replace("-", "_")
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.{first_table_id} (my_ints INT) USING iceberg LOCATION '{custom_location}'"
    )
    # Write / read data
    spark.sql(f"INSERT INTO {namespace.spark_name}.{first_table_id} VALUES (1), (2)")
    pdf = spark.sql(f"SELECT * FROM {namespace.spark_name}.{first_table_id}").toPandas()
    assert len(pdf) == 2

    # Create a table which has a shared prefix with the first table
    second_table_id = str(uuid.uuid4()).replace("-", "_")
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.{second_table_id} (my_ints INT) USING iceberg LOCATION '{custom_location}a'"
    )
    # Write / read data
    spark.sql(f"INSERT INTO {namespace.spark_name}.{second_table_id} VALUES (1), (2)")
    pdf = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.{second_table_id}"
    ).toPandas()
    assert len(pdf) == 2

    spark.sql(f"DROP TABLE {namespace.spark_name}.{first_table_id}")

    time.sleep(5)

    # first table should be gone
    with pytest.raises(Exception):
        spark.sql(f"SELECT * FROM {namespace.spark_name}.{first_table_id}").toPandas()

    # second table should still be there
    spark.sql(f"SELECT * FROM {namespace.spark_name}.{second_table_id}").toPandas()


def test_custom_location(spark, namespace, warehouse: conftest.Warehouse):
    # Create a table without a custom location to get the default location
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT) USING iceberg"
    )
    default_location = warehouse.pyiceberg_catalog.load_table(
        (*namespace.name, "my_table")
    ).location()

    # Sibling of the default table location, kept unique per test namespace.
    # The default layout is flat (no per-namespace directory), so the parent is
    # the shared (session-scoped) warehouse root — a constant segment would
    # collide across namespaces.
    custom_location = (
        default_location.rstrip("/").rsplit("/", 1)[0]
        + f"/{namespace.name[-1]}-custom-location"
    )

    # Create a table with a custom location
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table_custom_location (my_ints INT) USING iceberg LOCATION '{custom_location}'"
    )
    # Write / read data
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table_custom_location VALUES (1), (2)"
    )
    pdf = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table_custom_location"
    ).toPandas()
    assert len(pdf) == 2

    # Check if the custom location is set correctly
    loaded_table = warehouse.pyiceberg_catalog.load_table(
        (*namespace.name, "my_table_custom_location")
    )
    assert loaded_table.location() == custom_location
    assert loaded_table.metadata_location.startswith(custom_location)


def test_cannot_create_table_at_same_location(
    spark, namespace, warehouse: conftest.Warehouse
):
    # Create a table without a custom location to get the default location
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT) USING iceberg"
    )
    default_location = warehouse.pyiceberg_catalog.load_table(
        (*namespace.name, "my_table")
    ).location()

    # Sibling of the default table location, kept unique per test namespace.
    # The default layout is flat (no per-namespace directory), so the parent is
    # the shared (session-scoped) warehouse root — a constant segment would
    # collide across namespaces.
    custom_location = (
        default_location.rstrip("/").rsplit("/", 1)[0]
        + f"/{namespace.name[-1]}-custom-location"
    )

    # Create a table with a custom location
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table_custom_location (my_ints INT) USING iceberg LOCATION '{custom_location}'"
    )
    with pytest.raises(Exception) as e:
        spark.sql(
            f"CREATE TABLE {namespace.spark_name}.my_table_custom_location2 (my_ints INT) USING iceberg LOCATION '{custom_location}'"
        )
    # Other location should work
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table_custom_location2 (my_ints INT) USING iceberg LOCATION '{custom_location}2'"
    )

    # Write / read data
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table_custom_location VALUES (1), (2)"
    )
    pdf = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table_custom_location"
    ).toPandas()
    assert len(pdf) == 2

    # Check if the custom location is set correctly
    loaded_table = warehouse.pyiceberg_catalog.load_table(
        (*namespace.name, "my_table_custom_location")
    )
    assert loaded_table.location() == custom_location
    assert loaded_table.metadata_location.startswith(custom_location)


def test_cannot_create_table_at_sub_location(
    spark, namespace, warehouse: conftest.Warehouse
):
    # Create a table without a custom location to get the default location
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT) USING iceberg"
    )
    default_location = warehouse.pyiceberg_catalog.load_table(
        (*namespace.name, "my_table")
    ).location()

    # Sibling of the default table location, kept unique per test namespace.
    # The default layout is flat (no per-namespace directory), so the parent is
    # the shared (session-scoped) warehouse root — a constant segment would
    # collide across namespaces.
    custom_location = (
        default_location.rstrip("/").rsplit("/", 1)[0]
        + f"/{namespace.name[-1]}-custom-location"
    )

    # Create a table with a custom location
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table_custom_location (my_ints INT) USING iceberg LOCATION '{custom_location}'"
    )

    with pytest.raises(Exception) as e:
        spark.sql(
            f"CREATE TABLE {namespace.spark_name}.my_table_custom_location2 (my_ints INT) USING iceberg LOCATION '{custom_location}/sub_location'"
        )

    # Write / read data
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table_custom_location VALUES (1), (2)"
    )
    pdf = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table_custom_location"
    ).toPandas()
    assert len(pdf) == 2

    # Check if the custom location is set correctly
    loaded_table = warehouse.pyiceberg_catalog.load_table(
        (*namespace.name, "my_table_custom_location")
    )
    assert loaded_table.location() == custom_location
    assert loaded_table.metadata_location.startswith(custom_location)


@pytest.mark.parametrize("enable_cleanup", [False, True])
def test_old_metadata_files_are_deleted(
    spark,
    namespace,
    warehouse: conftest.Warehouse,
    enable_cleanup,
    io_fsspec: fsspec.AbstractFileSystem,
):
    if not enable_cleanup:
        tbl_name = "old_metadata_files_are_deleted_no_cleanup"
        spark.sql(
            f"""
            CREATE TABLE {namespace.spark_name}.{tbl_name} (my_ints INT) USING iceberg
            TBLPROPERTIES ('write.metadata.previous-versions-max'='2', 'write.metadata.delete-after-commit.enabled'='false')
            """
        )
    else:
        tbl_name = "old_metadata_files_are_deleted_cleanup"
        spark.sql(
            f"""
            CREATE TABLE {namespace.spark_name}.{tbl_name} (my_ints INT) USING iceberg
            TBLPROPERTIES ('write.metadata.previous-versions-max'='2', 'write.metadata.delete-after-commit.enabled'='true')
            """
        )
    spark.sql(f"INSERT INTO {namespace.spark_name}.{tbl_name} VALUES (1)")

    log_entries = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.{tbl_name}.metadata_log_entries"
    ).toPandas()
    metadata_location = log_entries.iloc[0, :]["file"].rsplit("/", 1)[0]
    # Past log entries + 1 current
    assert len(log_entries) == 2

    spark.sql(f"INSERT INTO {namespace.spark_name}.{tbl_name} VALUES (2)")
    spark.sql(f"INSERT INTO {namespace.spark_name}.{tbl_name} VALUES (3)")
    spark.sql(f"INSERT INTO {namespace.spark_name}.{tbl_name} VALUES (4)")
    log_entries = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.{tbl_name}.metadata_log_entries"
    ).toPandas()
    # Past log entries + 1 current
    assert len(log_entries) == 3

    # https://github.com/apache/iceberg/issues/8368
    # https://github.com/apache/iceberg/pull/7914
    # remove_result = spark.sql(
    #     f"CALL {warehouse.normalized_catalog_name}.system.remove_orphan_files(table => '{namespace.spark_name}.{tbl_name}', dry_run => false)"
    # ).toPandas()
    if metadata_location.startswith("s3") or metadata_location.startswith("abfs"):
        n_files = len(
            [f for f in io_fsspec.ls(metadata_location) if f.endswith("metadata.json")]
        )
        if not enable_cleanup:
            assert n_files == 5
        else:
            assert n_files == 3


def test_hierarchical_namespaces(
    spark,
    namespace: conftest.Namespace,
):
    nested_namespace = [namespace.spark_name, "nest1", "nest2", "nest3", "nest4"]

    for i in range(2, len(nested_namespace)):
        this_namespace = nested_namespace[:i]
        with pytest.raises(Exception) as e:
            spark.sql(
                f"CREATE TABLE {'.'.join(this_namespace[:i])}.my_table as SELECT 1 as a"
            )
        spark.sql("CREATE NAMESPACE " + ".".join(this_namespace))
        spark.sql(
            f"CREATE TABLE {'.'.join(this_namespace[:i])}.my_table as SELECT 1 as a"
        )
        spark.sql("SELECT 1")
        df = spark.sql(
            "SELECT * FROM " + ".".join(this_namespace) + ".my_table"
        ).toPandas()
        assert df["a"].tolist() == [1]

    # Max depth exceeded
    with pytest.raises(Exception) as e:
        spark.sql(f"CREATE NAMESPACE {'.'.join(nested_namespace)}.nest5")
    assert "exceeds maximum depth" in str(e.value)


def test_special_characters_in_names(
    spark,
    namespace: conftest.Namespace,
):
    # Test various UTF-8 special characters in namespace and table names

    special_namespace_names = [
        "namespace with spaces",
        "namespace-with-hyphens",
        "namespace_with_underscores",
        "namespace!with@special#chars$",
        "naméspace_with_àccents_ñ",
        "namespace_with_ümlauts_ä_ö",
        "namespace_中文_日本語",
        "namespace_עברית_العربية",
        "namespace_🚀_emoji_✨",
        "namespace-Mix!_OF_everything_中文_ä_🎉",
        "namespace%with%percent",
        "namespace&with&ampersands",
        "namespace=with=equals",
        "namespace,with,commas",
    ]

    special_table_names = [
        "table with spaces",
        "table-with-hyphens",
        "table_with_underscores",
        "table!with@special#chars$",
        "tablé_with_àccents_ñ",
        "table_with_ümlauts_ä_ö",
        "table_中文_日本語",
        "table_עברית_العربية",
        "table_🚀_emoji_✨",
        "table-Mix!_OF_everything_中文_ä_🎉",
        "table%with%percent",
        "table,with,commas",
    ]

    # This test exercises special-character *identifiers* (namespace/table
    # names) in the catalog. Under the full-hierarchy storage layout those
    # names also land in the storage path, and real AWS STS caps the *packed*
    # size of the vended session policy (PackedPolicyTooLarge) — the long
    # percent-encoded names overflow that budget. So pin each table to a short
    # location under the warehouse base: the catalog still stores the special
    # identifiers, but the vended-credential policy stays small. Special
    # characters *in the storage path* (and the STS policy escaping for them)
    # are covered separately by test_special_char_locations.py.
    base_location = namespace.pyiceberg_catalog.load_namespace_properties(
        namespace.name
    )["location"].rstrip("/")

    def short_location() -> str:
        return f"{base_location}/sc-{uuid.uuid4().hex}"

    # Test creating nested namespaces with special characters
    for i, special_name in enumerate(special_namespace_names):
        full_namespace = f"{namespace.spark_name}.`{special_name}`"

        # Create namespace with special characters
        spark.sql(f"CREATE NAMESPACE {full_namespace}")

        # Verify namespace was created
        namespaces_df = spark.sql(
            f"SHOW NAMESPACES IN {namespace.spark_name}"
        ).toPandas()
        # The namespace column contains the full qualified name
        assert any(special_name in ns for ns in namespaces_df["namespace"].values)

        # Create table in the special namespace
        spark.sql(
            f"CREATE TABLE {full_namespace}.my_table (id INT, value STRING) USING iceberg"
            f" LOCATION '{short_location()}'"
        )
        spark.sql(f"INSERT INTO {full_namespace}.my_table VALUES ({i + 1}, 'test_{i}')")

        # Read from the table
        df = spark.sql(f"SELECT * FROM {full_namespace}.my_table").toPandas()
        assert len(df) == 1
        assert df["id"].tolist() == [i + 1]
        assert df["value"].tolist() == [f"test_{i}"]

    # Test creating tables with special character names
    for i, special_table_name in enumerate(special_table_names):
        spark.sql(
            f"CREATE TABLE {namespace.spark_name}.`{special_table_name}` (id INT, value STRING) USING iceberg"
            f" LOCATION '{short_location()}'"
        )
        spark.sql(
            f"INSERT INTO {namespace.spark_name}.`{special_table_name}` VALUES ({i}, 'value_{i}')"
        )

        # Read from the table
        df = spark.sql(
            f"SELECT * FROM {namespace.spark_name}.`{special_table_name}`"
        ).toPandas()
        assert len(df) == 1
        assert df["id"].tolist() == [i]
        assert df["value"].tolist() == [f"value_{i}"]

        # Verify table appears in listing
        tables_df = spark.sql(f"SHOW TABLES IN {namespace.spark_name}").toPandas()
        assert special_table_name in tables_df["tableName"].values

    # Test deeply nested namespaces with special characters
    nested_special = [
        namespace.spark_name,
        "`specialns,-1_ä`",
        "`nest_中文_2`",
        "`lëvel_3_🚀`",
    ]

    for i in range(2, len(nested_special)):
        this_namespace = nested_special[:i]
        spark.sql("CREATE NAMESPACE " + ".".join(this_namespace))

        # Create and query a table in the nested namespace with special chars
        full_ns = ".".join(this_namespace)
        spark.sql(
            f"CREATE TABLE {full_ns}.`tåble_émoji_🎯` (id INT, data STRING) USING iceberg"
            f" LOCATION '{short_location()}'"
        )
        spark.sql(
            f"INSERT INTO {full_ns}.`tåble_émoji_🎯` VALUES ({i}, 'nested_level_{i}')"
        )

        df = spark.sql(f"SELECT * FROM {full_ns}.`tåble_émoji_🎯`").toPandas()
        assert len(df) == 1
        assert df["id"].tolist() == [i]
        assert df["data"].tolist() == [f"nested_level_{i}"]

    # Test renaming to special characters
    spark.sql(f"CREATE TABLE {namespace.spark_name}.rename_test (id INT) USING iceberg")
    new_name = "rënamed_tåble_🎯"
    spark.sql(
        f"ALTER TABLE {namespace.spark_name}.rename_test RENAME TO {namespace.spark_name}.`{new_name}`"
    )

    # Verify renamed table works
    spark.sql(f"INSERT INTO {namespace.spark_name}.`{new_name}` VALUES (42)")
    df = spark.sql(f"SELECT * FROM {namespace.spark_name}.`{new_name}`").toPandas()
    assert df["id"].tolist() == [42]


def test_register_table(
    spark,
    namespace,
    warehouse: conftest.Warehouse,
):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT) USING iceberg"
    )
    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (1)")
    table = warehouse.pyiceberg_catalog.load_table((*namespace.name, "my_table"))
    assert spark.sql(f"SHOW TABLES IN {namespace.spark_name}").toPandas().shape[0] == 1

    # Remove table from catalog
    delete_uri = (
        warehouse.server.catalog_url.strip("/")
        + "/"
        + "/".join(
            [
                "v1",
                str(warehouse.warehouse_id),
                "namespaces",
                namespace.url_name,
                "tables",
                f"my_table?purgeRequested=false",
            ]
        )
    )
    requests.delete(
        delete_uri, headers={"Authorization": f"Bearer {warehouse.access_token}"}
    ).raise_for_status()

    # Can't query table anymore
    assert spark.sql(f"SHOW TABLES IN {namespace.spark_name}").toPandas().shape[0] == 0

    # Wait for expiration of soft delete
    time.sleep(4)

    spark.sql(
        f"""
    CALL {warehouse.normalized_catalog_name}.system.register_table (
        table => '{namespace.spark_name}.my_registered_table',
        metadata_file => '{table.metadata_location}'
    )"""
    )

    pdf = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_registered_table"
    ).toPandas()
    assert pdf["my_ints"].tolist() == [1]


def test_case_insensitivity(
    spark,
    namespace,
):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.My_Table (My_Ints INT) USING iceberg"
    )
    spark.sql(f"INSERT INTO {namespace.spark_name}.My_Table VALUES (1)")
    pdf = spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table").toPandas()
    assert pdf["My_Ints"].tolist() == [1]

    spark.sql(
        f"ALTER TABLE {namespace.spark_name}.MY_TABLE ADD COLUMN My_Floats DOUBLE"
    )
    spark.sql(f"REFRESH TABLE {namespace.spark_name}.my_table")
    pdf = spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table").toPandas()
    assert len(pdf.columns) == 2
    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (2, 2.2)")
    pdf = (
        spark.sql(f"SELECT * FROM {namespace.spark_name}.my_table ORDER BY My_Ints")
        .toPandas()
        .reset_index(drop=True)
    )
    assert pdf["My_Ints"].tolist() == [1, 2]
    assert len(pdf["My_Floats"]) == 2
    assert pd.isna(pdf["My_Floats"].iloc[0])
    assert pdf["My_Floats"].iloc[1] == 2.2

    spark.sql(f"ALTER TABLE {namespace.spark_name}.my_table RENAME TO my_renamed_table")
    pdf = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.MY_RENAMED_TABLE ORDER BY My_Ints"
    ).toPandas()
    assert pdf["My_Ints"].tolist() == [1, 2]
    assert len(pdf["My_Floats"]) == 2
    assert pd.isna(pdf["My_Floats"].iloc[0])
    assert pdf["My_Floats"].iloc[1] == 2.2

    spark.sql(f"DROP TABLE {namespace.spark_name}.MY_RENAMED_TABLE")
    assert spark.sql(f"SHOW TABLES IN {namespace.spark_name}").toPandas().shape[0] == 0
    with pytest.raises(Exception) as e:
        spark.sql(f"SELECT * FROM {namespace.spark_name}.my_renamed_table").toPandas()


def test_metadata_queries_tables(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg"
    )
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo'), (2, 2.2, 'bar')"
    )
    all_data_files = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table.all_data_files"
    ).toPandas()
    assert len(all_data_files) > 0
    all_delete_files = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table.all_delete_files"
    ).toPandas()
    assert len(all_delete_files) == 0
    all_entries = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table.all_entries"
    ).toPandas()
    assert len(all_entries) > 0
    all_manifests = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table.all_manifests"
    ).toPandas()
    assert len(all_manifests) > 0
    metadata_log_entries = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table.metadata_log_entries"
    ).toPandas()
    assert len(metadata_log_entries) > 0


@pytest.mark.skipif(
    conftest.settings.spark_supports_v3 is not True, reason="Iceberg v3 not supported"
)
def test_upgrade_v2_table_with_data_to_v3(spark, namespace):
    """Upgrade a v2 table that has existing snapshots to v3 (lakekeeper#1690)."""
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.upgrade_table (id BIGINT) USING iceberg TBLPROPERTIES ('format-version' = '2')"
    )
    spark.sql(f"INSERT INTO {namespace.spark_name}.upgrade_table VALUES (1)")
    spark.sql(f"INSERT INTO {namespace.spark_name}.upgrade_table VALUES (2)")

    # Upgrade to v3 - this previously failed with:
    # "v3 Snapshots must have first-row-id and rows-added fields set"
    spark.sql(
        f"ALTER TABLE {namespace.spark_name}.upgrade_table SET TBLPROPERTIES ('format-version' = '3')"
    )

    table_props = (
        spark.sql(f"SHOW TBLPROPERTIES {namespace.spark_name}.upgrade_table")
        .toPandas()
        .set_index("key")
    )
    assert table_props.loc["format-version"]["value"] == "3"

    # Verify data is still readable after upgrade
    pdf = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.upgrade_table ORDER BY id"
    ).toPandas()
    assert pdf["id"].tolist() == [1, 2]

    # Verify we can still write to the table after upgrade
    spark.sql(f"INSERT INTO {namespace.spark_name}.upgrade_table VALUES (3)")
    pdf = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.upgrade_table ORDER BY id"
    ).toPandas()
    assert pdf["id"].tolist() == [1, 2, 3]


@pytest.mark.skipif(
    conftest.settings.spark_supports_v3 is not True, reason="Iceberg v3 not supported"
)
def test_create_table_v3(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.my_table (my_ints INT, my_floats DOUBLE, strings STRING) USING iceberg TBLPROPERTIES ('format-version' = '3')"
    )
    spark.sql(
        f"INSERT INTO {namespace.spark_name}.my_table VALUES (1, 1.2, 'foo'), (2, 2.2, 'bar')"
    )
    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (3, 3.2, 'baz')")
    spark.sql(f"INSERT INTO {namespace.spark_name}.my_table VALUES (4, 4.2, 'qux')")
    spark.sql(f"DELETE FROM {namespace.spark_name}.my_table WHERE my_ints = 2")
    pdf = spark.sql(
        f"SELECT * FROM {namespace.spark_name}.my_table ORDER BY my_ints"
    ).toPandas()
    assert len(pdf) == 3
    assert pdf["my_ints"].tolist() == [1, 3, 4]
    assert pdf["my_floats"].tolist() == [1.2, 3.2, 4.2]
    assert pdf["strings"].tolist() == ["foo", "baz", "qux"]


@pytest.mark.skipif(
    conftest.settings.spark_supports_v3 is not True, reason="Iceberg v3 not supported"
)
def test_variant_create_table(spark, namespace):
    """Test creating an Iceberg v3 table with a VARIANT column."""
    spark.sql(
        f"""
        CREATE TABLE {namespace.spark_name}.variant_table (
            id BIGINT,
            properties VARIANT
        ) USING iceberg
        TBLPROPERTIES ('format-version' = '3')
        """
    )
    table_props = (
        spark.sql(f"SHOW TBLPROPERTIES {namespace.spark_name}.variant_table")
        .toPandas()
        .set_index("key")
    )
    assert table_props.loc["format-version"]["value"] == "3"


@pytest.mark.skipif(
    conftest.settings.spark_supports_v3 is not True, reason="Iceberg v3 not supported"
)
def test_variant_insert_and_read(spark, namespace):
    """Test inserting and reading JSON data stored in a VARIANT column."""
    spark.sql(
        f"""
        CREATE TABLE {namespace.spark_name}.variant_rw (
            id BIGINT,
            data VARIANT
        ) USING iceberg
        TBLPROPERTIES ('format-version' = '3')
        """
    )
    spark.sql(
        f"""
        INSERT INTO {namespace.spark_name}.variant_rw (id, data) VALUES
            (1, parse_json('{{"name":"Alice","age":30}}')),
            (2, parse_json('{{"name":"Bob","age":25}}')),
            (3, parse_json('{{"name":"Carol","age":35}}'))
        """
    )
    # Using variant_get in the projection forces Spark to use the non-vectorized
    # (row-based) Parquet reader. Selecting a plain non-VARIANT column (e.g.
    # just `id`) can still trigger VectorizedSparkParquetReaders which scans the
    # full file schema and throws "Not implemented for variant" on Iceberg 1.10.
    pdf = spark.sql(
        f"""
        SELECT id,
               variant_get(data, '$.name', 'string') AS name,
               CAST(variant_get(data, '$.age', 'int') AS INT) AS age
        FROM {namespace.spark_name}.variant_rw
        ORDER BY id
        """
    ).toPandas()
    assert len(pdf) == 3
    assert pdf["id"].tolist() == [1, 2, 3]
    assert pdf["name"].tolist() == ["Alice", "Bob", "Carol"]
    assert pdf["age"].tolist() == [30, 25, 35]


@pytest.mark.skipif(
    conftest.settings.spark_supports_v3 is not True, reason="Iceberg v3 not supported"
)
def test_variant_get_scalar_fields(spark, namespace):
    """Test extracting scalar fields from a VARIANT column using variant_get."""
    spark.sql(
        f"""
        CREATE TABLE {namespace.spark_name}.variant_scalar (
            id BIGINT,
            properties VARIANT
        ) USING iceberg
        TBLPROPERTIES ('format-version' = '3')
        """
    )
    spark.sql(
        f"""
        INSERT INTO {namespace.spark_name}.variant_scalar (id, properties) VALUES
            (1, parse_json('{{"name":"Alice","address":{{"city":"NYC"}}}}')),
            (2, parse_json('{{"name":"Bob","address":{{"city":"LA"}}}}')),
            (3, parse_json('{{"name":"Carol","address":{{"city":"Chicago"}}}}'))
        """
    )
    pdf = spark.sql(
        f"""
        SELECT
            id,
            variant_get(properties, '$.name', 'string') AS name,
            variant_get(properties, '$.address.city', 'string') AS city
        FROM {namespace.spark_name}.variant_scalar
        ORDER BY id
        """
    ).toPandas()
    assert len(pdf) == 3
    assert pdf["name"].tolist() == ["Alice", "Bob", "Carol"]
    assert pdf["city"].tolist() == ["NYC", "LA", "Chicago"]


@pytest.mark.skipif(
    conftest.settings.spark_supports_v3 is not True, reason="Iceberg v3 not supported"
)
def test_variant_join_on_extracted_fields(spark, namespace):
    """Test joining two Iceberg v3 tables on values extracted from VARIANT columns.

    Mirrors the pattern from:
    https://medium.com/@shahsoumil519/deep-dive-joining-apache-iceberg-tables-on-variant-columns-with-spark-sql-5c6eca8841de
    """
    spark.sql(
        f"""
        CREATE TABLE {namespace.spark_name}.users (
            id BIGINT,
            properties VARIANT,
            region STRING
        ) USING iceberg
        PARTITIONED BY (region)
        TBLPROPERTIES ('format-version' = '3')
        """
    )
    spark.sql(
        f"""
        CREATE TABLE {namespace.spark_name}.orders (
            order_id BIGINT,
            user_info VARIANT,
            region STRING
        ) USING iceberg
        PARTITIONED BY (region)
        TBLPROPERTIES ('format-version' = '3')
        """
    )

    spark.sql(
        f"""
        INSERT INTO {namespace.spark_name}.users (id, properties, region) VALUES
            (1, parse_json('{{"name":"Alice","address":{{"city":"NYC"}}}}'), 'us-east'),
            (2, parse_json('{{"name":"Bob","address":{{"city":"LA"}}}}'), 'us-west'),
            (3, parse_json('{{"name":"Carol","address":{{"city":"Chicago"}}}}'), 'us-central')
        """
    )
    spark.sql(
        f"""
        INSERT INTO {namespace.spark_name}.orders (order_id, user_info, region) VALUES
            (100, parse_json('{{"user_id":"1","product":"Laptop","price":"1200"}}'), 'us-east'),
            (101, parse_json('{{"user_id":"2","product":"Phone","price":"800"}}'), 'us-west'),
            (102, parse_json('{{"user_id":"1","product":"Tablet","price":"600"}}'), 'us-east')
        """
    )

    pdf = spark.sql(
        f"""
        WITH users_cte AS (
            SELECT
                id AS user_id,
                region,
                lower(trim(variant_get(properties, '$.name', 'string'))) AS user_name,
                lower(trim(variant_get(properties, '$.address.city', 'string'))) AS city
            FROM {namespace.spark_name}.users
        ),
        orders_cte AS (
            SELECT
                order_id,
                region,
                CAST(trim(variant_get(user_info, '$.user_id', 'string')) AS BIGINT) AS user_id,
                variant_get(user_info, '$.product', 'string') AS product,
                CAST(trim(variant_get(user_info, '$.price', 'string')) AS DOUBLE) AS price
            FROM {namespace.spark_name}.orders
        )
        SELECT
            o.order_id,
            o.product,
            o.price,
            u.user_id,
            u.user_name,
            u.city,
            o.region
        FROM orders_cte o
        JOIN users_cte u ON o.user_id = u.user_id AND o.region = u.region
        ORDER BY o.order_id
        """
    ).toPandas()

    assert len(pdf) == 3
    assert pdf["order_id"].tolist() == [100, 101, 102]
    assert pdf["product"].tolist() == ["Laptop", "Phone", "Tablet"]
    assert pdf["price"].tolist() == [1200.0, 800.0, 600.0]
    assert pdf["user_id"].tolist() == [1, 2, 1]
    assert pdf["user_name"].tolist() == ["alice", "bob", "alice"]
    assert pdf["city"].tolist() == ["nyc", "la", "nyc"]
    assert pdf["region"].tolist() == ["us-east", "us-west", "us-east"]


@pytest.mark.skipif(
    conftest.settings.spark_supports_v3 is not True, reason="Iceberg v3 not supported"
)
def test_variant_nested_objects(spark, namespace):
    """Test reading deeply nested objects from a VARIANT column."""
    spark.sql(
        f"""
        CREATE TABLE {namespace.spark_name}.variant_nested (
            id BIGINT,
            payload VARIANT
        ) USING iceberg
        TBLPROPERTIES ('format-version' = '3')
        """
    )
    spark.sql(
        f"""
        INSERT INTO {namespace.spark_name}.variant_nested (id, payload) VALUES
            (1, parse_json('{{"user":{{"profile":{{"score":42,"active":true}},"tags":["admin","editor"]}}}}')),
            (2, parse_json('{{"user":{{"profile":{{"score":7,"active":false}},"tags":["viewer"]}}}}'))
        """
    )
    pdf = spark.sql(
        f"""
        SELECT
            id,
            CAST(variant_get(payload, '$.user.profile.score', 'int') AS INT) AS score,
            CAST(variant_get(payload, '$.user.profile.active', 'boolean') AS BOOLEAN) AS active
        FROM {namespace.spark_name}.variant_nested
        ORDER BY id
        """
    ).toPandas()

    assert len(pdf) == 2
    assert pdf["score"].tolist() == [42, 7]
    assert pdf["active"].tolist() == [True, False]


@pytest.mark.skipif(
    conftest.settings.spark_supports_v3 is not True, reason="Iceberg v3 not supported"
)
def test_variant_schema_evolution(spark, namespace):
    """Test that rows with different JSON shapes coexist in the same VARIANT column."""
    spark.sql(
        f"""
        CREATE TABLE {namespace.spark_name}.variant_schema_evo (
            id BIGINT,
            data VARIANT
        ) USING iceberg
        TBLPROPERTIES ('format-version' = '3')
        """
    )
    # Insert rows with different "shapes" — no fixed schema required
    spark.sql(
        f"""
        INSERT INTO {namespace.spark_name}.variant_schema_evo (id, data) VALUES
            (1, parse_json('{{"type":"user","name":"Alice"}}')),
            (2, parse_json('{{"type":"product","sku":"ABC-123","price":9.99}}')),
            (3, parse_json('{{"type":"event","timestamp":"2024-01-01T00:00:00Z","severity":"INFO"}}'))
        """
    )
    pdf = spark.sql(
        f"SELECT id, variant_get(data, '$.type', 'string') AS record_type FROM {namespace.spark_name}.variant_schema_evo ORDER BY id"
    ).toPandas()

    assert len(pdf) == 3
    assert pdf["record_type"].tolist() == ["user", "product", "event"]


@pytest.mark.skipif(
    conftest.settings.spark_supports_v3 is not True, reason="Iceberg v3 not supported"
)
def test_variant_null_and_missing_fields(spark, namespace):
    """Test that variant_get returns NULL for missing or null JSON paths."""
    spark.sql(
        f"""
        CREATE TABLE {namespace.spark_name}.variant_nulls (
            id BIGINT,
            data VARIANT
        ) USING iceberg
        TBLPROPERTIES ('format-version' = '3')
        """
    )
    spark.sql(
        f"""
        INSERT INTO {namespace.spark_name}.variant_nulls (id, data) VALUES
            (1, parse_json('{{"name":"Alice","age":30}}')),
            (2, parse_json('{{"name":"Bob"}}')),
            (3, parse_json('{{"age":25}}')),
            (4, parse_json('{{"name":null,"age":null}}'))
        """
    )
    pdf = spark.sql(
        f"""
        SELECT
            id,
            variant_get(data, '$.name', 'string') AS name,
            variant_get(data, '$.age', 'int')     AS age
        FROM {namespace.spark_name}.variant_nulls
        ORDER BY id
        """
    ).toPandas()

    assert len(pdf) == 4
    assert pdf["name"].tolist()[0] == "Alice"
    assert pdf["name"].tolist()[1] == "Bob"
    assert pdf["name"].isna().tolist()[2]  # missing field → NULL
    assert pdf["age"].isna().tolist()[1]  # missing field → NULL
    assert int(pdf["age"].tolist()[2]) == 25
    assert pdf["name"].isna().tolist()[3]  # explicit null → NULL
    assert pdf["age"].isna().tolist()[3]  # explicit null → NULL


def test_encryption_key_id_immutable(spark, namespace):
    """Catalog must ensure encryption.key-id cannot be modified or removed (Iceberg spec)."""
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.encrypted_table (id BIGINT, data STRING) USING iceberg "
        f"TBLPROPERTIES ('encryption.key-id' = 'my-master-key')"
    )

    # Verify property is set
    props = (
        spark.sql(f"SHOW TBLPROPERTIES {namespace.spark_name}.encrypted_table")
        .toPandas()
        .set_index("key")
    )
    assert props.loc["encryption.key-id"]["value"] == "my-master-key"

    # Modifying encryption.key-id must fail
    with pytest.raises(Exception) as e:
        spark.sql(
            f"ALTER TABLE {namespace.spark_name}.encrypted_table SET TBLPROPERTIES ('encryption.key-id' = 'different-key')"
        )
    assert "Cannot modify immutable property" in str(e.value)

    # Removing encryption.key-id must fail
    with pytest.raises(Exception) as e:
        spark.sql(
            f"ALTER TABLE {namespace.spark_name}.encrypted_table UNSET TBLPROPERTIES ('encryption.key-id')"
        )
    assert "Cannot remove immutable property" in str(e.value)

    # Verify property is unchanged
    props = (
        spark.sql(f"SHOW TBLPROPERTIES {namespace.spark_name}.encrypted_table")
        .toPandas()
        .set_index("key")
    )
    assert props.loc["encryption.key-id"]["value"] == "my-master-key"


def test_view_case_insensitivity(spark, namespace):
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.view_source (id INT, name STRING) USING iceberg"
    )
    spark.sql(f"INSERT INTO {namespace.spark_name}.view_source VALUES (1, 'alice')")

    spark.sql(
        f"CREATE VIEW {namespace.spark_name}.My_View AS SELECT id FROM {namespace.spark_name}.view_source"
    )

    # Query with different cases
    pdf = spark.sql(f"SELECT * FROM {namespace.spark_name}.my_view").toPandas()
    assert pdf["id"].tolist() == [1]

    pdf = spark.sql(f"SELECT * FROM {namespace.spark_name}.MY_VIEW").toPandas()
    assert pdf["id"].tolist() == [1]

    spark.sql(f"DROP VIEW {namespace.spark_name}.MY_VIEW")

    # Verify the view is gone — check directly via SHOW VIEWS instead of
    # relying on a broad exception from SELECT (which could false-pass on
    # unrelated Spark errors and varies by Spark version).
    views = spark.sql(f"SHOW VIEWS IN {namespace.spark_name}").toPandas()
    assert views.shape[0] == 0


def test_namespace_case_insensitivity(spark, warehouse: conftest.Warehouse):
    ns_name = f"Mixed_Case_Ns_{uuid.uuid4().hex[:8]}"
    spark.sql(f"CREATE NAMESPACE {warehouse.normalized_catalog_name}.`{ns_name}`")

    # Create table using lowercase namespace
    spark.sql(
        f"CREATE TABLE {warehouse.normalized_catalog_name}.`{ns_name.lower()}`.case_test (id INT) USING iceberg"
    )
    spark.sql(
        f"INSERT INTO {warehouse.normalized_catalog_name}.`{ns_name.upper()}`.case_test VALUES (42)"
    )

    # Read using mixed case
    pdf = spark.sql(
        f"SELECT * FROM {warehouse.normalized_catalog_name}.`{ns_name}`.case_test"
    ).toPandas()
    assert pdf["id"].tolist() == [42]

    # Cleanup: the warehouse uses soft-deletion, so DROP TABLE only marks the
    # table as deleted. Retry DROP NAMESPACE until the soft-deleted entry has
    # expired from the namespace's child set.
    spark.sql(f"DROP TABLE {warehouse.normalized_catalog_name}.`{ns_name}`.case_test")
    deadline = time.time() + 15
    last_err = None
    while time.time() < deadline:
        try:
            spark.sql(f"DROP NAMESPACE {warehouse.normalized_catalog_name}.`{ns_name}`")
            last_err = None
            break
        except Exception as e:
            last_err = e
            time.sleep(0.5)
    if last_err is not None:
        raise last_err


def test_encryption_key_id_set_same_value(spark, namespace):
    """Setting encryption.key-id to the same value should succeed (idempotent)."""
    spark.sql(
        f"CREATE TABLE {namespace.spark_name}.encrypted_idempotent (id BIGINT) USING iceberg "
        f"TBLPROPERTIES ('encryption.key-id' = 'my-master-key')"
    )

    # Setting the same value should succeed
    spark.sql(
        f"ALTER TABLE {namespace.spark_name}.encrypted_idempotent SET TBLPROPERTIES ('encryption.key-id' = 'my-master-key')"
    )

    props = (
        spark.sql(f"SHOW TBLPROPERTIES {namespace.spark_name}.encrypted_idempotent")
        .toPandas()
        .set_index("key")
    )
    assert props.loc["encryption.key-id"]["value"] == "my-master-key"


def _assert_table_health_sizes_match_spark(spark, namespace, table_name):
    """Compare the table health sizes of a Spark table with Spark's metadata tables."""
    table = f"{namespace.spark_name}.{table_name}"
    data_bytes = spark.sql(
        f"SELECT coalesce(sum(file_size_in_bytes), 0) FROM {table}.files WHERE content = 0"
    ).collect()[0][0]
    # Deletion vectors of several data files share one Puffin file, which counts once.
    delete_bytes = spark.sql(
        f"SELECT coalesce(sum(file_size_in_bytes), 0) FROM "
        f"(SELECT DISTINCT file_path, file_size_in_bytes FROM {table}.delete_files)"
    ).collect()[0][0]
    manifest_bytes = spark.sql(f"SELECT sum(length) FROM {table}.manifests").collect()[
        0
    ][0]
    conftest.assert_table_health_sizes(
        namespace.warehouse,
        namespace.pyiceberg_catalog.load_table((*namespace.name, table_name)),
        data_bytes,
        delete_bytes,
        manifest_bytes,
    )


def test_table_health_sizes_match_spark_v2_merge_on_read(spark, namespace):
    table = f"{namespace.spark_name}.health_v2"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, data STRING) USING iceberg TBLPROPERTIES ("
        "'format-version' = '2', "
        "'write.delete.mode' = 'merge-on-read', "
        "'write.update.mode' = 'merge-on-read')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    spark.sql(f"INSERT INTO {table} VALUES (4, 'd'), (5, 'e')")
    spark.sql(f"DELETE FROM {table} WHERE id IN (2, 4)")
    spark.sql(f"UPDATE {table} SET data = 'x' WHERE id = 5")
    assert spark.sql(f"SELECT * FROM {table}.delete_files").count() > 0

    _assert_table_health_sizes_match_spark(spark, namespace, "health_v2")


@pytest.mark.skipif(
    conftest.settings.spark_supports_v3 is not True, reason="Iceberg v3 not supported"
)
def test_table_health_sizes_match_spark_v3_deletion_vectors(spark, namespace):
    table = f"{namespace.spark_name}.health_v3"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT) USING iceberg TBLPROPERTIES ("
        "'format-version' = '3', "
        "'write.delete.mode' = 'merge-on-read')"
    )
    # One data file per insert. A file whose rows all match a delete is dropped
    # without a deletion vector.
    for rows in ["(1), (2)", "(3), (4)", "(5), (6)"]:
        spark.sql(
            f"INSERT INTO {table} SELECT /*+ REPARTITION(1) */ * FROM VALUES {rows}"
        )
    # One task writes the deletion vectors of a delete into one Puffin file.
    shuffle_partitions = spark.conf.get("spark.sql.shuffle.partitions")
    spark.conf.set("spark.sql.shuffle.partitions", "1")
    try:
        # A Puffin file with the vectors of the first and second data file.
        spark.sql(f"DELETE FROM {table} WHERE id IN (1, 3)")
        # A new vector replaces the first file's; the first Puffin file stays live
        # for the second data file's vector.
        spark.sql(f"DELETE FROM {table} WHERE id IN (2, 5)")
    finally:
        spark.conf.set("spark.sql.shuffle.partitions", shuffle_partitions)

    delete_files = spark.sql(f"SELECT file_path FROM {table}.delete_files").collect()
    assert len(delete_files) > len({row.file_path for row in delete_files}) >= 2

    _assert_table_health_sizes_match_spark(spark, namespace, "health_v3")


# WKB points, the same values as Iceberg's own `TestSparkGeospatial`.
GEOM_WKB = "01010000000000000000003E400000000000002440"
GEOG_WKB = "01010000000000000000C051C00000000000004540"
OTHER_WKB = "010100000000000000000059400000000000004940"


def create_geo_table(spark, namespace, name: str) -> str:
    """Create a v3 table with geometry and geography columns, return its Spark name.

    Spark keeps its geospatial types behind a flag. A bare `GEOMETRY` column is
    mixed-SRID, which Iceberg does not support, so both columns use SRID 4326
    (OGC:CRS84), the only CRS Spark accepts for geography.
    """
    spark.conf.set("spark.sql.geospatial.enabled", "true")
    table = f"{namespace.spark_name}.{name}"
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, geom GEOMETRY(4326), geog GEOGRAPHY(4326)) "
        "USING iceberg TBLPROPERTIES ('format-version' = '3')"
    )
    return table


def insert_geo_rows(spark, table: str, rows: list[tuple[int, str | None, str | None]]):
    """Insert `(id, geometry WKB hex, geography WKB hex)` rows into `table`."""
    values = ", ".join(
        f"({row_id}, "
        + (f"X'{geom}'" if geom else "CAST(NULL AS BINARY)")
        + ", "
        + (f"X'{geog}'" if geog else "CAST(NULL AS BINARY)")
        + ")"
        for row_id, geom, geog in rows
    )
    # `st_geomfromwkb` yields SRID 0, so set the column's SRID for the write to be accepted.
    spark.sql(
        f"INSERT INTO {table} SELECT id, "
        "CASE WHEN geom_wkb IS NULL THEN NULL ELSE st_setsrid(st_geomfromwkb(geom_wkb), 4326) END, "
        "CASE WHEN geog_wkb IS NULL THEN NULL ELSE st_setsrid(st_geogfromwkb(geog_wkb), 4326) END "
        f"FROM VALUES {values} AS v(id, geom_wkb, geog_wkb)"
    )


def read_geo_rows(spark, table: str) -> list[tuple]:
    """Read `(id, geometry WKB hex, geography WKB hex)` rows from `table`, ordered by id."""
    rows = spark.sql(
        f"SELECT id, hex(st_asbinary(geom)) AS geom, hex(st_asbinary(geog)) AS geog "
        f"FROM {table} ORDER BY id"
    ).collect()
    return [(row.id, row.geom, row.geog) for row in rows]


@pytest.mark.skipif(
    conftest.settings.spark_supports_geo is not True,
    reason="Geospatial types need Iceberg 1.12 on Spark 4.1",
)
def test_geo_create_insert_and_read(spark, namespace, warehouse: conftest.Warehouse):
    """Lakekeeper stores the geo columns Spark creates, and Spark reads its writes back."""
    table = create_geo_table(spark, namespace, "geo_rw")
    insert_geo_rows(spark, table, [(1, GEOM_WKB, GEOG_WKB), (2, None, None)])

    assert read_geo_rows(spark, table) == [(1, GEOM_WKB, GEOG_WKB), (2, None, None)]

    load_uri = (
        warehouse.server.catalog_url.strip("/")
        + "/"
        + "/".join(
            [
                "v1",
                str(warehouse.warehouse_id),
                "namespaces",
                namespace.url_name,
                "tables",
                "geo_rw",
            ]
        )
    )
    response = requests.get(
        load_uri,
        headers={"Authorization": f"Bearer {warehouse.access_token}"},
        timeout=30,
    )
    response.raise_for_status()
    metadata = response.json()["metadata"]
    schema = next(
        s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"]
    )
    types = {field["name"]: field["type"] for field in schema["fields"]}
    assert types == {
        "id": "long",
        "geom": "geometry(OGC:CRS84)",
        "geog": "geography(OGC:CRS84, spherical)",
    }


@pytest.mark.skipif(
    conftest.settings.spark_supports_geo is not True,
    reason="Geospatial types need Iceberg 1.12 on Spark 4.1",
)
def test_geo_update_and_delete(spark, namespace):
    """Row-level updates and deletes rewrite files that carry geo columns."""
    table = create_geo_table(spark, namespace, "geo_dml")
    insert_geo_rows(
        spark, table, [(1, GEOM_WKB, GEOG_WKB), (2, GEOM_WKB, None), (3, None, None)]
    )

    spark.sql(
        f"UPDATE {table} SET geom = st_setsrid(st_geomfromwkb(X'{OTHER_WKB}'), 4326) "
        "WHERE id = 2"
    )
    spark.sql(f"DELETE FROM {table} WHERE id = 3")

    assert read_geo_rows(spark, table) == [(1, GEOM_WKB, GEOG_WKB), (2, OTHER_WKB, None)]


@pytest.mark.skipif(
    conftest.settings.spark_supports_geo is not True,
    reason="Geospatial types need Iceberg 1.12 on Spark 4.1",
)
def test_geo_rewrite_data_files(spark, namespace, warehouse: conftest.Warehouse):
    """Compaction merges data files with geo columns and keeps their values."""
    table = create_geo_table(spark, namespace, "geo_compact")
    insert_geo_rows(spark, table, [(1, GEOM_WKB, GEOG_WKB)])
    insert_geo_rows(spark, table, [(2, OTHER_WKB, None)])
    insert_geo_rows(spark, table, [(3, None, None)])

    result = spark.sql(
        f"CALL {warehouse.normalized_catalog_name}.system.rewrite_data_files("
        f"table => '{namespace.spark_name}.geo_compact', "
        "options => map('rewrite-all', 'true'))"
    ).collect()[0]

    assert result.rewritten_data_files_count == 3
    assert result.added_data_files_count == 1
    assert read_geo_rows(spark, table) == [
        (1, GEOM_WKB, GEOG_WKB),
        (2, OTHER_WKB, None),
        (3, None, None),
    ]
