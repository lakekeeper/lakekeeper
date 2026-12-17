import json
import os
from pathlib import Path

import pyarrow as pa
import requests
from datafusion import SessionContext
from pyiceberg.catalog import load_catalog
from pyiceberg.table import Table
from pyiceberg_core.datafusion import IcebergDataFusionTable

DEMO_PROPERTY = "lakekeeper.example"


def check_demo_table(table: Table) -> None:
    if table.properties.get(DEMO_PROPERTY) != "datafusion":
        raise RuntimeError("datafusion_demo.trips is not a DataFusion demo table.")


def check_response(response: requests.Response, already_exists: tuple[int, str] | None = None) -> None:
    if 200 <= response.status_code < 300:
        return
    if already_exists is not None and response.status_code == already_exists[0]:
        try:
            error_type = response.json()["error"]["type"]
        except (KeyError, TypeError, ValueError):
            pass
        else:
            if error_type == already_exists[1]:
                return
    raise RuntimeError(
        f"{response.request.method} {response.request.path_url} returned HTTP {response.status_code}: {response.text}"
    )


def prepare_warehouse(url: str, warehouse: dict) -> None:
    bootstrap = requests.post(
        f"{url}/management/v1/bootstrap",
        json={"accept-terms-of-use": True},
        timeout=30,
        allow_redirects=False,
    )
    check_response(bootstrap, (400, "CatalogAlreadyBootstrapped"))

    warehouse_url = f"{url}/management/v1/warehouse"
    warehouses = requests.get(
        warehouse_url,
        headers={"x-project-id": warehouse["project-id"]},
        timeout=30,
        allow_redirects=False,
    )
    check_response(warehouses)
    existing = next(
        (item for item in warehouses.json()["warehouses"] if item["name"] == warehouse["warehouse-name"]),
        None,
    )
    if existing is None:
        check_response(requests.post(warehouse_url, json=warehouse, timeout=30, allow_redirects=False))
    else:
        expected = warehouse["storage-profile"]
        actual = existing["storage-profile"]
        same_bucket = all(actual.get(key) == expected[key] for key in ("type", "bucket", "key-prefix"))
        same_endpoint = (actual.get("endpoint") or "").rstrip("/") == expected["endpoint"].rstrip("/")
        if not (same_bucket and same_endpoint):
            raise RuntimeError(f"Warehouse {warehouse['warehouse-name']} uses a different storage location.")


def run_query(context: SessionContext, url: str, warehouse: dict):
    url = url.rstrip("/")
    # Only the demo service on the private Compose network uses plaintext HTTP.
    if url != "http://lakekeeper:8181" and not url.startswith("https://"):
        raise ValueError("Use HTTPS for a Lakekeeper catalog outside the demo network.")

    prepare_warehouse(url, warehouse)
    catalog = load_catalog(
        "lakekeeper",
        type="rest",
        uri=f"{url}/catalog",
        warehouse=f"{warehouse['project-id']}/{warehouse['warehouse-name']}",
    )

    namespace = ("datafusion_demo",)
    identifier = (*namespace, "trips")
    catalog.create_namespace_if_not_exists(namespace)

    data = pa.table({"id": [1, 2, 3], "destination": ["Oslo", "Berlin", "Lisbon"]})
    table = catalog.create_table_if_not_exists(
        identifier, schema=data.schema, properties={DEMO_PROPERTY: "datafusion"}
    )
    check_demo_table(table)
    if table.current_snapshot() is None:
        table.append(data)

    # Load the table and its vended storage credentials from the REST catalog.
    table = catalog.load_table(identifier)
    check_demo_table(table)

    # The native provider accepts string-valued FileIO settings, including S3 credentials.
    provider = IcebergDataFusionTable(
        identifier=table.name(),
        metadata_location=table.metadata_location,
        file_io_properties={key: value for key, value in table.io.properties.items() if isinstance(value, str)},
    )

    context.register_table("trips", provider)
    return context.sql("SELECT id, destination FROM trips WHERE id > 1 ORDER BY id")


if __name__ == "__main__":
    settings = json.loads(Path(__file__).with_name("warehouse.json").read_text(encoding="utf-8"))
    # Keep the session alive while the native provider executes the query.
    session = SessionContext()
    run_query(session, os.environ["LAKEKEEPER_URL"], settings).show()
