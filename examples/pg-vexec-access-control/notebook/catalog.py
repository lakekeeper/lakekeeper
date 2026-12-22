"""Prepare the example warehouse and change Anna's namespace grants."""

import json
import time
from pathlib import Path

import pyarrow as pa
import requests
from identities import sign_in
from pyiceberg.catalog.rest import RestCatalog

HOST = "http://lakekeeper:8181"


def management(token, path, body=None):
    response = requests.request(
        "GET" if body is None else "POST",
        f"{HOST}/management/v1/{path}",
        headers={"Authorization": f"Bearer {token}"},
        json=body,
        timeout=30,
    )
    response.raise_for_status()
    if response.content:
        return response.json()


def setup():
    peter = sign_in("peter")["access_token"]
    if not management(peter, "info")["bootstrapped"]:
        management(peter, "bootstrap", {"accept-terms-of-use": True})
    if not any(w["name"] == "demo" for w in management(peter, "warehouse")["warehouses"]):
        management(peter, "warehouse", json.loads(Path("/warehouse.json").read_text()))

    anna = sign_in("anna")["access_token"]
    management(anna, "user", {"update-if-exists": True})
    users = {
        "peter": management(peter, "whoami")["id"],
        "anna": management(anna, "whoami")["id"],
    }
    catalog = RestCatalog(name="lakekeeper", uri=f"{HOST}/catalog", warehouse="demo", token=peter)
    for namespace in ("shared", "sales"):
        catalog.create_namespace_if_not_exists(namespace)

    sales = pa.table(
        {
            "customer_id": pa.array([1, 2, 3, 1], type=pa.int32()),
            "amount_cents": pa.array([1200, 800, 500, 300], type=pa.int32()),
        }
    )
    table = catalog.create_table_if_not_exists("sales.transactions", schema=sales.schema)
    if table.current_snapshot() is None:
        table.append(sales)

    # Anna can discover the warehouse even when she cannot see sales.
    shared = catalog.load_namespace_properties("shared")["namespace_id"]
    namespace = catalog.load_namespace_properties("sales")["namespace_id"]
    assign(peter, shared, users["anna"], "describe", True)
    assign(peter, namespace, users["anna"], "select", False)
    return users, namespace, table.current_snapshot().snapshot_id


def assign(peter, namespace, user, privilege, grant):
    path = f"permissions/namespace/{namespace}/assignments"
    entry = {"type": privilege, "user": user}
    present = entry in management(peter, path)["assignments"]
    if present != grant:
        management(peter, path, {"writes" if grant else "deletes": [entry]})


def set_sales_access(namespace, anna, *, grant):
    for attempt in range(3):
        try:
            # Each attempt checks the assignment in case only the response was lost.
            assign(sign_in("peter")["access_token"], namespace, anna, "select", grant)
            return
        except requests.RequestException:
            if grant or attempt == 2:
                raise
            time.sleep(1)
