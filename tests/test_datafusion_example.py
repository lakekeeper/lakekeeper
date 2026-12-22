"""Run with the datafusion service as described in examples/datafusion/README.md."""

import json
import os
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import requests
from datafusion import SessionContext
from query import check_response, run_query


class DataFusionExampleTest(unittest.TestCase):
    def test_bootstrap_only_accepts_the_expected_error(self):
        response = Mock(status_code=400)
        expected = (400, "CatalogAlreadyBootstrapped")
        response.json.return_value = {"error": {"type": expected[1]}}
        check_response(response, expected)

        response.status_code = 403
        with self.assertRaisesRegex(RuntimeError, "HTTP 403"):
            check_response(response, expected)

        response.status_code = 400
        response.json.return_value = {"error": {"type": "InvalidRequest"}}
        with self.assertRaisesRegex(RuntimeError, "HTTP 400"):
            check_response(response, expected)

    @patch("query.prepare_warehouse")
    @patch("query.DemoCatalog")
    def test_unrelated_table_is_never_used(self, load, prepare):
        url = "https://catalog.example.invalid"
        project = "11111111-1111-1111-1111-111111111111"
        warehouse = {"project-id": project, "warehouse-name": "other"}
        catalog = load.return_value
        catalog.uri = f"{url}/catalog"
        catalog.properties = {"prefix": prepare.return_value}
        table = catalog.create_table_if_not_exists.return_value
        session = Mock()
        for snapshot in (None, Mock()):
            with self.subTest(snapshot=snapshot):
                table.properties = {}
                table.current_snapshot.return_value = snapshot
                with self.assertRaisesRegex(RuntimeError, "not a DataFusion demo table"):
                    run_query(session, url, warehouse)
                table.append.assert_not_called()
                catalog.load_table.assert_not_called()

        prepare.assert_called_with(url, warehouse)
        load.assert_called_with("lakekeeper", uri=f"{url}/catalog", warehouse=f"{project}/other")

        # A different table can occupy the same name when the catalog reloads it.
        table.current_snapshot.return_value = Mock()
        table.properties = {"lakekeeper.example": "datafusion"}
        catalog.load_table.return_value.properties = {"lakekeeper.example": "other"}
        with self.assertRaisesRegex(RuntimeError, "not a DataFusion demo table"):
            run_query(session, url, warehouse)
        session.register_table.assert_not_called()

    @patch("query.DemoCatalog")
    @patch("query.requests.get")
    @patch("query.requests.post")
    def test_warehouse_identity_before_namespace_creation(self, post, get, load):
        warehouse = json.loads(Path(__file__).with_name("warehouse.json").read_text(encoding="utf-8"))
        existing = {"name": "Demo", "warehouse-id": "original", "storage-profile": warehouse["storage-profile"]}
        post.return_value.status_code = get.return_value.status_code = 200
        post.return_value.json.return_value = existing
        catalog = load.return_value
        catalog.uri = "https://catalog.example.invalid/catalog"
        catalog.properties = {"prefix": "replacement"}
        for warehouses in ([], [existing]):
            with self.subTest(warehouses=warehouses):
                post.reset_mock()
                get.return_value.json.return_value = {"warehouses": warehouses}
                with self.assertRaisesRegex(RuntimeError, "REST prefix"):
                    run_query(Mock(), "https://catalog.example.invalid", warehouse)
                self.assertEqual(post.call_count, 1 if warehouses else 2)  # Bootstrap and optional creation.
                catalog.create_namespace_if_not_exists.assert_not_called()

    @patch("query.prepare_warehouse", return_value="original")
    @patch("requests.adapters.HTTPAdapter.send")
    def test_catalog_cannot_switch_endpoints(self, send, prepare):
        warehouse = {"project-id": "project", "warehouse-name": "demo"}
        url = "https://catalog.example.invalid"
        for uri in ("http://lakekeeper:8181/catalog", "http://other.invalid/catalog", "https://other.invalid/catalog"):
            with self.subTest(uri=uri):
                config = {"defaults": {"prefix": "original"}, "overrides": {"uri": uri}}
                response = requests.Response()
                response.status_code = 200
                response._content = json.dumps(config).encode()
                send.return_value = response
                with self.assertRaisesRegex(ValueError, "different catalog URI"):
                    run_query(Mock(), url, warehouse)
                send.assert_called_once()
                send.reset_mock()

        redirect = requests.Response()
        redirect.status_code = 302
        redirect.headers["Location"] = "http://lakekeeper:8181/catalog/v1/config"
        redirect._content = b""
        send.return_value = redirect
        with self.assertRaises(requests.TooManyRedirects):
            run_query(Mock(), url, warehouse)
        send.assert_called_once()

    def test_repeated_query_and_invalid_settings(self):
        settings = Path(__file__).with_name("warehouse.json")
        warehouse = json.loads(settings.read_text(encoding="utf-8"))
        url = os.environ["LAKEKEEPER_URL"]

        # The second run must reuse the warehouse and table without appending duplicate rows.
        for _ in range(2):
            session = SessionContext()
            self.assertEqual(
                run_query(session, url, warehouse).to_pylist(),
                [{"id": 2, "destination": "Berlin"}, {"id": 3, "destination": "Lisbon"}],
            )

        with self.assertRaisesRegex(ValueError, "Use HTTPS"):
            run_query(session, "http://catalog.example.invalid", warehouse)

        warehouse["storage-profile"]["key-prefix"] = "different-prefix"
        with self.assertRaisesRegex(RuntimeError, "uses a different storage location"):
            run_query(session, url, warehouse)


if __name__ == "__main__":
    unittest.main()
