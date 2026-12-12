"""Run with the datafusion service as described in examples/datafusion/README.md."""

import json
import os
import unittest
from pathlib import Path
from unittest.mock import Mock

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
