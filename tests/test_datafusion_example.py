"""Run the DataFusion example against a fresh, isolated Compose project."""

import json
import subprocess
from pathlib import Path
from uuid import uuid4


def test_datafusion_example(tmp_path):
    examples = Path(__file__).resolve().parents[1] / "examples"
    compose = [
        "docker", "compose", "-p", f"datafusion-test-{uuid4().hex}",
        "-f", str(examples / "minimal" / "docker-compose.yaml"),
        "-f", str(examples / "datafusion" / "docker-compose.yaml"),
    ]

    def query(*options):
        return subprocess.run(
            [*compose, "run", "--rm", *options, "datafusion"],
            capture_output=True,
            text=True,
        )

    try:
        # Running twice covers bootstrap and reuse of the warehouse, table and rows.
        for _ in range(2):
            result = query()
            assert result.returncode == 0, result.stderr
            rows = [line.split("|")[1:-1] for line in result.stdout.splitlines() if line.startswith("|")]
            assert [[cell.strip() for cell in row] for row in rows] == [
                ["id", "destination"],
                ["2", "Berlin"],
                ["3", "Lisbon"],
            ]

        warehouse = json.loads((examples / "minimal" / "create-default-warehouse.json").read_text())
        warehouse["storage-profile"]["key-prefix"] = "different-prefix"
        mismatch = tmp_path / "warehouse.json"
        mismatch.write_text(json.dumps(warehouse))
        result = query("-v", f"{mismatch}:/example/warehouse.json:ro")
        assert result.returncode != 0
        assert "uses a different storage location" in result.stderr

        result = query("-e", "LAKEKEEPER_URL=http://catalog.example.invalid")
        assert result.returncode != 0
        assert "Use HTTPS" in result.stderr
    finally:
        subprocess.run([*compose, "down", "--volumes"], check=True)
