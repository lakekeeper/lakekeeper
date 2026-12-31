"""Match the latest notebook run to Lakekeeper and PostgreSQL logs on stdin."""

import json
import sys
from collections import Counter
from pathlib import Path

report = json.loads(Path("/tmp/report.json").read_text())
snapshot = str(report["snapshot"])
decisions = {}
loads = {}
completed = Counter()

for line in sys.stdin:
    if line.startswith("{"):
        record = json.loads(line)
        if record.get("event_source") == "audit" and record["record_type"] == "authorization":
            decisions[record["request_id"]] = record
        continue

    if not line.startswith(report["run"] + " ") or "vexec_parquet " not in line:
        continue
    prefix, message = line.split("vexec_parquet ", 1)
    _, login, pid, _ = prefix.split()
    kind, payload = message.split(" ", 1)
    if kind == "catalog":
        fields = dict(pair.split("=", 1) for pair in payload.split())
        if fields["table"] == "sales.transactions":
            # Planning and execution can share the same table load.
            loads[fields["request_id"]] = (login, pid, fields)
    elif kind == "lineage":
        event = json.loads(payload)
        inputs = {dataset["name"]: dataset for dataset in event["inputs"]}
        if "sales.transactions" in inputs:
            assert event["eventType"] == "COMPLETE"
            assert inputs.keys() == {"public.customers", "sales.transactions"}
            version = inputs["sales.transactions"]["facets"]["version"]["datasetVersion"]
            assert version == snapshot
            completed[login, pid, event["job"]["name"]] += 1

history = {"peter": [], "anna": []}
expected_events = Counter()
print("Login  Decision  PostgreSQL query ID     Lakekeeper request ID                 Snapshot")
for request_id, (login, pid, fields) in loads.items():
    audit = decisions[request_id]
    assert audit["actor"]["principal"] == report["users"][login]
    (entity,) = audit["entities"]
    assert (entity["namespace"], entity["table"]) == ("sales", "transactions")
    decision = audit["decision"]
    history[login].append(decision)
    query_id = fields["query_id"]
    if decision == "allowed":
        assert (fields["http"], fields["snapshot_id"]) == ("200", snapshot)
        # Anna runs the report twice in the same transaction.
        expected_events[login, pid, f"query.{query_id}"] += 2 if login == "anna" else 1
    else:
        assert (fields["http"], fields["snapshot_id"]) == ("404", "-1")
    print(f"{login:6} {decision:9} {query_id:23} {request_id}  {fields['snapshot_id']}")

assert history["anna"] == ["denied", "allowed", "denied"], history
assert history["peter"] == ["allowed"] * 3, history
assert completed == expected_events, (completed, expected_events)
print(
    f"Verified {completed.total()} OpenLineage events for public.customers and sales.transactions"
)
