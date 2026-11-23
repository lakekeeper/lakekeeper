---
level: none
---

Some refusals that answer the caller with "not found" now record the `failure_reason` that matches what happened, and some refusals now answer "not found".

- A warehouse the caller may not see: the record carries `cannot_see_resource` in place of `action_forbidden`. The response does not change.
- A namespace request in a warehouse that does not exist: the caller gets "namespace not found" in place of "warehouse not found", and the record's error is `NoSuchNamespaceException`. The `failure_reason` stays `resource_not_found`.
- Listing, controlling or scheduling the tasks of a table, view or generic table the caller may not see, and undropping one: the caller gets "not found", and the record carries `cannot_see_resource` in place of `action_forbidden`. A caller who may see it but not act still gets "forbidden", recorded as `action_forbidden`.

**What to do:** If you alert on `action_forbidden` for warehouses the caller cannot see, or for these task and undrop requests, also match `cannot_see_resource`.
