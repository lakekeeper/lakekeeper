---
level: minor
---

**A config request (`GET /v1/config`) for a warehouse name that no active warehouse has, or whose read of the name fails, writes a denied authorization record. Its entity names the warehouse by `project_id` and the new entity field `warehouse_name`.**

```text
GET /v1/config?warehouse=<name>
  get_config (warehouse entity: project_id, warehouse_name)
    unknown name          failure_reason resource_not_found, error NoSuchWarehouseException
    failing read of name  failure_reason internal_catalog_error
```

A config request for an active warehouse writes its record with the warehouse by `warehouse_id`, as before. A warehouse that is not active is recorded by name, like an unknown name.

**What to do:** Accept the entity field `warehouse_name`. To find config requests for unknown warehouses, match `get_config` with `warehouse_name` and the `failure_reason` `resource_not_found`.
