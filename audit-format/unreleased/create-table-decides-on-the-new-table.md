---
level: none
---

The second record of a create or register of a table can be `"denied"`: with `cannot_see_resource` when the caller of a register may not see the new table, and with `internal_catalog_error` or `internal_authorization_error` when the catalog or authorizer cannot be reached after the table is committed. The table stays.

**What to do:** Nothing.
