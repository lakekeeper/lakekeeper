---
level: none
---

A create of a table can write a refused `get_metadata` record on the new table after its allowed `create_table` record. This happens when the catalog or authorizer cannot be reached after the table is committed, with `internal_catalog_error` or `internal_authorization_error`. The table stays.

**What to do:** Nothing.
