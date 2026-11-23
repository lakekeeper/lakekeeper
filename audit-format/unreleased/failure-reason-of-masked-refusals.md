---
level: none
---

Some refusals now answer the caller with "not found" and record the `failure_reason` that matches what happened.

- Listing, controlling or scheduling the tasks of a table, view or generic table the caller may not see, and undropping one: the caller gets "not found", and the record carries `cannot_see_resource` in place of `action_forbidden`. A caller who may see it but not act still gets "forbidden", recorded as `action_forbidden`.

**What to do:** If you alert on `action_forbidden` for these requests, also match `cannot_see_resource`.
