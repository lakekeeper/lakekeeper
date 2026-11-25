---
level: minor
---

A refusal that answers the caller with "not found" for another entity now says which entity failed, some refusals record the `failure_reason` that matches what happened, and some refusals now answer "not found".

New field on failed authorization records:

- `failure_entity_type`: the `entity_type` of the entity the failure is about, when the record does not name it. A request for a namespace in a warehouse that does not exist is recorded on the namespace with `failure_entity_type: "warehouse"`. A request for a table, view or generic table whose warehouse or namespace does not exist is recorded on the tabular with `failure_entity_type: "warehouse"` or `"namespace"`. Absent when the failure is about an entity the record names.

Changed answers and values:

- A warehouse the caller may not see: the record carries `cannot_see_resource` in place of `action_forbidden`. The response does not change.
- A namespace request in a warehouse that does not exist: the caller gets "namespace not found" in place of "warehouse not found", and the record's error is `NoSuchNamespaceException`. The `failure_reason` stays `resource_not_found`.
- A table, view or generic-table request whose warehouse or namespace does not exist: the caller gets "not found" for the tabular in place of "warehouse not found" or "namespace not found", and the record's error is `NoSuchTableException`, `NoSuchViewException` or `NoSuchGenericTableException`. The `failure_reason` stays `resource_not_found`.
- A refused action on a table, view or generic table that the request named by id: the record's error names it by id, not by name.
- A rename of a table or generic table that is refused on both ends: the caller gets the refusal of the source, and the record carries it.
- A load through a `referenced-by` chain: a view the caller may not see answers before a missing entry behind it. The caller gets "view not found", and the record carries `cannot_see_resource` in place of `resource_not_found`. A load of a generic table answered this way already.
- A commit of several tables, controlling several tasks, the task list filtered by several tabulars, and an undrop of several tabulars: the first tabular of the request that is missing, or that the caller may not see, answers, before a tabular the caller may see but not act on. The record carries the reason of the tabular that answers.
- A grant request, or a request that sets, deletes or lists tags, on an object in a warehouse of another project: the caller gets "not found" for the object it names, whatever the caller may do in that project. The record carries `cannot_see_resource`, and `failure_entity_type: "warehouse"` when the object is below the warehouse. Before, these requests answered "warehouse not found", and the tag routes `TagTargetNotFound`, recorded as `resource_not_found`; the grant listings and the tag routes did so only when the authorizer allowed the action.
- A register, and a list of the namespaces below a parent, in a warehouse that does not exist or that the caller may not use: the caller gets "not found" for the namespace it names in place of "warehouse not found", and the namespace's record carries `failure_entity_type: "warehouse"`. A register records the refusal on the warehouse as well, as a refused register does.
- An undrop in a warehouse that does not exist or that the caller may not use: the caller gets "not found" for the first tabular it names in place of "warehouse not found", and the record carries `failure_entity_type: "warehouse"`.
- Scheduling a task for a table, view or generic table, and listing the tasks of given tables, views or generic tables, in a warehouse that does not exist or that the caller may not use: the caller gets "not found" for the first of them in place of "warehouse not found". The record names the warehouse, so it carries no `failure_entity_type`.
- A revoke of the grants below a warehouse or namespace, by a caller who may not read those grants: the caller still gets "not found" for the warehouse or namespace, and the record carries `action_forbidden` in place of `cannot_see_resource`.
- Listing, controlling or scheduling the tasks of a table, view or generic table the caller may not see, and undropping one: the caller gets "not found", and the record carries `cannot_see_resource` in place of `action_forbidden`. A caller who may see it but not act still gets "forbidden", recorded as `action_forbidden`.

**What to do:** To tell a refused entity from the entity above it, read `failure_entity_type`. If you alert on `action_forbidden` for warehouses the caller cannot see, or for these task and undrop requests, also match `cannot_see_resource`. If you alert on `cannot_see_resource` for refused revokes of the grants below a warehouse or namespace, match `action_forbidden`.
