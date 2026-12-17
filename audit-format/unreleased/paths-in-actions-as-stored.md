---
level: none
---

Records of allowed requests spell the namespace paths of move actions as stored, whatever upper and lower case the request used. A replay, a refused or failed request, and a batch check entry in a warehouse that does not exist, or whose path names a namespace that does not exist or that the caller may not see, can keep the request's spelling.

- `destination` of `move`, and `source` of `accept_moved_namespace` and `accept_moved_tabular`: the namespace path as stored. A namespace move's `destination` is the stored path of its parent, followed by the new name as the request gives it.
- `authorizations[].action` of a batch check: these paths as stored.
- The message of a refusal (403), and the record's `error.message`, where it prints these paths: the paths as stored.

Changed answers and values:

- A batch check whose namespace checks name one namespace in several spellings, such as `Sales` and `sales`: every spelling finds it. Before, only one spelling found it, and a check under another spelling answered `false`, or failed the batch with "namespace not found" with `error-on-not-found`.
- A request that names one namespace in several spellings, when a table, view or generic table it names in that namespace does not exist. A commit of several tables, and a batch check of tables, views or generic tables with `error-on-not-found`: the record carries no `failure_entity_type`. A load through a `referenced-by` chain: the record carries none for a missing target, and `failure_entity_type: "view"` for a missing view, except on the load of a view. Before, these records could carry `failure_entity_type: "namespace"` although the namespace exists.

**What to do:** When you search for one of these paths, ignore upper and lower case.
