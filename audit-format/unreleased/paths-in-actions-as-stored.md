---
level: none
---

The actions of a move (`move`, `accept_moved_namespace` and `accept_moved_tabular`) carry their namespace paths as stored, whatever upper and lower case the request used. This holds in the entries of a batch check, and in the record of a move once its `move` action is checked, whether that check allows it, refuses it or fails. A record keeps the request's spelling when the request ends before its `move` action is checked, for example a replay, a move of an object that does not exist, a move into a namespace that does not exist, or a rename of a table, view or generic table that is refused `rename` or creation at the destination. A batch check entry also keeps the request's spelling when the batch check fails, when its warehouse does not exist, or when its path names a namespace that does not exist or that the caller may not see.

- `destination` of `move`, and `source` of `accept_moved_namespace` and `accept_moved_tabular`: the namespace path as stored. A namespace move's `destination` is the stored path of its parent, followed by the new name as the request gives it.
- `authorizations[].action` of a batch check: these paths as stored.
- The message of a refusal (403), and the record's `error.message`, where it prints these paths: the paths as stored.

Changed answers and values:

- A batch check whose namespace checks name one namespace in several spellings, such as `Sales` and `sales`: every spelling finds it. Before, only one spelling found it, and a check under another spelling answered `false`, or failed the batch with "namespace not found" with `error-on-not-found`.

**What to do:** When you search for one of these paths, ignore upper and lower case.
