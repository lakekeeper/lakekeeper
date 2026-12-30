---
level: major
---

**An authorization record lists the decisions behind the answer. Each entry of `authorizations` carries the new field `purpose`, a listing counts what it hides, and a long record is split into linked parts.**

- `requested`: the action the request asked for, or one check of a batch check.
- `required`: another decision the request also needed, for example whether the caller may see the object.
- `response`: a question whose answer only shapes what the caller gets back, for example `write_data` when a table is loaded. The action was not carried out, and a refusal does not refuse the request.

Before, most records had one entry for each pair of an action and an object. Now each decision has its own entry, with its own `allowed`, `determined_by` and `evaluation_errors`. A listing has an entry for each object it shows, and a `get_*_actions` answer one for each action it reports.

Changed values:

- The `requested` entry has the verdict of its own check. On a denied record it can be `allowed: true` when another decision refused the request. It has no `allowed` when the check gave no answer. It is absent when the request was refused before its action was checked; the top-level `actions` names the action.
- An action that the authorizer allows and a rule of Lakekeeper refuses, such as the delete of a `system` role or a tag that does not exist, has two entries: the `requested` one with `allowed: true`, and a `required` one with `allowed: false`. The second has the new `determined_by` type `catalog-rule`, whose `rule` names the rule.
- A commit of several tables has one `requested` entry per table, with the action of that table. Before, it had one entry for each pair of a table and an action.
- A check of a batch check whose action names a namespace, such as the destination of a `move`, also has a `required` entry with the same `id`: whether the caller may see that namespace.
- A request about another user or role has an `introspect_permissions` entry, also when it is allowed: whether the caller may ask, with the policies that decided it. If everyone gets the same answer, no right is needed, and `determined_by` names the rule `same_answer_for_everyone`. Its `for_principal` names whom the caller asks about. It is `requested` on a `get_*_actions` or `grantable-privileges` record, and `required`, without an `id`, on a batch check. There, objects on which the same policies allow it share one entry.
- A `grantable-privileges` record of a resource has one `response` entry for each privilege, with the action `apply_grants` and the privilege in `privileges`. Before, it had one entry for `introspect_permissions` with `allowed: true`.
- A load through a view whose owner's rights were checked names that owner in `for_principal` of the table's entries.
- `request_id` is the `x-request-id` the caller sent, cut to 256 bytes. The response header and the other log lines have the same value.

New fields:

- `hidden_objects`: on a listing that checks each object, how many it left out because the caller may not see them.
- `repeated_decisions`: on a batch check about another principal, how many `introspect_permissions` decisions are left out because they equal a listed one but for their object.
- `authorizations[].refused_grants`: on a refused `apply_grants`, the parts the caller may not apply, each with its `operation`, `privilege` and `principal`.
- `split`: on a record whose line would be longer than 8 KiB, with `id`, `index` and `total`. Lakekeeper writes such a record as several records, each with whole entries of `authorizations` and its own `event_id`. `split.id` is the same on all of them. The fields outside `authorizations` and `entities` are repeated. A list of `actions` over 1 KiB is shortened: a part has in full the actions its entries are about, and only the name of the others.

New records:

- A create or register of a table writes a second record with the same `request_id` and action once the table exists. Its entries are the decisions on what the response may show.
- A request to the S3 signer whose warehouse `use` is refused writes a denied record. It names the file and the action that the request asked for, and has an entry for the refused `use`.

**What to do:** Accept the fields `purpose`, `split`, `hidden_objects`, `repeated_decisions` and `refused_grants`, and the `determined_by` type `catalog-rule`. Check these queries:

- A query for refusals by `authorizations[].allowed == false` also finds a refused `response` decision on an allowed request. Leave out entries with `purpose: response`, or read `decision`.
- A query for grants by an entry with `action_name: apply_grants` also finds the answers of `grantable-privileges`. Read the top-level `actions`, or leave out entries with `purpose: response`.
- A query for a refused action, for example an entry with `action_name: drop` and `allowed: false`, no longer finds a request that another decision refused. Read the top-level `actions` and `decision`.
- A query that counts entries to count requests must count each `request_id` once.
- A query that expects one entry for each batch check must group the entries by `id`.
