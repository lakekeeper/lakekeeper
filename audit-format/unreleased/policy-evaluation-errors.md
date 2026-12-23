---
level: minor
---

**Each entry of `authorizations` carries the new field `evaluation_errors`: the policies the authorizer skipped in its decisions on that entry's action, because evaluating them failed.**

The field is written on every entry, `[]` when the authorizer reports no such policy. The authorizers that Lakekeeper ships, OpenFGA and allow-all, report none, so their entries carry `[]`. Each item names the policy as an item of `determined_by` does, and what failed:

- `policy-id`: the policy's id.
- `name`: the name the author gave the policy. Absent when it has none.
- `effect`: `permit` or `forbid`.
- `source`: where the policy comes from. Absent when the authorizer does not know.
- `kind`: what failed: `entity-does-not-exist`, `attribute-does-not-exist`, `type-error`, `integer-overflow`, `extension-function-failed`, `recursion-limit` or `other`. A later release may add a kind.

An item never carries the authorizer's error message.

**What to do:** Accept the field `evaluation_errors` on each entry of `authorizations`. A skipped `forbid` policy can let a request through, so alert on entries whose `evaluation_errors` is not empty.
