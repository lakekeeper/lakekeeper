---
level: minor
---

**Each entry of `authorizations` carries the new field `evaluation_errors`: the policies the authorizer skipped while deciding that entry's `action`, because evaluating them failed.**

The field is written on every entry. Only the entries of `POST /management/v1/action/batch-check` and of the `assume_role` check can list such policies, `[]` when the authorizer reports none; every other entry carries `[]`. The authorizers that Lakekeeper ships, OpenFGA and allow-all, report none. Each item has the fields of a `policy` item of `determined_by`, without its `type`, and a `kind` that says what failed:

- `policy-id`: the policy's id.
- `name`: the name the author gave the policy. Absent when it has none.
- `effect`: `permit` or `forbid`.
- `source`: where the policy comes from. Absent when the authorizer does not know.
- `kind`: what failed: `entity_does_not_exist`, `attribute_does_not_exist`, `type_error`, `integer_overflow`, `extension_function_failed`, `recursion_limit` or `other`. A later release may add a kind.

An item never carries the authorizer's error message.

**What to do:** Accept the field `evaluation_errors` on each entry of `authorizations`. A non-empty list means a policy failed to evaluate and was skipped. A skipped `forbid` policy can let requests through, so alert on a non-empty list and fix the policy.
