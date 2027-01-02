# OpenFGA Public Access Permissions via Contextual Tuples

**Issue:** lakekeeper/lakekeeper#1185

## Intent and why

OpenFGA 0.8.5 bound wildcard (`:*`) tuples to a single type and stopped matching usersets such as `role:<id>#assignee`. Lakekeeper stores `managed_access` as `user:*` and `role:*` tuples, so a check performed as `role:<id>#assignee` never sees managed access and `managed_access_inheritance` is false for roles. The server currently hides this with refusals for role actors. The goal is for a role subject to get the same managed-access enforcement as a concrete user holding the same grants, and to remove those refusals.

## Goals

- Make `role:<id>#assignee` checks resolve `managed_access` (including managed access inherited from parent namespaces) via a synthetic user and a contextual tuple.
- Remove `role:*` from the `managed_access` type restriction, from tuple writes, and from tuple deletes; read and write only `user:*`.
- Remove the server-side refusals that exist only for this limitation: `is_refused_for_role` (move/accept checks), `check_assignment_writes` (assumed-role grant writes), `set_namespace_managed_access` (assumed-role managed-access change), and `assumed_role_restriction` in `grant.rs`.
- Keep existing behavior for concrete users unchanged.

## Non-goals

- No new authorization actions or relations.
- Do not re-encode OpenFGA relation semantics in Rust.

## Constraints

- OpenFGA wildcards are type-bound and cannot match usersets; a model-only fix is impossible.
- `openfga-client 0.7.0` already supports contextual tuples in `check` and per `BatchCheckItem`; no dependency bump.
- Model bump follows the repository process: rename `authz/openfga/v4.17` to `v4.18`, update `crates/authz-openfga/src/migration.rs` (`V4_CURRENT_MODEL_VERSION`, `V4_CURRENT_MODEL_JSON` include, expect string), regenerate `schema.json` with `just update-openfga`, and validate with `just test-openfga`.
- Per repository rules, do not hand-edit `schema.json`, fixtures from generated sources, or re-encode relations; keep `allow` lints from growing.
- No SQL or audit-format changes are expected; run the standard verification (`just check`, relevant tests) when implementing.

## Approaches considered

1. **Centralize synthetic-user substitution in the authorizer (chosen).** In `OpenFGAAuthorizer`, any check whose subject is a role userset (`role:<id>#assignee`) is rewritten to a fresh synthetic `user:<uuid>` carrying the contextual tuple `user:<uuid> assignee role:<id>`. This applies to single `check`, each `BatchCheckItem` (including guard checks), and `list_objects` where a checked relation can reach managed access. One choke point covers all callers. Cost: one extra contextual tuple per role-subject check and a subject-aware authorizer wrapper.
2. **Patch only managed-access call sites.** Construct synthetic users only in move/accept/managed-access handlers. Smaller authorizer change, but scattered, misses guards and batch paths, and leaves `role:*` writes in place. Rejected.
3. **Model-only fix.** Impossible under OpenFGA 0.8.5 type-bound wildcards (a wildcard matches a direct type only, and per-role tuples cannot mean everyone). Rejected.

## Design decisions

- The synthetic user id is fresh per check/item, so it cannot collide with a real user or carry stored grants; its only relation is the contextual `assignee` tuple to the checked role.
- Contextual tuples are attached per `BatchCheckItem` because OpenFGA has no batch-level contextual-tuple field.
- The model bump is a folder rename (`v4.17` to `v4.18`), not a new folder alongside, since no tuple rewrite is required; legacy `role:*` tuples become inert.
- `get_managed_access` should match the `user:*` tuple specifically so legacy tuples cannot affect the result (defensive).
- All four refusal paths are removed in the same change, and tests/docs that pinned the old role limitation are updated: `authz/openfga/v4.17/store.fga.yaml`, `authz/openfga/README.md`, `docs/docs/authorization-openfga.md`, and Rust unit/integration tests.

## What is left to the builder

- Exact helper/signature design for role-subject extraction and contextual-tuple construction, including explicit `for_user` roles, assumed-role `Actor`, guard tuples, and `list_objects`.
- Test matrix covering role actors with managed access, moves, grants, managed-access changes, batch checks, and role ownership.
- Fixture updates required by removing `role:*` from the model and from stored managed-access tuples.
