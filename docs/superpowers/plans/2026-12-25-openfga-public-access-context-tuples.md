# OpenFGA Public Access Context Tuples Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make OpenFGA checks for a role userset (`role:<id>#assignee`) see `managed_access` by rewriting the subject to a fresh synthetic user with a contextual `assignee` tuple, store managed access only as `user:*`, and remove the server-side assumed-role refusals that hid the limitation.

**Architecture:** A small crate-private helper (`role_subject.rs`) recognises `role:<uuid>#assignee` subjects and returns `user:<uuid>` plus one contextual tuple. The three `OpenFGAAuthorizer` check entry points (`check`, `batch_check`, `list_objects`) apply it, so every caller — guards, `/permissions/check`, grants, moves — is covered at one choke point. Managed-access writes and reads use `user:*` only, the model bumps `v4.17` -> `v4.18` with `role:*` removed from `managed_access`, and the four refusal paths are deleted.

**Tech Stack:** Rust, `lakekeeper-authz-openfga`, `openfga-client` 0.7 (contextual tuples already supported), OpenFGA model (`fga` CLI), `just`, `cargo nextest`, PostgreSQL test backend (`#[lakekeeper_storage_postgres::db_test]`).

**Spec:** `docs/superpowers/specs/2026-12-25-openfga-public-access-context-tuples-design.md`

## Global Constraints

- Do not re-encode OpenFGA relation semantics in Rust; the contextual tuple is data attached to the check, not a relation rewrite.
- `openfga-client` stays at 0.7.x: `OpenFgaClient::check` takes `contextual_tuples: Option<Vec<TupleKey>>`, `BatchCheckItem.contextual_tuples` is `Option<ContextualTupleKeys>`, and `list_objects` takes `contextual_tuples`. No dependency bump.
- The synthetic user is fresh for every check/item: `user:<uuid v7>` with the only relation `user:<uuid> assignee role:<id>` supplied as a contextual tuple. The contextual tuple is per `BatchCheckItem`, never batch-wide.
- Model bump follows the repository process: rename `authz/openfga/v4.17` to `authz/openfga/v4.18`, update `crates/authz-openfga/src/migration.rs` (`V4_CURRENT_MODEL_VERSION`, `V4_CURRENT_MODEL_JSON` include, `expect` message), regenerate with `just update-openfga`, validate with `just test-openfga`. Never hand-edit `schema.json`.
- No SQL changes, no audit-format changes, no OpenAPI shape changes. Do not run `just sqlx-prepare` or add audit fragments.
- Follow repo style: no new `#[allow]` and never grow an existing one; `thiserror`/`tracing`/`typed-builder` patterns; comments describe current behavior without "previously", "rather than", "no longer", or plan labels.
- Do not hand-edit historical release notes (`site/docs/about/release-notes.md`, `site/docs/about/enterprise-release-notes.md`); they describe past releases.
- Never skip or disable tests. Assert exact expected values, not approximate sets.
- Treat all `pub` items as downstream API: removing `error::OpenFGAError::GrantRoleWithAssumedRole` and `NotSupportedWithAssumedRole` must be named in the PR description under `## Downstream follow-up`.
- Execution needs: Postgres reachable at `DATABASE_URL` (see `CONTRIBUTING.md`), OpenFGA `v1.14` (run with `podman`, never Docker), `fga` CLI (not installed in this checkout), `cargo nextest`. OpenFGA tests are excluded by the default nextest filter; set both `LAKEKEEPER_TEST__OPENFGA__ENDPOINT` (authz-openfga tests) and `LAKEKEEPER__OPENFGA__ENDPOINT` (integration harness) to the same endpoint.

## Review Focus

- A role subject under managed access inherited from a warehouse or ancestor namespace: `managed_access_inheritance` is true for the role and ownership-derived `manage_grants` is false, as for a user with the same grants (Task 2 `role_subject_resolves_managed_access_inherited_from_the_warehouse`; Task 4 move tests).
- A batch check mixing role items and guard checks: each item carries only its own fresh synthetic user and contextual tuple; a role actor's guard sees managed access and is refused when ownership is stripped (Task 2 `batch_check_gives_each_role_item_its_own_contextual_tuple`, `a_role_actor_guard_check_sees_managed_access`).
- `list_objects` for a role subject where managed access suppresses ownership-derived `manage_grants`: the namespace is absent (Task 2 `list_objects_for_a_role_omits_namespaces_whose_ownership_managed_access_strips`).
- Granting below the warehouse under an assumed role through `/grants` and `/permissions/.../assignments`: allowed where a user would be, denied once managed access strips ownership, while a direct `manage_grants` survives (Task 4 `test_managed_access_warehouse_inheritance_role`, `an_assumed_role_grants_below_the_warehouse`).
- Moving a namespace or table into/out of managed access and toggling namespace managed access under an assumed role: same outcome as a user with identical grants, and denied at a managed destination without `manage_grants` (Task 4 `an_assumed_role_moves_a_namespace_like_a_user`, `an_assumed_role_needs_grant_authority_at_a_managed_parent`, `an_assumed_role_moves_tables_and_changes_managed_access_like_a_user`, `an_assumed_role_needs_grant_authority_at_a_managed_destination`).

---

### Task 1: Role-subject rewriting helper

**Files:**
- Create: `crates/authz-openfga/src/role_subject.rs`
- Modify: `crates/authz-openfga/src/lib.rs` (add `mod role_subject;` after `mod relations;`)
- Test: unit tests in `crates/authz-openfga/src/role_subject.rs`

**Interfaces:**
- Consumes: `crate::entities::{OpenFgaEntity, ParseOpenFgaEntity}`, `crate::relations::RoleRelation`, `lakekeeper::service::RoleId`, `openfga_client::client::TupleKey`.
- Produces:
  - `pub(crate) struct RewrittenSubject { pub(crate) user: String, pub(crate) contextual_tuple: Option<TupleKey> }` (`Debug, Clone, PartialEq, Eq`)
  - `pub(crate) fn rewrite_role_userset(subject: &str) -> RewrittenSubject`
  - Private `fn unchanged(subject: &str) -> RewrittenSubject`.

- [ ] **Step 1: Write the failing unit tests**

```rust
#[test]
fn a_user_subject_is_left_unchanged() {
    assert_eq!(
        rewrite_role_userset("user:oidc~alice"),
        RewrittenSubject { user: "user:oidc~alice".into(), contextual_tuple: None }
    );
}

#[test]
fn a_role_userset_becomes_a_fresh_user_with_an_assignee_tuple() {
    let role_id = RoleId::new(Uuid::now_v7());
    let rewritten = rewrite_role_userset(&format!("{}#assignee", role_id.to_openfga()));
    let uuid = rewritten.user.strip_prefix("user:").expect("synthetic user type");
    assert!(Uuid::parse_str(uuid).is_ok(), "synthetic id is a uuid: {}", rewritten.user);
    assert_eq!(
        rewritten.contextual_tuple,
        Some(TupleKey {
            user: rewritten.user.clone(),
            relation: "assignee".to_string(),
            object: role_id.to_openfga(),
            condition: None,
        })
    );
}

#[test]
fn two_rewrites_of_the_same_role_get_distinct_users() {
    let subject = format!("{}#assignee", RoleId::new(Uuid::now_v7()).to_openfga());
    assert_ne!(rewrite_role_userset(&subject).user, rewrite_role_userset(&subject).user);
}

#[test]
fn a_role_without_the_assignee_suffix_is_left_unchanged() {
    let role = RoleId::new(Uuid::now_v7()).to_openfga();
    assert_eq!(
        rewrite_role_userset(&role),
        RewrittenSubject { user: role, contextual_tuple: None }
    );
}

#[test]
fn a_malformed_role_userset_is_left_unchanged() {
    assert_eq!(
        rewrite_role_userset("role:not-a-uuid#assignee"),
        RewrittenSubject { user: "role:not-a-uuid#assignee".into(), contextual_tuple: None }
    );
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test -p lakekeeper-authz-openfga role_subject`
Expected: FAIL to compile with missing function `rewrite_role_userset` / module `role_subject`.

- [ ] **Step 3: Implement `rewrite_role_userset`**

In `role_subject.rs`: strip `#assignee` and require a leading `role:`; validate the role object with `RoleId::parse_from_openfga(role_object)`; on anything else return `unchanged(subject)`. For a valid role, create `let synthetic = format!("user:{}", uuid::Uuid::now_v7());` and return `RewrittenSubject { user: synthetic.clone(), contextual_tuple: Some(TupleKey { user: synthetic, relation: RoleRelation::Assignee.to_string(), object: role_id.to_openfga(), condition: None }) }`. Add `mod role_subject;` to `lib.rs`.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test -p lakekeeper-authz-openfga role_subject`
Expected: PASS (5 tests).

- [ ] **Step 5: Commit**

```bash
git add crates/authz-openfga/src/role_subject.rs crates/authz-openfga/src/lib.rs
git commit -m "feat(authz-openfga): add role subject contextual tuple helper"
```

---

### Task 2: Apply contextual tuples in the authorizer check paths

**Files:**
- Modify: `crates/authz-openfga/src/authorizer.rs`
- Test: `openfga_integration_tests` module in `crates/authz-openfga/src/authorizer.rs`

**Interfaces:**
- Consumes: `rewrite_role_userset` / `RewrittenSubject` from Task 1; `openfga_client::client::ContextualTupleKeys`; existing `OpenFGAAuthorizer::{check, batch_check, list_objects, check_actions_with_permission_guard}` signatures unchanged.
- Produces: role-subject rewriting in `check`, each `BatchCheckItem` in `batch_check`, and `list_objects`; non-role subjects pass through unchanged with `None` contextual tuples.

- [ ] **Step 1: Write the failing OpenFGA integration tests**

Add four tests in `crates/authz-openfga/src/authorizer.rs` under `mod tests::openfga_integration_tests`. Helper setup shared by them:

```rust
let authorizer = new_authorizer_in_empty_store().await;
let owner = UserId::new_unchecked("oidc", "owner");
let role_id = RoleId::new(Uuid::now_v7());
let warehouse_id = WarehouseId::new_random();
let namespace_id = NamespaceId::new_random();
let role_md = RequestMetadata::test_user_assumed_role(owner.clone(), role_id);
authorizer
    .create_namespace(&role_md, namespace_id, NamespaceParent::Warehouse(warehouse_id))
    .await
    .unwrap();
authorizer
    .write(
        Some(vec![TupleKey {
            user: "user:*".to_string(),
            relation: "managed_access".to_string(),
            object: warehouse_id.to_openfga(),
            condition: None,
        }]),
        None,
    )
    .await
    .unwrap();
let role_subject = format!("{}#assignee", role_id.to_openfga());
```

`role_subject_resolves_managed_access_inherited_from_the_warehouse`:

```rust
assert!(authorizer.check(CheckRequestTupleKey {
    user: role_subject.clone(),
    relation: NamespaceRelation::ManagedAccessInheritance.to_string(),
    object: namespace_id.to_openfga(),
}).await.unwrap(), "role subject must see managed access inherited from the warehouse");
assert!(!authorizer.check(CheckRequestTupleKey {
    user: role_subject,
    relation: NamespaceRelation::ManageGrants.to_string(),
    object: namespace_id.to_openfga(),
}).await.unwrap(), "managed access strips ownership-derived manage_grants from a role");
```

`batch_check_gives_each_role_item_its_own_contextual_tuple`: create the namespace with an admin user metadata, write warehouse `managed_access: user:*`, write `(role_a#assignee, ownership, namespace)` and `(role_a#assignee, select, namespace)`; call `authorizer.batch_check(vec![...])` with four keys and assert exactly:

```rust
assert_eq!(results, vec![true, false, false, true]);
// role_a ManagedAccessInheritance -> true
// role_a ManageGrants             -> false (ownership stripped)
// role_b Select                   -> false (role_b has no grant, no cross-item leakage)
// role_a Select                   -> true (direct grant survives the contextual rewrite)
```

`list_objects_for_a_role_omits_namespaces_whose_ownership_managed_access_strips`:

```rust
let objects = authorizer
    .list_objects(
        FgaType::Namespace.to_string(),
        NamespaceRelation::ManageGrants.to_string(),
        role_subject,
    )
    .await
    .unwrap();
assert_eq!(objects, Vec::<String>::new());
```

`a_role_actor_guard_check_sees_managed_access`: with the shared setup, build `let role = Arc::new(Role::new_random_with_id(role_id)); let actor = Actor::Role { principal: owner, assumed_role: role };` and call:

```rust
let result = authorizer
    .check_actions_with_permission_guard(
        &actor,
        vec![CheckRequestTupleKey {
            user: "user:oidc~inspected".to_string(),
            relation: NamespaceRelation::CanGetMetadata.to_string(),
            object: namespace_id.to_openfga(),
        }],
        vec![CheckRequestTupleKey {
            user: role_subject,
            relation: NamespaceRelation::CanReadAssignments.to_string(),
            object: namespace_id.to_openfga(),
        }],
    )
    .await;
assert!(matches!(result, Err(IsAllowedActionError::CannotInspectPermissions(_))));
```

- [ ] **Step 2: Run the tests to verify they fail**

Start OpenFGA (podman, see Global Constraints), export endpoints, then run:

`cargo nextest run -p lakekeeper-authz-openfga --all-features --ignore-default-filter -E "test(role_subject_resolves_managed_access_inherited_from_the_warehouse) or test(batch_check_gives_each_role_item_its_own_contextual_tuple) or test(list_objects_for_a_role_omits_namespaces_whose_ownership_managed_access_strips) or test(a_role_actor_guard_check_sees_managed_access)"`

Expected: FAIL (role subject does not see `user:*` managed access; batch/list/guard answers correspond to the old behaviour).

- [ ] **Step 3: Apply the rewrite in `check`, `batch_check`, and `list_objects`**

- Import `ContextualTupleKeys` from `openfga_client::client` and `rewrite_role_userset` from `crate::role_subject`.
- `check`: convert the key, call `let rewritten = rewrite_role_userset(&key.user);`, send `CheckRequestTupleKey { user: rewritten.user, ..key }` with `rewritten.contextual_tuple.map(|t| vec![t])` as the second argument to `self.client.check(...)`.
- `batch_check`: map each tuple key to `let rewritten = rewrite_role_userset(&key.user);` and construct `BatchCheckItem { tuple_key: Some(CheckRequestTupleKey { user: rewritten.user, ..key }), contextual_tuples: rewritten.contextual_tuple.map(|t| ContextualTupleKeys { tuple_keys: vec![t] }), context: None, correlation_id: i.to_string() }`.
- `list_objects`: call `let rewritten = rewrite_role_userset(&user);` and pass `rewritten.user` and `rewritten.contextual_tuple.map(|t| vec![t])` to `self.client.list_objects(...)`.

Do not change `is_refused_for_role` yet; Task 4 removes it with its integration tests.

- [ ] **Step 4: Run the tests to verify they pass**

Run the same nextest command as Step 2.
Expected: PASS (4 tests). Also run `cargo nextest run -p lakekeeper-authz-openfga --all-features --ignore-default-filter -E "test(test_get_allowed_actions_as_role) or test(role_member_can_assume_parent_transitively)"`; Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/authz-openfga/src/authorizer.rs
git commit -m "feat(authz-openfga): check role subjects through contextual tuples"
```

---

### Task 3: Store and read managed access only on `user:*`

**Files:**
- Modify: `crates/authz-openfga/src/api.rs` (`get_managed_access`, `set_managed_access`)
- Test: `openfga_integration_tests` module in `crates/authz-openfga/src/api.rs`

**Interfaces:**
- Consumes: existing `OpenFGAAuthorizer::read_all` (`pub(crate)`), `ReadRequestTupleKey`, `TupleKey`, `TupleKeyWithoutCondition`.
- Produces: `get_managed_access` reads `ReadRequestTupleKey { user: "user:*", relation: managed_access, object }`; `set_managed_access` writes or deletes exactly one `TupleKey { user: "user:*", relation: managed_access, object }`.

- [ ] **Step 1: Write the failing test**

Add `managed_access_is_stored_only_as_the_user_wildcard` in `crates/authz-openfga/src/api.rs`:

```rust
async fn stored_managed_access_users(
    authorizer: &OpenFGAAuthorizer,
    namespace_id: NamespaceId,
) -> Vec<String> {
    authorizer
        .read_all(Some(ReadRequestTupleKey {
            user: String::new(),
            relation: AllNamespaceRelations::ManagedAccess.to_string(),
            object: namespace_id.to_openfga(),
        }))
        .await
        .unwrap()
        .into_iter()
        .filter_map(|t| t.key)
        .map(|k| k.user)
        .collect()
}

#[tokio::test]
async fn managed_access_is_stored_only_as_the_user_wildcard() {
    let (_, authorizer) = authorizer_for_empty_store().await;
    let namespace_id = NamespaceId::from(Uuid::now_v7());
    set_managed_access(authorizer.clone(), &namespace_id, true).await.unwrap();
    assert_eq!(
        stored_managed_access_users(&authorizer, namespace_id).await,
        vec!["user:*".to_string()]
    );
    set_managed_access(authorizer.clone(), &namespace_id, false).await.unwrap();
    assert_eq!(stored_managed_access_users(&authorizer, namespace_id).await, Vec::<String>::new());
    assert!(!get_managed_access(&authorizer, &namespace_id).await.unwrap());
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run with OpenFGA env:

`cargo nextest run -p lakekeeper-authz-openfga --all-features --ignore-default-filter -E "test(managed_access_is_stored_only_as_the_user_wildcard)"`

Expected: FAIL with `users == ["user:*", "role:*"]` (order may vary).

- [ ] **Step 3: Change `get_managed_access` and `set_managed_access`**

- In `get_managed_access`, set `user: "user:*".to_string()` in the `ReadRequestTupleKey`; keep the relation and object as they are. This ignores any legacy `role:*` tuple in old stores.
- In `set_managed_access`, replace the two-element `tuples` vector with the single `user: "user:*"` `TupleKey`; the existing delete branch then removes only that tuple.

- [ ] **Step 4: Run the test and existing managed-access tests**

Run: `cargo nextest run -p lakekeeper-authz-openfga --all-features --ignore-default-filter -E "test(managed_access) or test(test_set_namespace_managed_access) or test(test_warehouse_managed_access)"` (with OpenFGA env).
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/authz-openfga/src/api.rs
git commit -m "feat(authz-openfga): store managed access only on the user wildcard"
```

---

### Task 4: Remove the assumed-role refusals, update behaviour tests and operator docs

**Files:**
- Modify: `crates/authz-openfga/src/authorizer.rs` (delete `is_refused_for_role` and its use in `check_actions_with_permission_guard`; repair the `parse_role_subject` doc comment; drop unused `LazyLock` import)
- Modify: `crates/authz-openfga/src/api.rs` (`set_namespace_managed_access`, `check_assignment_writes`, `test_managed_access_warehouse_inheritance_role`)
- Modify: `crates/authz-openfga/src/grant.rs` (delete `assumed_role_restriction` and its call; drop unused `GrantNotSupported` import)
- Modify: `crates/authz-openfga/src/error.rs` (delete `GrantRoleWithAssumedRole` and `NotSupportedWithAssumedRole` variants and their `into_error_model` / `to_failure_reason` arms)
- Modify: `crates/lakekeeper-integration-tests/tests/integration/openfga_move_namespace.rs`
- Modify: `crates/lakekeeper-integration-tests/tests/integration/openfga_rename_tabular.rs`
- Modify: `crates/lakekeeper-integration-tests/tests/integration/openfga_grant_ops.rs`
- Modify: `docs/docs/authorization-openfga.md`
- Test: the above Rust test modules

**Interfaces:**
- Consumes: Task 2 rewrite and Task 3 storage; existing `checked_write`, `grant_on_namespace_to`, `assumed_role_metadata`, `post_namespace_managed_access`, `set_namespace_managed_access` test helpers.
- Produces: no refusal paths remain; `OpenFGAError` loses two public variants; `set_namespace_managed_access` always runs `require_action`; `check_assignment_writes` always runs the relation checks.

- [ ] **Step 1: Update the failing expectations first**

In `crates/authz-openfga/src/api.rs`:
- In `test_managed_access_warehouse_inheritance_role`, restore the commented pre-managed-access `checked_write` for `actor` and expect it to succeed: `.expect("a role owner may grant select before managed access is enabled")`.
- For the post-managed-access role call, assert the denial comes from the model:

```rust
let err = checked_write(authorizer.clone(), &actor, vec![NamespaceAssignment::Select(
    UserId::new_unchecked("oidc", &Uuid::now_v7().to_string()).into(),
)], vec![], &namespace_id.to_openfga()).await
    .expect_err("managed access denies the grant for the role");
assert!(
    matches!(&err, OpenFGAError::Unauthorized { relation, .. }
        if relation == &AllNamespaceRelations::CanGrantSelect.to_string()),
    "the model must deny can_grant_select once managed access applies to the role: {err:?}"
);
```

In `openfga_grant_ops.rs`, add `an_assumed_role_grants_below_the_warehouse` (import `CreateRoleRequest`, `role::Service as _`, `RoleAssignee`, `assumed_role_metadata`, `grant_on_namespace_to`, `set_namespace_managed_access`). Create two namespaces as admin: `role_grants` (unmanaged) and a child `managed_parent/child` (create `managed_parent` with the file's `create_namespace` helper, enable managed access on it with `set_namespace_managed_access`, then create the nested child through `CatalogServer::create_namespace` and resolve its id with `PostgresBackend::get_namespace`, the same pattern as the helper). Grant the role `ownership` on each namespace with `grant_on_namespace_to(..., UserOrRole::Role(RoleAssignee::from_role(role)))`:

```rust
let role = Server::create_role(CreateRoleRequest::builder().name("granters".into()).build(),
    ctx.clone(), admin_md.clone()).await.unwrap().id;
let granter = UserId::new_unchecked("oidc", "granter");
let role_md = assumed_role_metadata(&granter, role, &project_id);
let alice = UserId::new_unchecked("oidc", "alice");
// Role ownership grants below the warehouse where a user owner can.
Server::apply_namespace_grants(warehouse_id, role_grants, ctx.clone(), role_md.clone(),
    writes(vec![GrantEntry { privilege: "select".into(), principal: UserOrRole::User(alice.clone()) }]))
    .await.expect("role ownership grants below the warehouse");
// Managed access on the parent applies to the role on the child:
// ownership-derived manage_grants is stripped, so the grant is refused.
let err = Server::apply_namespace_grants(warehouse_id, managed_child, ctx.clone(), role_md.clone(),
    writes(vec![GrantEntry { privilege: "select".into(), principal: UserOrRole::User(alice.clone()) }]))
    .await.unwrap_err();
assert_eq!(err.error.code, 403);
assert_eq!(err.error.r#type, "GrantActionForbidden");
// A direct manage_grants assignment survives managed access.
grant_on_namespace_to(&ctx, &admin_md, warehouse_id, managed_child, "manage_grants",
    UserOrRole::Role(RoleAssignee::from_role(role))).await;
Server::apply_namespace_grants(warehouse_id, managed_child, ctx.clone(), role_md,
    writes(vec![GrantEntry { privilege: "select".into(), principal: UserOrRole::User(alice) }]))
    .await.expect("direct manage_grants survives managed access");
```

In `openfga_move_namespace.rs`:
- Rename `an_assumed_role_cannot_move_a_namespace` to `an_assumed_role_moves_a_namespace_like_a_user`; keep the role and user grants; expect `move_as(assumed_role_metadata(...)).await` to succeed for the role, and create a second movable namespace to verify the user with identical grants also succeeds. Use exact code `403` assertions only for denials.
- Add `an_assumed_role_needs_grant_authority_at_a_managed_parent`: create `src`, `open`, `managed`; set managed access on `managed`; create role; `let role_md = assumed_role_metadata(&UserId::new_unchecked("oidc", "mover"), role, &project_id);` create `src/mine` with `create_ns(&ctx, &role_md, warehouse_id, &["src", "mine"]).await` so the role owns it; grant role `describe` and `create` on `open` and `managed`; move `src/mine` to `open/mine` succeeds; move `open/mine` to `managed/mine` fails with `code == 403` and `r#type == "NamespaceActionForbidden"`; grant role `manage_grants` on `managed`; move succeeds.

In `openfga_rename_tabular.rs`:
- Rename `an_assumed_role_cannot_move_tables_or_change_managed_access` to `an_assumed_role_moves_tables_and_changes_managed_access_like_a_user`; replace the role refusal assertions with:
  - `move_table(&role_md, "open", "managed").await.expect("...")`
  - `move_table(&role_md, "managed", "open").await.expect("...")`
  - `let (status, body) = post_namespace_managed_access(&ctx, &role_md, open, true).await; assert_eq!(status, 200, "{body}");`
  - retain the user comparisons (move both ways, then `set_namespace_managed_access(&ctx, &user_md, open, true).await`).
- Add `an_assumed_role_needs_grant_authority_at_a_managed_destination`: create `before`, `managed` (managed access on), table in `before`; create role; grant role `describe`, `create`, `modify`, `manage_grants` on `before` and `describe`, `create`, `modify` on `managed`; role move `before/tbl` -> `managed/tbl` fails with `code == 403` and `r#type == "NamespaceActionForbidden"`; grant role `manage_grants` on `managed`; move succeeds; assert `can_load_table(&ctx, &admin_md, warehouse_id, "managed", "tbl").await`.

- [ ] **Step 2: Run the updated tests to verify they fail for the old refusal behaviour**

With Postgres + OpenFGA env:
`cargo nextest run -p lakekeeper-integration-tests --all-features --ignore-default-filter -E "test(openfga_move_namespace) or test(openfga_rename_tabular) or test(openfga_grant_ops)"`
and `cargo nextest run -p lakekeeper-authz-openfga --all-features --ignore-default-filter -E "test(test_managed_access_warehouse_inheritance_role)"`.
Expected: FAIL because the old refusal paths still return `GrantRoleWithAssumedRole` / `NotSupportedWithAssumedRole` / `GrantNotSupported` or `is_refused_for_role` denies moves.

- [ ] **Step 3: Delete the four refusal paths**

- `authorizer.rs`: remove `is_refused_for_role` and the `refused` vector in `check_actions_with_permission_guard` (return the batch results directly); move the first three doc-comment lines currently above `is_refused_for_role` (`Parse an OpenFGA assignee subject ...`) to `parse_role_subject` and delete the managed-access paragraph; remove `LazyLock` from imports.
- `api.rs`: in `set_namespace_managed_access`, call `authorizer.require_action(...)` directly (remove the `Actor::Role` branch); in `check_assignment_writes`, delete the `if matches!(actor, Actor::Role { .. }) && object.starts_with(...)` block.
- `grant.rs`: delete `assumed_role_restriction`, the loop in `apply_grants` that calls it; remove `GrantNotSupported` from the `lakekeeper::service::authz` import.
- `error.rs`: remove both enum variants and their match arms in `into_error_model` and `to_failure_reason`.

- [ ] **Step 4: Update operator docs**

In `docs/docs/authorization-openfga.md`, delete the bullet "**Applying below the warehouse under an assumed role is refused** ..." and add one sentence to the Managed Access section: "Managed access applies to a request made under an assumed role in the same way as to a user holding that role's grants." Keep one line per paragraph. Do not edit historical release notes.

- [ ] **Step 5: Run the tests and verify they pass**

Run the same commands as Step 2, plus the existing related tests:
`cargo nextest run -p lakekeeper-authz-openfga --all-features --ignore-default-filter -E "test(openfga_integration_tests)"`
Expected: PASS. Also `grep -rn "GrantRoleWithAssumedRole\|NotSupportedWithAssumedRole\|assumed_role_restriction\|is_refused_for_role" crates docs/docs site/docs` returns no matches (exit status 1). The names remain only in this plan and the design spec under `docs/superpowers`.

- [ ] **Step 6: Commit**

```bash
git add crates/authz-openfga/src/authorizer.rs crates/authz-openfga/src/api.rs \
  crates/authz-openfga/src/grant.rs crates/authz-openfga/src/error.rs \
  crates/lakekeeper-integration-tests/tests/integration/openfga_move_namespace.rs \
  crates/lakekeeper-integration-tests/tests/integration/openfga_rename_tabular.rs \
  crates/lakekeeper-integration-tests/tests/integration/openfga_grant_ops.rs \
  docs/docs/authorization-openfga.md
git commit -m "feat(authz-openfga): remove assumed-role restrictions"
```

---

### Task 5: Bump the model to `v4.18` and remove `role:*` from managed access

**Files:**
- Rename: `authz/openfga/v4.17` -> `authz/openfga/v4.18` (use `git mv`; keep `fga.mod`, `schema.json`, `store.fga.yaml`, `components/`)
- Modify: `authz/openfga/v4.18/components/namespace.fga` (`managed_access: [user:*]`)
- Modify: `authz/openfga/v4.18/components/warehouse.fga` (`managed_access: [user:*]`)
- Modify: `authz/openfga/v4.18/store.fga.yaml`
- Modify: `crates/authz-openfga/src/migration.rs` (`V4_CURRENT_MODEL_VERSION` -> `AuthorizationModelVersion::new(4, 18)`, `V4_CURRENT_MODEL_JSON` include `v4.18/schema.json`, `expect("Model v4.18 is a valid AuthorizationModel in JSON format.")`, add model test)
- Modify: `authz/openfga/README.md` (new `## v4.18` section; note in the `v4.13` entry that `v4.18` supersedes the role restriction)

**Interfaces:**
- Consumes: Task 2 rewrite and Task 3 storage; `model_json` / `type_definition` helpers in `migration.rs` tests.
- Produces: active model version `4.18`; `managed_access` accepts only `user:*`; `schema.json` regenerated by `just update-openfga`; store fixture no longer references `role:*` or `role:mover`.

- [ ] **Step 1: Write the failing model-shape test**

Add to `crates/authz-openfga/src/migration.rs` tests:

```rust
#[test]
fn current_model_managed_access_accepts_only_the_user_wildcard() {
    let mut model = model_json(V4_CURRENT_MODEL_JSON);
    for type_name in ["warehouse", "namespace"] {
        let definition = type_definition(&mut model, type_name);
        assert_eq!(
            definition["metadata"]["relations"]["managed_access"]["directly_related_user_types"],
            serde_json::json!([{ "type": "user", "wildcard": {} }]),
            "{type_name}.managed_access must accept only user:*"
        );
    }
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `cargo test -p lakekeeper-authz-openfga current_model_managed_access_accepts_only_the_user_wildcard`
Expected: FAIL because the JSON contains `{"type": "role", "wildcard": {}}` too.

- [ ] **Step 3: Rename the model folder and edit the model, fixtures, migration, and README**

- `git mv authz/openfga/v4.17 authz/openfga/v4.18`
- Edit `authz/openfga/v4.18/components/namespace.fga` and `warehouse.fga`: `define managed_access: [user:*]`.
- Edit `authz/openfga/v4.18/store.fga.yaml`:
  - Remove both `- user: role:*` / `relation: managed_access` fixture tuples (`warehouse:warehouse_2`, `namespace:namespace_1_3`).
  - Remove the `role:mover` fixture tuples (`user:role_mover assignee role:mover`, `role:mover#assignee ownership lakekeeper_table:warehouse_1/table_1_3`, `role:mover#assignee create namespace:namespace_1_3`) and adjust the `table_1_3` fixture comment to say it is owned by a user.
  - Replace the test `managed access does not apply to a role's assignees, so the server refuses moves under an assumed role` with `managed access applies to the owner's grants`, keeping only the `user:table_1_3_owner` assertions (`managed_access_inheritance: true`, `can_create_table: true`, `can_accept_moved_tabular: false`, `can_accept_moved_namespace: false`; on `lakekeeper_table:warehouse_1/table_1_3`: `manage_grants: false`, `can_move: false`). The role path is covered by Rust tests with contextual tuples; `fga model test` has no contextual-tuple store.
- Run `just update-openfga` (requires `fga` CLI; do not hand-edit `schema.json`). Expected: `authz/openfga/v4.18/schema.json` regenerated with only `user` wildcard for `managed_access`.
- Edit `migration.rs` for `4.18` as listed in Files. `ACTIVE_MODEL_VERSION` derives from `V4_CURRENT_MODEL_VERSION`; do not add a new `add_model` call or tuple migration (legacy `role:*` tuples are inert).
- Run `just test-openfga` and `fga model validate --file authz/openfga/v4.18/fga.mod`; expected PASS / `{"is_valid":true}`.
- Add `## v4.18` at the top of `authz/openfga/README.md` with `MODIFIES_TUPLES: FALSE`, `ADDS_TUPLES: FALSE`, stating: `managed_access` accepts only `user:*` on `warehouse` and `namespace`; Lakekeeper resolves a role check through a fresh synthetic user plus a contextual `assignee` tuple, so managed access applies to roles; the server no longer refuses moves, grants below the warehouse, or namespace managed-access changes under an assumed role; existing `role:*` managed-access tuples have no effect and can be removed in OpenFGA. In the `v4.13` "Namespace moves" paragraph, add that `v4.18` supersedes this restriction.

- [ ] **Step 4: Run the tests to verify they pass**

Run:
- `cargo test -p lakekeeper-authz-openfga current_model_managed_access_accepts_only_the_user_wildcard`
- `cargo test -p lakekeeper-authz-openfga current_model_has_every_entry_in_use`
- `just test-openfga`
Expected: PASS. Also `grep -rn "v4\.17" crates authz` returns only the historical `v4.17` heading in `authz/openfga/README.md`.

- [ ] **Step 5: Commit**

```bash
git add -A authz/openfga crates/authz-openfga/src/migration.rs
git commit -m "feat(authz-openfga): bump authorization model to v4.18"
```

---

### Task 6: Full verification, graph refresh, and PR notes

**Files:**
- Modify: `graphify-out/graph.json` only if `just graph` succeeds (optional local graph; commit with code changes per `CONTRIBUTING.md`).

**Interfaces:**
- Consumes: all prior tasks.
- Produces: verified branch; PR description notes for downstream consumers.

- [ ] **Step 1: Format and lint**

Run: `just fix-format`
Then run: `just check`
Expected: all clippy feature combinations, `cargo fmt --check`, and `cargo sort` pass with no new `#[allow]`.

- [ ] **Step 2: Run the default test suite**

Run: `cargo nextest run -p lakekeeper-authz-openfga`
Expected: PASS (OpenFGA integration tests stay excluded by the default nextest filter).

- [ ] **Step 3: Run all OpenFGA-backed tests**

Start OpenFGA with podman, e.g. `podman run -d --name openfga-client -p 36081:8081 openfga/openfga:v1.14 run`, export both endpoints (`LAKEKEEPER_TEST__OPENFGA__ENDPOINT` and `LAKEKEEPER__OPENFGA__ENDPOINT` = `http://localhost:36081`), ensure Postgres is reachable at `DATABASE_URL`, then run:

- `cargo nextest run -p lakekeeper-authz-openfga --all-features --ignore-default-filter -E "test(::openfga_integration_tests::)"`
- `cargo nextest run -p lakekeeper-integration-tests --all-features --ignore-default-filter -E "test(openfga_move_namespace) or test(openfga_rename_tabular) or test(openfga_grant_ops)"`

Expected: PASS. Stop and remove the OpenFGA container afterwards (`podman rm --force openfga-client`).

- [ ] **Step 4: Refresh the optional knowledge graph and commit it with the branch**

If `uv` is available, run `just graph`; commit the resulting `graphify-out/graph.json` (`git add graphify-out/graph.json && git commit -m "chore(graph): refresh after OpenFGA contextual tuple changes"`). If `uv` is not available, note it in the PR description.

- [ ] **Step 5: PR description**

Write the user-visible change (roles get the same managed-access enforcement as users; `role:*` managed-access tuples are inert and can be removed; assumed-role refusals removed). Under `## Downstream follow-up`, list:
- removed `lakekeeper_authz_openfga::error::OpenFGAError::{GrantRoleWithAssumedRole, NotSupportedWithAssumedRole}` (public enum variants);
- behavior: `OpenFGAAuthorizer::{check, batch_check, list_objects}` rewrite role userset subjects with contextual tuples; managed access is stored/read only as `user:*`;
- `OpenFGAError::Unauthorized` now answers formerly refused role operations when the model denies them.
