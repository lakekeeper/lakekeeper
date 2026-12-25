# Human-Readable Identity Snapshots in Audit Records Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Embed human-readable identity snapshots (resources, roles, users) in Lakekeeper's audit records so a record stays readable after renames and deletions, without adding reads on partial paths.

**Architecture:** Additive audit-format change in four layers: typed snapshot parts and enriched actor/subject records (`audit/snapshots.rs`, `audit/parts.rs`); snapshot plumbing on authorization events (`_with_identity` methods, `identities` list); handler-dispatched `OperationRecord`s for completed operations with pre-delete/pre-change capture inside the handler's own writes; and a grants/OpenFGA identity layer (`GrantsChangeIdentities`, `OpenedSubtreeRoot`, `AssignmentChangeContextRecord`) with partial snapshots built from ids already held.

**Tech Stack:** Rust workspace crates `lakekeeper`, `lakekeeper-storage-postgres`, `lakekeeper-authz-openfga` (`lakekeeper-authz-openfga`), `lakekeeper-integration-tests`; `#[audit_part]` macro and registry; Postgres backend; `just` recipes; serde/schemars; OpenFGA test authorizer.

**Spec:** `docs/superpowers/specs/2026-12-25-audit-identity-snapshots-design.md` — read it alongside this plan; section references below (e.g. "spec §Authorization records") point into it.

## Global Constraints

- Additive audit-format change only: new optional fields, new context keys, new operation/action values; no existing field, spelling, record shape or meaning changes. One `minor` fragment under `audit-format/unreleased/` (e.g. `audit-identity-snapshots.md`).
- Never edit `AUDIT_FORMAT`, `docs/docs/audit/schema.json` or `crates/lakekeeper/src/service/events/backends/audit/fixtures/*.json` by hand. Regenerate with `just update-audit-fixtures` and `just update-audit-schema`, review the diff, commit, then run `just check-audit-format` (it reads `HEAD`).
- Every emitted audit field is documented in `docs/docs/logging.md` (test `every_emitted_audit_field_is_documented`); every complete audit-record JSON example in `logging.md` validates against the schema and declares the current `AUDIT_FORMAT` (test `every_audit_record_example_in_the_docs_validates`, floor of 10 examples).
- Committed fixtures show the default configuration: `include_user_email = false`, `include_role_source_id = true`. No fixture contains a user `email` or user `display_name`. Gated variants and assertions live in the integration test binaries `tests/audit_email.rs`, `tests/audit_role_source_id_off.rs` and `tests/integration/audit_corpus.rs` only.
- Every new audit type is `#[audit_part]` (context types `#[audit_part(context)]`) with doc comments on every field/variant. Fixed-set values are `Wire<Enum>` vocabularies (`#[audit_part(field = "...")]`, `external_values` and `#[audit(field, rename_all = ...)]` for external spellings); never a bare `String` for a fixed value; never hand-write `as_str` — the macro generates `as_wire()`.
- Missing metadata is absent: optional fields use `#[serde(skip_serializing_if = "Option::is_none")]`; never `null`, never `""`, never a placeholder (`Nameless User with id …`, `Nameless App with ID …`). Empty stored names count as absent.
- Privacy gates are process-wide (`CONFIG.audit.tracing.include_user_email`, `include_role_source_id` checked in `audit/parts.rs`): `include_user_email()` gates every user email and every user `display_name`; `include_role_source_id()` gates every role `source_id`; role `display_name` is not gated; `provider_id`/`subject` are not gated.
- Enrichment is best-effort, cache/token-backed with `LOOKUP_TIMEOUT = 2s`; a failed/timed-out lookup leaves fields absent and never fails or blocks a request or record. No new catalog/cache read for OpenFGA assignment targets or any partial-snapshot path.
- Handler rules (`AGENTS.md`): validate inputs with `?` before authorizing; from the first authorization step on, everything inside the single `Result` passed to `record_authorization_result[_with_identity]` or `record_decided_authorization[_with_identity]`; never change an event context's action by hand (return `DecidedAuthorization`); typed errors via `.source(...)`; no nested DB connections (resolve snapshots outside write transactions or on the same transaction); describe current behavior only in comments (no "rather than"/"instead of"/plan labels).
- Tests are never skipped or disabled. Postgres integration tests use `#[lakekeeper_storage_postgres::db_test]` (not `#[sqlx::test]`). Fixture/audit unit tests run under `cargo test -p lakekeeper --lib service::events::backends::audit`. No SQL change is expected; if a query changes run `just sqlx-prepare` and commit `.sqlx/`.
- Every changed `pub` item in `lakekeeper`, `lakekeeper-storage-postgres`, `lakekeeper-manifest`, `lakekeeper-maintenance-rules` is listed in the PR description under `## Downstream follow-up` (spec §Downstream follow-up).
- Lint with `just check-clippy` (not plain `cargo clippy --all-features`); format with `just fix-format`; workspace dependencies only.

## Review Focus

Uncovered input classes/failure modes implied by the spec, each pinned by a test in the named task:

1. A stored display name that looks like the API placeholder (`Nameless User with id …`, `Nameless App with ID …`) is a real stored value and is copied verbatim into snapshots — Task 7 test `stored_placeholder_like_name_is_copied_verbatim`.
2. A whitespace-only or empty stored name/namespace component is treated as absent, so no `display_name` and no `full_name` is emitted — Task 1 test `empty_and_blank_components_are_absent` and Task 7 test `blank_stored_name_is_absent`.
3. A case-only rename (`Sales` → `sales`) is a change (case-sensitive identity compare) and emits an operation record — Task 16 test `rename_table_case_only_is_a_change`.
4. A batch `undrop_tabulars` request emits one `table_restored` record per restored tabular, in request order, each with its own snapshot — Task 16 test `batch_undrop_emits_one_record_per_tabular_in_request_order`.
5. A failed/timed-out enrichment lookup leaves the record's name/email fields absent and still writes the record (never blocks or fails the request) — Task 2 test `failed_lookup_leaves_display_names_absent` and Task 9 test `uncovered_principal_failure_keeps_the_record`.

---

## File Structure

**Create**

- `crates/lakekeeper/src/service/events/backends/audit/snapshots.rs` — `ResourceSnapshotRecord` (fields, per-type matrix, `full_name` rule, constructors, partial builder), `IdentitySnapshotRecord<'a>` (untagged enum + `reborrow`), unit tests for the matrix/`full_name`/absent rules. Re-exported from `audit` (`backends/audit/mod.rs`) and `lakekeeper::audit` (`lib.rs`).
- `crates/lakekeeper/src/service/events/backends/audit/identity.rs` — `actor_origin(request, catalog, with_assumed_role_name) -> RecordOrigin`, `resolve_principals(catalog, request, principals) -> Vec<SubjectRecord<'static>>`, `emit_operation(events, Wire<AuditOperation>, origin, context, message)`. Exported as `lakekeeper::audit::identity::*`.
- `crates/authz-openfga/src/audit.rs` — `AssignmentOperation` vocabulary, `AssignmentChangeContextRecord<'a>`, relation-mapping helper `assignment_relation(&str) -> Wire<AssignmentRelation>`, partial target-snapshot builders and the emission helper for assignment records. Registered in `crates/authz-openfga/src/lib.rs`.
- `crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs` — new standalone integration binary (default config) with the capture harness copied from `tests/audit_email.rs`; grows one test per handler family and holds the matrix/no-op/attempt-vs-operation assertions. Created in Task 10, extended in Tasks 11, 13–21.
- `crates/lakekeeper-integration-tests/tests/integration/openfga_assignment_audit.rs` — OpenFGA assignment audit integration tests; module registered in `tests/integration/main.rs` (Task 12).
- `audit-format/unreleased/audit-identity-snapshots.md` — one `minor` fragment describing the additive fields/keys/operations (Task 22).
- New fixtures under `crates/lakekeeper/src/service/events/backends/audit/fixtures/` listed in `FIXTURE_NAMES` (Task 22).

**Modify — core (`crates/lakekeeper/src`)**

- `service/events/backends/audit/parts.rs` — extend `ActorRecord`, `AssumedRoleRecord`, `UserSubjectRecord`, `RoleSubjectRecord`; new `ResourceChangeContextRecord`, `RoleChangeContextRecord`, `UserChangeContextRecord`, `RoleMembershipContextRecord`; `GrantContextRecord.with_resource`; subject/snapshot constructors; `claims_name`.
- `service/events/backends/audit/shapes.rs` — `AuthorizationRecord.identities`, `RecordOrigin` helpers used by `identity`.
- `service/events/backends/audit/assemble.rs` — identities mapping + enrichment, `NamedPrincipals` collecting identities and assumed-role role ids for grant/membership actions, actor/subject display-name enrichment.
- `service/events/backends/audit/enrichment.rs` — `UserProfile`/`RoleIdentity`-based lookups (gated user profiles, role identities), metric updates, `display_name`/`role_display_name`.
- `service/events/backends/audit/mod.rs` — re-exports (`snapshots`, `identity`, new parts, `AuditOperation` values), listener grant overrides/spawn decision, `emit_grant_records` resource+override, assumed-role lookup on grant/membership authorization events.
- `service/events/backends/audit/shapes.rs` / `mod.rs`: `AuditOperation` new variants.
- `service/events/catalog.rs` (+ `events/mod.rs`) — `EventCatalog::{user_profiles, role_identities}` default delegating methods, `RoleIdentity`, `CatalogStoreReader` overrides.
- `service/catalog_store/user_cache.rs` — cache value widened to email state + raw `display_name`; `UserProfile`, `user_profiles::<C>`, `UserCacheEventListener` raw writes/`NoUser` on delete.
- `service/catalog_store/user.rs` (+ `service/catalog_store.rs` re-exports as needed) — `UserIdentity`; `CreateOrUpdateUserResponse`, `UserWrite`, `DeletedUser` carry identities.
- `service/events/types/{user,grant,authorization,operation}.rs` — user events carry `UserIdentity`; `GrantsChangedEvent.identities` + `GrantsChangeIdentities` + `with_identities`; `AuthorizationSucceededEvent.identities`.
- `service/events/context.rs` — `AssignmentRelation` vocabulary, `ActionContextKey::Relations`, `record_authorization_result_with_identity` / `record_decided_authorization_with_identity`, `UserProvidedRole::Ident` source-id gate.
- `service/events/dispatch.rs` — compile updates for new event fields.
- `service/authz/grant.rs` — `OpenedSubtreeRoot`, `are_allowed_grants_opening`, `require_subtree_revoke_opening`, `emit_bootstrap_grants_async` snapshot parameter.
- `service/authz/mod.rs` — `#[audit(carries = "principals")]` on `CatalogRoleAction::ManageRoleAssignments`; `UserIdentity`-related compile updates.
- `api/management/v1/grant.rs` — snapshot-returning `require_grant_authority`, apply handlers, `ApplyGrantEmission`, subtree revoke handlers, removed-resource resolution helper.
- `api/management/v1/role_membership.rs` — parse member before authorization, `RoleMembershipAction`, membership operation records, identities.
- `api/management/v1/{project,warehouse/mod,tag,role,user}.rs`, `api/management/v1/namespace.rs`, `server/namespace.rs`, `server/tables.rs`, `server/tables/{create_table,rename_table}.rs`, `server/views.rs`, `server/views/{create,register,drop,rename}.rs`, `server/generic_tables.rs`, `server/generic_tables/{create,drop,rename}.rs`, `server/tables/drop.rs`/`tabular.rs`/`warehouse/mod.rs` undrop handler — authorization identities and completed-operation records per spec §Per-handler matrix.
- `api/management/v1/server.rs` — bootstrap call sites (no new operation records); default-project grant snapshot.
- `lib.rs` — `lakekeeper::audit` re-exports of new audit types and `identity` module.

**Modify — OpenFGA crate (`crates/authz-openfga/src`)**

- `api.rs` — all nine `Update*AssignmentsRequest::{event_actions, AssignmentAction carries}`, nine `update_*_assignments*` handlers' identity/record emission, role-endpoint guard-loaded snapshot; unit tests for context/carries/relation coverage.
- `lib.rs` — `mod audit;` (and `use lakekeeper::audit_emitter;` where the macro needs it).

**Modify — storage (`crates/lakekeeper-storage-postgres/src`)**

- `user.rs` — `create_or_update_user` and `delete_user_impl` produce `UserIdentity` for `Created`/`Updated`/`Unchanged`/`DeletedUser`; raw `UserRow.name` without `display_user_name`.

**Modify — tests**

- `crates/lakekeeper/src/service/events/backends/audit/tests.rs` — fixture writers + `FIXTURE_NAMES`, new fixture tests, unit tests (`full_name` omission, placeholders, no empty/null, `every_emitted_audit_field_is_documented`, carries declarations).
- `crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs` (new), `tests/audit_email.rs`, `tests/audit_role_source_id_off.rs`, `tests/integration/audit_corpus.rs`, `tests/integration/audit_schema.rs` (schema link check unchanged), `tests/integration/main.rs`.
- `crates/lakekeeper-storage-postgres/src/user.rs` tests.

**Modify — docs/config**

- `docs/docs/logging.md` — actor/subject fields, user/role display name sections, authorization `identities` and excluded paths, `ResourceSnapshotRecord` field table, action-context and operation sections, repeated-name table, all 12 existing examples' `audit_format` bumped to the new minor plus new complete examples (authorization with identities, role membership, assignment, rename/move), `include_user_email` gates display names.
- `docs/docs/configuration.md` — `LAKEKEEPER__AUDIT__TRACING__INCLUDE_USER_EMAIL` description (emails and display names) and the user-cache description (raw nullable name beside email).
- `docs/docs/audit/schema.json` — regenerated only.

Optional startup line in `serve.rs` is omitted (spec marks it optional).

---

### Task 1: `ResourceSnapshotRecord` and `IdentitySnapshotRecord`

**Files:**
- Create: `crates/lakekeeper/src/service/events/backends/audit/snapshots.rs`
- Modify: `crates/lakekeeper/src/service/events/backends/audit/mod.rs` (`pub mod snapshots; pub use snapshots::{IdentitySnapshotRecord, ResourceSnapshotRecord};`)
- Modify: `crates/lakekeeper/src/lib.rs` (export both from `lakekeeper::audit`)
- Test: in `snapshots.rs` `#[cfg(test)] mod tests`

**Interfaces:**
- Consumes: `ResourceType` (`crate::service::authz::grant::ResourceType`), `ResolvedWarehouse`, `Namespace`, `NamespaceWithParent`, `NamespaceHierarchy`, `ArcResolvedWarehouse`, `TableInfo`, `ViewInfo`, `GenericTableInfo`, `TagDefinition`, `ProjectId`, `GrantTarget<'_>` (with `DecisionScope` accessors `warehouse()`, `namespace()`, `tabular()`).
- Produces:
  - `pub struct ResourceSnapshotRecord { pub(crate) resource_type: Wire<ResourceType>, pub(crate) resource_id: Option<String>, pub(crate) warehouse_id: Option<String>, pub(crate) warehouse_name: Option<String>, pub(crate) namespace: Option<Vec<String>>, pub(crate) namespace_id: Option<String>, pub(crate) name: Option<String>, pub(crate) full_name: Option<String> }` (all Option fields `#[serde(skip_serializing_if = "Option::is_none")]`, doc comments copied from the spec's definition).
  - Constructors: `pub fn server() -> Self`, `pub fn from_project(project_id: &ProjectId, project_name: Option<&str>) -> Self`, `pub fn from_warehouse(warehouse: &ResolvedWarehouse) -> Self`, `pub fn from_namespace(warehouse: &ResolvedWarehouse, namespace: &Namespace) -> Self`, `pub fn from_namespace_with_parent(warehouse: &ResolvedWarehouse, namespace: &NamespaceWithParent) -> Self`, `pub fn from_namespace_hierarchy(warehouse: &ResolvedWarehouse, hierarchy: &NamespaceHierarchy) -> Self`, `pub fn from_namespace_hierarchy_arc(warehouse: &ArcResolvedWarehouse, hierarchy: &NamespaceHierarchy) -> Self`, `pub fn from_table(warehouse: &ResolvedWarehouse, table: &TableInfo) -> Self`, `pub fn from_view(warehouse: &ResolvedWarehouse, view: &ViewInfo) -> Self`, `pub fn from_generic_table(warehouse: &ResolvedWarehouse, table: &GenericTableInfo) -> Self`, `pub fn from_tag_definition(tag: &TagDefinition) -> Self`, `pub fn from_grant_target(target: &GrantTarget<'_>) -> Self`.
  - Partial builder: `pub fn new(resource_type: ResourceType) -> Self`, `pub fn with_resource_id(self, id: impl Into<String>) -> Self`, `pub fn with_warehouse(self, warehouse_id: WarehouseId) -> Self`, `pub fn with_warehouse_name(self, name: impl Into<String>) -> Self`, `pub fn with_namespace(self, namespace: Vec<String>) -> Self`, `pub fn with_namespace_id(self, namespace_id: NamespaceId) -> Self`, `pub fn with_name(self, name: impl Into<String>) -> Self`.
  - `#[audit_part] #[serde(untagged)] pub enum IdentitySnapshotRecord<'a> { Resource(ResourceSnapshotRecord), Role(RoleSubjectRecord), User(UserSubjectRecord<'a>) }` with `pub fn reborrow(&self) -> IdentitySnapshotRecord<'_>`.

- [ ] **Step 1: Write the failing tests** in `snapshots.rs`:

```rust
#[test]
fn full_name_joins_required_components_with_dots() {
    let wh = test_warehouse("wh");
    let ns = test_namespace("sales", "2026");
    assert_eq!(ResourceSnapshotRecord::from_namespace(&wh, &ns).full_name.as_deref(), Some("wh.sales.2026"));
    let table = ResourceSnapshotRecord::from_table(&wh, &test_table(ns.ident(), "orders"));
    assert_eq!(table.full_name.as_deref(), Some("wh.sales.2026.orders"));
    assert_eq!(table.namespace.as_deref(), Some(["sales".to_string(), "2026".to_string()].as_slice()));
}

#[test]
fn full_name_is_omitted_when_a_required_component_is_unknown() {
    let partial = ResourceSnapshotRecord::new(ResourceType::Project).with_resource_id("p1");
    assert_eq!(partial.full_name, None);
    let ns_no_wh = ResourceSnapshotRecord::new(ResourceType::Namespace)
        .with_resource_id("n1").with_namespace(vec!["sales".into()]);
    assert_eq!(ns_no_wh.full_name, None);
    let server = ResourceSnapshotRecord::server();
    assert_eq!(server.full_name, None);
    assert_eq!(server.resource_id, None);
}

#[test]
fn empty_and_blank_components_are_absent() {
    // Project name "", "   " and a tag name with only spaces produce no name and no full_name.
    assert_eq!(ResourceSnapshotRecord::from_project(&ProjectId::new_random(), Some("")).name, None);
    assert_eq!(ResourceSnapshotRecord::from_project(&ProjectId::new_random(), Some("  ")).full_name, None);
    // Empty namespace level makes full_name absent.
    let s = ResourceSnapshotRecord::new(ResourceType::Namespace)
        .with_warehouse_name("wh").with_namespace(vec!["".into()]);
    assert_eq!(s.full_name, None);
    // from_warehouse with an empty name: warehouse name absent, no full_name.
    let mut wh = test_warehouse("");
    assert_eq!(ResourceSnapshotRecord::from_warehouse(&wh).full_name, None);
    wh.name = "wh".into();
}

#[test]
fn partial_snapshots_omit_unset_fields_on_the_wire() {
    let value = serde_json::to_value(
        ResourceSnapshotRecord::new(ResourceType::Warehouse).with_resource_id("w1").with_warehouse(WarehouseId::new_random())
    ).unwrap();
    let obj = value.as_object().unwrap();
    assert_eq!(obj["resource_type"], "warehouse");
    assert!(obj.get("warehouse_name").is_none() && !obj.contains_key("name") && !obj.contains_key("full_name"));
    assert!(!value.to_string().contains("null"));
}
```

(Add test helpers `test_warehouse`, `test_namespace`, `test_table` using `#[cfg(feature = "test-utils")]` constructors or struct literals as the existing type `new_random()`/`test_default()` helpers allow.)

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p lakekeeper --lib service::events::backends::audit::snapshots`
Expected: FAIL — module/types not found.

- [ ] **Step 3: Implement `snapshots.rs`**

Fill the field matrix exactly as spec §Snapshot shapes (server: type only; project: id + name/`full_name` when non-empty; warehouse: id, warehouse id/name, name, full_name; namespace: id, warehouse id/name, namespace levels outermost first, namespace_id = resource_id, full_name; table/view/generic-table: id, warehouse id/name, namespace levels from `canonical_ident.namespace()`, namespace_id, name from canonical ident leaf, full_name; tag-definition: id, name, full_name). Compute `full_name` in one private `fn recompute_full_name(&mut self)` called at the end of `new` and every `with_*`: join with `.` the required components (warehouse: `warehouse_name`; namespace: `warehouse_name` + non-empty `namespace`, every level non-empty; table/view/generic-table: `warehouse_name` + non-empty all-non-empty `namespace` + `name`; project/tag-definition: `name`; server: never). Empty or whitespace-only strings normalize to `None` before setting (`fn non_empty(s: impl Into<String>) -> Option<String>`). `from_grant_target`: `Server => server()`, `Project(id) => from_project(id, None)`, `Warehouse(w) => from_warehouse(w.warehouse())`, `Namespace(n) => from_namespace_hierarchy_arc(n.warehouse(), n.namespace())`, `Table(t) => from_table(t.warehouse(), t.tabular())`, `View(v) => from_view(v.warehouse(), v.tabular())`, `GenericTable(g) => from_generic_table(g.warehouse(), g.tabular())`, `Tag(t) => from_tag_definition(t)`. `IdentitySnapshotRecord::reborrow` borrows `user` as `Cow::Borrowed` and clones `Role`/`Resource`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test -p lakekeeper --lib service::events::backends::audit::snapshots`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/service/events/backends/audit/snapshots.rs crates/lakekeeper/src/service/events/backends/audit/mod.rs crates/lakekeeper/src/lib.rs
git commit -m "feat(audit): resource and identity snapshot record types"
```

---

### Task 2: Extended actor/subject snapshots, user profiles and role identities

**Files:**
- Modify: `crates/lakekeeper/src/service/events/backends/audit/parts.rs`
- Modify: `crates/lakekeeper/src/service/events/backends/audit/enrichment.rs`
- Modify: `crates/lakekeeper/src/service/events/backends/audit/assemble.rs`
- Modify: `crates/lakekeeper/src/service/events/backends/audit/mod.rs`
- Modify: `crates/lakekeeper/src/service/catalog_store/user_cache.rs`
- Modify: `crates/lakekeeper/src/service/events/catalog.rs`, `crates/lakekeeper/src/service/events/mod.rs`
- Test: `enrichment.rs` tests, `assemble.rs`/`parts.rs` tests, `user_cache.rs` tests

**Interfaces:**
- Consumes: `RequestMetadata::principal_details()` (`name()`, `email()`), `RequestMetadata::actor()`, `Actor::{Principal(UserId), Role { principal, assumed_role }}`, `ArcRole` (`id`, `ident: ArcRoleIdent`, `name: String`), `Role` (`id`, `ident: ArcRoleIdent`, `name: String`), `UserId::{idp_id, subject_in_idp}`, `include_user_email()`, `include_role_source_id()`.
- Produces:
  - `ActorRecord` gains `pub(crate) provider_id: Option<Arc<str>>`, `pub(crate) subject: Option<Arc<str>>`, `pub(crate) display_name: Option<Arc<str>>`; `assemble::actor(request_metadata, enrichment)` fills catalog email/display name when the token lacks them and fills `assumed_role.display_name` when `enrichment.role_display_name(&role_id)` is `Some`.
  - `AssumedRoleRecord.display_name: Option<Arc<str>>`; `UserSubjectRecord<'a>` gains `provider_id: Option<Arc<str>>`, `subject: Option<Arc<str>>`, `display_name: Option<Arc<str>>`; `RoleSubjectRecord.display_name: Option<Arc<str>>`.
  - `SubjectRecord::from_user_or_role(&UserOrRoleId) -> SubjectRecord<'static>`, `SubjectRecord::from_user_id(&UserId) -> SubjectRecord<'static>`, `SubjectRecord::from_role(RoleId) -> SubjectRecord<'static>` (all public); `UserSubjectRecord::from_user_id(&UserId) -> UserSubjectRecord<'static>`; `RoleSubjectRecord::from_role(&Role) -> Self`, `RoleSubjectRecord::from_id(RoleId) -> Self`.
  - `crate::service::user_cache::UserProfile { pub email: Option<Arc<str>>, pub display_name: Option<Arc<str>> }`; `pub async fn user_profiles<'a, C: CatalogStore>(user_ids: &[&'a UserId], catalog_state: C::State) -> Result<HashMap<&'a UserId, UserProfile>, CatalogBackendError>`.
  - `crate::service::events::RoleIdentity { pub ident: ArcRoleIdent, pub display_name: Option<Arc<str>> }` (defined in `events/catalog.rs`, re-exported from `events`).
  - `EventCatalog::user_profiles<'a>(&self, user_ids: &[&'a UserId]) -> Result<HashMap<&'a UserId, UserProfile>, CatalogBackendError>` default delegates to `user_emails` (maps `UserEmail::into_email()`, `display_name: None`); `EventCatalog::role_identities(&self, role_ids: &[RoleId]) -> Result<HashMap<RoleId, RoleIdentity>, CatalogBackendError>` default delegates to `role_sources` (`display_name: None`). `CatalogStoreReader` overrides both (`user_profiles` via `user_cache::user_profiles::<C>`; `role_identities` via the same `list_roles_across_projects` page loop as `role_sources`, mapping `RoleIdentity { ident: role.ident_arc(), display_name: non-empty(role.name) }`).
  - `Enrichment` methods: `email(&UserId) -> Option<&Arc<str>>`, `display_name(&UserId) -> Option<&Arc<str>>`, `role(&RoleId) -> Option<&ArcRoleIdent>`, `role_display_name(&RoleId) -> Option<&Arc<str>>`. `Enrichment::resolve` signature unchanged; the user lookup runs only while `include_user_email()` is true and calls `user_profiles`; role lookup always calls `role_identities`.
  - `pub(crate) fn names_assumed_role(actions: &[ActionDescriptor], authorizations: &[Authorization]) -> bool` in `assemble.rs`: true when any action name (of `actions` and each `authorizations[].action`) is `apply_grants`, `revoke_subtree_grants`, `manage_role_assignments`, or matches `update_*_assignments`.
  - `ActorRecord::from_request` sets `provider_id`/`subject` from the actor's `UserId` and `display_name` from `claims_name(request_metadata)` (gated, non-empty); `ActorRecord::principal(&UserId)` sets `provider_id`/`subject`; `from_actor` splits the id; `pub(crate) fn lacks_display_name(&self) -> bool`.

- [ ] **Step 1: Write the failing tests**

In `enrichment.rs` tests:
```rust
#[derive(Debug)]
struct OnlyOldMethods { /* user_emails returns Email(alice), role_sources returns ident */ }
#[tokio::test] async fn default_user_profiles_delegates_to_user_emails() {
    let user = UserId::new_unchecked("oidc", "alice");
    let profiles = OnlyOldMethods::default().user_profiles(&[&user]).await.unwrap();
    assert_eq!(profiles[&user].email.as_deref(), Some("alice@example.com"));
    assert_eq!(profiles[&user].display_name, None);
}
#[tokio::test] async fn default_role_identities_delegates_to_role_sources() { /* provider/source kept, display_name None */ }
#[tokio::test] async fn failed_lookup_leaves_display_names_absent() {
    // EventCatalog whose user_profiles/role_identities return Err: resolve() yields no email/display_name/role; no panic.
}
```
In `assemble.rs` tests (or an `#[cfg(test)] mod tests` there):
```rust
#[test] fn actor_splits_principal_id_into_provider_and_subject() {
    let actor = ActorRecord::from_actor(&Actor::Principal(UserId::new_unchecked("oidc", "alice")));
    assert_eq!(actor.provider_id.as_deref(), Some("oidc"));
    assert_eq!(actor.subject.as_deref(), Some("alice"));
}
#[test] fn role_subject_from_role_carries_name_provider_and_source() {
    let role = test_role("analyst"); // ident provider "okta", source "group-1"
    let rec = RoleSubjectRecord::from_role(&role);
    assert_eq!(rec.display_name.as_deref(), Some("analyst"));
    assert!(rec.provider_id.is_some() && rec.source_id.is_some());
}
#[test] fn only_grant_and_membership_actions_look_up_the_assumed_role() {
    assert!(names_assumed_role(&[apply_grants_action()], &[]));
    assert!(names_assumed_role(&[update_warehouse_assignments_action()], &[]));
    assert!(names_assumed_role(&[manage_role_assignments_action()], &[]));
    assert!(!names_assumed_role(&[read_table_action()], &[]));
}
```
In `user_cache.rs` tests: `user_profiles_reads_raw_name_beside_email` (seed a user with `name = NULL` and one with `"Alice"`, assert `None` vs `"Alice"`).
In `enrichment.rs` tests (over a private `fn profile_has_metadata(profile: &UserProfile) -> bool` used for the metric classification):
```rust
#[test] fn profile_with_only_a_display_name_counts_as_found() {
    assert!(profile_has_metadata(&UserProfile { email: None, display_name: Some("Alice".into()) }));
    assert!(!profile_has_metadata(&UserProfile { email: None, display_name: None }));
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper --lib service::events::backends::audit::enrichment`
Expected: FAIL — methods/types missing.

- [ ] **Step 3: Implement**

- `parts.rs`: add the fields with `#[serde(skip_serializing_if = "Option::is_none")]`, `#[schemars(with = "Option<String>")]` for `Arc<str>`; add public constructors; add `claims_name(request_metadata) -> Option<&str>` (gated like `claims_email`, filters empty); `from_actor`/`principal` fill `provider_id`/`subject` from `UserId::idp_id()`/`subject_in_idp()`. `UserSubjectRecord::of`/`reborrow`/`into_owned` preserve new fields. `RoleSubjectRecord::from_role` filters empty `role.name`, sets provider `Some(Arc::clone(&role.ident))`, source `include_role_source_id().then(|| Arc::clone(&role.ident))`.
- `user_cache.rs`: internal `CachedUserProfile { email: UserEmail, display_name: Option<Arc<str>> }` as the cache value (`USER_CACHE: CountedCache<UserId, CachedUserProfile>`); `load` maps `user.name` (raw nullable, filter empty) and `user.email`; `user_emails` and `cached_user_email` keep signatures by mapping to `UserEmail` (a cached user with only a display name maps to `UserEmail::NoEmail`); add `user_profiles::<C>` returning `UserProfile { email: cached.email.into_email(), display_name }`; replace `cache_user_write(user_id, UserEmail)` with `pub(super) async fn cache_user_profile(user_id: &UserId, profile: UserProfile)` and have the existing `UserCacheEventListener` build a `UserProfile { email: event.user.email, display_name: None }` for now; Task 7 switches it to `event.identity`.
- `events/catalog.rs`: add `RoleIdentity`, `user_profiles`, `role_identities` default methods; override on `CatalogStoreReader`; re-export `RoleIdentity` from `events/mod.rs`.
- `enrichment.rs`: hold `profiles: HashMap<&'a UserId, UserProfile>`, `roles: HashMap<RoleId, RoleIdentity>`; `lookup_profiles` calls `catalog.user_profiles`, counts `found` = returned profile with at least one of email/display_name, `missing` = rest, `error`/`timeout` = all requested ids; update metric descriptions (keep metric names); `lookup_role_identities` counts `found` = returned entry, `missing` = rest; update `role_sources`-style debug messages. `emails()` skips entirely when `include_user_email()` is false.
- `assemble.rs`: `enriched_subject` fills user `email` + `display_name` (from enrichment profile) and role `provider_id`/`source_id` + `display_name`; `actor()` fills display name and email from enrichment when token lacks; fills `assumed_role.display_name` from `enrichment.role_display_name`. Add `names_assumed_role`.
- `audit/mod.rs`: in `AuditEventListener`, add `fn named_roles(...)`/adjust `enrichment()` to push the assumed role id into `named.roles` when `names_assumed_role` holds for authorization events, and when `grants_changed` resolves with a catalog (spec §Enrichment: grant/membership authorization actions + grant records); leave replay records without assumed-role lookup. In `enrichment()` pass the assumed-role id when requested: change signature to `async fn enrichment(&self, request_metadata, named, include_assumed_role: bool)`. `authorization_succeeded`/`authorization_failed` pass `names_assumed_role(&event.actions, &event.authorizations)`; `idempotent_replay_served` passes `false`. `grants_changed` always adds the assumed role id when resolving.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper --lib service::events::backends::audit`
Expected: PASS (existing tests still pass; `disabled_emails_look_nothing_up` unchanged).

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/service/events/backends/audit/parts.rs crates/lakekeeper/src/service/events/backends/audit/enrichment.rs crates/lakekeeper/src/service/events/backends/audit/assemble.rs crates/lakekeeper/src/service/events/backends/audit/mod.rs crates/lakekeeper/src/service/catalog_store/user_cache.rs crates/lakekeeper/src/service/events/catalog.rs crates/lakekeeper/src/service/events/mod.rs
git commit -m "feat(audit): display names on actor, subjects and enrichment"
```

---

### Task 3: `AssignmentRelation` vocabulary and `ActionContextKey::Relations`

**Files:**
- Modify: `crates/lakekeeper/src/service/events/context.rs`
- Modify: `crates/lakekeeper/src/lib.rs` (re-export `AssignmentRelation` from `lakekeeper::audit`)
- Test: `context.rs` tests; `crates/authz-openfga/src/relations.rs` tests

**Interfaces:**
- Consumes: `Wire`, `audit_part`, `ResourceType` attribute pattern (`#[crate::audit::audit_part(field = "...", external_values)] #[audit(rename_all = "...")]` + serde/strum derives).
- Produces:
  - `pub enum AssignmentRelation { Admin, Operator, Assignee, Ownership, Apply, ProjectAdmin, SecurityAdmin, DataAdmin, RoleCreator, TagCreator, PassGrants, ManageGrants, Describe, Select, Create, Write, Modify, ManageTags }` in `service/events/context.rs`, attributes: `#[audit_part(field = "relation", external_values)]`, `#[audit(rename_all = "snake_case")]`, `#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, strum::VariantArray, strum::EnumString)]`, `#[serde(rename_all = "snake_case")]`, `#[strum(serialize_all = "snake_case")]`. Also reachable as `lakekeeper::audit::AssignmentRelation`.
  - `ActionContextKey::Relations(Vec<Wire<AssignmentRelation>>)` with doc: "The assignment relations the request names, from the relation vocabulary."; generalize doc comments on `Writes`, `Deletes`, `Principals` as spec §Authorization-attempt context additions says.
  - `ActionContextKey::value()` returns `serde_json::to_value` of the wire list for `Relations`.

- [ ] **Step 1: Write the failing tests**

In `context.rs` tests:
```rust
#[test] fn relations_context_value_is_the_wire_names() {
    let key = ActionContextKey::Relations(vec![
        AssignmentRelation::PassGrants.as_wire(),
        AssignmentRelation::ProjectAdmin.as_wire(),
        AssignmentRelation::ManageTags.as_wire(),
    ]);
    assert_eq!(key.value(), serde_json::json!(["pass_grants", "project_admin", "manage_tags"]));
}
```
In `crates/authz-openfga/src/relations.rs` tests:
```rust
#[test] fn assignment_relation_covers_every_relation_the_assignment_enums_write() {
    let mut written: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    written.extend(<RoleAssignment as Assignment>::Relation::iter().map(|r| r.to_openfga().to_string()));
    // repeat for TagAssignment, ServerAssignment, ProjectAssignment, WarehouseAssignment,
    // NamespaceAssignment, TableAssignment, ViewAssignment, GenericTableAssignment
    let covered: std::collections::BTreeSet<String> = AssignmentRelation::VARIANTS.iter()
        .map(|v| serde_json::to_value(v).unwrap().as_str().unwrap().to_string()).collect();
    assert_eq!(written, covered);
}
```
(Reuse whichever of these assignment enums are in scope; `strum::IntoEnumIterator` is already imported in `relations.rs`.)

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper --lib service::events::context` and `cargo test -p lakekeeper-authz-openfga assignment_relation_covers`
Expected: FAIL — `AssignmentRelation` / `Relations` missing.

- [ ] **Step 3: Implement**

Add the enum and variant with attributes above; re-export from `lakekeeper::audit` and `service::events::context`. Extend `ActionContextKey::value` match arm for `Relations` and update docs. No change to `assemble::NamedPrincipals`: `Relations` names no principals.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper --lib service::events::context` and `cargo test -p lakekeeper-authz-openfga assignment_relation_covers`
Expected: PASS (if the coverage test reports a missing spelling such as `project_admin` vs `project-admin`, set `#[audit(rename = "...")]` and `#[serde(rename = "...")]`/`#[strum(serialize = "...")]` on that variant to the exact relation string the assignment enum writes).

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/service/events/context.rs crates/lakekeeper/src/lib.rs crates/authz-openfga/src/relations.rs
git commit -m "feat(audit): assignment relation vocabulary and relations context key"
```

---

### Task 4: Authorization `identities` plumbing

**Files:**
- Modify: `crates/lakekeeper/src/service/events/backends/audit/shapes.rs`
- Modify: `crates/lakekeeper/src/service/events/backends/audit/assemble.rs`
- Modify: `crates/lakekeeper/src/service/events/backends/audit/mod.rs` (listener passes `event.identities`)
- Modify: `crates/lakekeeper/src/service/events/context.rs` (`_with_identity` methods)
- Modify: `crates/lakekeeper/src/service/events/types/authorization.rs` (`AuthorizationSucceededEvent.identities`)
- Test: `audit/tests.rs` (or `assemble.rs` tests), `context.rs` tests

**Interfaces:**
- Consumes: `IdentitySnapshotRecord<'static>` (Task 1), `identity::reborrow`, `SubjectRecord`/`RoleSubjectRecord`/`UserSubjectRecord` constructors (Task 2), `Enrichment` (Task 2).
- Produces:
  - `AuthorizationRecord<'a>` gains `pub(crate) identities: Option<Vec<IdentitySnapshotRecord<'a>>>` with the spec's doc comment.
  - `AuthorizationSucceededEvent` gains `pub identities: Arc<Vec<IdentitySnapshotRecord<'static>>>`.
  - `impl APIEventContext<P, R, A, AuthzUnchecked>`:
    - `pub fn record_authorization_result_with_identity<T, E>(self, result: Result<T, E>, identity: impl FnOnce(&T) -> Vec<IdentitySnapshotRecord<'static>>) -> Result<CheckedAPIEventContext<P, R, A, T>, ErrorModel>`
    - `pub fn record_decided_authorization_with_identity<T, E>(self, decided: Result<DecidedAuthorization<A, T, E>, E>, identity: impl FnOnce(&T) -> Vec<IdentitySnapshotRecord<'static>>) -> Result<CheckedAPIEventContext<P, R, A, T>, ErrorModel>`
    - existing `record_authorization_result` / `record_decided_authorization` delegate with `|_| Vec::new()`.
  - `assemble::NamedPrincipals::of(actions, authorizations)` (extended in Task 4) also collects identities: add a new `pub(crate) fn push_identities(&mut self, identities: &[IdentitySnapshotRecord<'_>])` used by the `authorization_succeeded` listener with `event.identities` (the failed event has no identities); `NamedPrincipals::of` signature stays and the listener calls both.
  - `assemble::authorization_succeeded(event, enrichment)` and `authorization_failed` set `identities` (`Some` only when non-empty); identity entries mapped through enrichment (`User`: email/display_name from profile, gated; `Role`: fill missing ident/source/display from enrichment; `Resource`: unchanged).

- [ ] **Step 1: Write the failing tests**

In `context.rs` tests:
```rust
#[test] fn identity_extractor_runs_only_on_an_allowed_result() {
    // Build an APIEventContext with a capturing listener; call record_authorization_result_with_identity(Err(denial), extractor that panics);
    // assert one failed event captured, no identities, extractor never called.
    // Then with Ok(()), extractor returns vec![IdentitySnapshotRecord::Resource(ResourceSnapshotRecord::server())];
    // assert succeeded event has identities.len() == 1.
}
```
In `audit/tests.rs` (unit, no fixture yet):
```rust
#[test] fn identities_are_omitted_when_empty_and_rendered_when_present() {
    // succeeded event with empty identities -> record has no "identities" key.
    // with one Resource warehouse snapshot + one Role snapshot -> key exists with expected objects, unenriched role gets display_name/source_id from a catalog fake returning RoleIdentity.
}
```
In `assemble.rs`/`audit/tests.rs`:
```rust
#[test] fn named_principals_collect_users_and_roles_from_identities() { /* NamedPrincipals::push_identities */ }
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper --lib service::events::context::tests`
Expected: FAIL — `_with_identity` missing.

- [ ] **Step 3: Implement**

- `types/authorization.rs`: add field and update every struct literal (compiler guides; `Arc::new(Vec::new())` default in constructors/tests including `audit/tests.rs` `fixture_succeeded_event`/`succeeded_event`).
- `context.rs`: implement `_with_identity`: on `Ok(value)` call `identity(&value)` exactly once, build the succeeded event with `identities: Arc::new(identities)`; on `Err(e)` call `emit_authz_failure_event(e)` (extractor never called). `record_decided_authorization_with_identity` applies the decided action then delegates to the same logic; on `Err` of `decided` the extractor is not called.
- `shapes.rs`: add `identities` field with `#[serde(skip_serializing_if = "Option::is_none")]`? The `#[audit_part(shape = "authorization")]` macro reads field presence/skip: follow existing optional fields (as `user_agent`/`context`: no explicit serde attr? Existing shape fields show no serde attr; the macro emits skip-if-none for Options — copy `context`'s declaration form).
- `assemble.rs`: add parameter `identities: &'a [IdentitySnapshotRecord<'static>]` to `authorization`; map to owned/enriched `IdentitySnapshotRecord<'a>` via `reborrow`, filling user/role gaps from `enrichment`; write `identities: (!out.is_empty()).then_some(out)`. `NamedPrincipals` gains `push_identities`; the listener's `authorization_succeeded` calls `named.push_identities(&event.identities)` (no failed event calls it); `authorization_failed` passes an empty identities slice to `assemble::authorization`.
- `assemble::replay` untouched (no identities field on `ReplayRecord`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper --lib service::events::context` and `cargo test -p lakekeeper --lib service::events::backends::audit`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/service/events/backends/audit/shapes.rs crates/lakekeeper/src/service/events/backends/audit/assemble.rs crates/lakekeeper/src/service/events/backends/audit/mod.rs crates/lakekeeper/src/service/events/context.rs crates/lakekeeper/src/service/events/types/authorization.rs crates/lakekeeper/src/service/events/backends/audit/tests.rs
git commit -m "feat(audit): authorization record identity snapshots"
```

---

### Task 5: Operation contexts, operation values and `audit::identity` helpers

**Files:**
- Modify: `crates/lakekeeper/src/service/events/backends/audit/parts.rs` (context records, `GrantContextRecord.with_resource`)
- Modify: `crates/lakekeeper/src/service/events/backends/audit/mod.rs` (`AuditOperation` new variants, `pub mod identity; pub use parts::{...}`)
- Create: `crates/lakekeeper/src/service/events/backends/audit/identity.rs`
- Modify: `crates/lakekeeper/src/lib.rs` (`lakekeeper::audit` re-exports: `ResourceSnapshotRecord`, `IdentitySnapshotRecord`, `SubjectRecord`, `UserSubjectRecord`, `RoleSubjectRecord`, `ResourceChangeContextRecord`, `RoleChangeContextRecord`, `UserChangeContextRecord`, `RoleMembershipContextRecord`, `AssignmentRelation`, `AuditOperation`, `AuditOutcome`, `OperationRecord`, `RecordOrigin`, `Wire`, `AuditPart`, `OperationValues`, `OutcomeValues`, `enabled`, and `pub mod identity;`; `Lakekeeper` is already declared at the crate root)
- Test: `identity.rs` tests, `parts.rs`/`audit/tests.rs` tests

**Interfaces:**
- Consumes: Task 1 `ResourceSnapshotRecord`, Task 2 `Enrichment`/`UserProfile`/`RoleIdentity`/subject constructors, Task 4 no dependency.
- Produces:
  - `#[audit_part(context)] pub struct ResourceChangeContextRecord { pub(crate) resource: ResourceSnapshotRecord, pub(crate) previous: Option<ResourceSnapshotRecord>, pub(crate) requested: Option<ResourceSnapshotRecord> }`.
  - `#[audit_part(context)] pub struct RoleChangeContextRecord { pub(crate) role: RoleSubjectRecord, pub(crate) previous: Option<RoleSubjectRecord> }`.
  - `#[audit_part(context)] pub struct UserChangeContextRecord<'a> { pub(crate) user: UserSubjectRecord<'a>, pub(crate) previous: Option<UserSubjectRecord<'a>> }`.
  - `#[audit_part(context)] pub struct RoleMembershipContextRecord { pub(crate) role: RoleSubjectRecord, pub(crate) member: SubjectRecord<'static> }`.
  - `GrantContextRecord::with_resource(mut self, resource: ResourceSnapshotRecord) -> Self` (sets `resource: Some(resource)`; field `pub(crate) resource: Option<ResourceSnapshotRecord>` skipped when none; existing flat fields unchanged).
  - `AuditOperation` new variants: `RoleMemberAdded, RoleMemberRemoved, ProjectCreated, ProjectRenamed, ProjectDeleted, WarehouseCreated, WarehouseDeleted, WarehouseRenamed, WarehouseActivated, WarehouseDeactivated, WarehouseUpdated, NamespaceCreated, NamespaceDeleted, NamespaceMoved, NamespaceUpdated, TableCreated, TableRegistered, TableDeleted, TableRenamed, TableMoved, TableRestored, ViewCreated, ViewRegistered, ViewDeleted, ViewRenamed, ViewMoved, ViewRestored, GenericTableCreated, GenericTableDeleted, GenericTableRenamed, GenericTableMoved, GenericTableRestored, TagDefinitionCreated, TagDefinitionUpdated, TagDefinitionDeleted, RoleCreated, RoleUpdated, RoleDeleted, UserCreated, UserUpdated, UserDeleted` (doc comment on each; wire values are snake_case from the variant names).
  - `lakekeeper::audit::identity`:
    - `pub async fn actor_origin(request: &RequestMetadata, catalog: Option<&dyn EventCatalog>, with_assumed_role_name: bool) -> RecordOrigin`
    - `pub async fn resolve_principals(catalog: Option<&dyn EventCatalog>, request: &RequestMetadata, principals: &[UserOrRoleId]) -> Vec<SubjectRecord<'static>>`
    - `pub fn emit_operation(events: &EventDispatcher, operation: Wire<AuditOperation>, origin: RecordOrigin, context: impl AuditPart<Emitter = crate::Lakekeeper> + Send + 'static, message: &'static str)`

- [ ] **Step 1: Write the failing tests**

In `identity.rs` tests:
```rust
#[tokio::test] async fn actor_origin_is_token_first_and_carries_assumed_role_name_only_when_asked() {
    // RequestMetadataTestBuilder with principal + token email; catalog that records calls.
    // with_assumed_role_name=false: no role lookup, assumed_role.display_name None.
    // with_assumed_role_name=true: role lookup happens and display_name is filled.
}
#[tokio::test] async fn resolve_principals_deduplicates_in_insertion_order() {
    let [a, b] = [UserId::new_unchecked("oidc", "a"), UserId::new_unchecked("oidc", "b")];
    let role = RoleId::new_random();
    let got = resolve_principals(None, &request, &[user(&a), user(&b), user(&a), UserOrRoleId::Role(role)]).await;
    assert_eq!(got.len(), 3);
    assert_eq!(serde_json::to_value(&got[0]).unwrap()["user"], "oidc~a");
    assert_eq!(serde_json::to_value(&got[2]).unwrap()["role"], role.to_string());
}
#[tokio::test] async fn emit_operation_writes_one_record_with_context_and_message() {
    // Capturing listener via EventDispatcher + enabled log subscriber: record_type "operation", operation "table_created", context keys.
}
```
In `audit/tests.rs`:
```rust
#[test] fn grant_context_serializes_resource_snapshot_beside_flat_fields() {
    let ctx = GrantContextRecord::new(subject, "select", &GrantResource::Warehouse(id))
        .with_resource(ResourceSnapshotRecord::new(ResourceType::Warehouse).with_resource_id(id.to_string()).with_warehouse(id));
    let v = serde_json::to_value(&ctx).unwrap();
    assert_eq!(v["resource_type"], "warehouse");
    assert_eq!(v["resource"]["resource_id"], id.to_string());
    assert!(v.get("resource_id").is_some() && v.get("warehouse_id").is_some()); // flat fields stay
}
#[test] fn operation_contexts_omit_absent_optional_fields() { /* ResourceChangeContextRecord resource only -> no previous/requested/null */ }
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper --lib service::events::backends::audit::identity`
Expected: FAIL.

- [ ] **Step 3: Implement**

- Context records in `parts.rs` with the spec's doc comments and `#[serde(skip_serializing_if = "Option::is_none")]` on options; export through `audit` mod and `lakekeeper::audit`.
- `AuditOperation` variants in `audit/mod.rs`; ensure `["..."]` schema vocabulary is open (no `closed`).
- `identity.rs`: `actor_origin` builds `ActorRecord::from_request`, when `catalog.is_some()` and (actor lacks email/display name under gate, or `with_assumed_role_name` with an assumed role) resolves via `Enrichment::resolve(catalog, request, [caller id], role ids)` and finishes with `assemble::actor(request, &enrichment)`; returns `RecordOrigin::of_request(request, actor)`. `resolve_principals` deduplicates by `UserOrRoleId` in first-seen order (HashSet seen), splits users/roles, resolves with `Enrichment::resolve(catalog, request, users.iter().copied(), &role_ids)`, maps each to `SubjectRecord::from_user_or_role(&id)` enriched (user email/display name from profile; role provider/source/display from `RoleIdentity`). `emit_operation` returns immediately if `!crate::audit::enabled()`, clones `events`, `tokio::spawn`s `OperationRecord::<crate::Lakekeeper>::new(operation, origin, AuditOutcome::Success.as_wire()).context(context).message(message).dispatch(&events)`.
- `lib.rs`: add the re-export list in the Interfaces block (`identity` module exported as `lakekeeper::audit::identity`, so `actor_origin`, `resolve_principals`, `emit_operation` are reachable as `lakekeeper::audit::identity::*`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper --lib service::events::backends::audit`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/service/events/backends/audit/parts.rs crates/lakekeeper/src/service/events/backends/audit/mod.rs crates/lakekeeper/src/service/events/backends/audit/identity.rs crates/lakekeeper/src/lib.rs crates/lakekeeper/src/service/events/backends/audit/tests.rs
git commit -m "feat(audit): operation contexts and identity resolver helpers"
```

---

### Task 6: Role-source privacy fix in authorization entities

**Files:**
- Modify: `crates/lakekeeper/src/service/events/context.rs` (`UserProvidedRole::Ident::event_entities`)
- Test: `crates/lakekeeper-integration-tests/tests/audit_role_source_id_off.rs`

**Interfaces:**
- Consumes: `include_role_source_id()` from `service::events::backends::audit::parts` (crate-internal), `omit_role_source_id_in_tests` test switch.
- Produces: `UserProvidedRole::Ident::event_entities()` adds `FIELD_NAME_ROLE_SOURCE_ID` only when `include_role_source_id()` is true (keeps project id and provider id as today).

- [ ] **Step 1: Write the failing test** in `tests/audit_role_source_id_off.rs` (no database needed; add a plain `#[test]` beside the existing tests; the binary already switches the process-wide setting):

```rust
#[test]
fn a_role_named_by_ident_has_no_source_id_in_entities_when_setting_is_off() {
    omit_role_source_id_in_tests();
    let project_id = ProjectId::new_random(); // or a fixed ProjectId literal
    let ident: ArcRoleIdent = /* construct RoleIdent with provider "okta", source "group-1", as the existing tests in context.rs do */;
    let entities = UserProvidedRole::Ident { project_id, ident }.event_entities();
    let fields: Vec<_> = entities.entities[0].fields.iter().map(|f| f.key).collect();
    assert!(fields.contains(&FIELD_NAME_PROJECT_ID));
    assert!(fields.contains(&FIELD_NAME_ROLE_PROVIDER_ID));
    assert!(!fields.contains(&FIELD_NAME_ROLE_SOURCE_ID));
}
```
(Imports: `lakekeeper::audit::omit_role_source_id_in_tests`, `lakekeeper::service::events::context::{UserProvidedRole, UserProvidedEntity as _, FIELD_NAME_PROJECT_ID, FIELD_NAME_ROLE_PROVIDER_ID, FIELD_NAME_ROLE_SOURCE_ID}`. `EntityDescriptor.field` stores `EntityDescriptorField`; compare `f.key`.)

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_role_source_id_off a_role_named_by_ident`
Expected: FAIL — `fields` contains `FIELD_NAME_ROLE_SOURCE_ID`.

- [ ] **Step 3: Implement** — in `UserProvidedRole::Ident` arm of `UserProvidedEntity::event_entities` (`service/events/context.rs`), build `desc.field(FIELD_NAME_PROJECT_ID, project_id).field(FIELD_NAME_ROLE_PROVIDER_ID, ident.provider_id())`, then add `.field(FIELD_NAME_ROLE_SOURCE_ID, ident.source_id())` only if `crate::service::events::backends::audit::parts::include_role_source_id()` (the function is `pub` in `parts`).

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_role_source_id_off`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/service/events/context.rs crates/lakekeeper-integration-tests/tests/audit_role_source_id_off.rs
git commit -m "fix(audit): gate role source id in authorization entities"
```

---

### Task 7: User raw identity carrier

**Files:**
- Modify: `crates/lakekeeper/src/service/catalog_store/user.rs`
- Modify: `crates/lakekeeper/src/service/events/types/user.rs`
- Modify: `crates/lakekeeper/src/service/events/dispatch.rs` (compile updates)
- Modify: `crates/lakekeeper/src/service/catalog_store/user_cache.rs` (`UserCacheEventListener` only)
- Modify: `crates/lakekeeper-storage-postgres/src/user.rs`
- Modify: every compile site of the changed types (`crate::api::management::v1::user`, role-provider sync, tests)
- Test: `crates/lakekeeper-storage-postgres/src/user.rs` tests, `user_cache.rs` tests

**Interfaces:**
- Produces:
  - `pub struct UserIdentity { pub user_id: UserId, pub display_name: Option<String>, pub email: Option<String>, pub user_type: UserType }` in `service/catalog_store/user.rs` (also re-exported where `CreateOrUpdateUserResponse` is re-exported). Raw values: `display_name` is `users.name` verbatim (never the rendered `User.name`), `None` for `NULL`/empty/whitespace-only; `email` `None` for empty.
  - `CreateOrUpdateUserResponse::Created { user: User, identity: UserIdentity }`, `Updated { user: User, previous: Option<User>, identity: UserIdentity, previous_identity: Option<UserIdentity> }`, `Unchanged(User)`; `write(&self) -> Option<UserWrite>`.
  - `UserWrite::Created { user: Arc<User>, identity: Arc<UserIdentity> }`, `Updated { user: Arc<User>, identity: Arc<UserIdentity>, previous: Option<Arc<User>>, previous_identity: Option<Arc<UserIdentity>> }`.
  - `DeletedUser { pub user: User, pub identity: UserIdentity, pub affected_roles: Vec<RoleId> }`.
  - `UserCreatedEvent { user: Arc<User>, identity: Arc<UserIdentity>, request_metadata }`; `UserUpdatedEvent { user, identity, previous, previous_identity, request_metadata }`; `UserDeletedEvent { user, identity, request_metadata }`; `UserWrittenEvent::new` maps them.
  - `pub(crate) fn UserSubjectRecord::from_identity(identity: &UserIdentity) -> UserSubjectRecord<'static>` (in `parts.rs`, crate-internal so it adds no public API): `user` owned id, `provider_id`/`subject` from the id, `display_name` set from `identity.display_name` only when `include_user_email()` and non-empty, `email` likewise.
  - `UserCacheEventListener`: on created/updated writes caches `UserProfile { email: non-empty(identity.email), display_name: non-empty(identity.display_name) }`; on deleted caches `UserProfile { email: None, display_name: None }` (cache entry turns `CachedUserProfile { email: UserEmail::NoUser, display_name: None }`).

- [ ] **Step 1: Write the failing tests**

In `crates/lakekeeper-storage-postgres/src/user.rs` tests (`#[lakekeeper_storage_postgres::db_test]` style, as `create_or_update_user_reports_what_the_write_did` in that file):
```rust
#[lakekeeper_storage_postgres::db_test]
async fn writes_report_the_raw_identity_without_a_placeholder(pool: sqlx::PgPool) {
    // create with name "  " -> Created { identity, .. }: identity.display_name == None; user.name == "Nameless User with id <id>".
    // update to "Alice", email "a@example.com" -> Updated { identity, previous_identity, .. }: identity.display_name == Some("Alice"),
    // identity.email == Some("a@example.com"), previous_identity.display_name == None.
}
#[lakekeeper_storage_postgres::db_test]
async fn delete_reports_the_pre_delete_raw_identity(pool: sqlx::PgPool) {
    // create "Alice", delete -> DeletedUser.identity.display_name == Some("Alice"), user.name == "Alice".
    // create a NULL-name stub (role-provider insert), delete -> identity.display_name == None (never "Nameless User with id ...").
}
#[lakekeeper_storage_postgres::db_test]
async fn blank_stored_name_is_absent(pool: sqlx::PgPool) {
    // create with name "   " -> Created { identity, .. }: identity.display_name == None, user.name == "Nameless User with id <id>".
}
#[lakekeeper_storage_postgres::db_test]
async fn stored_placeholder_like_name_is_copied_verbatim(pool: sqlx::PgPool) {
    // create with stored name literally "Nameless App with ID 42" -> Created { identity, .. }:
    // identity.display_name == Some("Nameless App with ID 42") verbatim (a stored value, not invented).
}
```
In `service/events/backends/audit/parts.rs` tests (gate off, the default):
```rust
#[test] fn user_subject_from_identity_emits_no_gated_fields_when_emails_are_off() {
    let identity = UserIdentity { user_id: UserId::new_unchecked("oidc", "alice"), display_name: Some("Alice".into()), email: Some("a@example.com".into()), user_type: UserType::Human };
    let subject = UserSubjectRecord::from_identity(&identity);
    assert_eq!(subject.display_name, None);
    assert_eq!(subject.email, None);
    assert_eq!(subject.provider_id.as_deref(), Some("oidc"));
    assert_eq!(subject.subject.as_deref(), Some("alice"));
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-storage-postgres --lib user::tests`
Expected: FAIL — fields/variants missing.

- [ ] **Step 3: Implement**

- `service/catalog_store/user.rs`: add `UserIdentity`, change `CreateOrUpdateUserResponse`, `UserWrite`, `DeletedUser`, `write()`. Add a helper `pub fn from_raw(user_id: UserId, name: Option<&str>, email: Option<&str>, user_type: UserType) -> UserIdentity` that maps empty/whitespace-only strings to `None`.
- `storage-postgres/src/user.rs`: build `UserIdentity` from `UserRow` in `user_write` (`Created` from `after`, `Updated` from `after`/`before`), carry `identity` in create/update responses, put `identity` from the `before` row into `DeletedUser` in `delete_user_impl`. Leave `display_user_name` and `User::try_from(UserRow)` untouched.
- `events/types/user.rs`: add fields to the three events; `UserWrittenEvent::new` destructures the new `UserWrite` variants.
- `user_cache.rs`: change the event listener to read `event.identity` (created/updated) and set `NoUser` on delete via `cache_user_profile`; `user_emails`/`cached_user_email` unchanged.
- Fix every compile error from the changed variants/struct literals (`cargo check --workspace --all-features` then iterate). `User` itself is unchanged.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-storage-postgres --lib user::tests` and `cargo test -p lakekeeper --lib service::catalog_store::user_cache`
Expected: PASS, and `cargo check --workspace --all-features` clean.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/service/catalog_store/user.rs crates/lakekeeper/src/service/catalog_store/user_cache.rs crates/lakekeeper/src/service/events/types/user.rs crates/lakekeeper/src/service/events/dispatch.rs crates/lakekeeper/src/service/events/backends/audit/parts.rs crates/lakekeeper-storage-postgres/src/user.rs
git add -u
git commit -m "feat(audit): raw user identity carrier beside rendered users"
```

---

### Task 8: Grant authority opening methods

**Files:**
- Modify: `crates/lakekeeper/src/service/authz/grant.rs`
- Test: `service/authz/grant.rs` tests

**Interfaces:**
- Consumes: `RequestedGrantTarget`, `RequestedSubtreeRoot`, `GrantTarget`, `AuthorizationDecision`, `GrantAuthorityCheck`, `SubtreeGrantScope`, `WarehouseDecisionScope`, `NamespaceDecisionScope`, `ResourceSnapshotRecord::from_warehouse` / `from_namespace_hierarchy_arc` (Task 1).
- Produces:
  - `pub enum OpenedSubtreeRoot { Warehouse(WarehouseDecisionScope), Namespace(NamespaceDecisionScope) }` with `pub fn snapshot(&self) -> ResourceSnapshotRecord` (`Warehouse(w) => ResourceSnapshotRecord::from_warehouse(w.warehouse())`, `Namespace(n) => ResourceSnapshotRecord::from_namespace_hierarchy_arc(n.warehouse(), n.namespace())`).
  - On `AuthZGrantOps`:
    - `async fn are_allowed_grants_opening<'a>(&self, metadata: &RequestMetadata, for_user: Option<&UserOrRole>, target: RequestedGrantTarget<'a>, checks: &[GrantAuthorityCheck<'_>]) -> Result<(Vec<AuthorizationDecision>, GrantTarget<'a>), AuthZError>` — runs the existing body of `are_allowed_grants` (open target once, `for_user` self-normalization, tags guard, `are_allowed_grants_impl`, decision-count guard) and returns the decisions plus the opened `GrantTarget<'a>` only on `Ok`.
    - `async fn require_subtree_revoke_opening(&self, metadata: &RequestMetadata, root: RequestedSubtreeRoot, scope: &SubtreeGrantScope) -> Result<OpenedSubtreeRoot, AuthZError>` — existing body, returns the opened root on `Ok`.
    - `are_allowed_grants` delegates and returns decisions only; `require_subtree_revoke` delegates and returns `()`. Signatures and error values unchanged; on every error path the opened scope is dropped.

- [ ] **Step 1: Write the failing tests** (reuse the existing `AuthZGrantOps` test authorizer in `grant.rs`):
```rust
#[tokio::test] async fn are_allowed_grants_opening_returns_the_opened_target_on_success() {
    // warehouse target allowed -> (decisions.len() == checks.len(), GrantTarget::Warehouse with same warehouse_id)
}
#[tokio::test] async fn are_allowed_grants_opening_hides_the_target_on_error() {
    // denied check -> Err(AuthZGrantActionForbidden); missing/forbidden target -> Err, no target value in scope
}
#[tokio::test] async fn require_subtree_revoke_opening_returns_the_root_kind() {
    // warehouse root -> OpenedSubtreeRoot::Warehouse, snapshot.resource_type == Warehouse; namespace root -> Namespace with namespace_id.
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper --lib service::authz::grant`
Expected: FAIL — methods missing.

- [ ] **Step 3: Implement** — move the `are_allowed_grants` body into `are_allowed_grants_opening`, returning `Ok((decisions, target))`; make `are_allowed_grants` call it and map `.map(|(decisions, _)| decisions)`. Same for `require_subtree_revoke_opening`: return `Ok(OpenedSubtreeRoot::Warehouse(warehouse))` / `Ok(OpenedSubtreeRoot::Namespace(namespace))` at the existing success point. Add `OpenedSubtreeRoot::snapshot`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper --lib service::authz::grant`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/service/authz/grant.rs
git commit -m "feat(authz): grant authority opening methods for identity snapshots"
```

---

### Task 9: Grant event identities and bootstrap grant snapshots

**Files:**
- Modify: `crates/lakekeeper/src/service/events/types/grant.rs`
- Modify: `crates/lakekeeper/src/service/events/mod.rs` (re-export `GrantsChangeIdentities`)
- Modify: `crates/lakekeeper/src/service/events/backends/audit/mod.rs` (`emit_grant_records`, `grants_changed` spawn decision)
- Modify: `crates/lakekeeper/src/service/events/backends/audit/assemble.rs` (`NamedPrincipals::of_grants` unchanged signature but listener filters overrides)
- Modify: `crates/lakekeeper/src/service/authz/grant.rs` (`emit_bootstrap_grants_async`)
- Modify call sites of `emit_bootstrap_grants_async` (spec §Grants API identity plumbing lists all 11): `api/management/v1/project.rs`, `api/management/v1/server.rs` (2 sites), `api/management/v1/tag.rs`, `api/management/v1/warehouse/mod.rs`, `server/namespace.rs`, `server/tables/create_table.rs`, `server/tables.rs`, `server/views/create.rs`, `server/views/register.rs`, `server/generic_tables/create.rs`
- Test: `audit/tests.rs` (unit listener tests), compile + existing tests

**Interfaces:**
- Produces:
  - `pub struct GrantsChangeIdentities { pub resources: Vec<ResourceSnapshotRecord>, pub principals: Vec<IdentitySnapshotRecord<'static>> }` (Default, Clone, Debug), module `service::events::types::grant`, re-exported `lakekeeper::service::events::GrantsChangeIdentities`.
  - `GrantsChangedEvent { pub removed: Vec<GrantSpec>, pub created: Vec<GrantSpec>, pub request_metadata: ArcRequestMetadata, pub identities: GrantsChangeIdentities }`; `GrantsChangedEvent::new(removed, created, request_metadata)` sets `identities: GrantsChangeIdentities::default()`; `pub fn with_identities(mut self, identities: GrantsChangeIdentities) -> Self`.
  - `pub(crate) fn emit_bootstrap_grants_async(dispatcher: &EventDispatcher, request_metadata: ArcRequestMetadata, created: Vec<GrantSpec>, resource_snapshot: ResourceSnapshotRecord)` — attaches `GrantsChangeIdentities { resources: vec![resource_snapshot], principals: Vec::new() }` to the event. Call sites pass the snapshot of the created resource they hold: `create_project` `from_project(&project_id, Some(&project_name))`; bootstrap server grants `server()`; `create_default_project` default project `from_project(&DEFAULT_PROJECT_ID, Some(&default_project_name))` (the name the function already creates); tag `from_tag_definition(&created)`, warehouse `from_warehouse(&resolved_warehouse)`, namespace `from_namespace_hierarchy(&warehouse_obj, &created.namespace_hierarchy)` or `from_namespace(&warehouse, &created.namespace)` per available object, table/view/generic table `from_table`/`from_view`/`from_generic_table` with the created info and resolved warehouse.
  - Listener: override semantics exactly as spec §Override semantics and the spawn decision: a principal id in `identities.principals` is never looked up and its fields stay as supplied; lookup spawns only when `include_user_email()` and actor (token lacks email/display name) or a non-overridden user principal needs it, or a non-overridden role principal or an assumed-role actor on these grant records needs role identity; otherwise records emit inline with no catalog read.
  - `emit_grant_records` fills `GrantContextRecord.with_resource` from the first `identities.resources` entry whose `(resource_type, resource_id, warehouse_id)` equals the spec's `GrantResource` (`server`: type only; project/warehouse/namespace/table/view/generic-table/tag: type + id + warehouse id), and uses the override `SubjectRecord` for a principal whose id is in `identities.principals` (user or role variant).

- [ ] **Step 1: Write the failing tests** in `audit/tests.rs`:
```rust
#[test] fn an_override_principal_replaces_enrichment_and_is_never_looked_up() {
    // GrantsChangedEvent with one role grantee overridden in identities.principals, listener with a catalog that panics on any read;
    // emit_and_capture -> grant_created record's context.principal has the override display_name/provider/source, and no lookup panicked.
}
#[tokio::test] async fn uncovered_principal_failure_keeps_the_record() {
    // catalog whose role_identities returns Err: grant record still emitted; role principal has id only.
}
#[test] fn grant_record_carries_the_matching_resource_snapshot() {
    // identities.resources has a warehouse snapshot and a table snapshot; grant on the table -> context.resource is the table snapshot,
    // context.resource_type/resource_id/warehouse_id unchanged, message "Grant created".
}
#[test] fn a_user_override_without_a_name_stays_without_one() { /* no fallback enrichment for covered principal */ }
```
And a unit test for the matching helper if extracted (`fn resource_snapshot_for(...)`).

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper --lib service::events::backends::audit::tests`
Expected: FAIL — fields/types missing.

- [ ] **Step 3: Implement**

- `types/grant.rs`: add `GrantsChangeIdentities` and field + `with_identities`.
- `authz/grant.rs`: new signature of `emit_bootstrap_grants_async`; attach `.with_identities(...)`.
- 11 call sites pass snapshots (each handler already holds the created object; keep call order/spawn as today).
- `audit/mod.rs` `grants_changed`:
  - Build the set of overridden ids `HashSet<UserOrRoleId>` from `identity.principals` (User→`UserOrRoleId::User`, Role→Role).
  - `needs_lookup = (include_user_email() && (actor lacks email/display name || any non-overridden user principal)) || any non-overridden role principal || actor is assumed role`.
  - If no catalog or `!needs_lookup`: `emit_grant_records(&dispatch, &event, &Enrichment::default())` inline.
  - Else spawn: `NamedPrincipals::of_grants(non-overridden principals)` plus assumed role id from `event.request_metadata.actor()` (grant records always resolve assumed-role display name), `Enrichment::resolve`, then `emit_grant_records`.
  - `emit_grant_records`: for each spec, principal = override `SubjectRecord` if covered else `assemble::subject(&spec.principal, enrichment)`; resource snapshot from `identities.resources`; `.with_resource(snapshot)` when found; `actor()` already fills assumed role display name from enrichment.
- `assemble::actor` handles assumed role name (Task 2).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper --lib service::events::backends::audit`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/service/events/types/grant.rs crates/lakekeeper/src/service/events/mod.rs crates/lakekeeper/src/service/events/backends/audit/mod.rs crates/lakekeeper/src/service/authz/grant.rs crates/lakekeeper/src/api/management/v1/project.rs crates/lakekeeper/src/api/management/v1/server.rs crates/lakekeeper/src/api/management/v1/tag.rs crates/lakekeeper/src/api/management/v1/warehouse/mod.rs crates/lakekeeper/src/server/namespace.rs crates/lakekeeper/src/server/tables/create_table.rs crates/lakekeeper/src/server/tables.rs crates/lakekeeper/src/server/views/create.rs crates/lakekeeper/src/server/views/register.rs crates/lakekeeper/src/server/generic_tables/create.rs crates/lakekeeper/src/service/events/backends/audit/tests.rs
git commit -m "feat(audit): grant change identities and bootstrap grant snapshots"
```

---

### Task 10: Grants API handlers — opened targets, subtree snapshots, snapshot integration harness

**Files:**
- Modify: `crates/lakekeeper/src/api/management/v1/grant.rs`
- Create: `crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs`
- Test: the new integration binary (default config, capture harness copied from `tests/audit_email.rs` — `CapturedLogs`, `committed_schema`, `records()`, `wait_for`, `#[lakekeeper_storage_postgres::db_test]`, `SetupTestCatalog` with `AllowAllAuthorizer` and `AuditEventListener::with_catalog(CatalogStoreReader::new(state))`)

**Interfaces:**
- Consumes: `are_allowed_grants_opening`, `require_subtree_revoke_opening`, `OpenedSubtreeRoot::snapshot` (Task 8); `GrantsChangeIdentities`, `.with_identities` (Task 9); `record_authorization_result_with_identity` (Task 4); `ResourceSnapshotRecord::from_grant_target` (Task 1); `RoleSubjectRecord::from_role`, `IdentitySnapshotRecord` (Tasks 1–2); `audit::identity::{actor_origin, emit_operation}`, `AuditOperation` (Task 5); `CatalogRoleOps::get_role_by_id_cache_aware` or the map already held as `grantee_roles`.
- Produces:
  - `require_grant_authority<A: Authorizer>(authorizer: &A, metadata: &RequestMetadata, target: RequestedGrantTarget<'_>, resource: &GrantResource, request: &ApplyGrantsRequest, grantee_roles: &HashMap<RoleId, ArcRole>) -> std::result::Result<ResourceSnapshotRecord, AuthZError>` — calls `are_allowed_grants_opening`, keeps the existing refused-privilege error, returns `ResourceSnapshotRecord::from_grant_target(&opened)`.
  - `struct ApplyGrantEmission<'a> { resource: &'a GrantResource, snapshot: ResourceSnapshotRecord, grantee_roles: &'a HashMap<RoleId, ArcRole> }` and `async fn apply_and_emit<A: Authorizer, C: CatalogStore>(authorizer: &A, catalog_state: C::State, events: &EventDispatcher, request_metadata: ArcRequestMetadata, request: &ApplyGrantsRequest, emission: ApplyGrantEmission<'_>) -> Result<()>` — attaches `GrantsChangeIdentities { resources: vec![emission.snapshot], principals: emission.grantee_roles.values().map(|r| IdentitySnapshotRecord::Role(RoleSubjectRecord::from_role(r))).collect() }` to the `GrantsChangedEvent` (role snapshots also on the delete-only path; user grantees stay listener-enriched).
  - `async fn resolve_removed_resource_snapshots<C: CatalogStore>(catalog_state: C::State, root_snapshot: ResourceSnapshotRecord, removed: &[GrantSpec]) -> Vec<ResourceSnapshotRecord>` — starts with `root_snapshot`; for each distinct `GrantResource` in `removed` resolves a full snapshot with best-effort catalog reads (not inside any transaction): Warehouse `C::get_warehouse_by_id_impl`; Namespace `C::get_namespaces_by_id`; Table/View/GenericTable `C::get_table_info`/`get_view_info`/`get_generic_table_info` with the include-deleted/soft-deleted `TabularListFlags` (the flag set that lists soft-deleted tabulars); Tag `C::get_tag_definition`; skip (omit) any resource whose read returns `None` or fails. Dedup by resolved snapshot resource key; keep `root_snapshot` first.
  - `revoke_and_emit` signature becomes `(catalog_state, events, request_metadata, root: SubtreeGrantRoot, root_snapshot: ResourceSnapshotRecord, candidates, request)`; dispatches `.with_identities(GrantsChangeIdentities { resources, principals: Vec::new() })` when `removed` non-empty; preview/dry-run returns before this unchanged; empty removed emits nothing.

- [ ] **Step 1: Write the failing tests** in `tests/audit_identity_snapshots.rs` (copy the harness from `audit_email.rs` minus `include_user_email_in_tests`; add helper `async fn apply_grants(...)` calling `ApiServer::apply_*_grants` and `async fn records_for(filter)`):

```rust
#[lakekeeper_storage_postgres::db_test]
async fn apply_warehouse_grants_records_full_resource_snapshot_on_attempt_and_grant_record(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    fx.apply_warehouse_grants(fx.warehouse_id, /* role grantee */).await;
    let records = fx.wait_for(2).await; // authorization + grant_created
    let authz = authz_record(&records);
    assert_eq!(authz["identities"][0]["resource_type"], "warehouse");
    assert_eq!(authz["identities"][0]["resource_id"], fx.warehouse_id.to_string());
    assert_eq!(authz["identities"][0]["warehouse_name"], fx.warehouse_name);
    assert_eq!(authz["identities"][0]["full_name"], fx.warehouse_name);
    let grant = operation_record(&records, "grant_created");
    assert_eq!(grant["context"]["resource"]["warehouse_id"], fx.warehouse_id.to_string());
    assert_eq!(grant["context"]["principal"]["display_name"], "analyst"); // role snapshot display name
    assert!(grant["context"]["principal"].get("source_id").is_some());
}
#[lakekeeper_storage_postgres::db_test]
async fn apply_project_grants_uses_the_partial_project_snapshot(pool: PgPool) {
    // authorization identities[0] == {"resource_type":"project","resource_id": <project id>} only; grant context.resource same partial;
    // assert no "name" / "full_name" / null keys.
}
#[lakekeeper_storage_postgres::db_test]
async fn apply_server_grants_uses_the_type_only_server_snapshot(pool: PgPool) {
    // identities[0] == {"resource_type":"server"}; grant context.resource same; context.resource_type still "server".
}
#[lakekeeper_storage_postgres::db_test]
async fn denied_apply_grants_has_no_identities(pool: PgPool) {
    // Authorizer that denies grants (or malformed request refused by authority): decision "denied", no "identities" key, entities unchanged.
}
#[lakekeeper_storage_postgres::db_test]
async fn subtree_revoke_dry_run_emits_no_operation_record(pool: PgPool) {
    // dry_run=true after seeding a grant: exactly one authorization record; record_type != "operation".
}
#[lakekeeper_storage_postgres::db_test]
async fn subtree_revoke_records_full_removed_resources_and_tolerates_missing(pool: PgPool) {
    // seed grants on a table and a namespace; revoke subtree at the warehouse -> authorization identities[0] is the full warehouse snapshot;
    // grant_revoked records carry context.resource with full_name and namespace array; soft-delete/remove one resource row first ->
    // that grant_revoked has flat resource_type/resource_id and no context.resource (or only root snapshot if it is the root).
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots apply_warehouse_grants_records_full_resource_snapshot_on_attempt_and_grant_record -- --nocapture`
Expected: FAIL — no `identities` on the authorization record, no `context.resource`.

- [ ] **Step 3: Implement** in `api/management/v1/grant.rs`:
  - Update `require_grant_authority` to `are_allowed_grants_opening` + return snapshot; update its callers and all 8 `apply_*_grants` handlers to `record_authorization_result_with_identity(authz_result, |snapshot: &ResourceSnapshotRecord| vec![IdentitySnapshotRecord::Resource(snapshot.clone())])?` returning `(event_ctx, snapshot)`; pass `ApplyGrantEmission { resource: &resource, snapshot, grantee_roles: &grantee_roles }` to `apply_and_emit`.
  - Subtree revoke handlers (`revoke_namespace_subtree_grants`, `revoke_warehouse_subtree_grants`): inside the authz block call `require_subtree_revoke_opening` and keep the returned `OpenedSubtreeRoot` in the `Ok` value `(OpenedSubtreeRoot, GrantRevokeCandidates)`; record with `_with_identity` mapping `|(root, _): &(OpenedSubtreeRoot, GrantRevokeCandidates)| vec![IdentitySnapshotRecord::Resource(root.snapshot())]`; dry-run returns `preview_response` as today (no operation record); live call passes `root.snapshot()` to `revoke_and_emit`. Run `resolve_removed_resource_snapshots` after `C::revoke_grant_candidates` returns (revoke transaction already committed; state clone), then dispatch the event.
  - Keep all denial/error paths and values unchanged; no new reads on project/server targets.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots`
Expected: PASS (the 6 tests above).

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/api/management/v1/grant.rs crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs
git commit -m "feat(audit): grant API identity snapshots"
```

---

### Task 11: Role membership operations

**Files:**
- Modify: `crates/lakekeeper/src/api/management/v1/role_membership.rs`
- Modify: `crates/lakekeeper/src/service/authz/mod.rs` (`#[audit(carries = "principals")]` on `CatalogRoleAction::ManageRoleAssignments`)
- Test: `tests/audit_identity_snapshots.rs`

**Interfaces:**
- Consumes: `parse_member(RoleMemberType, &str) -> Result<UserOrRoleId>`, `CatalogRoleOps::add_role_members_mixed_and_invalidate` / `remove_user_role_assignments_and_invalidate` / `remove_role_members_and_invalidate` (results carry `added`/`removed`), the `ManagesRoleAssignments` capability from `authorizer.role_assignments()` (`add_role_assignments`/`remove_role_assignments`, OpenFGA arm, cannot report changes), `SubjectRecord::from_user_or_role`, `resolve_principals`, `actor_origin`, `emit_operation`, `RoleSubjectRecord::from_role`, `RoleMembershipContextRecord` (Tasks 2, 5), `record_authorization_result_with_identity` (Task 4), `CatalogStoreReader::new(state.clone())` as `&dyn EventCatalog`.
- Produces:
  - `struct RoleMembershipAction { principals: Vec<UserOrRoleId> }` implements `APIEventActions` returning one `ActionDescriptor` with `action_name: CatalogRoleAction::ManageRoleAssignments.as_wire()` and `ActionContextKey::Principals(principals.iter().map(SubjectRecord::from_user_or_role).collect())`; handlers pass it as the `for_role` action while the authorizer still checks `CatalogRoleAction::ManageRoleAssignments`.
  - `remove_role_member`: `let subject = parse_member(member_type, &member_id)?;` before building the event context (and before the role load) — malformed id → 400 with no authorization check and no audit record.
  - Both handlers' authz block `Ok` value is the `ArcRole` from `require_role_action`; authorization record carries identities `[IdentitySnapshotRecord::Role(RoleSubjectRecord::from_role(&role))]`; `add_role_members` action context principals = deduplicated `subjects` (existing dedup), `remove_role_member` = `[subject]`.
  - After write success: changed members = catalog arm `added`/`removed` lists (`UserOrRoleId::User` from `AddUserRoleAssignmentsResult::added`/`RemoveUserRoleAssignmentsResult::removed`, `UserOrRoleId::Role` from `AddRoleMembersResult::added`/`RemoveRoleMembersResult::removed`); empty → no record. OpenFGA arm: the requested deduplicated subjects (`add`) / the single subject (`remove`). Resolve snapshots slice with `resolve_principals(Some(&reader), request_metadata, &changed)` after the write (never inside the write transaction; membership removal does not delete user/role); build `role_snapshot = RoleSubjectRecord::from_role(&role)`; `origin = actor_origin(request_metadata, Some(&reader), true).await`; for each changed member emit `RoleMemberAdded.as_wire()` / `RoleMemberRemoved.as_wire()` with `RoleMembershipContextRecord { role: role_snapshot.clone(), member }`, messages `"Role member added"` / `"Role member removed"`, through `emit_operation(event_ctx.dispatcher(), ...)`.

- [ ] **Step 1: Write the failing tests** in `tests/audit_identity_snapshots.rs`:
```rust
#[lakekeeper_storage_postgres::db_test]
async fn add_role_members_emits_one_record_per_new_member_with_role_and_member(pool: PgPool) {
    // role "analyst"; add user u1 and role member r1 -> authorization identifies role snapshot; two role_member_added records;
    // context.role = {role, provider_id, source_id, display_name}, context.member user has user/provider_id/subject (no email/display_name in default config),
    // role member has role + display_name where the role lookup returns it.
}
#[lakekeeper_storage_postgres::db_test]
async fn readding_an_existing_member_emits_only_the_authorization_record(pool: PgPool) { /* second add: zero operation records */ }
#[lakekeeper_storage_postgres::db_test]
async fn remove_role_member_parses_before_authorizing_and_emits_removed(pool: PgPool) {
    // malformed member id -> 400 and no audit record (not even an authorization record);
    // valid removal -> authorization record has principals [member]; role_member_removed context.role + context.member.
}
#[lakekeeper_storage_postgres::db_test]
async fn role_membership_attempt_carries_principals_and_role_identity(pool: PgPool) {
    // authorization record action_name "manage_role_assignments"; action.context.principals lists the members;
    // identities[0] role snapshot has display_name; actor assumed_role display_name appears when the caller assumes a role.
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots role_member`
Expected: FAIL.

- [ ] **Step 3: Implement** as described in Interfaces, following the handler's existing authz-result single-`Result` structure (validate/parse before authorization; role load, guards and authorizer call stay inside the one `Result`). Add `#[audit(carries = "principals")]` on `CatalogRoleAction::ManageRoleAssignments` in `service/authz/mod.rs`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots role_member`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/api/management/v1/role_membership.rs crates/lakekeeper/src/service/authz/mod.rs crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs
git commit -m "feat(audit): role membership identity snapshots and operation records"
```

---

### Task 12: OpenFGA assignments API identity and operation records

**Files:**
- Create: `crates/authz-openfga/src/audit.rs`
- Modify: `crates/authz-openfga/src/lib.rs` (`mod audit;`, `use lakekeeper::audit_emitter;` as the macro requires)
- Modify: `crates/authz-openfga/src/api.rs` (nine `Update*AssignmentsRequest` impls, nine update handlers, `AssignmentAction` attributes)
- Create: `crates/lakekeeper-integration-tests/tests/integration/openfga_assignment_audit.rs`
- Modify: `crates/lakekeeper-integration-tests/tests/integration/main.rs` (`mod openfga_assignment_audit;`)
- Test: `crates/authz-openfga/src/api.rs` / `audit.rs` unit tests, the new integration module

**Interfaces:**
- Consumes: task 5 `AuditPart`/`OperationRecord`/`RecordOrigin`/`Wire`/`AuditOutcome`/`enabled`; task 2 `IdentitySnapshotRecord`, `ResourceSnapshotRecord::{new, server, with_*}`, `RoleSubjectRecord::{from_role, from_id}`, `SubjectRecord::from_user_or_role`; task 3 `AssignmentRelation`; task 5 `lakekeeper::audit::identity::{actor_origin, resolve_principals}`; `lakekeeper::service::events::CatalogStoreReader`.
- Produces (all `pub(crate)` in `crates/authz-openfga/src/audit.rs`):
  - `#[audit_part(field = "operation")] pub(crate) enum AssignmentOperation { AssignmentCreated, AssignmentDeleted }` (wire `assignment_created`/`assignment_deleted`, emitter Lakekeeper).
  - `#[audit_part(context)] pub(crate) struct AssignmentChangeContextRecord<'a> { pub(crate) resource: IdentitySnapshotRecord<'a>, pub(crate) principal: SubjectRecord<'a>, pub(crate) relation: Wire<AssignmentRelation> }`.
  - `pub(crate) fn assignment_relation(relation: &str) -> Wire<AssignmentRelation>` (`AssignmentRelation::from_str(relation).expect("an assignment relation is in AssignmentRelation").as_wire()`).
  - Target builders returning `IdentitySnapshotRecord<'static>`: `server_target()`, `project_target(ProjectId)`, `warehouse_target(WarehouseId)`, `namespace_target(NamespaceId)`, `tabular_target(ResourceType, id, WarehouseId)`, `tag_target(TagDefinitionId)`, `role_target(&Role)` / `role_id_target(RoleId)` per spec matrix partial columns.
  - `AssignmentAction` carries attributes: `#[audit(carries = "principals, relations, writes, deletes")]` on each of the nine update variants.
  - Nine `Update*AssignmentsRequest::event_actions()` build one descriptor whose contexts are `Principals` (deduped writes+deletes principals, sorted by key `user:<id>` / `role:<id>`), `Relations` (deduped sorted by wire text), `Writes(count i64)`, `Deletes(count i64)` (counts before dedup).
  - `#[cfg(any(test, feature = "test-utils"))] pub fn fixture_assignment_record(created: bool, resource: lakekeeper::audit::IdentitySnapshotRecord<'static>, principal: lakekeeper::audit::SubjectRecord<'static>, relation: lakekeeper::audit::AssignmentRelation) -> lakekeeper::audit::OperationRecord<lakekeeper::Lakekeeper>` — builds one assignment operation record (message `"Assignment created"` / `"Assignment deleted"`) for Lakekeeper's audit fixture tests (Task 22); the audit types stay crate-internal.
  - Nine handlers: build target identity from the ids the handler already holds (no target read; role handler uses the role its system-role guard already loaded, id-only snapshot when the row is missing); authz via `record_authorization_result_with_identity` returning the target identity; prepare an emission plan (each entry's `UserOrRole` principal, `Wire<AssignmentRelation>`, direction) before `apply_assignment_writes` consumes the entries; resolve principals with `resolve_principals(Some(&reader), request_metadata, &principal_ids)` and `origin = actor_origin(request_metadata, Some(&reader), true)` outside any transaction; after `apply_assignment_writes` succeeds, spawn one `OperationRecord::<lakekeeper::Lakekeeper>` per write/delete (`AssignmentCreated` / `AssignmentDeleted`, message `"Assignment created"` / `"Assignment deleted"`, context `AssignmentChangeContextRecord { resource, principal, relation }`). `set_*_managed_access` untouched.

- [ ] **Step 1: Write the failing tests**

In `crates/authz-openfga/src/api.rs` tests:
```rust
#[test] fn update_warehouse_assignments_event_actions_carry_principals_relations_writes_deletes() {
    let a = UserOrRole::User(UserId::new_unchecked("oidc", "a"));
    let b = UserOrRole::User(UserId::new_unchecked("oidc", "b"));
    let role_id = RoleId::new_random();
    let role = UserOrRole::Role(/* RoleAssignee for role_id, built as existing api.rs tests build a grantee */);
    let request = UpdateWarehouseAssignmentsRequest {
        writes: vec![
            WarehouseAssignment::Select(b.clone()),
            WarehouseAssignment::Modify(a.clone()),
            WarehouseAssignment::Select(role.clone()),
        ],
        deletes: vec![WarehouseAssignment::Select(role.clone())],
    };
    let actions = request.event_actions();
    let ctx = context_map(&actions[0]); // serialize actions[0].context by key
    assert_eq!(ctx["principals"], json!([{"user": "oidc~a"}, {"user": "oidc~b"}, {"role": role_id.to_string()}]));
    assert_eq!(ctx["relations"], json!(["modify", "select"])); // deduped, sorted by wire text
    assert_eq!(ctx["writes"], 3);
    assert_eq!(ctx["deletes"], 1);
}
#[tokio::test] async fn assignment_change_context_serializes_target_principal_and_relation() { /* partial warehouse target has type+ids only, no name/full_name/null */ }
```
In the new integration module (follow `openfga_grant_ops.rs` setup and `audit_corpus.rs` log capture):
```rust
#[cfg(feature = "openfga-integration-tests")]
#[lakekeeper_storage_postgres::db_test]
async fn assignment_records_carry_partial_target_principal_and_relation(pool: PgPool) {
    // update_warehouse_assignments_by_id write assignee for a user:
    // authorization identities[0] == {"resource_type":"warehouse","resource_id":wh,"warehouse_id":wh};
    // action.context has principals/relations/writes/deletes; one assignment_created with context.resource same partial,
    // context.principal.user "oidc~..." with provider_id/subject and no email/display_name, context.relation "assignee";
    // no warehouse_name/name/namespace/full_name anywhere on that snapshot (no target read).
}
#[lakekeeper_storage_postgres::db_test]
async fn role_assignments_record_the_guard_loaded_role_snapshot(pool: PgPool) { /* resource is IdentitySnapshotRecord::Role with role id, display_name, provider_id, source_id */ }
#[lakekeeper_storage_postgres::db_test]
async fn repeated_assignment_request_records_each_request(pool: PgPool) { /* second identical request emits assignment_created again (documented after-request semantics) */ }
#[lakekeeper_storage_postgres::db_test]
async fn assignment_attempt_matches_grants_api_principal_and_role_detail(pool: PgPool) { /* compare principal fields with a Grants API grant_created for the same user/role; Grants record has full target, assignment record partial */ }
#[lakekeeper_storage_postgres::db_test]
async fn managed_access_toggle_keeps_the_authorization_record_unchanged(pool: PgPool) {
    // set_warehouse_managed_access / set_namespace_managed_access: only an authorization record, no identities key, no assignment_* operation record.
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-authz-openfga update_warehouse_assignments_event_actions` and `cargo test -p lakekeeper-integration-tests --all-features --test integration openfga_assignment_audit::`
Expected: FAIL; the managed-access test passes already (it pins that you leave those handlers untouched).

- [ ] **Step 3: Implement** as described in Interfaces. In each handler, clone/borrow `request.writes`/`request.deletes` metadata before `apply_assignment_writes(authorizer, request.writes, request.deletes, &object)`. Fetch the event metadata (`event_ctx.request_metadata()`) and `api_context.v1_state.events.clone()` before consuming; build `CatalogStoreReader::<C>::new(api_context.v1_state.catalog.clone())` inside the read for principal/actor resolution only when `lakekeeper::audit::enabled()`. The role endpoint locates the guard's loaded `Role` (the system-role guard already reads the role) and passes `IdentitySnapshotRecord::Role(RoleSubjectRecord::from_role(&role))`, falling back to `role_id_target(role_id)` when absent.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-authz-openfga` and `cargo test -p lakekeeper-integration-tests --all-features --test integration openfga_assignment_audit::`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/authz-openfga/src/audit.rs crates/authz-openfga/src/lib.rs crates/authz-openfga/src/api.rs crates/lakekeeper-integration-tests/tests/integration/openfga_assignment_audit.rs crates/lakekeeper-integration-tests/tests/integration/main.rs
git commit -m "feat(audit): openfga assignment identity and operation records"
```

---

### Task 13: Project create, rename and delete records

**Files:**
- Modify: `crates/lakekeeper/src/api/management/v1/project.rs`
- Test: `tests/audit_identity_snapshots.rs`

**Interfaces:**
- Consumes: `CatalogStore::get_project(&ProjectId, transaction) -> Result<Option<GetProjectResponse>>`, `CatalogStore::rename_project`/`create_project`/`delete_project`, `ResourceSnapshotRecord::from_project`, `ResourceChangeContextRecord`, `emit_operation`, `actor_origin`, `AuditOperation::{ProjectCreated, ProjectRenamed, ProjectDeleted}` (Tasks 1, 5).
- Produces: handler records only; no new public items.

- [ ] **Step 1: Write the failing tests** in `tests/audit_identity_snapshots.rs`:
```rust
#[lakekeeper_storage_postgres::db_test]
async fn create_project_emits_project_created_with_snapshot(pool: PgPool) {
    // ApiServer::create_project(name "analytics") -> operation project_created, message "Project created",
    // context.resource == {resource_type:"project", resource_id: id, name:"analytics", full_name:"analytics"}; no previous/requested keys;
    // authorization record has no identities.
}
#[lakekeeper_storage_postgres::db_test]
async fn rename_project_records_previous_resource_and_requested(pool: PgPool) {
    // rename to "billing": authorization identities == [{"resource_type":"project","resource_id": id}] (partial);
    // project_renamed context.previous.name "analytics", context.resource.name "billing", context.requested == resource.
}
#[lakekeeper_storage_postgres::db_test]
async fn rename_project_to_the_same_name_emits_no_operation_record(pool: PgPool) {
    // one authorization record only (identities partial project), no operation record.
}
#[lakekeeper_storage_postgres::db_test]
async fn delete_project_emits_pre_delete_project_snapshot(pool: PgPool) {
    // project_deleted context.resource.name == stored name, resource_id == id; authorization identities partial project.
}
#[lakekeeper_storage_postgres::db_test]
async fn project_task_queue_config_update_emits_only_the_authorization_record(pool: PgPool) {
    // set_project_task_queue_config: one authorization record with no identities key and no operation record.
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots project_`
Expected: FAIL.

- [ ] **Step 3: Implement** in `project.rs`:
  - `create_project`: after commit, before consuming `event_ctx` in `emit_project_created`, capture dispatcher + request metadata + catalog state; after the existing `emit_project_created`/`emit_bootstrap_grants_async` calls, build origin with `actor_origin(&request_metadata, Some(&reader), false)` and emit `ProjectCreated` with `ResourceChangeContextRecord { resource: from_project(&project_id, Some(&project_name)), previous: None, requested: None }`, message `"Project created"`. Authorization stays `record_authorization_result` (no identities).
  - `rename_project`: authorization block returns `()`, recorded with `record_authorization_result_with_identity(authz_result, |_: &()| vec![IdentitySnapshotRecord::Resource(ResourceSnapshotRecord::from_project(&project_id, None))])`; after validation and inside the write transaction `let previous = C::get_project(&project_id, transaction.transaction()).await?;`. If `previous.as_ref().is_some_and(|p| p.project_name == request.new_name)`: commit and return `Ok(())` with no operation record. Else call `C::rename_project`, commit, and emit `ProjectRenamed` with `previous: previous.map(|p| from_project(&project_id, Some(&p.project_name)))`, `resource: from_project(&project_id, Some(&request.new_name))`, `requested: Some(from_project(&project_id, Some(&request.new_name)))`, message `"Project renamed"`.
  - `delete_project`: authorization recorded with `_with_identity` returning the partial project snapshot as above; in the write transaction read `let project = C::get_project(&project_id, t.transaction()).await?;` before `C::delete_project`; after commit and the best-effort authorizer cleanup emit `ProjectDeleted` with `resource: from_project(&project_id, project.as_ref().map(|p| p.project_name.as_str()))`, message `"Project deleted"`.
  - Bootstrap `create_default_project` in `server.rs` emits no `project_created` (it does not call this handler; verify no record is added there).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots project_`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/api/management/v1/project.rs crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs
git commit -m "feat(audit): project lifecycle identity records"
```

---

### Task 14: Warehouse handlers — lifecycle, rename, modifiers

**Files:**
- Modify: `crates/lakekeeper/src/api/management/v1/warehouse/mod.rs`
- Test: `tests/audit_identity_snapshots.rs`

**Interfaces:**
- Consumes: resolved `ArcResolvedWarehouse` from each handler's authorization result (`resolve_warehouse_by_id` + `require_warehouse_action`), `ResolvedWarehouse` (`name`, `status`, `protected`, `tabular_delete_profile`, `managed_by`, `allowed_format_versions`, `default_format_version`, `storage_profile`), store return values (`C::rename_warehouse`, `C::set_warehouse_protected`, `C::set_warehouse_status`, `C::set_warehouse_managed_by`, delete-profile/format-policy/storage/credential/task-queue updates), `ResourceSnapshotRecord::from_warehouse`, `ResourceChangeContextRecord`, `AuditOperation::{WarehouseCreated, WarehouseDeleted, WarehouseRenamed, WarehouseActivated, WarehouseDeactivated, WarehouseUpdated}`, `IdentitySnapshotRecord::Resource` (Tasks 1, 4, 5).
- Produces: handler records; messages `"Warehouse created"`, `"Warehouse deleted"`, `"Warehouse renamed"`, `"Warehouse activated"`, `"Warehouse deactivated"`, `"Warehouse updated"`.

- [ ] **Step 1: Write the failing tests** in `tests/audit_identity_snapshots.rs`:
```rust
#[lakekeeper_storage_postgres::db_test] async fn create_warehouse_emits_warehouse_created(pool: PgPool) {
    // post-state snapshot: resource_type warehouse, resource_id + warehouse_id + warehouse_name + name + full_name all the warehouse name; attempt no identities.
}
#[lakekeeper_storage_postgres::db_test] async fn rename_warehouse_records_previous_resource_and_requested(pool: PgPool) {
    // authorization identities[0] is the pre-change warehouse snapshot; warehouse_renamed previous.name old,
    // resource.name/full_name new, requested.name new with same ids.
}
#[lakekeeper_storage_postgres::db_test] async fn rename_warehouse_to_the_same_name_is_a_noop(pool: PgPool) {
    // only the authorization record (with pre-change warehouse identity); no warehouse_renamed.
}
#[lakekeeper_storage_postgres::db_test] async fn activate_already_active_and_deactivate_inactive_warehouses_emit_no_operation(pool: PgPool) {
    // activate active -> only authorization; deactivate inactive -> only authorization; opposite transitions -> warehouse_activated/warehouse_deactivated.
}
#[lakekeeper_storage_postgres::db_test] async fn delete_warehouse_snapshots_pre_delete_identity(pool: PgPool) {
    // warehouse_deleted context.resource has warehouse_name "wh" and full_name "wh"; authorization identities[0] warehouse snapshot.
}
#[lakekeeper_storage_postgres::db_test] async fn warehouse_modifiers_emit_warehouse_updated_only_on_change(pool: PgPool) {
    // set_warehouse_protection and update_warehouse_delete_profile: changed -> warehouse_updated with post-state snapshot; repeating same value -> no operation record.
}
#[lakekeeper_storage_postgres::db_test] async fn set_warehouse_managed_by_has_no_attempt_identities_and_records_post_state(pool: PgPool) {
    // instance-admin decision -> authorization record has no identities; warehouse_updated context.resource matches the post-write warehouse.
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots warehouse`
Expected: FAIL.

- [ ] **Step 3: Implement** per handler in `warehouse/mod.rs`:
  - Pattern: keep the resolved `warehouse` from `record_authorization_result_with_identity` (extractor returns `vec![IdentitySnapshotRecord::Resource(ResourceSnapshotRecord::from_warehouse(&warehouse))]` from `T = ArcResolvedWarehouse` or the `warehouse` returned by the authz block) for delete, rename, activate/deactivate, every modifier; `create_warehouse` stays `record_authorization_result` with no identities.
  - After the commit and before consuming `event_ctx` in its `emit_*` method, clone `event_ctx.dispatcher()`, `event_ctx.request_metadata_arc()`, build the origin via `audit::identity::actor_origin(request, Some(&CatalogStoreReader::<C>::new(catalog_state.clone())), false)` and emit with `audit::identity::emit_operation`.
  - `create_warehouse`: `WarehouseCreated`, context `resource = from_warehouse(&resolved_warehouse)`.
  - `delete_warehouse`: `WarehouseDeleted`, context `resource = from_warehouse(&pre_delete_warehouse)` (the authorization-resolved warehouse).
  - `rename_warehouse`: read pre-change `warehouse` from the authz result; `updated_warehouse` from `C::rename_warehouse`; if `warehouse.name == request.new_name` skip the operation record (the store call/commit stays as today); else `WarehouseRenamed` with `previous = Some(from_warehouse(&warehouse))`, `resource = from_warehouse(&updated_warehouse)`, `requested = Some(from_warehouse(&updated_warehouse))` (same ids, new name).
  - `activate_warehouse`/`deactivate_warehouse`: keep the `warehouse` from the authz result (`T` no longer discarded); target `WarehouseStatus::Active` / `Inactive`; when `warehouse.status == target` skip the operation record; else emit `WarehouseActivated` / `WarehouseDeactivated` with `resource = ResourceSnapshotRecord::new(ResourceType::Warehouse)...` built from the pre-change warehouse (`from_warehouse(&warehouse)` — status is not a snapshot field) after commit.
  - Modifiers (`set_warehouse_protection`, `update_warehouse_delete_profile`, `update_warehouse_format_version_policy`, `update_storage`, `update_warehouse_credential`, `set_task_queue_config`): compare the pre-change `warehouse` fields the endpoint controls with the request's effective values (protected bool; delete profile; allowed/default format versions; storage profile fields checked by the handler's already-computed values; credential id/type change; task queue config values); equal → skip the record; changed → `WarehouseUpdated` with `resource = from_warehouse(&post_state_warehouse)`.
  - `set_warehouse_managed_by`: authorization stays `record_authorization_result` (no identities); after commit emit `WarehouseUpdated` with `resource = from_warehouse(&updated_warehouse)` (compare `managed_by` with the old value if known from the store result; the endpoint always sets a value and changes are reported by `updated_warehouse`).
  - No new reads beyond existing store returns.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots warehouse`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/api/management/v1/warehouse/mod.rs crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs
git commit -m "feat(audit): warehouse identity snapshots and lifecycle records"
```

---

### Task 15: Namespace create, drop, move and update records

**Files:**
- Modify: `crates/lakekeeper/src/server/namespace.rs` (`create_namespace`, `drop_namespace`, `update_namespace_properties`)
- Modify: `crates/lakekeeper/src/server/namespace/create.rs` (`authorize_namespace_create` unchanged; used for identities)
- Modify: `crates/lakekeeper/src/api/management/v1/namespace.rs` (`move_namespace`, `set_namespace_protection`)
- Test: `tests/audit_identity_snapshots.rs`

**Interfaces:**
- Consumes: `authorize_namespace_create` returns `(ArcResolvedWarehouse, Option<NamespaceHierarchy>)`; `require_namespace_by_name` returns `(ArcResolvedWarehouse, NamespaceHierarchy)`; `MovedNamespace { namespace: NamespaceWithParent, previous_ident, previous_parent, is_noop(), changed_parent() }`; `C::update_namespace_properties(...).namespace` and its `previous_properties`/updated/removed outcome (`UpdateNamespacePropertiesResponse`); `C::set_namespace_protected` returns the namespace; `ResourceSnapshotRecord::{from_warehouse, from_namespace_hierarchy, from_namespace_hierarchy_arc, new}`; `ResourceChangeContextRecord`; `AuditOperation::{NamespaceCreated, NamespaceDeleted, NamespaceMoved, NamespaceUpdated}`; `IdentitySnapshotRecord::Resource`; `emit_operation`, `actor_origin` (Tasks 1, 4, 5).
- Produces: handler records; messages `"Namespace created"`, `"Namespace deleted"`, `"Namespace moved"`, `"Namespace updated"`.

- [ ] **Step 1: Write the failing tests** in `tests/audit_identity_snapshots.rs`:
```rust
#[lakekeeper_storage_postgres::db_test] async fn create_namespace_emits_namespace_created_with_components(pool: PgPool) {
    // create root "sales": authorization identities[0] = warehouse snapshot (the decision target);
    // namespace_created context.resource == {resource_type:"namespace", resource_id: ns_id, warehouse_id, warehouse_name,
    // namespace:["sales"], namespace_id, full_name:"<wh>.sales"} and no "name".
    // create child "sales.2026": authorization identities[0] = parent namespace snapshot; context.resource.namespace == ["sales","2026"].
}
#[lakekeeper_storage_postgres::db_test] async fn move_namespace_records_previous_resource_and_requested(pool: PgPool) {
    // move ["sales"] to ["archive","sales"]: authorization identities has 2 entries (source namespace snapshot, destination namespace snapshot);
    // namespace_moved previous.namespace ["sales"], resource.namespace ["archive","sales"], requested.namespace ["archive","sales"],
    // requested.resource_id == namespace id, resource.full_name uses new path.
}
#[lakekeeper_storage_postgres::db_test] async fn move_namespace_to_the_same_path_is_a_noop(pool: PgPool) {
    // MovedNamespace::is_noop(): only authorization record, no namespace_moved.
}
#[lakekeeper_storage_postgres::db_test] async fn drop_namespace_records_the_pre_delete_snapshot(pool: PgPool) {
    // namespace_deleted context.resource has the pre-delete path/ids; authorization identities[0] snapshot of the dropped namespace.
}
#[lakekeeper_storage_postgres::db_test] async fn namespace_updates_emit_only_on_change(pool: PgPool) {
    // update_namespace_properties adding a key -> namespace_updated resource snapshot post-state; repeating same update -> no operation record.
    // set_namespace_protection same value -> no namespace_updated; flipping -> namespace_updated with post-state snapshot.
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots namespace`
Expected: FAIL.

- [ ] **Step 3: Implement**
  - `create_namespace` (`server/namespace.rs`): authz result `(warehouse, parent_namespace: Option<NamespaceHierarchy>)` recorded with `_with_identity`: extractor returns `[parent.is_some() ? from_namespace_hierarchy(&warehouse, parent) : from_warehouse(&warehouse)]`. After commit and before `event_ctx.emit_namespace_created_async(...)` consumes it, emit `NamespaceCreated` with `resource = from_namespace(&warehouse, &created.namespace)` (the `r` returned by `C::create_namespace` is `NamespaceWithParent` or the hierarchy the handler already holds; use the fields it has: id, warehouse id, canonical ident levels, warehouse name). Keep `emit_bootstrap_grants_async` call with `from_namespace` snapshot (Task 9).
  - `drop_namespace`: authz result `NamespaceHierarchy` (with `warehouse` from `namespace.into_parts()`), recorded with `_with_identity` returning the namespace snapshot (`from_namespace_hierarchy_arc(&warehouse, &hierarchy)`). After the drop, before the existing `emit_namespace_dropped_async`, emit `NamespaceDeleted` with `resource = <that snapshot>`, message `"Namespace deleted"`.
  - `move_namespace` (`api/management/v1/namespace.rs`): `record_decided_authorization_with_identity(decided, |(warehouse, source, _dest): &(_, NamespaceHierarchy, _)| vec![IdentitySnapshotRecord::Resource(ResourceSnapshotRecord::from_namespace_hierarchy_arc(warehouse, source)), IdentitySnapshotRecord::Resource(destination_snapshot(...))])` where `destination_snapshot` is a private helper building `ResourceSnapshotRecord::new(ResourceType::Namespace).with_resource_id(*namespace_id).with_warehouse(warehouse_id).with_warehouse_name(warehouse.name.clone()).with_namespace(destination.as_ref().to_vec()).with_namespace_id(namespace_id)`. After `C::move_namespace` (and the existing post-commit authorizer work/commit), when `!moved.is_noop()` emit `NamespaceMoved` with `previous = Some(from_namespace_hierarchy(&warehouse, &source))`, `resource = from_namespace(&warehouse, &moved.namespace.namespace)`, `requested = Some(destination_snapshot)`, message `"Namespace moved"`. The decided action remains the existing `DecidedAuthorization`; do not change it.
  - `update_namespace_properties` (`server/namespace.rs`): authz result `(warehouse, namespace)` recorded with `_with_identity` returning the namespace snapshot. After commit, emit `NamespaceUpdated` with `resource = from_namespace(&warehouse, &outcome.namespace)` only when `r.updated.is_empty() && r.removed.is_empty()` is false.
  - `set_namespace_protection` (`api/management/v1/namespace.rs`): authz result `(warehouse, namespace)` recorded with `_with_identity` returning the namespace snapshot of the pre-state. After commit, if `namespace.namespace.protected == protected_request` skip; else emit `NamespaceUpdated` with `resource = from_namespace(&warehouse, &status.namespace)` (the store's returned post-state).
  - All origins use `actor_origin(request, Some(&CatalogStoreReader::<C>::new(catalog_state.clone())), false)`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots namespace`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/server/namespace.rs crates/lakekeeper/src/api/management/v1/namespace.rs crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs
git commit -m "feat(audit): namespace identity snapshots and lifecycle records"
```

---

### Task 16: Table handlers — create, register, drop, rename/move, undrop

**Files:**
- Modify: `crates/lakekeeper/src/server/tables.rs` (`create_table` delegate, `register_table`, `drop_table`, `rename_table` handler, `commit_table` untouched, `undrop_tabulars` in `api/management/mod.rs`/`api/management/v1/warehouse/mod.rs`)
- Modify: `crates/lakekeeper/src/server/tables/create_table.rs`
- Modify: `crates/lakekeeper/src/server/tables/rename_table.rs`
- Test: `tests/audit_identity_snapshots.rs`

**Interfaces:**
- Consumes: resolved namespace/table scope from each authz block (`NamespaceHierarchy`/`ArcResolvedWarehouse`, `TableInfo`/`TableCreationInfo` in create, resolved table from `require_table_action`/`require_tabular_action` = `TableInfo`), `CatalogStore::get_table_info`, `ResourceSnapshotRecord::{from_namespace_hierarchy_arc, from_table}`, `ResourceChangeContextRecord`, `AuditOperation::{TableCreated, TableRegistered, TableDeleted, TableRenamed, TableMoved, TableRestored}`, `record_decided_authorization_with_identity` for the renamed/moved decision, `audit::identity::{actor_origin, emit_operation}`.
- Produces: handler records; messages `"Table created"`, `"Table registered"`, `"Table deleted"`, `"Table renamed"`, `"Table moved"`, `"Table restored"`.

- [ ] **Step 1: Write the failing tests** in `tests/audit_identity_snapshots.rs`:
```rust
#[lakekeeper_storage_postgres::db_test] async fn create_and_register_table_emit_snapshots(pool: PgPool) {
    // create table sales.orders: authorization identities[0] is the namespace snapshot (full_name "<wh>.sales");
    // table_created resource == full snapshot (resource_id table id, namespace ["sales"], name "orders", full_name "<wh>.sales.orders", namespace_id).
    // register table likewise with table_registered.
}
#[lakekeeper_storage_postgres::db_test] async fn rename_table_records_previous_resource_and_requested(pool: PgPool) {
    // rename orders -> invoices in same namespace: attempt identities [source table snapshot, destination namespace snapshot];
    // table_renamed previous.name "orders", resource.name "invoices", requested.name "invoices" and requested.namespace ["sales"].
}
#[lakekeeper_storage_postgres::db_test] async fn rename_table_case_only_is_a_change(pool: PgPool) {
    // rename "orders" -> "Orders": a table_renamed record is written with previous.name "orders", resource.name "Orders".
}
#[lakekeeper_storage_postgres::db_test] async fn move_table_into_another_namespace_emits_table_moved(pool: PgPool) {
    // move sales.orders -> archive.orders (same leaf name): decided action is move -> table_moved, not table_renamed; previous/resource/requested as above.
}
#[lakekeeper_storage_postgres::db_test] async fn move_table_to_the_same_identity_emits_no_operation_record(pool: PgPool) {
    // move to the identical namespace/name -> only the authorization record.
}
#[lakekeeper_storage_postgres::db_test] async fn drop_table_records_the_pre_delete_snapshot(pool: PgPool) {
    // table_deleted resource == the pre-delete full table snapshot; authorization identities[0] table snapshot.
}
#[lakekeeper_storage_postgres::db_test] async fn commit_table_keeps_request_entities_and_writes_no_operation(pool: PgPool) {
    // commit_table on an existing table: the authorization record keeps its request-provided entities, has no identities key,
    // and no operation record is written.
}
#[lakekeeper_storage_postgres::db_test] async fn batch_undrop_emits_one_record_per_tabular_in_request_order(pool: PgPool) {
    // soft-delete two tables a, b; undrop_tabulars([b_id, a_id]) -> authorization identities are the resolved tabular snapshots the decision opened;
    // exactly two table_restored records, in request order (b then a), each context.resource naming its table with the restored full_name.
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots table`
Expected: FAIL.

- [ ] **Step 3: Implement**
  - `create_table` (`create_table.rs`): authz result `(warehouse, ns_hierarchy)` recorded with `_with_identity` returning `[from_namespace_hierarchy_arc(&warehouse, &ns_hierarchy)]`; the handler already holds `table_info` at the emit point; after commit emit `TableCreated` with `resource = from_table(&warehouse, &table_info)` (message `"Table created"`). `register_table` (`server/tables.rs`): its authz block returns `(warehouse, ns_hierarchy)` as today; switch its existing `record_decided_authorization` call to `record_decided_authorization_with_identity` with the namespace-snapshot extractor; after commit emit `TableRegistered` with the registered `TableInfo` snapshot (covers register and overwrite paths), message `"Table registered"`.
  - `drop_table` (`server/tables.rs`): authz result `table_scope` (holds the resolved `TableInfo` and warehouse/namespace); record with `_with_identity` returning `[from_table(warehouse, table)]`; after commit, before `emit_table_dropped_async`, emit `TableDeleted` with `resource = from_table(...)`, message `"Table deleted"`.
  - `rename_table` (`rename_table.rs`): the `DecidedAuthorization` carries the decided action (`rename` vs `move`) and `(warehouse, source_table, destination_namespace)`; record with `record_decided_authorization_with_identity` producing `[from_table(&warehouse, &source_table), from_namespace_hierarchy_arc(&warehouse, &destination_namespace)]`. After the store rename commits, build `resource = ResourceSnapshotRecord::from_table(&warehouse, &renamed_table)` from the store's returned ident/`TableInfo`; `requested = ResourceSnapshotRecord::from_table(&warehouse, &renamed_table)` with `name` set to the request's destination leaf spelling and `namespace` to the destination namespace levels (canonical destination path with requested leaf); compare canonical pre/post identity (`source.canonical_ident` vs `renamed.canonical_ident`, case-sensitive): equal → skip; else operation = `TableMoved` if the decided action is the move variant else `TableRenamed`; context `previous = Some(from_table(&warehouse, &source_table))`, `resource`, `requested = Some(requested)`. Messages `"Table renamed"` / `"Table moved"`.
  - `undrop_tabulars` (`api/management/mod.rs` function used by `warehouse/mod.rs` handler): authorization identities = snapshots of the resolved tabulars the decision opened (map each `ViewOrTableInfo::Table(t)` to `from_table`, `View` to `from_view`, `GenericTable` to `from_generic_table`); after commit, iterate restored tables in the request's tabular order and emit one `TableRestored` / `ViewRestored` / `GenericTableRestored` per restored tabular with `resource = from_table(...)` of the restored info, message `"Table restored"` etc. Restoring an already-active tabular is refused by the API as today (no record).
  - `commit_table`/`commit_tables` stay unchanged (excluded; no identities).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots table`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/server/tables.rs crates/lakekeeper/src/server/tables/create_table.rs crates/lakekeeper/src/server/tables/rename_table.rs crates/lakekeeper/src/api/management/mod.rs crates/lakekeeper/src/api/management/v1/warehouse/mod.rs crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs
git commit -m "feat(audit): table identity snapshots and lifecycle records"
```

---

### Task 17: View handlers

**Files:**
- Modify: `crates/lakekeeper/src/server/views.rs` (`create_view`, `register_view`, `drop_view`, `rename_view` handlers; `commit_view` untouched)
- Modify: `crates/lakekeeper/src/server/views/{create,register,drop,rename}.rs`
- Test: `tests/audit_identity_snapshots.rs`

**Interfaces:**
- Consumes: `ResourceSnapshotRecord::{from_namespace_hierarchy_arc, from_view}`, `ViewInfo`/view id from the metadata UUID, `AuditOperation::{ViewCreated, ViewRegistered, ViewDeleted, ViewRenamed, ViewMoved, ViewRestored}`, same authz record helpers as Task 16.
- Produces: handler records; messages `"View created"`, `"View registered"`, `"View deleted"`, `"View renamed"`, `"View moved"`, `"View restored"`.

- [ ] **Step 1: Write the failing tests** in `tests/audit_identity_snapshots.rs`:
```rust
#[lakekeeper_storage_postgres::db_test] async fn create_register_drop_and_rename_view_emit_view_snapshots(pool: PgPool) {
    // create -> view_created full snapshot (resource_type "view", name, namespace, full_name "<wh>.sales.v");
    // register -> view_registered; drop -> view_deleted pre-delete snapshot; rename -> view_renamed with previous/resource/requested;
    // move to another namespace -> view_moved; undrop -> view_restored (via Task 16's undrop path).
}
```
(Add a test per behavior, named `create_view_emits_snapshot`, `register_view_emits_snapshot`, `drop_view_records_pre_delete_snapshot`, `rename_view_records_previous_and_requested`, `move_view_into_another_namespace_emits_view_moved`, `undrop_view_emits_view_restored`, mirroring Task 16's assertions with `"view"` / `"<wh>.sales.v"`.)

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots view`
Expected: FAIL.

- [ ] **Step 3: Implement** — same pattern as Task 16: `register_view`/`create_view` authz identities = the namespace snapshot the decision opened; operation record from the created/resolved `ViewInfo`; `drop_view` pre-delete `ViewInfo` snapshot; `rename_view` decided action classification (`rename` → `ViewRenamed`, `move` → `ViewMoved`) with `previous`/`resource`/`requested`, case-sensitive canonical compare for no-op; view info for create comes from the metadata UUID + resolved namespace/warehouse (the handler already holds it for the created view event); `ViewOrTableInfo::View` handled in Task 16's undrop path.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots view`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/server/views.rs crates/lakekeeper/src/server/views/create.rs crates/lakekeeper/src/server/views/register.rs crates/lakekeeper/src/server/views/drop.rs crates/lakekeeper/src/server/views/rename.rs crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs
git commit -m "feat(audit): view identity snapshots and lifecycle records"
```

---

### Task 18: Generic table handlers

**Files:**
- Modify: `crates/lakekeeper/src/server/generic_tables.rs` (`create_generic_table`, `drop_generic_table`, `rename_generic_table` handlers)
- Modify: `crates/lakekeeper/src/server/generic_tables/{create,drop,rename}.rs`
- Test: `tests/audit_identity_snapshots.rs`

**Interfaces:**
- Consumes: `GenericTableInfo` (create/load/drop/rename results; `canonical_ident`, `namespace_id`, `generic_table_id`), `ResourceSnapshotRecord::{from_namespace_hierarchy_arc, from_generic_table}`, `AuditOperation::{GenericTableCreated, GenericTableDeleted, GenericTableRenamed, GenericTableMoved, GenericTableRestored}` (no `generic_table_registered`).
- Produces: handler records; messages `"Generic table created"`, `"Generic table deleted"`, `"Generic table renamed"`, `"Generic table moved"`, `"Generic table restored"`.

- [ ] **Step 1: Write the failing tests** in `tests/audit_identity_snapshots.rs`:
```rust
#[lakekeeper_storage_postgres::db_test] async fn create_generic_table_emits_full_generic_table_snapshot(pool: PgPool) {
    // resource_type "generic-table", resource_id, warehouse_id, warehouse_name, namespace array, namespace_id, name, full_name "<wh>.sales.gt".
}
#[lakekeeper_storage_postgres::db_test] async fn generic_table_rename_move_drop_and_restore_emit_records(pool: PgPool) {
    // rename -> generic_table_renamed (previous/resource/requested); move across namespaces -> generic_table_moved;
    // drop -> generic_table_deleted with pre-delete snapshot; undrop -> generic_table_restored.
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots generic_table`
Expected: FAIL.

- [ ] **Step 3: Implement** — same pattern as Tasks 16–17 using `GenericTableInfo` and the generic-table snapshots; attempt identities as the matrix (create: namespace snapshot; drop/rename/move: resolved generic-table snapshot + destination namespace snapshot; undrop handled in Task 16).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots generic_table`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/server/generic_tables.rs crates/lakekeeper/src/server/generic_tables/create.rs crates/lakekeeper/src/server/generic_tables/drop.rs crates/lakekeeper/src/server/generic_tables/rename.rs crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs
git commit -m "feat(audit): generic table identity snapshots and lifecycle records"
```

---

### Task 19: Tag definition handlers

**Files:**
- Modify: `crates/lakekeeper/src/api/management/v1/tag.rs` (`create_tag_definition`, `update_tag_definition`, `delete_tag_definition`; all `set_*_tag`/`delete_*_tag` attach/detach handlers stay unchanged)
- Test: `tests/audit_identity_snapshots.rs`

**Interfaces:**
- Consumes: `TagDefinition` (`tag_definition_id`, `name`, `description`, `scope`, `value_kind`), `check_tag_definition_mutable` returns the resolved `current: TagDefinition`, `CatalogTagOps` create/update/delete results, `ResourceSnapshotRecord::from_tag_definition`, `AuditOperation::{TagDefinitionCreated, TagDefinitionUpdated, TagDefinitionDeleted}`, `record_authorization_result_with_identity`.
- Produces: handler records; messages `"Tag definition created"`, `"Tag definition updated"`, `"Tag definition deleted"`.

- [ ] **Step 1: Write the failing tests** in `tests/audit_identity_snapshots.rs`:
```rust
#[lakekeeper_storage_postgres::db_test] async fn create_tag_definition_emits_created_snapshot(pool: PgPool) {
    // authorization record has no identities (project decision); tag_definition_created context.resource ==
    // {resource_type:"tag-definition", resource_id, name, full_name == name}; no warehouse/namespace keys.
}
#[lakekeeper_storage_postgres::db_test] async fn update_tag_definition_records_previous_and_skips_unchanged(pool: PgPool) {
    // authorization identities[0] is the pre-change tag snapshot; changing description/name -> tag_definition_updated with previous + resource;
    // repeating the same values -> only the authorization record.
}
#[lakekeeper_storage_postgres::db_test] async fn delete_tag_definition_records_pre_delete_snapshot(pool: PgPool) {
    // tag_definition_deleted context.resource == resolved current snapshot; authorization identities[0] same snapshot.
}
#[lakekeeper_storage_postgres::db_test] async fn tag_attach_and_detach_keep_current_authorization_records(pool: PgPool) {
    // set_table_tag/delete_table_tag: authorization record has no identities key and no operation record is written.
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots tag_`
Expected: FAIL.

- [ ] **Step 3: Implement**
  - `create_tag_definition`: authz stays `record_authorization_result` (no identities); after commit emit `TagDefinitionCreated` with `resource = from_tag_definition(&created)`.
  - `update_tag_definition`/`delete_tag_definition`: authz returns `current: TagDefinition` recorded with `_with_identity` returning `[IdentitySnapshotRecord::Resource(from_tag_definition(&current))]`. Update: after commit compare request's effective `name`/`description`/scope fields and whether new allowed values were added with `current`; equal → no operation record; else `TagDefinitionUpdated` with `previous = Some(from_tag_definition(&current))`, `resource = from_tag_definition(&updated)`. Delete: after commit `TagDefinitionDeleted` with `resource = from_tag_definition(&current)`.
  - Origin via `actor_origin(request, Some(&CatalogStoreReader::<C>::new(catalog_state.clone())), false)`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots tag_`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/api/management/v1/tag.rs crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs
git commit -m "feat(audit): tag definition identity snapshots and lifecycle records"
```

---

### Task 20: Role handlers

**Files:**
- Modify: `crates/lakekeeper/src/api/management/v1/role.rs` (`create_role`, `update_role`, `update_role_source_system`, `delete_role`)
- Test: `tests/audit_identity_snapshots.rs`

**Interfaces:**
- Consumes: `apply_create_role` returns `ArcRole`; `check_role_action`/`authorize_role_action`/`check_rebind_role` return the pre-change `ArcRole`; `apply_update_role`/`apply_update_role_source_system` return the post-change `ArcRole`; `RoleChangeContextRecord { role: RoleSubjectRecord, previous: Option<RoleSubjectRecord> }`; `RoleSubjectRecord::from_role`; `AuditOperation::{RoleCreated, RoleUpdated, RoleDeleted}`; `record_authorization_result_with_identity`.
- Produces: handler records; messages `"Role created"`, `"Role updated"`, `"Role deleted"`; `update_role_source_system` emits `role_updated` (no separate operation).

- [ ] **Step 1: Write the failing tests** in `tests/audit_identity_snapshots.rs`:
```rust
#[lakekeeper_storage_postgres::db_test] async fn create_role_emits_role_created(pool: PgPool) {
    // authorization record has no identities (project decision); role_created context.role == {role, provider_id, source_id, display_name};
    // no "previous" key.
}
#[lakekeeper_storage_postgres::db_test] async fn update_role_records_previous_and_role_and_skips_unchanged(pool: PgPool) {
    // authorization identities[0] is the pre-change role snapshot; renaming -> role_updated with previous.display_name old and role.display_name new;
    // repeating the same name/description -> only the authorization record.
}
#[lakekeeper_storage_postgres::db_test] async fn update_role_source_system_emits_role_updated_with_previous(pool: PgPool) {
    // rebinding provider/source -> role_updated context.previous.provider_id old, context.role.provider_id new, source_id present (default config on).
}
#[lakekeeper_storage_postgres::db_test] async fn delete_role_records_the_loaded_pre_delete_role(pool: PgPool) {
    // authorization identities[0] role snapshot; role_deleted context.role == loaded role snapshot with display_name/provider/source.
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots role_`
Expected: FAIL.

- [ ] **Step 3: Implement**
  - `create_role`: authz unchanged (no identities); after commit emit `RoleCreated` with `role = RoleSubjectRecord::from_role(&created)`, `previous: None`.
  - `update_role`/`update_role_source_system`: authz result `role: ArcRole` recorded with `_with_identity` returning `[IdentitySnapshotRecord::Role(RoleSubjectRecord::from_role(&role))]`; keep the pre-change `role` (do not overwrite before building `previous`); after commit, for `update_role` compare requested effective `name`/`description` with the pre-change role: equal → no record; for `update_role_source_system` the provider/source change is always an update when it differs (if identical, skip as no-op using the same comparison); emit `RoleUpdated` with `previous = Some(RoleSubjectRecord::from_role(&pre_change))`, `role = RoleSubjectRecord::from_role(&updated)`.
  - `delete_role`: authz result `role: ArcRole` recorded with `_with_identity` returning the role snapshot; after commit emit `RoleDeleted` with `role = RoleSubjectRecord::from_role(&role)`, `previous: None` (use `RoleChangeContextRecord`; deletion uses the loaded pre-delete role).
  - Do not change the event context's action by hand; `update_role_source_system` keeps its `CatalogRoleAction::UpdateSourceSystem` action.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots role_`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/api/management/v1/role.rs crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs
git commit -m "feat(audit): role identity snapshots and lifecycle records"
```

---

### Task 21: User handlers and user-deletion grant override

**Files:**
- Modify: `crates/lakekeeper/src/api/management/v1/user.rs` (`create_user`, `update_user`, `delete_user`)
- Modify: `crates/lakekeeper/src/service/catalog_store/user.rs` (only if `UserSubjectRecord::from_identity` lives in parts; keep helper there)
- Test: `tests/audit_identity_snapshots.rs`

**Interfaces:**
- Consumes: `UserIdentity`, `CreateOrUpdateUserResponse::{write, Created, Updated, Unchanged}`, `UserWrite`, `DeletedUser { user, identity, affected_roles }`, `UserSubjectRecord::from_identity(&UserIdentity)`, `UserChangeContextRecord { user, previous }`, `AuditOperation::{UserCreated, UserUpdated, UserDeleted}`, `record_authorization_result_with_identity` (partial user identity extractor), `GrantsChangeIdentities { resources: Vec::new(), principals: vec![IdentitySnapshotRecord::User(UserSubjectRecord::from_identity(&deleted.identity))] }`, `GrantsChangedEvent::with_identities` (Tasks 4–9).
- Produces: handler records; messages `"User created"`, `"User updated"`, `"User deleted"`.

- [ ] **Step 1: Write the failing tests** in `tests/audit_identity_snapshots.rs`:
```rust
#[lakekeeper_storage_postgres::db_test] async fn create_user_emits_user_created_with_raw_identity(pool: PgPool) {
    // create "Alice", email "a@example.com": authorization no identities; user_created context.user ==
    // {user, provider_id, subject} in default config (no email/display_name keys, no placeholder, no null);
    // no previous key.
}
#[lakekeeper_storage_postgres::db_test] async fn update_user_records_previous_and_user_and_skips_unchanged(pool: PgPool) {
    // update name "Alicia": authorization identities[0] == {"user": id, "provider_id","subject"} only;
    // user_updated context.previous.user == new user with same id, both raw; repeating identical update -> only authorization record.
}
#[lakekeeper_storage_postgres::db_test] async fn delete_user_emits_pre_delete_identity_and_readable_grant(pool: PgPool) {
    // give the user a grant; delete the user: authorization identities partial user; user_deleted context.user id/provider/subject;
    // the cascade grant_revoked context.principal carries the same pre-delete identity (not a nameless id); no context.resource for the cascade;
    // default config has no email/display_name and no "Nameless User with id" anywhere.
}
#[lakekeeper_storage_postgres::db_test] async fn unprovisioned_user_update_attempt_is_partial_and_no_operation(pool: PgPool) {
    // update of a missing user -> 404; authorization identities is the partial user snapshot; no user_updated.
}
#[lakekeeper_storage_postgres::db_test] async fn bootstrap_writes_emit_no_creation_operation_records(pool: PgPool) {
    // server bootstrap (see tests/integration/server_bootstrap.rs setup): only the bootstrap grant_created records
    // (server snapshot context.resource {resource_type:"server"}; default project grant_created with partial project snapshot
    // {resource_type:"project", resource_id}); zero project_created / user_created records.
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots user`
Expected: FAIL.

- [ ] **Step 3: Implement**
  - `create_user`: authorization stays `record_authorization_result` (server decision, no identities); after commit, inspect the `CreateOrUpdateUserResponse` returned by `C::create_or_update_user`: on `Created { identity, .. }` emit `UserCreated` with `user = UserSubjectRecord::from_identity(&identity)`, `previous: None`. (Keep the existing `users_written_async` dispatch; the user-cache event listener keeps using events.) When `update_if_exists` yields `Updated`, emit `UserUpdated` with `previous = previous_identity.as_ref().map(UserSubjectRecord::from_identity)` and `user = from_identity(&identity)`; `Unchanged` emits nothing. Failed-not-found returns before any record.
  - `update_user`: authz recorded with `record_authorization_result_with_identity(authz_result, |_: &()| vec![IdentitySnapshotRecord::User(UserSubjectRecord::from_user_id(&user_id))])`; after commit, map `user.write()`: `None` (`Unchanged`) → no record; `Some(UserWrite::Created { .. })` cannot happen (404 rollback before commit); `Some(UserWrite::Updated { identity, previous_identity, .. })` → emit `UserUpdated` with `previous = previous_identity.as_deref().map(UserSubjectRecord::from_identity)`, `user = UserSubjectRecord::from_identity(&identity)`.
  - `delete_user`: authz recorded with the same partial user identity extractor; after commit and inside the existing `run_to_completion` block (after commit), emit `UserDeleted` with `user = UserSubjectRecord::from_identity(&deleted.identity)`; attach the override to the cascade event: `GrantsChangedEvent::new(revoked_grants, Vec::new(), request_metadata).with_identities(GrantsChangeIdentities { resources: Vec::new(), principals: vec![IdentitySnapshotRecord::User(UserSubjectRecord::from_identity(&deleted.identity))] })`. No per-grant resource resolution.
  - All operation origins via `actor_origin(request, Some(&CatalogStoreReader::<C>::new(catalog_state.clone())), false)`; `user_created`/`user_updated`/`user_deleted` only from these handlers — the bootstrap/first-login/role-provider paths (`users_written_async` callers without a request) emit none.
  - Verify `server.rs` bootstrap paths do not call the mangement handlers: `create_default_project` and bootstrap user creation must not emit the new operations (bootstrap `emit_bootstrap_grants_async` calls already carry snapshots from Task 9).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test audit_identity_snapshots user`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper/src/api/management/v1/user.rs crates/lakekeeper/src/service/events/backends/audit/parts.rs crates/lakekeeper-integration-tests/tests/audit_identity_snapshots.rs
git commit -m "feat(audit): user identity snapshots and lifecycle records"
```

---

### Task 22: Audit format fragment, fixtures, schema and docs

**Files:**
- Create: `audit-format/unreleased/audit-identity-snapshots.md`
- Modify: `crates/lakekeeper/src/service/events/backends/audit/tests.rs` (fixture helpers, fixture writers, `FIXTURE_NAMES`, unit tests)
- Create: new fixture JSON files under `crates/lakekeeper/src/service/events/backends/audit/fixtures/`
- Modify: `crates/lakekeeper/Cargo.toml` (add `[dev-dependencies] lakekeeper-authz-openfga = { path = "../authz-openfga", features = ["test-utils"] }` so the fixture tests can build the assignment operation records with `lakekeeper_authz_openfga::fixture_assignment_record` and the unit-test schema registry includes its `AssignmentChangeContextRecord` context)
- Modify: `docs/docs/logging.md`, `docs/docs/configuration.md`
- Regenerate: `crates/lakekeeper/src/service/events/backends/audit/mod.rs` `AUDIT_FORMAT` (via `check-audit-format.py --write-version`), `docs/docs/audit/schema.json`
- Test: `audit/tests.rs` suite, `tests/integration/audit_schema.rs`

**Interfaces:**
- Consumes: all new parts/operations/actions from Tasks 1–21 and `audit-format/unreleased/` format rules (see existing fragments in that directory).
- Produces: format version bumped to the next `minor`; fixtures enumerating every new operation and context shape; docs updated.

- [ ] **Step 1: Write the failing tests** in `audit/tests.rs`:
  - Add fixture writers named `fixture_<name>` and register every name in `FIXTURE_NAMES` for: `authz_succeeded_identities` (resource snapshot with warehouse_name, namespace array, name, full_name; role snapshot with provider/display_name/source; user subject with provider_id/subject, no email/display_name; actor provider_id/subject); `authz_succeeded_identities_assumed_role` (grant action with `assumed_role.display_name`); `authz_succeeded_non_grant_assumed_role` (read action, assumed_role without display_name); `authz_succeeded_role_membership_context` (`manage_role_assignments` carrying `principals`); `authz_succeeded_update_warehouse_assignments` (carries `principals`/`relations`/`writes`/`deletes`); `authz_failed_identities_absent`; `idempotent_replay_no_identities`; updated `grant_created`/`grant_revoked` with `context.resource`; updated `grant_created_server`; `grant_created_project_partial`; `assignment_created_partial`; `assignment_deleted_partial`; `assignment_role_target`; `role_member_added`; `role_member_removed`; one fixture per new operation: `project_created`, `project_renamed`, `project_deleted`, `warehouse_created`, `warehouse_updated`, `warehouse_renamed`, `warehouse_activated`, `warehouse_deactivated`, `warehouse_deleted`, `namespace_created`, `namespace_updated`, `namespace_moved`, `namespace_deleted`, `table_created`, `table_registered`, `table_renamed`, `table_moved`, `table_restored`, `table_deleted`, `view_created`, `view_registered`, `view_renamed`, `view_moved`, `view_restored`, `view_deleted`, `generic_table_created`, `generic_table_renamed`, `generic_table_moved`, `generic_table_restored`, `generic_table_deleted`, `tag_definition_created`, `tag_definition_updated`, `tag_definition_deleted`, `role_created`, `role_updated`, `role_deleted`, `user_created`, `user_updated`, `user_deleted`; partial snapshot fixtures covering all matrix partials (project, warehouse partial, namespace id-only, tabular partial, tag partial, server type-only).
  - Fixture tests assert exact bytes via `assert_matches_fixture(name, &contract_fields(record))`; operation fixtures build records through `OperationRecord::new(...)` with fixed origins via `RequestMetadataTestBuilder` (same pattern as `fixture_grant_created_server`), messages pinned; the `assignment_created_*`/`assignment_deleted_*` fixture writers call `lakekeeper_authz_openfga::fixture_assignment_record(created, resource, principal, relation)` and dispatch it inside `emit_and_capture_one` via `EventDispatcher::new(vec![Arc::new(AuditEventListener::new())])` and `record.dispatch(&dispatcher)`; no fixture contains `email` or `display_name` on a user, or `null`.
  - Unit tests: `missing_metadata_fields_are_omitted_never_empty_or_null` (serialize each partial snapshot, assert no `""`/`null` values and absent keys), `namespace_is_a_json_array`, `full_name_derivation_and_omission_rules` (thin wrappers around Task 1 cases at record level), `placeholder_never_appears_in_any_fixture` (iterate `FIXTURE_NAMES`, scan for `"Nameless User"`/`"Nameless App"`), plus existing `every_emitted_audit_field_is_documented`, `no_fixture_action_carries_an_undeclared_key`, `every_carried_key_is_a_declared_key`, `every_declared_context_key_is_pushed`, `every_audit_record_example_in_the_docs_validates`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper --lib service::events::backends::audit::tests::fixture_`
Expected: FAIL — new fixture writers missing / fixture files missing.

- [ ] **Step 3: Implement**
  - Add the new fixture writer functions and `FIXTURE_NAMES` entries; fill them with fixed snapshots using the public constructors (or literal `ResourceSnapshotRecord::new(...).with_*`) and fixed `IdentitySnapshotRecord` values; fix times/ids via the existing `pin_event_id`/`pin_time`/`RequestMetadataTestBuilder` pattern.
  - Add the dev-dependency to `crates/lakekeeper/Cargo.toml` (dev-dependency cycles are allowed by Cargo; the `fixture_assignment_*` writers fail to compile without it).
  - Add `audit-format/unreleased/audit-identity-snapshots.md` with `---\nlevel: minor\n---` and a description covering: new snapshot fields on `actor`/subjects/assumed_role; authorization `identities` list; new operation records and contexts (`grant` `context.resource`, `assignment_*`, `role_member_*`, resource/role/user lifecycle); new action-context key `relations` and carries (`principals` on `manage_role_assignments`; `principals`/`relations`/`writes`/`deletes` on `update_*_assignments`); the relation vocabulary; attempt-vs-completion and no-op rules; excluded paths; privacy gates.
  - Update `docs/docs/logging.md`:
    - Actor Types table/examples: `provider_id`, `subject`, `display_name` (gated), `assumed_role.display_name` with the grant/membership-only rule.
    - User section (keep anchor `#audit-user-emails`; title covers display name and email): precedence (token then raw catalog name through user cache), gate, no placeholders, best-effort, names remain after deletion; `include_user_email` gates display names too.
    - Role Sources section: `display_name` beside id/provider/source, where present; `source_id` gate unchanged; role display name not gated.
    - Authorization Events: field table adds `identities`; identity-list rule (allowed decision's opened objects + destination namespace for rename/move; no container unless target; partial on named paths; absent on denials/exclusions); attempt semantics; excluded paths; `ReplayRecord` has none.
    - New `ResourceSnapshotRecord` field table with the full matrix, `namespace` is an array, `full_name` presentation-only and omitted when components unknown, `name` absent for namespaces/server, partial snapshots have absent fields.
    - Action Format / grant changes: `principals` on `manage_role_assignments`; `principals`/`relations`/`writes`/`deletes` on `update_*_assignments`; `relations` from the vocabulary; generalized `writes`/`deletes` descriptions.
    - Operational Audit Events: grant `context.resource`, user-deletion cascade pre-delete identity, no-op/spawn caveat; new sections for role membership, OpenFGA assignments (state target snapshot is partial from ids already held, except role endpoint; no target lookup), project/warehouse/namespace/table/view/generic-table/tag/role/user operations with operation names, context tables, `previous`/`requested`, no-op and bootstrap rules, excluded operations.
    - Repeated-name table: `role`, `provider_id`, `name`, `resource` (each path's type and meaning).
    - Bump all 12 existing complete examples' `"audit_format"` (and `"emitters": {"lakekeeper": ...}` where present) to the new minor; update the `grant_created`/`grant_revoked` examples with `context.resource`; extend actor snippets/principal references; add complete valid examples for an authorization record with `identities` and a role snapshot, a role-membership operation, an assignment operation, and a rename/move operation (new format version, valid against schema, `target` on examples with `message`).
  - Update `docs/docs/configuration.md`: `LAKEKEEPER__AUDIT__TRACING__INCLUDE_USER_EMAIL` description (emails and display names); user cache description (raw nullable name beside email).
  - Run `just update-audit-fixtures` (recomputes `AUDIT_FORMAT` to the next minor and writes fixtures), review the diff, then `just update-audit-schema` (regenerates `docs/docs/audit/schema.json`), review diff.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p lakekeeper --lib service::events::backends::audit` and `just update-audit-schema` tests (`cargo test -p lakekeeper-integration-tests --all-features --test integration audit_schema::`), then after committing:
Run: `just check-audit-format`
Expected: PASS; `AUDIT_FORMAT` equals the new minor; all fixtures listed and documented; docs examples validate.

- [ ] **Step 5: Commit**

```bash
git add audit-format/unreleased/audit-identity-snapshots.md crates/lakekeeper/Cargo.toml crates/lakekeeper/src/service/events/backends/audit/mod.rs crates/lakekeeper/src/service/events/backends/audit/tests.rs crates/lakekeeper/src/service/events/backends/audit/fixtures docs/docs/logging.md docs/docs/configuration.md docs/docs/audit/schema.json
git commit -m "docs(audit): identity snapshot format fragment, fixtures, schema and docs"
```

(Then run `just check-audit-format`; if it reports the format version or docs examples out of step, fix per its message and amend the commit.)

---

### Task 23: Integration test coverage — corpus, email and role-source binaries

**Files:**
- Modify: `crates/lakekeeper-integration-tests/tests/integration/audit_corpus.rs`
- Modify: `crates/lakekeeper-integration-tests/tests/audit_email.rs`
- Modify: `crates/lakekeeper-integration-tests/tests/audit_role_source_id_off.rs`

**Interfaces:**
- Consumes: `AuditEventListener` with `CatalogStoreReader` setup from each binary, `include_user_email_in_tests()` / `omit_role_source_id_in_tests()` process-wide switches.
- Produces: extended integration coverage per spec §Integration tests.

- [ ] **Step 1: Write the failing tests**

`audit_corpus.rs`: extend the request sequence with a user grant and a role grant through the Grants API, a role membership add/remove, a table (or namespace) rename/move, a deletion, and a no-op request; raise `EXPECTED_RECORDS` to the new count (count the new records: one authorization + operation records per request, per handler rules) and keep every record schema-validated with the new fields/operations.
```rust
// assert an existing helper e.g. describe(records) shows the new operations, and the corpus still passes every contract check.
```
`audit_email.rs`:
```rust
#[lakekeeper_storage_postgres::db_test] async fn user_display_names_appear_on_actor_subjects_identities_and_membership(pool: PgPool) {
    // with names on: actor.display_name, decision subject display_name, authorization identities user display_name, role_member record context.member display_name;
    // email still present beside display_name.
}
#[lakekeeper_storage_postgres::db_test] async fn a_user_with_no_stored_name_has_no_display_name(pool: PgPool) {
    // create the user row with NULL name (role-provider insert/blank name): record has no display_name and no "Nameless User" string.
}
#[lakekeeper_storage_postgres::db_test] async fn a_deleted_users_grant_revoked_and_user_deleted_carry_the_pre_delete_name_and_email(pool: PgPool) {
    // delete user with a grant: user_deleted context.user display_name/email from pre-delete identity; cascade grant_revoked context.principal same.
}
#[lakekeeper_storage_postgres::db_test] async fn a_grant_records_assumed_role_carries_its_display_name(pool: PgPool) {
    // caller assumes a role and applies a grant: actor.assumed_role.display_name present on authorization and grant_created; absent on a non-grant read record.
}
```
`audit_role_source_id_off.rs`:
```rust
#[lakekeeper_storage_postgres::db_test] async fn source_id_is_absent_from_snapshots_membership_assignments_and_assumed_role(pool: PgPool) {
    // role lifecycle/snapshot record, role_member_added context.role/member role, assignment context (role target), assumption: no role_source_id/source_id;
    // provider_id and role display_name still present; role_source_id absent from authorization entities for a role named by ident (Task 6 test stays).
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p lakekeeper-integration-tests --all-features --test integration audit_corpus::` and `--test audit_email` and `--test audit_role_source_id_off`
Expected: FAIL on the new assertions / `EXPECTED_RECORDS`.

- [ ] **Step 3: Implement** — extend the corpus sequence and `EXPECTED_RECORDS`; add the test functions and any shared capture helpers in the two process-wide binaries (use their existing `Fixture` types; `audit_email.rs` enables names via `include_user_email_in_tests()`, `audit_role_source_id_off.rs` via `omit_role_source_id_in_tests()`). Keep default-config assertions in `audit_identity_snapshots.rs`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `just test-audit-corpus` and `cargo test -p lakekeeper-integration-tests --all-features --test audit_email` and `cargo test -p lakekeeper-integration-tests --all-features --test audit_role_source_id_off`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/lakekeeper-integration-tests/tests/integration/audit_corpus.rs crates/lakekeeper-integration-tests/tests/audit_email.rs crates/lakekeeper-integration-tests/tests/audit_role_source_id_off.rs
git commit -m "test(audit): identity snapshot integration coverage"
```

---

### Task 24: Final verification and downstream list

**Files:**
- Modify: PR description only (no code); any lint fixes from `just check-clippy` / `just fix-format` in touched files.

**Interfaces:**
- Consumes: all prior tasks.
- Produces: green workspace checks and the `## Downstream follow-up` list.

- [ ] **Step 1: Run the workspace gates**

Run: `just check-clippy`, `just fix-format` (then inspect the diff), `just check-audit-format`, `cargo test -p lakekeeper --lib service::events::backends::audit`, `just test-audit-corpus`
Expected: all PASS; no clippy `allow`s added without a structural reason comment; no formatting diff.

- [ ] **Step 2: Verify the PR description lists every downstream item** from spec §Downstream follow-up (new public audit items, changed public records/events, `APIEventContext` methods, `AuditOperation`/`ActionContextKey` variants, `GrantsChangedEvent`/`GrantsChangeIdentities`, `EventCatalog` defaults, `user_cache`, user response/write/event types, `UserIdentity`, `AuthZGrantOps`/`OpenedSubtreeRoot`, `UserProvidedRole` gate, authz-openfga types).

- [ ] **Step 3: Commit** any lint/format fixes:

```bash
git add -u
git commit -m "chore(audit): format and lint for identity snapshots"
```
