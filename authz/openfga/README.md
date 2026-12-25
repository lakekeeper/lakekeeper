# Changelog

`MODIFIES_TUPLES` indicates whether existing tuples are modified when migrating from lower versions. If `TRUE`, modifications are done via migration functions passed to the OpenFGA model manager.

`ADDS_TUPLES` indicates whether new tuples are added to the store during the migration.

## `v4.18`

```text
MODIFIES_TUPLES: FALSE
ADDS_TUPLES:     FALSE
```

`managed_access` accepts only `user:*` on `warehouse` and `namespace`. Lakekeeper resolves a role check through a fresh synthetic user plus a contextual `assignee` tuple, so managed access applies to roles. The server no longer refuses moves, grants below the warehouse, or namespace managed-access changes under an assumed role. Existing `role:*` managed-access tuples have no effect and can be removed in OpenFGA.

## `v4.17`

```text
MODIFIES_TUPLES: FALSE
ADDS_TUPLES:     FALSE
```

Adds the rights to view table health. No tuple is written, rewritten or backfilled.

`warehouse`:

- Add `can_list_table_health` (from `describe_effective`). The ranking shows the health and sizes of every table in the warehouse.
- Add `can_get_table_health_totals` (from `describe_effective`). The totals sum the sizes of every table in the warehouse.

`lakekeeper_table`:

- Add `can_get_health` (from `describe_effective`). The health of one table: its sizes and findings.

During a rolling upgrade from `v4.16`, pods of the previous release do not serve the table health routes, so they never ask these relations.

## `v4.16`

```text
MODIFIES_TUPLES: FALSE
ADDS_TUPLES:     FALSE
```

Adds a warehouse right for registering views. No tuple is written, rewritten or backfilled.

`warehouse`:

- Add `can_register_view` (from `modify_effective`). Registering a view adopts a view metadata file that already exists, anywhere in the warehouse's storage. Lakekeeper asks it together with `can_create_view` on the namespace, so `create` alone does not allow registering a view. It is separate from `can_register_table`, so an authorizer can allow one without the other. With this model, both follow from `modify`.

During a rolling upgrade from `v4.15`, pods of the previous release do not serve `registerView`, so they never ask `can_register_view`.

## `v4.15`

```text
MODIFIES_TUPLES: FALSE
ADDS_TUPLES:     FALSE
```

Splits the privileges of `modify` into two tiers: a write tier between `select` and `modify`, for principals that change everything a table or view holds but cannot drop, rename or protect it, and `modify`, which keeps those lifecycle rights. Also stops `create` from implying `describe` on the objects beneath, and adds a warehouse right for registering tables. No tuple is written, rewritten or backfilled: `modify` implies the write tier, so every `modify` grant from `v4.13` authorizes exactly what it did before.

### Write tier

During a rolling upgrade from `v4.13`, pods of the previous release do not know `write`: a `write` grant allows nothing on them until the rollout finishes. When they delete an object or a principal, they still delete its `write` tuples.

`project`, `warehouse`, `namespace`, `lakekeeper_table`, `lakekeeper_view`, `lakekeeper_generic_table`:

- Add `write` (`[user, role#assignee]`) and `write_effective`: `write or modify_effective` on the project, and `write or ownership or modify_effective` plus `write_effective` from the parent below it. `select_effective` reads `write_effective` where it read `modify_effective`, which still includes it.
- Add `can_grant_write` and, below the project, `can_revoke_write`, following `select`; below the project, `can_read_assignments` includes `can_grant_write`. A `pass_grants` holder delegates the tier like the other privileges it holds.
- Below the project, `write` is a visibility source in `visible_below`, like the other grantable privileges, so a principal granted `write` on one deep table reaches the warehouse and the listings above it.

`lakekeeper_table`:

- `can_commit` and `can_write_data` read `write_effective`. Every commit asks `can_commit`: data, schema, partitioning, sort order, properties, snapshot expiry, ref removal, and a commit that finishes a staged create.

`lakekeeper_view`:

- `can_commit` reads `write_effective`, where it read `modify_effective`. A view commit replaces the definition or changes the properties.
- Add `can_change_security_mode` (from `modify_effective`), asked for a view commit that adds or removes an engine owner property such as `trino.run-as-owner`, which switches the view between running as its owner and running as the caller. A commit that adds one also asks it for the user the property names.

`lakekeeper_generic_table`:

- `can_write_data` reads `write_effective`. The files hold everything a generic table stores, so the tier changes all of it.

Everything else stays on `modify`: drop, undrop, rename, protection, task control and, with `manage_grants`, moves; on a namespace also its deletion and its properties; on a warehouse and a project their deletion, rename and settings. `modify` does not include `create`.

### `create` no longer implies `describe` beneath

`project`, `warehouse`, `namespace`:

- `describe_effective` drops `create_effective`. A principal who may create objects in a container no longer sees the metadata of the tables, views and generic tables already inside it, and loses what `describe` alone gives on the container: `can_list_everything`, endpoint statistics and task listings. With `pass_grants`, it can no longer pass on `describe`.
- `can_get_metadata` adds `create_effective`, so the principal still sees and lists the containers it may create in. Objects it creates are visible to it through ownership.

Grant `describe` next to `create` where principals must see the objects already inside.

### Registering tables needs `modify` on the warehouse

`warehouse`:

- Add `can_register_table` (from `modify_effective`). Registering a table adopts files that already exist, anywhere in the warehouse's storage. Lakekeeper asks it together with `can_create_table` on the namespace, so `create` alone no longer allows registering. Creating a generic table on a location that already holds files also adopts them, and Lakekeeper asks `can_register_table` together with `can_create_generic_table` for it.

### Stores provisioned from `main` builds

Supersedes `v4.14` and the earlier builds of `v4.15`, neither of which reached a release. `v4.14` is not registered any more; stores on it migrate straight to `v4.15`.

Stores built from `main` before this change may hold `write` tuples from `v4.14`, where `write` allowed data writes only, and `write_data` tuples from the earlier builds of `v4.15`. With this model, the `v4.14` `write` tuples take the new, wider meaning. A store on an earlier build of `v4.15` keeps that model: `migrate` finds `v4.15` applied and changes nothing, and Lakekeeper refuses to start on it because that model lacks relations this version checks, such as `write`, `can_register_table` or `can_change_security_mode`. Provision both kinds of development store again.

## `v4.13`

```text
MODIFIES_TUPLES: FALSE
ADDS_TUPLES:     FALSE
```

Adds the relations that gate moving a table, view or generic table into another namespace, requires grant authority for accepting a moved namespace only under managed access, and splits each assignable data privilege into two relations so that answering "does this principal hold a grant anywhere below here" stops re-deriving the inherited answer once per descendant. No tuple is written, rewritten or backfilled: the relation a grant is stored under keeps its name and its meaning as a stored relation.

Supersedes `v4.11` and `v4.12`, neither of which reached a release. `v4.11` carried the subtree grant relations, `v4.12` added the privilege split, and `v4.13` adds the tabular move relations on top. A store already provisioned with either from a `main` build must see a higher version to pick up the new relations, hence the bumps. Neither is registered any more; stores on either migrate straight to `v4.13`.

### Tabular moves

`lakekeeper_table`, `lakekeeper_view`, `lakekeeper_generic_table`:

- Add `can_move` (from `manage_grants and modify_effective`), the source-side check, mirroring `can_move` on a namespace. A moved tabular inherits the destination's grants, so the actor must hold grant authority on it as well as write access. Under `managed_access` ownership does not confer `manage_grants`, so an owner cannot move a tabular out of a managed subtree.

`namespace`:

- Add `can_accept_moved_tabular`, the destination-side check, mirroring `can_accept_moved_namespace`. It is asked together with `can_create_table`, `can_create_view` or `can_create_generic_table`. It is `create_effective` on a namespace that is not under managed access, and `manage_grants and create_effective` on one that is, directly or through an ancestor namespace or the warehouse (`managed_access_inheritance`).

Both are relations of their own, so a later change to namespace moves does not change what a tabular move requires.

### Namespace moves

`namespace`, `warehouse`:

- `can_accept_moved_namespace` follows the same rule as `can_accept_moved_tabular`: `create_effective`, plus `manage_grants` when the destination is under managed access. A moved object arrives with its grants; outside managed access, anyone with `create` may already grant there through ownership of what they create, so grant authority is required only where managed access withholds it. `can_move` on the source is unchanged.

Managed access is stored as `user:*` and `role:*`, which a role's `assignee` userset does not match, so for a role the model sees no managed access. The relaxed acceptance therefore assumes no assumed-role session: the server denies `can_move`, `can_accept_moved_tabular` and `can_accept_moved_namespace` for a role, and refuses changing a namespace's managed access under an assumed role, as it refuses grants below the warehouse. `v4.18` supersedes this restriction.

### Subtree grant relations

`warehouse`, `namespace`:

- Add `can_read_subtree_assignments` and `can_revoke_subtree_assignments`, both from `manage_grants`. Reading or revoking every grant in a subtree is administration-grade, and `manage_grants` is the relation whose reach is the subtree. These arrived with `v4.11` and are listed here because `v4.13` is the first released version to carry them.

### Split privileges

`project`, `warehouse`, `namespace`, `lakekeeper_table`, `lakekeeper_view`, `lakekeeper_generic_table`:

- `describe`, `select`, `modify`, and `create` where the level has it, now hold only what was granted on the object itself — they are `[user, role#assignee]` and nothing more. Existing tuples are already exactly this, which is why nothing has to be rewritten. The tabular types have no `create`.
- A `_effective` twin for each carries what the grant implies: the weaker privileges it subsumes, plus what flows down from the parent. A project sits at the top of the privilege hierarchy, so its twins add only the subsumed privileges. Their definitions are the former bodies of the bare relations. Every action reads the `_effective` twin, so what an action authorizes is unchanged.

A `Check` issued directly against OpenFGA for a bare privilege answers "granted on this object" where it previously answered "holds it here"; the previous answer is `<privilege>_effective`. Grants written and listed through Lakekeeper are unaffected, because those name the stored relation. Nothing Lakekeeper checks names a bare privilege — every check goes through a `can_*` action.

### Visibility

`warehouse`, `namespace`, `lakekeeper_table`, `lakekeeper_view`, `lakekeeper_generic_table`:

- New `visible_below`: a grant on this object or anywhere below it. It reads the bare privilege relations plus `ownership` and recurses downward, so each object it reaches contributes only its own stored tuples and none of them re-ask the question of their parent.
- `warehouse.can_get_metadata` and `namespace.can_get_metadata` now read `describe_effective or visible_below from …`. `project.can_get_metadata` reads `describe_effective or visible_below from warehouse or admin from server`, which also bounds the cost of listing the warehouses in a project.

Bottom-up visibility is unchanged: a principal granted `select` on one deep table still reaches `can_use`, `can_get_config` and the listings above it. What changes is the cost. Previously each descendant re-resolved `describe from parent` back up to the project, so a check that had to visit every object in a warehouse paid a full upward walk per object. The bare relations carry no inheritance, so each visit is now local; whatever a descendant inherits from above is already answered by `describe_effective` on the object being checked.

## `v4.10`

```text
MODIFIES_TUPLES: FALSE
ADDS_TUPLES:     FALSE
```

Adds namespace moves, governance tags, and revoke authority. No tuple rewrites. Existing tuples authorize the same model actions; what changed is which relation the server asks on a revoke — `pass_grants` no longer confers revoking. See below.

Supersedes `v4.9`, which reached no release. `v4.9` carried the namespace-move and governance-tag additions; `v4.10` adds revoke authority on top. Because the model is selected by version, a store already provisioned with `v4.9` from a `main` build must see a higher version to pick up the new relations — hence the bump rather than an in-place edit. `v4.9` is no longer registered; stores on it migrate straight to `v4.10`.

### Namespace moves

`namespace`:

- Add `can_move` (from `manage_grants and modify`). A move re-issues every privilege the destination subtree confers onto this namespace's contents, leaving no assignment record — so it requires grant authority on top of ordinary write access: if you can already grant at the destination, the move confers nothing you could not have granted directly. Under `managed_access` ownership does not confer `manage_grants`, so this also blocks moving out of a managed subtree to escape that control. `can_move` is therefore strictly stronger than `can_delete`: everyone who may move may also delete, but not vice versa.
- Add `can_accept_moved_namespace` (from `manage_grants and create`) — the destination-side check, strictly stronger than `can_create_namespace` (from `create`): `create` adds an empty child (exposing nothing), whereas a move arrives carrying contents and their direct grants. Gating acceptance on `create` alone would let a namespace be populated and granted under a permissive parent and then moved in, smuggling those grants past the `managed_access` control the destination subtree relies on.

`warehouse`:

- Add `can_accept_moved_namespace` (from `manage_grants and create`) — same gate for moves targeting the warehouse root.

### Revoke authority

`warehouse`, `namespace`, `lakekeeper_table`, `lakekeeper_view`, `lakekeeper_generic_table`:

- Add `can_revoke_describe`, `can_revoke_select`, `can_revoke_modify` (and `can_revoke_create` where the level has it), each from `manage_grants`. These are the privileges `pass_grants` can delegate; the rest are already `manage_grants`-only to grant, so both directions keep sharing one relation.

A privilege name this version does not publish has no revoke action either: an unknown privilege is refused in both directions. A name never declared has no tuple to remove. A tuple left by a privilege an *older* version declared is unreachable through the API in any case — it is absent from listings too — and is removed in OpenFGA directly.

**Behaviour change.** `pass_grants` now delegates in one direction only: a holder may hand out a privilege they hold, but no longer take one back — including one they granted themselves. Revoking requires `manage_grants`. This applies to both the `/grants` diff and the older `/permissions/{type}/{id}/assignments` deletes. Existing tuples are unchanged; a principal holding `pass_grants` without `manage_grants` loses the ability to remove other principals' grants, which they had in `v4.7` and earlier. `pass_grants` is directly assignable at every level and never inherits — unlike `manage_grants`, which does — so the loss is confined to the objects where `pass_grants` was granted directly, not to their subtrees. Restoring it means granting `manage_grants`, which is strictly broader: it also confers granting privileges the holder does not hold, ownership transfer, and administration of the subtree below.

The point is delegation depth: every grant is now one hop from someone holding `manage_grants`, so there is no chain of delegated grants to unwind when access is withdrawn — which is what makes storing no grantor on a grant safe.

### Governance tags

New type `lakekeeper_catalog_tag` (one instance per tag definition):

- `project` parent, `ownership`, and a directly-assignable `apply` relation — the per-tag delegation point ("may attach/detach THIS tag" without owning the definition).
- Actions `can_read`, `can_update`, `can_delete`, `can_apply`, `can_read_attachments` (reverse lookup — which objects carry the tag); grants `can_grant_apply`, `can_change_ownership`, `can_read_assignments` (who may apply/owns). Management derives from `ownership` or `security_admin from project`.

`project`:

- Add `tag_creator` relation (`[user, role#assignee] or security_admin`) — delegates tag-definition creation without granting full `security_admin`, mirroring `role_creator`.
- Add `can_create_tag` (from `tag_creator`), `can_list_tags` (from `can_get_metadata`), and `can_grant_tag_creator` (from `security_admin or admin from server`).

`warehouse`, `namespace`, `lakekeeper_table`, `lakekeeper_view`, `lakekeeper_generic_table`:

- Add `manage_tags` relation, `can_manage_tags` action, `can_grant_manage_tags` grant. `manage_tags` is independent of `modify` (separation of duties: classify without holding data/DDL rights) and inherits down the resource hierarchy. Attaching a tag to a resource requires `can_manage_tags` on the resource **and** `can_apply` on the tag definition.

## `v4.7`

```
MODIFIES_TUPLES: FALSE
ADDS_TUPLES:     FALSE
```

Cumulative changes since `v4.0`. All backwards-compatible: existing tuples authorize the same actions, no tuple rewrites needed.

Types:

- Drop the deprecated `table` and `view` types (superseded by `lakekeeper_table` / `lakekeeper_view` in `v4.0`). Tuples on the old types become orphans but are harmless.
- Add `lakekeeper_generic_table` type for the Generic Table API.

`lakekeeper_view`:

- Add `select` relation, split from `describe`. `describe` now derives from `select` (which derives from `modify`), so existing `modify`/`describe` tuples grant the same effective permissions.
- Add `can_select` action and `can_grant_select` grant action.

`lakekeeper_table` and `lakekeeper_view`:

- Add `can_set_protection`.
- Add `can_get_tasks` and `can_control_tasks`.

`namespace`:

- Replace `table` / `view` with `lakekeeper_generic_table` in the `child` relation type set (alongside `lakekeeper_table` / `lakekeeper_view`).
- Add `can_create_generic_table`, `can_list_generic_tables`, `can_set_protection`.

`warehouse`:

- Add `can_set_protection`, `can_set_format_version_policy`.
- Add `can_get_endpoint_statistics`.
- Add `can_get_all_tasks`, `can_control_all_tasks`.

`project`:

- Add `can_get_endpoint_statistics`.
- Add `can_get_project_tasks`, `can_control_project_tasks`.
- Add `can_get_task_queue_config`, `can_modify_task_queue_config`.
- Tighten `can_grant_data_admin`: now requires `security_admin` (was `data_admin`). Existing tuples are unchanged, but only `security_admin` / server-`admin` can grant `data_admin` going forward.

`role`:

- Broaden `can_read_assignments` to `can_list_roles from project` (was `can_read`).
- Add `can_update_source_system` (aliases `can_grant_assignee`): rebinding a role's external identity (provider + source id) requires the same membership-control capability as granting assignees.

## `v4.0`

```
MODIFIES_TUPLES: FALSE
ADDS_TUPLES:     TRUE
```

- Adds types `lakekeeper_table` and `lakekeeper_view`. Their definitions are copied from `table` and `view`, however the way these objects are represented changes.
    - For `table` it is `table_id`, for `lakekeeper_table` it is `warehouse_id/table_id`.
    - For `view` it is `view_id`, for `lakekeeper_view` it is `warehouse_id/view_id`.
    - This reflects the change that view and table ids can be re-used across warehouses.
- For each tuple referencing a table or view, the migration adds a new tuple according to the new object representation.
- Types `table` and `view` are deprecated and scheduled for deletion.
