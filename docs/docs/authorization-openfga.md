---
description: "Run Lakekeeper's authorization on OpenFGA for hierarchical, inheritable permissions across warehouses, namespaces, tables and views."
---

# Authorization with OpenFGA

Lakekeeper can use [OpenFGA](https://openfga.dev) to store and evaluate permissions. OpenFGA provides bi-directional inheritance, which is key for managing hierarchical namespaces in modern lakehouses. For query engines like Trino, Lakekeeper's OPA bridge translates OpenFGA permissions into Open Policy Agent (OPA) format. See the [OPA Bridge Guide](./opa.md) for details.

Check the [Authorization Configuration](./configuration.md#authorization) for setup details.

Choose OpenFGA when you want permissions managed at runtime — admins and object owners handing out access through the UI and API. For policy-as-code with conditions on attributes, see [Cedar](./authorization-cedar.md); the [Overview](./authorization.md#choose-an-authorizer) compares the two.

!!! note "Minimum OpenFGA version"
    **OpenFGA v1.11 or later is required.** The bootstrap and `lakekeeper openfga reconcile` paths use OpenFGA's idempotent-write semantics (`on_duplicate: ignore` / `on_missing: ignore`), introduced in v1.11. Earlier versions will fail with `cannot write a tuple which already exists` during a re-bootstrap or reconcile run. We test against v1.14.

    The server's `OPENFGA_MAX_TUPLES_PER_WRITE` must be at least **100** (its default). A grant diff is applied as one write of up to 100 tuples, and Lakekeeper cannot see the server's setting — a smaller cap fails those writes at runtime.

## Grants

The default permission model is focused on collaborating on data. Permissions are additive. The underlying OpenFGA model is defined in [`schema.fga` on GitHub](https://github.com/lakekeeper/lakekeeper/blob/main/authz/openfga/). The following grants are available:

| Entity    | Grant                                                            |
|-----------|------------------------------------------------------------------|
| server    | admin, operator                                                  |
| project   | project_admin, security_admin, data_admin, role_creator, tag_creator, describe, select, write, modify, create |
| warehouse | ownership, pass_grants, manage_grants, manage_tags, describe, select, write, modify, create |
| namespace | ownership, pass_grants, manage_grants, manage_tags, describe, select, write, modify, create |
| table     | ownership, pass_grants, manage_grants, manage_tags, describe, select, write, modify  |
| view      | ownership, pass_grants, manage_grants, manage_tags, describe, select, write, modify  |
| generic table | ownership, pass_grants, manage_grants, manage_tags, describe, select, write, modify |
| role      | assignee, ownership                                              |
| tag       | ownership, apply                                                 |

`describe`, `select`, `write` and `modify` build on each other: each includes the ones before it. `create` is separate and includes none of them.

### Ownership

Owners of objects have all rights on the specific object. When principals create new objects, they automatically become owners of these objects. This enables powerful self-service scenarios where users can act autonomously in a (sub-)namespace. By default, Owners of objects are also able to access grants on objects, which enables them to expand the access to their owned objects to new users. Enabling [Managed Access](#managed-access) for a Warehouse or Namespace removes the `grant` privilege from owners.

### Server: Admin

A `server`'s `admin` role is the most powerful role (apart from `operator`) on the server. In order to guarantee auditability, this role can list and administrate all Projects, but does not have access to data in projects. An `admin` can assign themselves the `project_admin` role for a project, or the `operator` role for the server. Such grants are recorded in the [audit log](./logging.md). `admin`s can also manage all projects (but no entities within it), server settings and users.

### Server: Operator

The `operator` has unrestricted access to all objects in Lakekeeper. It is designed to be used by technical users (e.g., a Kubernetes Operator) managing the Lakekeeper deployment.

### Project: Security Admin

A `security_admin` in a project can manage all security-related aspects, including grants and ownership for the project and all objects within it. The role itself gives no access to the content of objects beyond listing and browsing, but a `security_admin` can grant themselves every privilege in the project except `project_admin`, for example `select` or `data_admin`. They can also add themselves to any role in the project and so receive what that role holds. Such grants are recorded in the [audit log](./logging.md).

### Project: Data Admin

A `data_admin` in a project can manage all data-related aspects, including creating, modifying, and deleting objects within the project. They can delegate the `data_admin` role they already hold (for example to team members), but they do not have general grant or ownership administration capabilities.

### Project: Admin

A `project_admin` in a project has the combined responsibilities of both `security_admin` and `data_admin`. They can manage all security-related aspects, including grants and ownership, as well as all data-related aspects, including creating, modifying, and deleting objects within the project.

### Project: Role Creator

A `role_creator` in a project can create new roles within it. This role is essential for delegating the creation of roles without granting broader administrative privileges.

### Project: Tag Creator

A `tag_creator` in a project can create new governance tag definitions within it, without holding broader administrative privileges — the tag analogue of `role_creator`. Managing an *existing* definition (update, delete, delegating who may apply it) is not conferred by `tag_creator`; it keys off the definition's `ownership` or `security_admin`. See [Tags](#tags).

### Describe

The `describe` grant allows a user to view metadata and details about an object without modifying it. This includes listing objects and viewing their properties. The `describe` grant is inherited down the object hierarchy, meaning if a user has the `describe` grant on a higher-level entity, they can also describe all child entities within it. The `describe` grant is implicitly included with the `select`, `write`, and `modify` grants. On a table, `describe` also allows viewing the table's health. On a warehouse or project, it also allows viewing the health and sizes of all tables in the warehouse. A `describe` grant on a namespace or a table does not allow this.

### Select

The `select` grant allows a user to read data from an object, such as tables or views. This includes querying and retrieving data. The `select` grant is inherited down the object hierarchy, meaning if a user has the `select` grant on a higher-level entity, they can select all views and tables within it. The `select` grant implicitly includes the `describe` grant.

### Create

The `create` grant allows a user to create new objects within an entity, such as tables, views, or namespaces. The `create` grant is inherited down the object hierarchy, meaning if a user has the `create` grant on a higher-level entity, they can also create objects within all child entities. A user with `create` sees the entities where they may create, including all namespaces below, and the objects they create, because they own them. They do not see the tables, views and generic tables that others created there. Grant `describe` too if the user must see these.

### Write

The `write` grant allows a user to change what tables, views and generic tables contain. It does not allow dropping, restoring, renaming, moving or protecting them, or controlling their tasks. These need `modify`.

On a table, `write` allows changing its data, schema, partitioning, sort order and properties, its branches and snapshot tags, and its history, for example by expiring snapshots. This includes replacing a table, as `CREATE OR REPLACE TABLE` and dbt `table` models do, and adding existing files to it (`add_files`).

On a view, `write` allows replacing its definition and changing its properties, as `CREATE OR REPLACE VIEW` and dbt `view` models do.

On a generic table, `write` allows writing and deleting its files, which hold all of its contents and its structure.

The `write` grant is inherited down the object hierarchy and implicitly includes the `select` and `describe` grants.

!!! warning "`write` protects the table, not its files"
    A user with `write` can write to and delete from the table's storage location, so they can still corrupt or empty a table. See [What Lakekeeper Enforces](./concepts.md#what-lakekeeper-enforces).

### Modify

The `modify` grant allows a user to drop, restore, rename and protect objects, and to control their tasks. On a namespace it also allows deleting the namespace and changing its properties. On a warehouse or project it also allows deleting and renaming it and changing its settings. On a warehouse it also allows registering tables and views from existing metadata files, and creating generic tables on locations that already hold files, together with `create` on the namespace: both bring files that are already in storage into the catalog, for example orphaned files of a dropped table, so `create` alone is not enough. A call that skips [soft deletion](./concepts.md#skipping-soft-deletion) also needs `modify` on the warehouse. `modify` also allows switching a view between `SECURITY DEFINER` and `SECURITY INVOKER` (`change_security_mode`, see [Property Protection](./view-security.md#property-protection)); `write` does not. The `modify` grant is inherited down the object hierarchy, meaning if a user has the `modify` grant on a higher-level entity, they can also modify all child entities within it. The `modify` grant implicitly includes the `write`, `select` and `describe` grants, but not `create`. Like `write`, it gives access to the table's files in storage; see [What Lakekeeper Enforces](./concepts.md#what-lakekeeper-enforces).

### Pass Grants

The `pass_grants` grant allows a user to pass their own privileges to other users. This means that if a user has certain permissions on an object, they can grant those same permissions to others. However, the `pass_grants` grant does not include the ability to pass the `pass_grants` privilege itself, nor `manage_grants`.

`pass_grants` delegates in one direction only: handing a privilege out, never taking it back. Revoking any grant requires `manage_grants` — including revoking a grant the `pass_grants` holder made themselves. This keeps delegation one hop deep, so every grant that exists is traceable to someone holding `manage_grants`, and there is no chain of delegated grants to unwind when access is withdrawn.

### Manage Grants

The `manage_grants` grant allows a user to manage all grants on an object, including creating, modifying, and revoking grants. This also includes `manage_grants` and `pass_grants`.

### Manage Tags

The `manage_tags` grant allows a user to attach and detach governance tags on an object (warehouse, namespace, table, view, or generic table) and its columns. It is **independent of `write` and `modify`** — a separation-of-duties choice, so a data steward can classify objects without holding data or schema-modification rights. `manage_tags` inherits down the object hierarchy. Attaching or detaching a *specific* tag additionally requires the `apply` grant on that tag definition (see [Tags](#tags)).

## Managing grants through the grants API

The grants above can be managed through two APIs:

- [`/management/v1/.../grants`](./grants.md) — the authorizer-independent surface, recommended for new consoles and scripts.
- `/management/v1/permissions/...` — the older, OpenFGA-specific API.

Under OpenFGA these are **two views of one set of tuples**: a grant written through either is visible through both, and there is nothing to migrate. Note that only the `/grants` path emits typed `GrantCreated`/`GrantRevoked` events; the `/permissions` path never has.

Because a grant *is* a tuple, a few behaviors differ from deployments that store grants in the catalog database:

- **No grantor.** A tuple has nowhere to record who wrote it. Grant listings publish no grantor under any authorizer, so this costs nothing at the API — but it does mean the `grant_created` audit event is the only record of who granted a privilege here. `created-at` is the tuple's write timestamp.
- **User ids are taken as given.** OpenFGA does not check that a user exists, so granting to a mistyped user id succeeds silently — and granting *before* a user's first login works, taking effect when they register. Role ids are checked: a `/grants` write below the server rejects a role outside the project with `GrantRoleNotInProject`. Server grants have no project to check against and skip that lookup. Deployments that store grants in the catalog database reject an unknown user with `GrantUserNotFound`.
- **Grant events are never deduplicated.** Grant events assert state rather than transitions and may repeat under every authorizer (see [Logging](./logging.md#audit-logs)). A tuple write additionally reports nothing about prior state, so here no no-op can be suppressed at all: re-applying an unchanged diff emits the full set of events every time. Deployments that store grants in the catalog database skip events for no-ops; this one cannot.
- **Unknown privileges cannot be revoked.** A privilege outside the model has no relation, so there is no tuple to remove and no `can_revoke_…` relation to check — the request is refused with `403`. Nothing revocable is withheld; just do not mix unknown privileges into a diff with real ones.
- **The project-scoped listing is not supported.** `GET /management/v1/grants` reports `GrantListingNotImplemented` (501) here. Tuples are indexed by object, so "everything one principal holds in this project" has no index to answer it from: it would mean reading the store a level at a time and resolving every object back to its project through the hierarchy, producing one unpageable response sized by the deployment rather than by the request. Rather than ship that, the arm refuses. Read one resource's grants from `GET .../{resource}/grants` — those page normally and take `principalUser`/`principalRole` — or query OpenFGA directly, where the tuples are. Deployments that keep grants in the catalog database answer the project-scoped listing normally.
- **`pageSize` is clamped to 100.** The authorizer's read caps a page there, whatever the deployment maximum is. Follow the continuation token rather than raising the page size.
- **A privilege the model no longer defines disappears from listings.** It is stored as a relation, and a relation the model does not define has no name to report — so such a grant is invisible *and*, per the point above, unrevocable through the API. `openfga reconcile` does not clean grants. Remove the tuple in OpenFGA directly, or keep the relation in the model until its grants are gone.
- **Applying below the warehouse under an assumed role is refused** with `GrantNotSupported`: managed access has no public userset below the warehouse, so the request cannot be evaluated for a role. The `/permissions` assignments API applies the same restriction. For the same reason, under an assumed role you cannot move a table, view or generic table into another namespace, you cannot move a namespace, and you cannot turn managed access of a namespace on or off. Act as yourself, without an assumed role, to do these.
- **Grants outlive the resources they name.** When a table, namespace or warehouse is deleted, its tuples are removed afterwards on a best-effort basis rather than in the same transaction — and deleting a warehouse removes only the warehouse's own grants, not those on the namespaces and tabulars inside it. Leftover tuples are invisible to listings, because the path back to the project is gone, and are never reclaimed. Deployments that keep grants in the catalog database remove them by foreign key with the resource.
- **Per-resource listings page normally, but an empty page is not the end.** A resource's grants come from one `Read` of that object, which pages with a continuation token like any other listing. Non-privilege tuples on the same object are filtered out *after* the page is fetched, so a page can come back short or empty while more grants remain. Follow the token until it is absent; do not stop on a short page.

## Tags

Governance tags are project-scoped definitions, each represented in the model as a `lakekeeper_catalog_tag` object parented to its project. A [`tag_creator`](#project-tag-creator) creates definitions and becomes the definition's `ownership`, which — together with a project `security_admin` — allows updating it, deleting it, and delegating who may apply it. The directly-assignable `apply` grant lets a principal attach and detach that specific tag ("may apply *this* tag") without owning the definition.

Attaching a tag to a resource requires **both** `apply` on the tag definition **and** `manage_tags` on the target resource. Detaching requires the same pair, so a governance tag cannot be stripped from a resource with target-side rights alone.

## Inheritance

- **Top-Down-Inheritance**: Permissions in higher up entities are inherited to their children. For example if the `modify` privilege is granted on a `warehouse` for a principal, this principal is also able to `modify` any namespaces, including nesting ones, tables and views within it.
- **Bottom-Up-Inheritance**: Permissions on lower entities, for example tables, inherit basic navigational privileges to all higher layer principals. For example, if a user is granted the `select` privilege on table `ns1.ns2.table_1`, that user is implicitly granted limited list privileges on `ns1` and `ns2`. Only items in the direct path are presented to users. If `ns1.ns3` would exist as well, a list on `ns1` would only show `ns1.ns2`.

## Managed Access

Managed access is a feature designed to provide stricter control over access privileges within Lakekeeper. It is particularly useful for organizations that require a more restrictive access control model to ensure data security and compliance.

In some cases, the default ownership model, which grants all privileges to the creator of an object, can be too permissive. This can lead to situations where non-admin users unintentionally share data with unauthorized users by granting privileges outside the scope defined by administrators. Managed access addresses this concern by removing the `grant` privilege from owners and centralizing the management of access privileges.

With managed access, admin-like users can define access privileges on high-level container objects, such as warehouses or namespaces, and ensure that all child objects inherit these privileges. This approach prevents non-admin users from granting privileges that are not authorized by administrators, thereby reducing the risk of unintentional data sharing and enhancing overall security.

Managed access combines elements of Role-Based Access Control (RBAC) and Discretionary Access Control (DAC). While RBAC allows privileges to be assigned to roles and users, DAC assigns ownership to the creator of an object. By integrating managed access, Lakekeeper provides a balanced access control model that supports both self-service analytics and data democratization while maintaining strict security controls.

Managed access can be enabled or disabled for warehouses and namespaces using the UI or the `../managed-access` Endpoints. Managed access settings are inherited down the object hierarchy, meaning if managed access is enabled on a higher-level entity, it applies to all child entities within it.

### Moving namespaces under managed access

Moving a namespace requires `manage_grants` and `modify` on the namespace being moved, and `create` on the destination parent (or on the warehouse, when moving to the root). If the destination is under managed access, it also requires `manage_grants` there. Re-parenting is a grant-shaped operation rather than an ordinary write — every principal holding `select`, `write`, `modify`, or `describe` at the destination immediately gains it on the moved namespace and everything inside it, through inheritance and without an assignment being recorded. Requiring grant authority at the source means the move confers nothing you could not already have granted directly; requiring it at a managed destination stops a namespace being populated and granted somewhere permissive and then moved in, issuing grants in a managed subtree that you could never have issued there.

Two consequences are worth knowing:

- Managed access removes `manage_grants` from *owners*, so ownership alone does not let someone move a namespace out of a managed subtree — which is the point, since moving it out would restore their ability to grant on it. A principal **directly assigned** `manage_grants` on that namespace still holds it — the direct assignment is unaffected by managed access — and can move the namespace provided it also holds `modify` there; ownership supplies that, so an owner who was additionally granted `manage_grants` directly can still move out.
- `can_move` is the conjunction of `manage_grants` and `modify`, so it is strictly stronger than `can_delete`: anyone who may move a namespace may also delete it, but not the reverse. A `security_admin` without `modify` cannot restructure the hierarchy, and a principal granted only `modify` cannot either — moving needs both.

### Moving tables and views to another namespace

The same rule applies when a table, view or generic table is renamed into another namespace. You need `manage_grants` and `modify` on the table, view or generic table, and `create` on the destination namespace. If the destination namespace is under managed access, you also need `manage_grants` there. `manage_grants` can be granted directly or inherited from a parent; inside a managed-access namespace, ownership alone does not provide it. A rename that keeps the table, view or generic table in its namespace needs `modify` on it and `create` on its namespace.

## Best Practices

We recommend separating access to data from the ability to grant privileges. To achieve this, the `security_admin` and `data_admin` roles divide the responsibilities of the initial `project_admin`, who has the authority to perform tasks in both areas. This divides the work between people, and the [audit log](./logging.md) records every grant change, including those a `security_admin` makes for themselves.

### Roles with server access

A role can hold the server's `admin` or `operator`, and its members hold it too. Whoever manages the role's members therefore decides who administers the server: the project's `security_admin` and `project_admin`, and the role's owners. We recommend a dedicated management project for such roles, administered by server admins only. Its `role_creator` should be a server admin too, because a role's creator owns it. For a role synced from a role provider, the provider decides its members.

## OpenFGA in Production

When deploying OpenFGA in production environments, ensure you follow the [OpenFGA Production Checklist](https://openfga.dev/docs/best-practices/running-in-production).

Lakekeeper includes [Query Consistency](https://openfga.dev/docs/interacting/consistency) specifications with each authorization request to OpenFGA. For most operations, `MINIMIZE_LATENCY` consistency provides optimal performance while maintaining sufficient data consistency guarantees.

For medium to large-scale deployments, we strongly recommend enabling caching in OpenFGA and increasing the database connection pool limits. These optimizations significantly reduce database load and improve authorization latency. Configure the following environment variables in OpenFGA (written for version 1.14). You may increase the number of connections further if your database deployment can handle additional connections:

```sh
OPENFGA_DATASTORE_MAX_OPEN_CONNS=200
OPENFGA_DATASTORE_MAX_IDLE_CONNS=100
OPENFGA_CACHE_CONTROLLER_ENABLED=true
OPENFGA_CHECK_QUERY_CACHE_ENABLED=true
OPENFGA_CHECK_ITERATOR_CACHE_ENABLED=true
```

## Authenticating to OpenFGA with a token file

If OpenFGA runs with [OIDC authentication](https://openfga.dev/docs/getting-started/setup-openfga/configure-openfga#oidc), Lakekeeper can send a bearer token that another process keeps fresh in a file. Set `LAKEKEEPER__OPENFGA__TOKEN_FILE` to the path of the file. Lakekeeper then needs no long-lived secret for OpenFGA. Typical sources are:

- a Kubernetes projected service account token whose audience OpenFGA accepts;
- a SPIFFE JWT-SVID that a SPIFFE helper or agent writes to a file.

`LAKEKEEPER__OPENFGA__TOKEN_FILE` cannot be combined with `LAKEKEEPER__OPENFGA__API_KEY`, `LAKEKEEPER__OPENFGA__CLIENT_ID`, `LAKEKEEPER__OPENFGA__CLIENT_SECRET`, `LAKEKEEPER__OPENFGA__TOKEN_ENDPOINT`, `LAKEKEEPER__OPENFGA__SCOPE` or `LAKEKEEPER__OPENFGA__ALLOW_HTTP_TOKEN_ENDPOINT`. Lakekeeper does not start if one of them is set as well.

### How Lakekeeper reads the file

Lakekeeper reads the whole file, removes leading and trailing whitespace, and sends the rest as `Authorization: Bearer <token>`. The file must be a regular file (a symlink to one is fine), smaller than 64 KiB, UTF-8, and the token must be visible ASCII without spaces.

Lakekeeper reads the file again at the latest after `LAKEKEEPER__OPENFGA__TOKEN_FILE_REFRESH_INTERVAL` (ISO-8601 duration, default `PT60S`, at least `PT2S`). Choose an interval shorter than the time between the replacement of the token in the file and the expiry of the old token. If the token is a JWT whose `exp` comes before the end of the interval, Lakekeeper reads the file again before the JWT expires.

Lakekeeper decides from the shape of the token whether it reads `exp`:

- A token of exactly three parts separated by `.`, none of them empty, is a JWT, and its middle part must be an unpadded base64url-encoded JSON object. Lakekeeper reads its `exp` claim without checking the signature, and rounds a fractional `exp` down to whole seconds. A JWT without `exp` is read again within the interval. A JWT whose `exp` has passed counts as a failed read.
- Any other token is opaque, and Lakekeeper never reads claims from it. This includes a JWE with five parts. An opaque token is read again within the interval.
- A three-part token whose payload is not an unpadded base64url-encoded JSON object, or whose `exp` is not a positive number or rounds down to 0, counts as a failed read. Lakekeeper does not guess the lifetime of such a token, because it cannot see when the token expires.

If a read fails, Lakekeeper keeps the last token until its lifetime ends, and tries again meanwhile. The lifetime ends at the refresh interval after the read, or at the JWT's exp if that comes first. After that, requests to OpenFGA fail until a read succeeds.

Replace the file atomically: write the new token to a temporary file, then rename it over the old one. Kubernetes does this for projected volumes. When OpenFGA answers a request with `UNAUTHENTICATED`, Lakekeeper reads the file again before sending the next request. It waits at least one second after requesting the rejected token, and longer after repeated rejections.

### Startup

The file must hold a valid token when Lakekeeper starts. A missing or unreadable file, an expired JWT, or a three-part token that cannot be read as a JWT counts as a failed read. Lakekeeper tries up to three more times and then does not start. When each read fails at once, this takes about 7 to 14 seconds; a slow read can use up the 30-second limit for the first token, with fewer retries. If a sidecar writes the file, start the sidecar first, for example as a Kubernetes native sidecar (an init container with `restartPolicy: Always`). Give the sidecar a `startupProbe` that succeeds only once the token file exists and is not empty, so that Lakekeeper starts after the first token is written.

## Reconciling OpenFGA against the catalog

The Postgres catalog is the source of truth for *which objects exist* (projects, warehouses, namespaces, tables, views, generic tables, roles). OpenFGA stores the **structural hierarchy** between those objects plus all permissions (grants, ownership, role assignments). Under normal operation Lakekeeper keeps the two in sync on every API call.

Drift can still happen — for example after a backup/restore where Postgres and OpenFGA were snapshotted at different times, after pointing Lakekeeper at a fresh OpenFGA store, or after a rare bug. The `lakekeeper openfga reconcile` subcommand rebuilds the structural hierarchy in OpenFGA from the Postgres catalog.

```sh
# Add any hierarchy edges the catalog implies but OpenFGA is missing.
# Purely additive; never deletes. The default.
lakekeeper openfga reconcile --mode add-missing

# Same plus delete structural tuples the catalog contradicts.
lakekeeper openfga reconcile --mode add-and-delete-drift

# Show the diff without writing anything.
lakekeeper openfga reconcile --mode add-and-delete-drift --dry-run
```

### What reconcile touches

Reconcile only operates on the **structural** parts of the OpenFGA store: the parent/child edges between server, projects, warehouses, namespaces, tables, views, generic tables, and roles. Ownership tuples, grants, role assignments, bootstrap admin tuples, and authorization-model bookkeeping are left alone. Deactivated warehouses and everything in them count as part of the catalog.

With `--mode add-and-delete-drift`, reconcile deletes a structural tuple that does not match the catalog if at least one of its two objects exists in the catalog. A tuple whose two objects are both missing from the catalog stays, because reconcile has nothing to compare it with.

### Repairing tabulars renamed across namespaces

Earlier releases did not re-point a table, view, or generic table in OpenFGA when a rename moved it into a different namespace. The catalog moved it, but OpenFGA kept the edge to the namespace it came from, so principals granted on the *source* namespace kept access to it in its new location. Renames performed after the fix need no follow-up.

`--mode add-missing` does **not** repair this: the surviving edge is a surplus tuple, and the additive pass only adds the destination edge — leaving the tabular inheriting from both namespaces. Run the deleting mode once after upgrading:

```sh
lakekeeper openfga reconcile --mode add-and-delete-drift --dry-run
lakekeeper openfga reconcile --mode add-and-delete-drift
```

The report's delete count is two tuples per stale edge — one per direction — plus any other structural drift the same run retracts.

### Operational notes

- Run during a low-traffic window, when no objects are created, moved or deleted. Reconcile does **not** stop API writes; a change made during a run can leave wrong links until a later `--mode add-and-delete-drift` run.
- A Postgres advisory lock prevents two reconciles from running at once. The second invocation fails fast with the lock key in the error message; you can confirm a held lock with `SELECT * FROM pg_locks WHERE locktype = 'advisory'`.
- Use `--dry-run` first when you intend to delete drift.

## Switching to OpenFGA or replacing the store

OpenFGA can be enabled, or its store replaced, on an already-bootstrapped Lakekeeper. Reconcile rebuilds the **structural hierarchy** from the catalog — but the initial server `admin` / `operator` tuple, ownership records, grants, and role assignments are **not** stored in the catalog and cannot be reconstructed from it. Lakekeeper's `/management/v1/bootstrap` endpoint runs only once per catalog by design; the `lakekeeper reopen-bootstrap` CLI re-opens it for cases like this without touching `server_id`, catalog data, or existing OpenFGA tuples.

### Procedure

1. Stand up an OpenFGA deployment.
2. Configure Lakekeeper for OpenFGA (`LAKEKEEPER__AUTHZ_BACKEND=openfga` plus the `LAKEKEEPER__OPENFGA__*` settings).
3. Run `lakekeeper migrate` once. This installs the OpenFGA authorization model in the configured store.
4. Run `lakekeeper openfga reconcile --mode add-missing` to seed the structural hierarchy from the catalog into OpenFGA.
5. Re-open bootstrap and seed the initial admin/operator via the API:

    ```sh
    lakekeeper reopen-bootstrap --yes
    ```

    This flips `server.open_for_bootstrap` back to `true`. The `server_id` is preserved, so the hierarchy tuples written in step 4 remain valid.

6. Open the Lakekeeper UI and complete the bootstrap flow as the intended initial admin (or operator) — same path as a fresh deploy.
7. From that admin/operator account, recreate the role assignments and grants you need through the management API. If you exported tuples from the previous OpenFGA store, you can also selectively reimport them with the [fga CLI](https://github.com/openfga/cli) — reconcile leaves non-structural tuples alone.

Switching *away* from OpenFGA (for example to Cedar) is not covered by reconcile and generally requires a new Lakekeeper instance.

> Instance admins are useful as a parallel safety net while the OpenFGA store has no admin tuples: they can still manage projects, warehouses, namespaces, and tables. They do **not** confer data-plane access (`ReadData`, `WriteData`, view `Select`) and they **cannot** write to the OpenFGA permission-management endpoints — see [Instance Admins](./instance-admins.md).
