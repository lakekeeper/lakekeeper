# Recursive Soft-Deletion of Namespaces

Issue: lakekeeper/lakekeeper#1606
Date: 2026-12-25
Status: Proposed

## Intent

Dropping a namespace is the most destructive single operation in the catalog. In a soft-delete warehouse a mistaken drop should be recoverable for the warehouse's grace period, including a recursive drop of the whole subtree. Namespaces, views, tables and generic tables removed by one drop form one batch. The batch is restored together, or after the grace period it is hard-deleted and its data purged according to the recorded choices.

The design follows the tabular soft-deletion model: a `deleted_at` marks a row deleted, a partial uniqueness rule frees the name, a background task owns expiration, and authorization tuples are removed only at hard deletion.

## Goals

- In a soft-delete warehouse every namespace drop is recoverable until its captured expiration time: recursive drops and non-recursive drops of an empty namespace. The dropped subtree shares one deletion batch.
- A soft-deleted namespace disappears from list, load, lookup, create-conflict and parent checks. Its name is reusable immediately. Deleted namespace rows, their tabulars and their authorization tuples remain until hard deletion.
- `GET /management/v1/warehouse/{warehouse_id}/deleted-namespaces` lists recoverable namespaces with their expiration. `POST /management/v1/warehouse/{warehouse_id}/deleted-namespaces/undrop` takes namespace IDs and restores each requested namespace's whole batch.
- Undrop is all-or-nothing and fails with a conflict when a restored name is taken or the root's original parent is no longer the same live row. A requested namespace that is already live is a successful no-op, as for tabulars. Undrop cancels the batch expiration task.
- After the captured expiration, one background task hard-deletes the batch, prepares purges using the batch and each previously soft-deleted tabular's purge choice, and tears down authorization. It never removes non-empty storage directories. Task-control cancel acts as the batch undrop, and RunNow/RunAt run the hard delete early.
- `force` remains an immediate hard delete of the whole subtree, including any already soft-deleted child batches. Protected namespaces still require `force`. A non-force soft drop needs only namespace `Delete`; `ModifySoftDeletion` is required only for a `force` drop in a soft-delete warehouse and for running a namespace batch task early.
- Individual tabular soft deletion, undrop and expiration keep their current behavior outside namespace batches. Reconciliation keeps tuples for soft-deleted namespaces and tabulars until they are hard-deleted.

## Non-goals and anti-goals

- Restoring one member of a namespace batch. Undrop restores the whole batch; a namespace's children and tabulars cannot be restored one by one from that batch.
- Recursive physical deletion of a namespace directory. Namespace directories may be shared with a recreated namespace of the same path, so cleanup removes only empty directories.
- Undoing a force drop, a hard-warehouse drop, or a drop after expiration.
- Soft-deleting warehouses, tables or views in a hard-delete warehouse.
- Changing the tabular grace-period source. The batch captures `warehouse.tabular_delete_profile.expiration_seconds` at drop time, as tabular tasks do.
- A parent foreign key on `namespace`. The hierarchy remains path-based, with an explicit live filter. A batch records the root's parent ID for undrop validation.
- Changing warehouse hard deletion. `DELETE /warehouse/{id}?force=true` remains empty-only: soft-deleted namespace rows count as content until their batches expire.
- Recreating OpenFGA tuples for a soft-deleted entity during reconcile. Existing tuples are retained; the live additive pass keeps building from live rows.

## Constraints

- The namespace table is referenced by path-bearing foreign keys, grants, tags, views, statistics, caches and authorization code that currently assume every row is live. Each read path must state whether it sees live rows, deleted rows or both.
- Deleted namespace paths can repeat: a name can be dropped, recreated and dropped again. Only live `(warehouse_id, namespace_name)` is unique. Deleted rows are identified by `namespace_id`.
- Migration files named by a release tag are immutable. The schema changes go in new migrations after `20261205120000_view_version_default_namespace_index.sql`; SQLx metadata is regenerated, not edited.
- `lakekeeper` and `lakekeeper-storage-postgres` public items are the Lakekeeper Plus API. Additive enum variants and trait methods are breaking for exhaustive downstream matches and implementations.
- Public audit records are versioned. New actions and record shapes use the audit-format fragment and fixture workflow.

## Approaches

### Batch representation

1. **Dedicated `namespace_deletion_batch` table with batch columns on rows (chosen).** One row owns the batch expiration, purge flag, state and task ID. `namespace.deletion_batch_id` and `tabular.deletion_batch_id` join members to it. Undrop, listing and expiration all read one authoritative batch. It makes the expiry job one task per batch and keeps a batch alive if only part of its subtree is left.
2. **The root namespace row is the batch.** No new table: `batch_id = root namespace_id`, with expiration and purge on the root. This avoids a table but couples batch lifetime to a namespace row, makes the root special in every query, cannot express an expiring state without more root columns, and needs self-referential cleanup when a child batch outlives its root.
3. **A membership table plus archive tables for deleted rows.** Moving rows to archive tables keeps live tables small but breaks the existing `tabular.namespace_id` and grant foreign keys and forces every read to union two schemas. Rejected.

The batch table also gives a place to record the one task and its state without inferring them from a namespace ID.

### Expiration task

1. **A dedicated `namespace_expiration` queue and task keyed by batch (chosen).** One task hard-deletes a subtree and can enqueue many tabular purge tasks. It has its own worker count and can run long without occupying the tabular soft-deletion workers. The payload is empty or a format version; the batch row is authoritative.
2. **Reuse the `soft_deletion` queue.** Reuses configuration but forces a second payload type into a queue typed for `TabularExpirationPayload`, or an enum payload that changes existing queue semantics. A large subtree deletion would also delay ordinary tabular expirations.
3. **One task per namespace or tabular, with no batch task.** This mirrors today's tabulars but loses atomic subtree expiration, creates races between a namespace task and its children, and makes undrop cancel an unbounded set of tasks.

### Tabular membership

A `tabular.deletion_batch_id` marks active tabulars absorbed by the namespace drop. They have no individual soft-deletion task; the batch is their only expiration owner. A tabular that was already soft-deleted keeps its own task and has no batch ID. Giving batch tabulars individual tasks would let those tasks delete them before the namespace expires or while an undrop is restoring the batch.

### Name uniqueness and reads

Keep rows in place with a nullable deletion marker and add a partial unique index for live names. Rejecting archive tables is described above. Reads filter live rows by default; explicit deleted scopes are used only by the deleted list, undrop and expiry. Path-based grant and subtree queries add the same live filter.

## Detailed design

### Data model and migrations

Add two migrations in this order:

1. `20261225120000_namespace_soft_deletion.sql`
2. `20261225120100_namespace_soft_deletion_tasks.sql`

The first migration contains the batch, columns, constraints, indexes and trigger change:

```sql
CREATE TABLE namespace_deletion_batch (
    batch_id          uuid PRIMARY KEY DEFAULT uuid_generate_v1mc(),
    warehouse_id      uuid NOT NULL REFERENCES warehouse(warehouse_id),
    root_namespace_id uuid NOT NULL,
    root_parent_namespace_id uuid,
    deleted_at        timestamptz NOT NULL,
    expires_at        timestamptz NOT NULL,
    purge             boolean NOT NULL,
    state             text NOT NULL DEFAULT 'pending'
                      CHECK (state IN ('pending', 'expiring')),
    task_id           uuid,
    CHECK (expires_at >= deleted_at)
);
CREATE INDEX namespace_deletion_batch_due_idx
    ON namespace_deletion_batch (warehouse_id, state, expires_at);
CREATE UNIQUE INDEX namespace_deletion_batch_root_uq
    ON namespace_deletion_batch (warehouse_id, root_namespace_id);
-- root_parent_namespace_id is captured from the live parent at drop and has no FK:
-- the parent may be hard-deleted before this batch.

ALTER TABLE namespace
    ADD COLUMN deleted_at timestamptz,
    ADD COLUMN deletion_batch_id uuid
        REFERENCES namespace_deletion_batch(batch_id),
    ADD CONSTRAINT namespace_deleted_state_ck
        CHECK ((deleted_at IS NULL) = (deletion_batch_id IS NULL));

ALTER TABLE namespace DROP CONSTRAINT unique_namespace_per_warehouse;
CREATE UNIQUE INDEX namespace_live_name_uq
    ON namespace (warehouse_id, namespace_name) WHERE deleted_at IS NULL;
CREATE INDEX namespace_deleted_name_idx
    ON namespace (warehouse_id, deleted_at, namespace_id) WHERE deleted_at IS NOT NULL;
CREATE INDEX namespace_deletion_batch_idx
    ON namespace (deletion_batch_id) WHERE deletion_batch_id IS NOT NULL;

ALTER TABLE tabular
    ADD COLUMN deletion_batch_id uuid
        REFERENCES namespace_deletion_batch(batch_id),
    ADD CONSTRAINT tabular_batch_is_deleted_ck
        CHECK (deletion_batch_id IS NULL OR deleted_at IS NOT NULL);
CREATE INDEX tabular_deletion_batch_idx
    ON tabular (deletion_batch_id) WHERE deletion_batch_id IS NOT NULL;
```

`root_namespace_id` deliberately has no foreign key: the batch is inserted before member rows are updated, and a batch must survive until all its members are hard-deleted. The other batch references restrict deletion, so code must delete tabulars, then namespaces, then the batch. The unique path constraint `unique_warehouse_id_namespace_id_namespace_name` stays: it is the target of the tabular and grant path foreign keys and still unique because it includes `namespace_id`. Only the warehouse-wide name rule becomes partial.

Update the namespace update trigger so changes to `deleted_at` or `deletion_batch_id` also bump `updated_at` and `version`. This makes a stale optimistic update fail after a drop or undrop. New `deleted_at` and `deletion_batch_id` values are written explicitly from the batch; a row's `deleted_at` equals its batch's `deleted_at`. There is no database trigger for cross-table invariants such as “no live child of a deleted namespace”; the storage methods and their tests enforce them, with reads also filtering defensively.

The second migration adds the batch task entity. It recreates the `entity_type` enum in the style of `20260529000000_add_generic_table.sql`, adding the exact value `namespace-deletion-batch`:

```sql
ALTER TYPE entity_type RENAME TO entity_type_old;
CREATE TYPE entity_type AS ENUM (
    'table', 'view', 'project', 'warehouse',
    'namespace', 'role', 'user', 'server', 'generic-table',
    'namespace-deletion-batch'
);
ALTER TABLE task
    ALTER COLUMN entity_type TYPE entity_type USING entity_type::text::entity_type;
ALTER TABLE task_log
    ALTER COLUMN entity_type TYPE entity_type USING entity_type::text::entity_type;
DROP TYPE entity_type_old;
```

The existing `task_warehouse_id_check` and `task_log_warehouse_id_check` allow a warehouse ID only for `warehouse`, `table`, `view` and `generic-table`. Extend both to allow `namespace-deletion-batch`, and extend both entity checks:

```sql
-- task_warehouse_id_check and task_log_warehouse_id_check
CHECK (
    (entity_type = 'project' AND warehouse_id IS NULL)
    OR (entity_type IN ('warehouse', 'table', 'view', 'generic-table',
                        'namespace-deletion-batch')
        AND warehouse_id IS NOT NULL)
)

-- task_entity_check and task_log_entity_check
CHECK (
    (entity_type IN ('project', 'warehouse')
        AND entity_id IS NULL AND entity_name IS NULL)
    OR (entity_type IN ('table', 'view', 'generic-table')
        AND entity_id IS NOT NULL AND entity_name IS NOT NULL)
    OR (entity_type = 'namespace-deletion-batch'
        AND entity_id IS NOT NULL AND entity_name IS NULL)
)
```

A batch task stores `warehouse_id`, `entity_type = 'namespace-deletion-batch'`, `entity_id = batch_id`, and `entity_name = NULL`. No database enum change is made for API endpoints: `api_endpoints` is frozen and stored as text, with its test pinning exactly 189 legacy names. The new management endpoints add only `ManagementV1Endpoint` variants and append their stored names to `PINNED_STORED_NAMES`; they do not add `api_endpoints` values.

The `namespace` schema now admits duplicate deleted paths. Every existing query that resolves a namespace by path must add `deleted_at IS NULL`. Queries that list children, derive descendants by prefix, check `warehouse_has_namespaces`, calculate namespace statistics, list tabulars, search tabulars and serve grants must either filter live rows or by `namespace_id`. Deleted-only queries use `namespace_id`; no API looks up a deleted namespace by path. `warehouse_has_namespaces` and warehouse emptiness continue to count deleted rows, because recoverable namespaces make a warehouse non-empty. `active_tabulars` and statistics views exclude deleted namespaces as well as deleted tabulars.

`grant_assignment` path rows and their cascade triggers need no schema change: they reference `(warehouse_id, namespace_id, namespace_name)`, so duplicate deleted paths cannot match each other. Subtree grant reads that filter by name prefix must add `namespace.deleted_at IS NULL`; grant reads for a deleted namespace use its ID and the retained rows.

### Storage operations

Introduce an explicit namespace row scope in the store instead of changing existing lookups silently: live for catalog reads, a deleted-or-live scope for undrop lookup, and a deleted-only scope for listing. `resolve_namespace_by_id` in the management request path must choose the scope at the call site. Existing create, lookup, parent lock, move, protection, properties, list and grant paths use live.

**Soft drop.** This path runs in a soft-delete warehouse when `force=false`, for both recursive and non-recursive drops, and for recursive drops that previously returned `NamespaceDeleteNotAllowed`. Start one write transaction.

- Resolve and lock the target namespace as live. Lock its live subtree and active tabulars in a stable order. Soft-deleted child batches are not part of the new batch and their expiry may proceed; the new drop creates its own batch and does not lock those batch rows. Capture the root's live parent namespace ID as `root_parent_namespace_id` (NULL for a top-level namespace).
- A non-recursive drop requires no child namespace row of either state and no tabular row of either state. This preserves today's refusal of a namespace holding pending soft-deleted tabulars; those blockers need the recursive path.
- A recursive drop includes only live descendant namespaces. Already soft-deleted child namespaces stay in their own batches. Active tabulars under included namespaces join the batch. Already soft-deleted tabulars, including those under included namespaces, are left untouched and keep their own tasks, purge choices and future expiration; they are not restored by the namespace undrop.
- Refuse a protected namespace or protected live descendant as today. A protected row never takes this path; `force` is hard deletion.
- Do not refuse because an already soft-deleted tabular or a skipped child batch has a pending task. This is the case decision 2 permits. Do not cancel those tasks.
- Capture `now` in the transaction, compute `expires_at = now + expiration_seconds` from the warehouse profile, and insert the batch with `purge` from the request, `state='pending'` and the captured parent ID. Insert the namespace expiration task with `scheduled_for = expires_at`, entity type `namespace-deletion-batch`, entity ID `batch_id`, `warehouse_id`, and no entity name, and store its ID on the batch. Insertion is in the same transaction as the member updates; a failed task insert rolls the drop back.
- Set `deleted_at = batch.deleted_at` and `deletion_batch_id` on every included namespace and active tabular. No purge is queued, no task is cancelled, authorization is untouched and no directory is cleaned.
- Record cache changes for every namespace whose lookup or child listing changes, including the parent path and descendants. The cache key must include both the ID and ident entries, and a later hierarchy rebuild must see only live parents. The existing “record exact keys” test must be extended for a subtree, not just the root.
- Record the existing drop idempotency key with 204 in this transaction. Commit, emit the soft-delete audit event and return 204.

The transaction can use the current drop lock helper with its short statement timeout. Operations on an existing batch use one lock order everywhere: batch row first, then namespace rows by `(depth, namespace_id)`, then tabular rows by ID. A new soft drop has no existing batch until it inserts one after locking its subtree; no other session can reference that batch before commit.

**Force drop and hard warehouses.** Hard deletion keeps its current semantics but must understand batches. A force drop of a live namespace hard-deletes its entire subtree, including child namespace rows and batches that were already soft-deleted. It locks all involved batch rows first, cancels every namespace expiration task, and includes every batch's namespaces and tabulars. Batch tabulars follow the batch's `purge` flag; tabulars with their own prior soft-deletion task follow that task's payload, and a missing payload keeps files. Already soft-deleted child batches are never left behind or skipped. `NamespaceDropInfo` gains the namespace batch tasks and the purge choice of batched tabulars, or a parallel structure does, without changing existing fields that downstream code constructs. Delete tabulars before namespace rows so the path/ID cascades cannot bypass a chosen purge. Authz deletion and empty-directory cleanup remain immediate for force drops.

**List deleted namespaces.** Resolve the active warehouse and authorize its `ListDeletedNamespaces` action. Read namespace rows joined to pending batches with `expires_at > now()` and `state='pending'`, ordered by `(deleted_at DESC, namespace_id)`. The batch join supplies `deleted_at` and `expiration_date`. A row whose batch has expired is no longer recoverable even if its worker has not run, so it is omitted. Filter the page by the caller's authorization (below), fetching more database pages until the response page is full or the scan ends. The page token describes the database scan position, not the number of visible rows.

**Undrop.** The request is all-or-nothing, with live targets as no-ops. It follows the tabular undrop behavior: an unknown namespace ID is 404; a target already live is a successful no-op requiring its own `Undrop` permission; deleted targets are grouped by batch. Start by resolving all requested IDs in a read scope that includes live and deleted rows, without holding namespace locks, to obtain each target's state and batch ID. Then open the write transaction and lock the distinct batch rows first, ordered by `batch_id`. After the batches are locked, lock and re-validate the requested rows and every member row of those batches; a concurrent undrop or expiry may have changed a target since the first read. Missing targets, now-live no-ops and conflicting states are decided again at this point. For each batch with a deleted target:

- The batch must be `pending`, unexpired (`expires_at > now()`) and have an uncancelled expiration task. A batch in `expiring` or past its time returns 409 `NamespaceExpired`; the worker race is resolved by the batch row lock and state compare-and-set. An undrop that wins before expiry deletes the batch and task in its transaction, so the worker later finds no claim.
- Validate the root's original parent: a top-level root is unaffected. Otherwise the row at the root's stored parent path must be live and must have `namespace_id = batch.root_parent_namespace_id`. If that parent is absent, still deleted, moved, or replaced by a new namespace at the same path, return 409 `NamespaceAncestorNotLive`. A parent restored by another batch in the same request must be the same original row ID. Restoring a child by ID restores its whole batch, so restore and validate batches ancestor-first.
- Validate every restored name against live rows and against names already restored by this request. The partial unique index catches a concurrent create; map its unique violation to 409 `NamespaceNameTaken`. A deleted row from another batch with the same path is not a conflict.
- Clear `deleted_at` and `deletion_batch_id` on all namespace rows and batch tabulars, restore their tabulars' `deleted_at = NULL`, delete the batch and cancel its task. Already soft-deleted tabulars and child batches that were not in this batch stay deleted. Names are checked after simulated restore, so clearing cannot fail halfway.
- Record cache changes for every restored namespace and the parent. Write the idempotency record for the new endpoint with 204. Commit and emit the undrop event.

The undrop API authorizes against the batch root. A recursive drop needed only permission on the dropped root; allowing an undrop with permission on one child while restoring its parent and siblings would widen that. Listing uses the same batch-root rule, so a listed row is a row the caller can actually restore. `ListEverything` in the warehouse skips per-row decisions.

**Hard expiration.** The worker has two phases so a crash cannot commit data deletion before authorization cleanup is retryable.

1. Claim with a transaction: update the batch from `pending` to `expiring` only when `expires_at <= now()`. Returning no row means either the batch is gone (undrop won) or another attempt claimed it. In the latter case continue idempotently. Commit. This is a state compare-and-set; the task lease is not the only guard.
2. Read and delete authorization outside the transaction for every namespace in the batch, every tabular in the batch, and every previously soft-deleted tabular that will be swept (below). The entities still exist, so IDs can be reread after a crash. Deletion is idempotent; fail the task and retry on an authorization error.
3. In one transaction, lock the batch row first, then all member namespace and tabular rows by `(depth, namespace_id)` / ID. Build the set of batch namespaces. Also include any tabulars whose `namespace_id` is in that set but which are not in the batch: these are earlier soft-deleted tabulars whose foreign key would otherwise prevent deleting their namespace. This is the only point where their lifetime is taken over. Their own purge choice comes from their task payload; if it is absent, keep their files, matching the existing rule. Cancel those tasks. Batch tabulars use the batch `purge` flag. Clear `view_version.default_namespace_id` for every view version referring to a namespace being deleted. Queue tabular purge tasks for every tabular whose choice is purge. Delete tabulars first, then namespaces, then the batch. All of this commits or none does.
4. After commit, attempt empty-directory cleanup with the batch's namespace paths. It must never recurse into a non-empty directory. Table files are removed by the same tabular purge workers as today; a purge task may leave an empty namespace directory because it runs later. Have that worker attempt empty cleanup for the removed table's parent paths as it does for explicit tabular drops, so the last purge empties the batch directories.

The batch sweep deliberately shortens an earlier soft-deleted tabular's remaining recovery when its namespace expires first: the tabular's task remains in force until the ancestor's grace ends, and its purge choice is still honored. Its namespace row cannot be hard-deleted while the tabular exists. The alternative of delaying namespace hard deletion until every descendant tabular expires would let a table chosen for long retention keep a deleted namespace physically present and make the batch task wait indefinitely. Child namespace batches are not swept; their rows have no parent foreign key, expire on their own tasks, and become un-undroppable once their parent is gone.

If a table purge task and the batch both reach the same row, row locks decide. The loser reloads and sees the row or task gone and succeeds without deleting twice. Purge task creation and row deletion are in one transaction, so a crash cannot leave a deleted row without its queued purge.

**Other storage paths.**

- Create and move require live parents. A move updates only live descendant paths; a soft-deleted descendant keeps its old stored path and its deletion snapshot. Undrop then treats the old path's parent as missing unless a live namespace exists there, which is the conservative “ancestor not live” outcome. No deleted row is silently moved under a new path.
- Individually undropping a tabular requires its namespace and ancestors to be live. A batch tabular therefore cannot be undropped alone: the caller must undrop the namespace batch. The existing `undrop_tabulars` route returns a conflict explaining that the namespace is deleted. Active batch tabulars are not given individual tasks.
- Listing deleted tabulars includes batch tabulars. Their expiration date comes from `namespace_deletion_batch.expires_at` rather than a missing task. Individual tabular expiration for them is hidden because it is the batch's.
- Namespace protection, properties and tags are retained on deleted rows and restored unchanged. Protection blocks a non-force drop before any batch is written.
- View `loadView` resolves `view_version.default_namespace_id` through `get_default_namespace_ident`, using the live-only namespace lookup. While the default namespace is soft-deleted, the lookup returns no row and the view renders with `NamespaceIdent::empty()`; this is not an error and should not be logged as a missing row. The stored `default_namespace_id` stays on the version, so the original ident returns after undrop. Hard deletion clears `view_version.default_namespace_id`, as the hard-drop path does.
- Cache recording follows the same rule as drop: every changed namespace ID and path and the relevant parent are recorded. Reads that rebuild a hierarchy from a cached child must reject a deleted parent instead of resurrecting a partial path.

### Task and worker

Use a new registered queue `namespace_expiration` with `NamespaceExpirationQueueConfig`, worker count from `LAKEKEEPER__TASK_NAMESPACE_EXPIRATION_WORKERS` defaulting to 2, exposed through the existing task queue configuration machinery. The task is `NamespaceExpirationTask` with `TaskEntity::NamespaceDeletionBatch`, entity ID `batch_id`, and no entity name. The payload carries only a format version; batch state, expiration, purge and task ID are read from the batch row. The queue has no user scheduling and, like soft deletion, user-configurable worker capacity.

Scheduling happens in the drop transaction with `scheduled_for = expires_at`. The worker first refuses to run early by checking the time and state in the same update. Claiming sets `expiring` and commits before any external call. Retries after a crash resume from the batch state:

- Batch gone: success. This covers a completed expiry or an undrop that won.
- `pending` and due: claim and continue.
- `expiring`: repeat authorization cleanup and the final transaction. Locks and missing-row checks make both idempotent.

Authorization failures fail the task for the framework's normal retry; they must not proceed to delete rows. Permanent problems such as malformed data should log with the batch and warehouse and keep failing visibly rather than dropping data without teardown. Expiry never deletes a non-empty directory and never purges a tabular whose recorded choice is keep. Namespace row deletion and batch deletion happen after tabular rows in the same transaction. `task` uniqueness already allows one live task per entity; the state compare-and-set is a second guard if leases are lost.

### Task-control APIs

Namespace batch tasks use the existing task list, details and control routes and mirror tabular soft-deletion task behavior where the operation has an entity to restore.

- **Entity representation.** The stored task remains `entity_type = 'namespace-deletion-batch'`, `entity_id = batch_id`, `warehouse_id`, and no entity name. `ResolvedTaskEntity` gets `NamespaceDeletionBatch(NamespaceDeletionBatchNamed)`, containing `warehouse_id`, `batch_id`, `root_namespace_id` and the root's current namespace path, resolved from the batch in a deleted-inclusive scope. Task details and list rows show the batch tied to its root namespace; the batch ID is not a catalog object and is never accepted as a namespace ID.
- **Filters.** `WarehouseTaskEntityFilter` gets `Namespace { namespace_id }`. It matches namespace batch tasks whose `root_namespace_id` is that ID. Filtering by a child namespace ID does not match its ancestor's batch task. Resolving the filter uses a deleted-or-live namespace lookup, because the root is deleted while its task is scheduled.
- **Task permissions.** Existing warehouse task-list and task-control permissions still apply. Reading a batch task also requires namespace `GetMetadata` on its root (or warehouse `ListEverything`); listing a warehouse's tasks does not reveal batch roots the caller cannot see. A deleted root is authorized by its retained tuples. Missing roots behave as missing tasks.
- **Cancel becomes undrop.** `ControlTaskAction::Cancel` on a scheduled namespace batch task is not a plain task cancellation. It requires namespace `Undrop` on the batch root in addition to task-control permission, then performs the same all-or-nothing undrop transaction as the undrop route: lock the batch first, revalidate pending/unexpired state and original-parent/name conflicts, restore all batch members, delete the batch, and cancel the task. It emits the undrop event. A cancel that cannot undrop (for example the name is now taken) fails the control request with the undrop conflict and leaves the task untouched; it must never cancel the task and leave a recoverable batch without an expiration owner. An already-live target is not applicable because the task is gone.
- **RunNow and RunAt run early.** `RunNow` and `RunAt` on a scheduled batch task require warehouse `ModifySoftDeletion`, like running a tabular soft-deletion task early. In one transaction they set the task's `scheduled_for` and the batch's `expires_at` to the requested time, after locking the batch first. `RunNow` uses the current time. A `RunAt` after the current `expires_at` is refused before any task moves, so task control can shorten grace but not extend it. Once `expires_at` is reached the batch is expired for listing and undrop, and the worker claims it normally.
- **No stranded batch.** A task cancel is always executed as the batch undrop; there is no path that cancels the task row alone. RunNow/RunAt update the task and batch in one transaction. The worker claims with the batch state compare-and-set, and retries an `expiring` batch after a lost lease. In addition, the queue's poll/repair step selects due `pending` or `expiring` batches whose task is terminal or missing, resets or re-enqueues that task, and logs the batch; a task framework terminal failure, lost task row, or worker crash therefore cannot leave a batch permanently unexpired. A `Stop` keeps the normal paused-task semantics and leaves the batch's expiration date in place until the task is resumed.
- **Locking.** Control actions resolve the batch ID from the task without holding member locks, then lock the batch row first, task row second, and member rows third. Mixed control requests apply the same batch-first ordering for their batch tasks. A conflicting worker attempt waits or fails with the normal bounded lock error; neither path holds a member lock while waiting for a batch lock.

### Authorization and OpenFGA

Add model version 4.18, updating `crates/authz-openfga/src/migration.rs` and adding `authz/openfga/v4.18/schema.json` (through the repository's `just update-openfga` flow and validated with `just test-openfga`). The additions are backward compatible and need no tuple migration:

- warehouse `can_list_deleted_namespaces` computed from `can_get_metadata`, mirroring `can_list_deleted_tabulars`.
- namespace `can_undrop` computed from `modify_effective`, mirroring the tabular `can_undrop`.
- No new tuple type and no tuple writes at drop. Existing namespace, tabular and grant tuples stay for undrop and for authorization of the deleted entity by ID.

Map `CatalogWarehouseAction::ListDeletedNamespaces` to `CanListDeletedNamespaces`, and new namespace actions `SoftDelete` and `Undrop` to `CanDelete` and `CanUndrop`. Update every exhaustive match, action kind, API relation mapping and action descriptor.

Drop authorization changes as follows. Resolve the namespace live and authorize `Delete` as today. In a soft warehouse with `force=true`, also require warehouse `ModifySoftDeletion`. In a soft warehouse with `force=false`, neither recursive nor non-recursive drop needs that warehouse action. A hard warehouse needs no change. The audit context is decided after the warehouse profile is known: the handler returns a `DecidedAuthorization` switching the action to `SoftDelete` when it will take the soft path, and leaves `Delete` for hard/force. The authorization relation is `CanDelete` in both cases. This follows the rule against mutating an event context's action directly.

List authorization first requires warehouse `ListDeletedNamespaces` in an active usable warehouse. A caller with warehouse `ListEverything` sees all matching deleted rows. Otherwise each row is admitted only if the caller has `Undrop` on its batch root. Denied rows are omitted; the caller gets an empty page rather than a forbidden row. Undrop requires `Undrop` on every distinct batch root for deleted targets and on each already-live target, before any mutation, and resolves missing or hidden targets before forbidden ones as the tabular undrop path does. A child grant alone does not authorize restoring its parent.

Deferred teardown uses the existing authorizer delete methods for namespaces and the three tabular kinds. Force drops still delete immediately. Soft expiration deletes only at expiry, after phase 1 and before phase 3, with retry on failure as described above. Orphaned tuples are never reused because restored entities keep their IDs and new entities get new IDs; removing them at expiry is still required to avoid leaks and to make retries visible.

Subtree grant queries filter out deleted namespaces. Retained grant rows for a deleted namespace remain addressable by its ID for undrop authorization through OpenFGA, but a live namespace with the same path must not inherit them. New OpenFGA relations do not grant access to normalized paths, tabs or tables.

**Reconciliation with OpenFGA.** `reconcile_hierarchy_tuples_from_catalog` currently builds `CatalogIndex` from live namespace and tabular lists, so it would see tuples anchored to soft-deleted rows as drift and delete them before their batch expires. That would make undrop lose inherited grants and break authorization for deleted IDs. The snapshot becomes deletion-aware:

- Add `CatalogStore` inputs for a deleted-inclusive hierarchy snapshot: scopes or methods for `list_namespaces` and `list_tabulars` that return both live and soft-deleted rows, including each namespace's stored parent identity (`root_parent_namespace_id` for batch roots and parent-in-batch membership for descendants). Keep the existing live list methods for API callers. The SQL must not use the live path lookup that fails on duplicate deleted generations.
- `CatalogIndex` records the IDs of soft-deleted namespaces, tables, views and generic tables alongside the live hierarchy. Existence checks use the union, so a tuple whose target is soft-deleted is not a missing edge.
- The drift deletion pass skips structural tuples anchored to a soft-deleted entity. Their parent cannot be derived unambiguously from a path that may have several deleted generations, and their exact current edge is intentionally frozen until hard deletion. It still deletes tuples whose anchor is absent from the union (hard-deleted) and tuples whose live target no longer exists and is not soft-deleted. The additive pass keeps using only live rows; it does not recreate parent edges for deleted entities from ambiguous paths. Retained tuples plus the undrop transaction restore inheritance without reconcile writes.
- When a batch hard-deletes its members, its transaction removes the rows; the next reconcile sees the anchors absent and may delete any remaining tuples. The expiry worker itself still tears them down as part of the normal path.

Tests add a soft-deleted namespace, table and view with existing hierarchy tuples, run reconcile in `AddMissingAndDeleteDrift` mode and assert no structural tuple is removed and the report counts no drift for them. Undrop then runs inherited authorization checks successfully without new tuples. After hard deletion, reconcile removes the tuples. A path recreated with a new namespace ID must not inherit the old tuple or cause the old deleted row's tuples to be reported as drift.

### Management API

Routes below the existing management prefix:

- `GET /management/v1/warehouse/{warehouse_id}/deleted-namespaces`
  - Query type `ListDeletedNamespacesQuery` with camelCase `page_token` and `page_size`, default 100; no namespace filter (deleted paths are ambiguous).
  - Response `ListDeletedNamespacesResponse { namespaces: Vec<DeletedNamespaceResponse>, next_page_token: Option<String> }`, kebab-case fields.
  - `DeletedNamespaceResponse { id, namespace, warehouse_id, created_at, deleted_at, expiration_date, protected }`. `namespace` is the path array, `id` is the namespace ID used for undrop. Only recoverable pending batches with `expires_at > now()` appear. `expiration_date` is `batch.expires_at`.
- `POST /management/v1/warehouse/{warehouse_id}/deleted-namespaces/undrop`
  - Request `UndropNamespacesRequest { targets: Vec<NamespaceId> }`; empty targets is 204.
  - Success is 204 with no body, like tabular undrop; all targets and all their batches are restored atomically. A request naming any child restores its batch, including the batch root. A target that is already live (non-deleted) is a successful no-op; a mixed request restores its deleted targets and ignores its live targets, with all mutations still atomic.
  - Errors use `ErrorModel`: 404 only when a requested ID does not exist; 403 when authorization refuses a hidden target; 409 when the batch is expired/expiring, a name is taken, or the original ancestor is no longer live; 503 when the batch lock cannot be acquired within the statement timeout. Suggested type codes are `NamespaceExpired`, `NamespaceNameTaken`, `NamespaceAncestorNotLive` and `NamespaceBusy`.

Listing and undrop are added to `ManagementV1Endpoint`, permission checks and OpenAPI. Their stored names are appended to `PINNED_STORED_NAMES`; `api_endpoints` is frozen and receives no new values. The new endpoint variants make old servers reject an unknown route/operation instead of silently applying a different one. Undrop records the idempotency key with its 204 in the same transaction as restoration. The existing drop endpoint's idempotency record is written for soft drops as described. A replay of either key after success returns 204 without touching rows.

### Audit and events

Add action variants so audit records distinguish the soft path and undrop from a hard drop:

- `CatalogNamespaceAction::SoftDelete { purge, recursive }`, authorized as `CanDelete`.
- `CatalogNamespaceAction::Undrop`, authorized as `CanUndrop`.
- `CatalogWarehouseAction::ListDeletedNamespaces`, authorized as `CanListDeletedNamespaces`.

The hard drop keeps `Delete`. Add the corresponding `CatalogNamespaceActionKind` and warehouse kind entries and exhaustive action descriptors. Update the stale description on `Delete` that says namespaces have no soft-deleted state.

Add record types under `service/events/types/` following the existing drop/undrop records:

- `SoftDeleteNamespaceEvent`: warehouse, root namespace ID and path, recursive, purge, batch ID, expiration time, and counts of namespaces and tabulars placed in the batch. It is emitted after commit with the `SoftDelete` action. No per-row list is needed; the batch ID and counts describe the operation without unbounded records.
- `DropNamespaceEvent` remains the hard-drop record, including force, recursive and purge as today.
- `UndropNamespacesEvent`: requested namespace IDs and the restored batch IDs/root paths, emitted after commit with the `Undrop` action. A batch task cancel through the task-control route emits the same undrop event in addition to the task-control audit record. RunNow/RunAt remain task-control actions; the expiry worker emits no second drop event.
- List uses the warehouse action context and its authorization record; it does not emit a row event.

These are audit-format additions: a new action name, new record type shapes and new context values. Add a fragment under `audit-format/unreleased/` describing the new actions and record shapes. Build fixtures from `action_descriptor()` and the handler's event actions, extend the audit corpus for new record shapes, and run the repository audit workflow rather than editing fixtures or `schema.json` by hand:

```sh
just update-audit-fixtures
just update-audit-schema
just test-audit-corpus
git add ... && git commit ...   # audit-format checks read HEAD
just check-audit-format
```

Use the vocabulary rule for any fixed-set context value. No fixed-set value beyond action names and existing deletion kind vocabulary is introduced; `purge`, `recursive` and IDs are data.

### Downstream and public API impact

List these under `## Downstream follow-up` in the implementing PR:

- New public store trait methods for batch creation, deleted listing, undrop, expiration claim/teardown, task-control transitions, deletion-aware reconcile snapshots and explicit namespace scopes. Any downstream implementation of these traits needs them.
- New variants on `CatalogNamespaceAction`, `CatalogWarehouseAction`, their kind enums, `TaskEntity`, `ResolvedTaskEntity` and `WarehouseTaskEntityFilter`; exhaustive matches in Plus need arms. `PINNED_STORED_NAMES` gains the two new endpoint names while the frozen `api_endpoints` list stays unchanged.
- New public queue/task/config types (`NamespaceExpirationTask`, `NamespaceExpirationQueueConfig`). Existing `SoftDeletionQueueConfig` and tabular payloads keep their wire shapes.
- New API request/response types, errors and route registration. `DeletedTabularResponse` keeps its shape but may now describe batch-managed tabulars, whose individual undrop returns a conflict. Task list/details/control gain batch entities, and reconciling callers must pass the deletion-aware snapshot.
- `NamespaceDropInfo`/`DroppedTabular` may gain parallel batch information; adding fields breaks struct literals. Prefer new types where possible.
- The new migration creates a core table, not an `ext_` table. The OpenFGA model moves to 4.18 and the namespace update trigger fires on deletion columns. Existing public behavior changes: recursive drops in soft warehouses return 204 and retain data unless forced.
- No changes to `lakekeeper-manifest`, maintenance rules or `lakekeeper-io`.

## Edge cases and resolutions

- **Undrop after the parent was hard-deleted by its own expiry or force drop.** The requested batch remains, but its root's original parent row is gone. Undrop returns 409 `NamespaceAncestorNotLive`; the batch still expires on its own task. Listing may show it until its expiration.
- **Undrop of a namespace that is already live.** A live target is a successful no-op and the request returns 204 after authorization. Unknown IDs are 404. A mixed request restores its deleted batches, leaves live targets unchanged, and is still all-or-nothing for the mutated batches.
- **Undrop after the parent was recreated with the same path.** Rejected with 409 `NamespaceAncestorNotLive`. The batch records the original parent namespace ID; a new namespace at the same path is a different row and is not the old ancestor. A top-level (depth 1) root is unaffected.
- **Undrop while expiry is running.** If undrop holds the batch first and is unexpired, it deletes the batch and cancels the task; the worker's claim finds nothing. If the worker claims first or the clock is past `expires_at`, undrop returns 409. No row can be half restored.
- **Undrop after `expires_at` but before a delayed worker runs.** Rejected with 409 `NamespaceExpired`. A late worker is a performance delay, not an extension of recoverability.
- **Name reused after a drop.** Creating a live namespace with the same path succeeds because the partial index ignores deleted rows. Undropping the old batch then conflicts with `NamespaceNameTaken`. Old and new namespaces are independent even though their path strings match; only the new live row is visible.
- **Repeated drops of the same path.** Each generation has its own IDs and batch. Deleted paths may repeat. Undrop by ID selects one generation; the live unique index prevents restoring two at once. A request containing conflicting batches is rejected as a whole.
- **Child tabular individually undropped from a batch.** Not allowed while the namespace is deleted; a child cannot be individually undropped from a batch. The caller undrops the namespace, which restores all batch tabulars. Tabulars soft-deleted before the batch are not in it and are never restored by the namespace undrop.
- **Tabular individually soft-deleted before a recursive drop.** It keeps its task, purge choice and deletion state and is not restored by undrop. If its namespace's batch expires first, it is swept and its task cancelled, honoring its purge choice. If its own task runs first, it is gone before the batch. Both race safely on row locks.
- **Child namespace individually soft-deleted before a recursive drop of its ancestor.** A non-force soft drop leaves it in its own batch. Ancestor undrop does not restore it. Ancestor expiry does not sweep its namespace rows or tabulars because neither is in the ancestor batch. Its own task owns expiration; once the ancestor is gone it can no longer be undropped. A force drop of the ancestor does hard-delete it with the whole subtree, using the child batch's purge flag and task cancellation.
- **Non-recursive drop with children or soft-deleted tabulars.** 409 `NamespaceNotEmpty`, as today. Use recursive for that case. The presence of only a previously soft-deleted tabular still blocks a non-recursive drop because the blocker needs batch treatment.
- **Empty namespace non-recursive drop in a soft warehouse.** Becomes a one-row batch, so undo is available without `recursive=true`. In a hard warehouse or with `force=true` it remains an immediate hard drop.
- **Force drop of a soft-deleted namespace or its live ancestor.** The drop route resolves live names only, so it cannot target a deleted ID directly. Undrop first, then force drop; or let expiry run. A force drop of a live ancestor hard-deletes the entire subtree, including every already soft-deleted child batch: it cancels their batch tasks, includes their tabulars, and honors each batch purge flag and prior per-tabular purge payload. No deleted child batch is skipped or left behind.
- **Protected namespace or descendant.** A non-force drop returns the existing protection conflict. A protected row is hard-dropped only with `force`, so protection and recovery are mutually exclusive unless protection is removed first. Recursive soft drop refuses if any included live descendant is protected.
- **View whose default namespace is deleted.** Soft delete keeps rows and the stored `view_version.default_namespace_id`. `get_default_namespace_ident` uses the live-only lookup, so `loadView` renders with the empty default namespace while it is deleted. Undrop makes the ident appear again; hard expiry clears the column before deleting namespaces, as the hard-drop path does.
- **Warehouse deletion with only soft-deleted namespaces.** Warehouse hard deletion is out of scope. Soft-deleted namespace rows count in `warehouse_has_namespaces`, so `DELETE /warehouse/{id}?force=true` stays empty-only and returns the non-empty error until the batches expire and their rows are hard-deleted, like soft-deleted tabulars today. No warehouse-delete path sweeps or cancels namespace batches.
- **Drop profile changes after drop.** The batch's `expires_at` is fixed at drop time and later warehouse profile changes affect only new drops. Only an explicit task-control RunNow/RunAt can move it earlier. Listing reports the current time, and undrop uses it.
- **Task-control cancel or early run.** Cancel acts as the batch undrop and refuses if undrop would conflict or if work has started; it never cancels the task alone. RunNow and RunAt update the task and batch expiration together and can only make the batch due earlier. A terminal task failure, lost task, or crash is repaired by the queue's batch recovery step, so no pending or expiring batch is left without a live task.
- **Reconcile while rows are soft-deleted.** Reconcile's deleted-inclusive snapshot knows the soft-deleted anchors, so `AddMissingAndDeleteDrift` does not delete their tuples. Undrop keeps inherited authorization without writing new tuples. Hard-deleted anchors remain drift and their tuples are removed.
- **Cache after drop or undrop.** All affected namespace IDs and paths plus the parent are recorded for eviction. A hierarchy rebuild cannot use a soft-deleted parent. Tests assert the exact recorded key set, including descendants, not only the root.
- **Concurrent create/undrop/drop for one name.** Create and undrop both rely on `namespace_live_name_uq`; one commits, the other maps 23505 to a conflict. A soft drop locks its live subtree and creates a new batch; a force drop locks every involved batch first. Undrop, expiry and task control lock the batch row first. Lock acquisition is bounded by the existing statement timeout and reports `NamespaceBusy`/503 rather than waiting indefinitely.
- **Concurrent expiry of a parent batch and child batch.** Expiry touches disjoint namespace rows and batches. Ancestor expiry removes no child rows because no parent FK exists; the child is simply no longer restorable. A force drop of the ancestor is different: it includes and cancels child batches. A swept older tabular is the only cross-batch row and is locked by both workers; the force drop locks all involved batches before members.
- **Idempotency.** Soft drop writes the existing drop endpoint idempotency entry atomically. A replay after the namespace disappeared returns 204. Undrop writes its own endpoint entry atomically; a replay returns 204. A repeated undrop without a replay key also returns 204 because live targets are no-ops, not conflicts.
- **Storage location reuse.** Expiry purges table files only through tabular purge tasks. Namespace cleanup removes empty directories, never recursively, so a recreated namespace or table sharing a prefix loses no data. A force purge retains today's explicit purge contract.

## Verification plan

Add Postgres tests as `db_test` cases in `crates/lakekeeper-storage-postgres/src/namespace.rs` (or a focused adjacent module) and service/integration tests under the existing files:

| Acceptance criterion | Tests |
| --- | --- |
| All drops in a soft warehouse are soft, subtree shares one batch, names free | Recursive and empty non-recursive drops create one pending batch; members share `deleted_at` and batch ID; batch captures `root_parent_namespace_id`; live lookups/list return not found; creating the same path succeeds; live unique conflicts still fail. |
| Deleted listing and undrop | Listing returns only pending unexpired batches with the stored expiration; undrop by root or child restores the whole batch including active tabulars; task is cancelled; names are live again; previously soft-deleted tabulars in the subtree stay deleted; live targets are 204 no-ops and unknown IDs are 404; mixed live/deleted requests apply only the deleted restores. |
| Undrop conflicts | Name taken by a new live namespace returns 409; deleted parent, missing parent, moved parent, or a recreated namespace at the same parent path returns 409 `NamespaceAncestorNotLive`; a depth 1 root is exempt; expired/expiring batch returns 409; request with two conflicting batches restores neither; request restoring parent and child batches succeeds only when the child's recorded parent ID is the restored parent row. |
| Expiration and purge | A due batch claims, tears down authz before final delete, hard-deletes members and swept blockers, queues purges according to batch and per-tabular choices, leaves keep data intact, clears view defaults, cancels swept tasks, and removes no non-empty directory. Retry after the claim and after the final transaction are idempotent. |
| Task-control APIs | Listing and detail resolve a batch task to its root namespace with deleted-inclusive lookup and enforce root permissions; Cancel restores the batch and cancels the task, fails without cancelling on name/parent conflict, and refuses once expiring; RunNow/RunAt move task and batch expiration together, refuse a later time, and require `ModifySoftDeletion`; stop/resume, lost-lease retry and terminal-task repair leave no stranded pending/expiring batch; batch-first lock order holds. |
| Reconcile and view default | Reconcile in delete-drift mode keeps tuples for soft-deleted namespaces/tables/views and removes them only after hard deletion; undrop restores inherited checks without tuple writes. `loadView` returns the empty default namespace while its default namespace is soft-deleted and the stored ident after undrop; hard delete clears it. |
| Force/protection/permissions | Force in a soft warehouse is an immediate hard delete and requires `ModifySoftDeletion`; non-force recursive requires only `Delete`; protected rows refuse non-force; hard warehouse behavior is unchanged. A force drop of a live ancestor includes previously soft-deleted child batches, cancels their tasks, and honors their purge choices. |
| Warehouse delete scope | `DELETE /warehouse/{id}?force=true` refuses while only soft-deleted namespace rows exist; expiry removes them and then allows deletion. No batch is cancelled or swept by warehouse deletion. |
| Schema, authorization, API and audit | Migration tests cover the recreated `entity_type` enum, both warehouse-id and entity checks, and no change to the frozen 189 `api_endpoints` names; new `ManagementV1Endpoint` names are appended to `PINNED_STORED_NAMES`. OpenFGA cases cover warehouse list, child without root undrop, `ListEverything`, hidden-row filtering and pagination. Management route/status tests and audit fixtures/corpus cover soft drop, undrop (including task-control cancel), hard drop and task controls. |

Extend `soft_deletion.rs`, `soft_deletion_skip.rs`, `openfga_soft_deletion_skip.rs`, `drop_recursive.rs`, `subtree_grant_ops.rs`, `namespace_ops.rs`, `openfga_drop_namespace.rs` and the task-control integration tests, and add namespace coverage to the audit corpus, OpenFGA model tests and reconciler tests in `crates/authz-openfga/src/reconcile.rs`. Test the existing deleted-tabular list/undrop against a batch tabular so its expiration display and conflict are pinned. Add a migration test that checks the task constraints accept only a batch entity with `warehouse_id` and null `entity_name`, that the enum round-trips under SQLx, and that the endpoint-name pin still contains exactly the 189 legacy values plus the new endpoint names.

Commands after changes:

```sh
just sqlx-prepare
just update-openfga && just test-openfga
just check-opa
cargo test -p lakekeeper-storage-postgres namespace
cargo test -p lakekeeper-authz-openfga
just unit-test
just test
just update-audit-fixtures
just update-audit-schema
just test-audit-corpus
# commit, then:
just check-audit-format
just check
```

The SQLx cache under `.sqlx/` is committed from `just sqlx-prepare`. Migration tests run against an empty database; all other Postgres tests use `#[lakekeeper_storage_postgres::db_test]`.

## Open questions and calls

No question requires a product decision before implementation. The following calls fill gaps left by the approved direction:

- **Undrop cutoff.** Reject at `expires_at` rather than waiting for the worker, so recoverability has one clock. Listing hides expired rows for the same reason.
- **Earlier soft-deleted tabulars at ancestor expiry.** Sweep them with their own purge choice when their namespace expires. Their task and choice govern until then. This avoids blocking namespace deletion on an unrelated long retention.
- **Batch authorization.** Undrop and listing decisions use the batch root, matching the root-level `Delete` used by recursive drops. Requiring every sibling permission would make a permitted root undrop depend on child grants.
- **Deleted-row moves.** Moves do not rewrite soft-deleted descendant paths. Undrop uses the path snapshot and reports ancestor not live if that path lost its parent.
- **Warehouse delete.** Out of scope: `DELETE /warehouse/{id}?force=true` remains empty-only and soft-deleted namespace rows count as content until expiry, like soft-deleted tabulars today.
- **Undrop original parent.** A batch remembers the root's original parent namespace ID. A recreated namespace at the same path is not the old ancestor and returns `NamespaceAncestorNotLive`. Depth 1 roots have no parent to compare.
- **Undrop of a live target.** Mirror `undrop_tabulars`: already-live targets are successful 204 no-ops; unknown IDs are 404; mixed requests remain atomic.
- **Force drop of a live ancestor.** Includes and hard-deletes already soft-deleted child batches, cancelling their tasks and honoring batch and prior tabular purge choices.
- **Task-control semantics.** Cancel is the batch undrop and requires namespace Undrop; RunNow/RunAt run early and require warehouse ModifySoftDeletion. RunAt cannot move later than the captured expiration. Batch tasks are exposed through the root namespace filter, and a queue repair step prevents terminal or lost tasks from stranding a batch.
- **Frozen endpoints.** `api_endpoints` stays frozen with 189 legacy names; the new endpoints are only `ManagementV1Endpoint` variants appended to `PINNED_STORED_NAMES`.
- **Reconcile and view loading.** Reconcile uses a deleted-inclusive snapshot and never treats tuples anchored to soft-deleted rows as drift. `get_default_namespace_ident` remains live-only, so a deleted view default renders empty until undrop; the stored ID stays until hard delete.
- **Locking.** Batch rows are locked first everywhere: undrop resolves IDs without locking, then locks batches, then revalidates and locks members; expiry and task control do the same. Force drop locks all involved batches before namespace and tabular rows.
- **Authz durability.** Expiry claims the batch before external deletes and deletes entity rows only after authz cleanup succeeds. Retries repeat cleanup; a completed final transaction makes later retries no-ops.

## Implementation phases

1. **Schema and SQLx.** Add the two migrations, partial index, batch columns/constraints (including `root_parent_namespace_id`), trigger update, recreated `entity_type` enum, task entity and warehouse-id checks. Do not change `api_endpoints`; add `ManagementV1Endpoint` names to the pinned list in Rust. Run `just sqlx-prepare`; add migration/db schema tests. Files: `crates/lakekeeper-storage-postgres/migrations/*`, `.sqlx/*`, endpoint pin test.
2. **Storage and cache.** Add batch model types and explicit namespace scopes; implement soft drop, deleted listing, undrop (including live no-ops and original-parent check), hard expiry and force/hard-delete integration in `crates/lakekeeper-storage-postgres/src/{namespace.rs,tabular/mod.rs,grant.rs}` and cache recording. Cover live filtering in stats, views (`get_default_namespace_ident`), search, grants, tag and warehouse checks. Files: storage crate plus `crates/lakekeeper/src/service/catalog_store/namespace_cache.rs` and storage traits.
3. **Task and worker.** Add `NamespaceExpirationTask`, queue registration/config/worker, two-phase expiry, purge queueing and cleanup, batch-task to root-namespace resolution, `ResolvedTaskEntity`/`WarehouseTaskEntityFilter` representation, cancel-as-undrop, RunNow/RunAt early scheduling and the orphaned-batch repair step. Files: `crates/lakekeeper/src/service/tasks/*`, `api/management/v1/tasks.rs`, server task registration/config, bin env docs.
4. **Authorization and OpenFGA.** Add model v4.18 relations, relations mapping, action variants/kind mappings, batch-root decisions, deferred teardown and the deleted-inclusive reconciliation snapshot/drift exclusion. Files: `crates/lakekeeper/src/service/authz/mod.rs`, `crates/authz-openfga/src/{migration.rs,relations.rs,reconcile.rs}`, `authz/openfga/v4.18/`, authz README.
5. **Management API and audit.** Add request/response types, handlers, per-item list filtering, undrop transaction, route and OpenAPI registration, `ManagementV1Endpoint` variants and pinned names, idempotency, new events and action contexts. Files: `crates/lakekeeper/src/api/management/v1/warehouse/*`, `api/management/mod.rs`, `api/endpoints.rs`, `service/events/*`.
6. **Tests, fixtures and docs.** Extend the listed integration files and db tests, update audit fixtures/schema/corpus/fragment, regenerate OpenAPI, and update namespace/deleted-tabular documentation. Run the command block above and record the `## Downstream follow-up` items in the PR.
