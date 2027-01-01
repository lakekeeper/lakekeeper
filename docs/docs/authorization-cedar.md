---
description: "Policy-as-code authorization for Lakekeeper Plus with Cedar: declarative policies with attribute conditions, evaluated without an external service."
---

# Authorization with Cedar { #authorization-with-cedar .lkp }

[Cedar](https://docs.cedarpolicy.com/) is a policy-based authorization system built into Lakekeeper Plus. You write policies in Cedar's policy language, and Lakekeeper decides every request from them without an external service.

<a href="../api/lakekeeper.cedarschema" download class="md-button md-button--primary">
  :material-download: Download Cedar Schema
</a>

The schema lists every entity, action and attribute that your policies can use. You can also download it from the Lakekeeper UI or from the `/management/v1/permissions/cedar/schema` endpoint. Lakekeeper keeps the names in the schema stable, so the policies you have written keep working when you upgrade. When a release has to change what an existing policy allows, its release notes say so.

Check the [Authorization Configuration](./configuration.md#authorization) for configuration options.

Lakekeeper Plus also keeps [grants](./grants.md), which you hand out at runtime in the console or through the Grants API. Grants take effect through policies: the [predefined policies](#predefined-policies) turn them into access inside projects, and your own policies can read them as `resource.principal_privileges`. The first user gets access from a policy in your policy files, or as an [instance admin](./instance-admins.md) named in the server configuration.

## Interactive Tour

Click through the Lakekeeper Plus console: define a tag, tag a table and its columns, then write one Cedar policy that follows the tag. Click the highlighted spot or use the arrow keys.

<iframe src="https://vakamo.com/tour/tag-policies/index.html" title="Lakekeeper Plus interactive tour: tag-driven Cedar policies" style="width:100%;aspect-ratio:16/10;border:0;border-radius:8px" loading="lazy"></iframe>

## How it Works

Lakekeeper asks Cedar whether a request is allowed. Each question has three parts:

1. **Principal**: Who sends the request. Example: `Lakekeeper::User::"oidc~peter"`, where the prefix "oidc~" marks a user from the OIDC identity provider
1. **Action**: The operation. Example: `Lakekeeper::Action::"CommitTable"`
1. **Resource**: The object of the action. Example: the `transactions` table in namespace `finance` (`Lakekeeper::Table::<warehouse-id>/<table-id>`)

Cedar decides from four inputs:

1. **Policies**: Say which principals may perform which actions on which resources. You provide them as files (`LAKEKEEPER__CEDAR__POLICY_SOURCES__LOCAL_FILES`) or Kubernetes ConfigMaps (`LAKEKEEPER__CEDAR__POLICY_SOURCES__K8S_CM`); this page calls them the server policies. A project or warehouse can also keep stored policies in the catalog, see [Cedar Policy Actions](#cedar-policy-actions). See [Policy Examples](#policy-examples).
1. **Entities**: The objects of the request with their attributes, such as a table with its name, warehouse, namespace and properties. Lakekeeper provides them for each decision, together with the user's roles. You can also provide users and roles yourself, see [External Entity Management](#external-entity-management).
1. **Context**: Details of the request that belong to an action. For example, `table_properties_updates` is available when Cedar decides `Lakekeeper::Action::"CommitTable"`.
1. **Schema**: Defines the entity types, actions and attributes. Lakekeeper uses the built-in schema that you can download above. You can customize it with the `LAKEKEEPER__CEDAR__SCHEMA_*` environment variables, which we recommend only for advanced use cases.

A policy can decide by the user's roles, as [Role Matching](#role-matching-with-project_roles) shows, and by attributes of the object, such as its properties or the [governance tags](#tag-based-access-control) in effect on it. Generic (non-Iceberg) tables have their own `Lakekeeper::GenericTable` entity and action groups, used like the `Table` ones.

A policy can fail on a single request, for example when it reads an attribute that the object does not have. A `permit` that fails grants nothing, and a `forbid` that fails denies the request. The server log names the policy, so that you can correct it, usually with a `has` check around the attribute it reads.

Most deployments only need to configure `LAKEKEEPER__CEDAR__POLICY_SOURCES__*` and optionally `LAKEKEEPER__OPENID_ROLES_CLAIM` if role information is available in user tokens.

## Your first policies

Start with one policy that gives your own user full access, then replace it with narrower policies:

```cedar
permit (
    principal == Lakekeeper::User::"oidc~<user-id>", // Add user name in comment for documentation
    action,
    resource
);
```

Put the policy in a file and name the file in `LAKEKEEPER__CEDAR__POLICY_SOURCES__LOCAL_FILES`, see [Authorization Configuration](./configuration.md#authorization). The other way to get the first access is an [instance admin](./instance-admins.md) named in the server configuration.

To give access to a group from your identity provider, see the [policy example](#policy-example) under Role Matching. [Policy Examples](#policy-examples) shows more patterns.

## Role Matching with `project_roles`

Every `Lakekeeper::User` entity carries `project_roles`, the set of roles that the user holds:

```
principal.project_roles  →  Set<{provider_id: String, source_id: String}>
```

A policy tests it with `principal.project_roles.contains({provider_id: "oidc", source_id: "admins"})`. This page calls that test the flat form.

Lakekeeper fills the set from the token (when `LAKEKEEPER__OPENID_ROLES_CLAIM` is configured), from configured role providers such as LDAP, from [admission gates](./admission.md), which can give a user roles before a request is handled, and from [roles managed in Lakekeeper](#roles-managed-in-lakekeeper), including every role they are nested in. In external entity mode (`EXTERNALLY_MANAGED_USER_AND_ROLES=true`) you fill it yourself in the entity JSON file.

Which roles the set holds depends on the action. At an action inside a project it holds the user's roles in the project of the object. At a server action, which is an action on the server itself such as creating a project or managing users, it holds only the user's groups, which are the roles that come from outside Lakekeeper. See [Role scope at server actions](#role-scope-at-server-actions).

The `Lakekeeper::User` entity has these attributes for policies:

| Attribute                      | Example value                                  | Description |
|--------------------------------|------------------------------------------------|-----|
| `provider_id`                  | `"oidc"`                                       | Authentication provider of the user |
| `source_id`                    | `"2f268e8b-8cc1-4edd-a9df-87d69f7e9deb"`       | User's ID within the provider |
| `project_roles`   | `[{provider_id: "oidc", source_id: "admins"}]` | The user's roles, as described above |
| `global_role_ids` | `["admins", "developers"]`                     | The role names without their provider. See the next section |
| `email`           | `"user@example.com"  `                          | Optional. Comes from the authentication token. Two users can have the same email |

### When to use `project_roles` vs `global_role_ids` vs `principal in Role::...`

| Scenario                                                         | Recommended approach |
|------------------------------------------------------------------|-----------|
| Roles come from OIDC/token claims or a role provider (e.g. LDAP) | `principal.project_roles.contains({provider_id: "oidc", source_id: "my-group"})` |
| Directory group names are unique across all your providers       | `principal.global_role_ids.contains("my-group")` |
| Roles are managed in Lakekeeper                                  | `principal.project_roles.contains({provider_id: "lakekeeper", source_id: "analysts"})`, or `principal in Lakekeeper::Role::"<project-id>/lakekeeper~analysts"` for the role of one project. See [Roles managed in Lakekeeper](#roles-managed-in-lakekeeper) |
| Roles come from an external entities file                        | Either approach works; `project_roles` is simpler |

`project_roles` matches by provider and role name, without a project ID. `principal in Lakekeeper::Role::...` needs the project ID in the policy.

`global_role_ids` holds the names of your directory groups: the roles your identity and role providers assign (token claims, LDAP, Entra ID, Okta), without the provider. It makes policies shorter when those names are unique across your providers, for example with a single LDAP server. Roles managed in Lakekeeper are not in it. Enable it with `LAKEKEEPER__CEDAR__GLOBAL_ROLE_IDS_ENABLED=true`; when disabled the attribute is always an empty set.

### Roles managed in Lakekeeper

Roles that you create in the console or through the management API belong to the `lakekeeper` provider. You can assign users to a role and nest roles inside other roles. Adding a member gives that user the role's grants. With `LAKEKEEPER__CEDAR__EXTERNALLY_MANAGED_USER_AND_ROLES=true` the API creates no roles: declare every role in your entities file, see [External Entity Management](#external-entity-management).

At actions inside a project, a user holds every role they are assigned to and every role those are nested in, at any depth. Both ways of naming a role match these indirect members too:

```cedar
// The `analysts` role of the object's project (never at server actions).
principal.project_roles.contains({provider_id: "lakekeeper", source_id: "analysts"})

// The `analysts` role of one specific project.
principal in Lakekeeper::Role::"<project-id>/lakekeeper~analysts"
```

Things to know:

- Name a role by its `source_id`; the role's display name is not available to Cedar. The `source_id` is the role's id, unless you set a `source-id` together with `provider-id` when you created the role.
- A `source_id` names a role only together with its `provider_id`: `analysts` in `lakekeeper` and `analysts` in `ldap` are different roles. Wherever a policy reads a `source_id`, such as `resource.source_id` on a role action or `context.requested_source_id`, check the matching `provider_id` too.
- Changing a role's `source_id` changes its name in Cedar: policies that name the old `source_id` stop matching it.
- When a user acts as a role, by sending the `x-assume-role` header, the principal is that role. `principal in Lakekeeper::Role::"…"` still matches the roles it is nested in. A role has no `project_roles`: guard that read with `principal is Lakekeeper::User`, which limits the policy to users.

### Policy example

```cedar
// Grant namespace/table/view access to users whose token contains the
// "warehouse-1-admins" group from the OIDC provider.
permit (
    principal is Lakekeeper::User,
    action in
        [Lakekeeper::Action::"NamespaceActions",
         Lakekeeper::Action::"TableActions",
         Lakekeeper::Action::"ViewActions"],
    resource
)
when {
    resource.warehouse.name == "wh-1" &&
    principal.project_roles.contains(
        {provider_id: "oidc", source_id: "warehouse-1-admins"}
    )
};
```

The `provider_id` is the Authenticator ID configured in Lakekeeper, typically `"oidc"`. The `source_id` is the role or group name as it appears in the token claim, without a prefix.

To monitor role providers, see [Monitoring — Role Provider Metrics](./monitoring.md#role-provider-metrics).

To see which roles Lakekeeper resolves for each user, set `LAKEKEEPER__ROLE_PROVIDER_CHAIN__LOG_ROLE_ASSIGNMENTS=true` for a short time. Each request then emits an audit event that lists the user's roles. The event contains personal data, so switch it off after debugging. See [Logging — Operational Audit Events](./logging.md).

### Policy example — `global_role_ids`

This shorter form requires `LAKEKEEPER__CEDAR__GLOBAL_ROLE_IDS_ENABLED=true`.

```cedar
// Grant access to users who are members of the "data-engineers" group,
// regardless of which provider that group came from.
permit (
    principal is Lakekeeper::User,
    action in
        [Lakekeeper::Action::"NamespaceActions",
         Lakekeeper::Action::"TableActions",
         Lakekeeper::Action::"ViewActions"],
    resource
)
when {
    resource.warehouse.name == "my-warehouse" &&
    principal.global_role_ids.contains("data-engineers")
};
```

## Predefined policies

The predefined policies turn [grants](./grants.md) into access inside projects. They do not decide server actions; for those, load the [server grants](#server-grants) permits. The predefined policies are on by default, and `LAKEKEEPER__CEDAR__PREDEFINED_POLICIES_ENABLED=false` switches all of them off. A `forbid` of yours overrides them, as it overrides any `permit`.

A project or a warehouse can switch single predefined policies on or off for itself, see [Cedar Policy Actions](#cedar-policy-actions). A policy applies to a warehouse only when it is on for both the warehouse and its project. Policies for projects, tags and roles are switched per project only. If a project or warehouse has switched a predefined policy on or off, the predefined policies that a later release adds start switched off there.

The console and the management API list each predefined policy of a project or warehouse with its id, such as `predefined-grants-table-select`, a one-sentence description of what it allows, and whether it is on.

### What each privilege allows

A grant on an object reaches everything beneath it: server, project, warehouse, namespace, then tables, views and generic tables. A project grant also reaches the project's tags. A grant also makes the path to its object visible, see [Navigation from grants](#navigation-from-grants). A stronger privilege includes the weaker ones, see [How action groups are nested](#how-action-groups-are-nested).

| Privilege | Granted on | Reaches children | What it allows |
|---|---|---|---|
| `describe` | Every level | Yes | `<Level>DescribeActions`: see the object and its metadata, and list what is in it. On a tag, `ReadTag`. |
| `select` | Server down to table, view, generic table | Yes | `TableSelectActions`, `ViewSelectActions`, `GenericTableSelectActions`: read data and metadata. |
| `write` | Server down to table, view, generic table | Yes | `TableWriteActions`, `ViewWriteActions`, `GenericTableWriteActions`: read and write data, and commit any change, such as a table's schema or properties, or a view's definition. |
| `create` | Server, project, warehouse, namespace | Yes | Part of `<Level>CreateActions`: create warehouses, namespaces, tables, views and generic tables inside the object, and see the object and the warehouses and namespaces inside it. It does not show the tables, views and generic tables inside, not even the ones the holder created, nor tasks or endpoint statistics: grant `describe` for those. Grant `select` or `write` for storage credentials. |
| `manage` | Every level | Yes | `<Level>ManageActions`: full control of the object, including deleting it. It does not tag and does not administer grants or policies, see the notes below. On a warehouse it can restore tables from a backup. On a tag, full control of that tag. |
| `manage_tags` | Server down to table, view, generic table | Yes | `Manage<Level>Tags` and `<Level>DescribeActions` on warehouses, namespaces, tables (column tags too), views and generic tables. No data access. |
| `apply` | Tag | No | `TagApplyActions`: attach the tag, with any of its values, and remove it, and read the tag. |
| `restore_in_place` | Server down to table | Yes | Restore tables in place from their own backups, and see them. Also needs `write`: the commit a restore makes is checked as a write. |
| `manage_backup_storage` | Server, project, warehouse | Yes | See a warehouse and its backup configuration, choose where its backups are stored, and replace the credential of that storage. |
| `read_grants` | Every level | Yes | `Read<Level>Grants`: see who holds which privilege on the object, and nothing else. On a project also the subtree listing, which is everything one user or role holds in the project. On a warehouse or namespace the subtree listing is every grant at and under it. |
| `pass_grants` | Every level | No | Grant others a privilege the holder holds on the object, and `Read<Level>Grants` on it. |
| `manage_grants` | Every level | Yes | `<Level>GrantActions`: grant and revoke any privilege on the object without holding it, see who holds which privilege on it, and check what another user or role may do there. On a warehouse or namespace also the subtree listing and the subtree revoke, see [Clearing a subtree](./grants.md#clearing-a-subtree). On a project also the subtree listing and the project's roles. |
| `read_policies` | Project, warehouse | Project grant reaches its warehouses | List and read the scope's stored Cedar policies and which predefined policies are switched on there. On a warehouse also `UseWarehouse`. |
| `manage_policies` | Project, warehouse | Project grant reaches its warehouses | `ProjectCedarPolicyActions` or `WarehouseCedarPolicyActions`: read and write the scope's Cedar policies, and switch and reset its predefined policies. On a warehouse also `UseWarehouse`. |

Notes:

- **Tags**: Attaching or removing a tag needs `manage_tags` on the object and `apply` or `manage` on the tag; `manage` on the object does not tag. On a server or project, grant `describe` next to `manage_tags` so that the holder can list warehouses and tags. On a project or the server, `manage` alone lets the holder read the project's tag definitions. Together with `manage_tags` there, the holder can create tag definitions and manage every tag of the project.
- **Grants and policies**: `manage` does not administer them. Grant `read_grants`, `pass_grants`, `manage_grants`, `read_policies` or `manage_policies` for that. Only `manage_grants` lets the holder check what another user or role may do (`Introspect<Level>Authorization`), and that check runs every policy, including ones the holder cannot read.
- **`pass_grants`** counts only on the object it is granted on. The holder can grant others `describe`, `select`, `write`, `create` or `apply`, if the holder holds that privilege on the object. It never revokes, and never passes on `manage`, `manage_tags` or a grant or policy privilege. A `pass_grants` grant on the server has an effect only if one of your own policies reads it.
- **Moving** a namespace, table, view or generic table to another namespace needs `manage` and `manage_grants` on it, and `create` or `manage` on the destination. Renaming a table, view or generic table within its namespace needs `manage` on it and `create` or `manage` on the namespace; renaming a namespace is a move.
- **Skipping soft deletion**, such as a forced drop, needs `manage` on the warehouse, see [Skipping Soft Deletion](./concepts.md#skipping-soft-deletion).

### Navigation from grants

A user with a grant on a table, view, generic table, namespace or warehouse can find their way to it. They see the project, the warehouse and the namespaces above the object, and they can connect to the warehouse. They do not see the other objects next to it. This holds for grants that the user holds directly or through a role. Navigation gives no access to data.

`select` and `write` on a project, warehouse or namespace go further: the holder sees that object and everything inside it. Grant `describe` there too where the holder needs its tasks, endpoint statistics or soft-deleted tables.

These grants give no navigation: `read_grants`, `pass_grants`, `manage_grants`, `read_policies`, `manage_policies` and `manage_backup_storage`.

Three predefined policies decide navigation: `predefined-grants-project-navigate`, `predefined-grants-warehouse-navigate` and `predefined-grants-namespace-navigate`. They allow these actions:

- On a project: `GetProjectMetadata`, `ListWarehouses`, `IncludeProjectInList`
- On a warehouse: `UseWarehouse`, `ListNamespacesInWarehouse`, `GetWarehouseMetadata`, `GetConfig`, `IncludeWarehouseInList`
- On a namespace: `GetNamespaceMetadata`, `IncludeNamespaceInList`, `ListTables`, `ListViews`, `ListGenericTables`, `ListNamespacesInNamespace`

To turn navigation from grants off in a project or warehouse, switch these policies off there. A `forbid` on a table does not hide the namespaces, the warehouse and the project above it. To hide a namespace, warehouse or project, forbid `NamespaceActions`, `WarehouseActions` or `ProjectActions` on it. This hides the namespace and its listings; a table inside can still be loaded by name where a grant or `permit` allows it.

Your own policies can use this too: `context.principal_has_privilege_below` is `true` on a project, warehouse or namespace when the user holds such a grant on an object below it. It is available only in policies on the actions listed above.

### Roles and the project

Roles have no grants of their own. Access to a role comes from grants on its project or on the server.

- `describe`, `create`, `manage` or `manage_grants` on the project lets the holder read every role in it, with its members, and see which roles a user holds there (`ReadUserRoleAssignments`).
- `manage_grants` on the project also lets the holder create roles (`CreateRole`), list and search them, and check what another user or role may do on a role (`IntrospectRoleAuthorization`). On [roles managed in Lakekeeper](#roles-managed-in-lakekeeper) it adds and removes members, renames and deletes them. Changing a role's members changes who holds its grants.
- `manage_grants` on the project also deletes roles that come from identity and role providers.
- No predefined policy allows `AssumeRole` or `UpdateRoleSourceSystem`.

## Property-Based Access Control

Lakekeeper can read roles and users from the properties of tables, namespaces and views. You store an access control list as a property, and a Cedar policy grants access to the roles and users in it.

### How Properties Are Exposed to Cedar

Every Table, Namespace, View and GenericTable entity has a `properties` attribute of type `ResourceProperties`. It holds one Cedar tag per property key, and each of these holds a `ResourcePropertyValue` record:

```
type ResourcePropertyValue = {
    raw:            String,        // original value as stored
    roles:          Set<Role>,     // parsed Lakekeeper::Role entity references
    users:          Set<User>,     // parsed Lakekeeper::User entity references
    global_role_ids: Set<String>,  // source_id of each parsed role (requires GLOBAL_ROLE_IDS_ENABLED)
}
```

Properties are ordinary Iceberg table and namespace properties, so you set them with the tools you already use. For example, with Spark SQL:

```sql
-- Set access-control properties when creating a table
CREATE TABLE my_catalog.finance.transactions (
    id     BIGINT,
    amount DOUBLE,
    ts     TIMESTAMP
) USING iceberg
TBLPROPERTIES (
    'access-owners'  = '["role-full:oidc~data-admins", "user:oidc~alice@example.com"]',
    'access-readers' = '["role:analysts"]'
);

-- Or add/update them on an existing table
ALTER TABLE my_catalog.finance.transactions
SET TBLPROPERTIES (
    'access-readers' = '["role:analysts", "role-full:oidc~reporting-team"]'
);

-- Namespace properties work the same way
ALTER NAMESPACE my_catalog.finance
SET PROPERTIES (
    'access-readers' = '["role-full:oidc~finance-readers"]'
);
```

Lakekeeper parses a property into `roles` and `users` when its key starts with one of the prefixes in `LAKEKEEPER__CEDAR__PROPERTY_PARSE_PREFIXES`. The default prefixes are `access-` and `access_`; set the variable to `[]` to switch parsing off. Every other key has its value in `raw` and empty `roles` and `users`.

In a Cedar policy, read properties with Cedar's `hasTag` and `getTag`:

```cedar
// Check if a property key exists
resource.properties.hasTag("access-owners")

// Read the raw string value
resource.properties.getTag("access-owners").raw

// Check whether the requesting principal is in the allowed roles
principal in resource.properties.getTag("access-owners").roles

// Check whether the requesting principal is explicitly listed as an allowed user
principal in resource.properties.getTag("access-owners").users

// Check either roles or users
principal in resource.properties.getTag("access-owners").roles ||
principal in resource.properties.getTag("access-owners").users
```

A user is `in` a role of a property when they hold that role, whether it comes from token claims, a role provider or external entity definitions. A property cannot name a role managed in Lakekeeper.

### Access-Control Property Keys

A property whose key starts with a parse prefix is an access-control property. Its value must be a string that holds a JSON array of entity references:

| Format                                          | Description                |
|-------------------------------------------------|----------------------------|
| `role:<source-id>`                              | Short form — uses the default role provider. |
| `role-full:<provider>~<source-id>`              | Full form — provider name is explicit. Works with any configured role or identity provider. |
| `role-full:<project-id>/<provider>~<source-id>` | Full form with an explicit project scope. Useful in multi-project setups when referencing a role from a different project. |
| `user:<user-id>`                                | References a specific user by their identity-provider ID (e.g. `user:oidc~alice@example.com`). |

The `role:` short form uses a default provider: the configured role provider, such as LDAP, or without one the identity provider, if exactly one is registered. Where neither gives a single default, use the `role-full:` form.

For example:

```
'["role:analysts", "role-full:oidc~data-admins", "user:oidc~alice@example.com"]'
```

A single entry still needs the array. An empty array (`'[]'`) is valid and names nobody.

### Error Handling

When a request creates or changes an access-control property with a malformed value, Lakekeeper rejects the request with HTTP 400. A malformed value that is already stored does not block requests: the server logs a warning, and Cedar sees the property with the stored string in `raw` and with empty `roles` and `users`.

### Property-based `global_role_ids` matching

With `GLOBAL_ROLE_IDS_ENABLED`, a property value that names roles also exposes `global_role_ids`. A policy can then compare the roles in a property with the user's roles without their provider:

```cedar
// Grant read access when the user shares any role with the table's access_read tag.
// Works regardless of whether roles come from OIDC, LDAP, or any other provider.
permit (
    principal is Lakekeeper::User,
    action in [Lakekeeper::Action::"TableSelectActions"],
    resource is Lakekeeper::Table
)
when {
    resource.properties.hasTag("access_read") &&
    resource.properties.getTag("access_read").global_role_ids.containsAny(principal.global_role_ids)
};
```

## Tag-Based Access Control

[Governance tags](./tags.md) on warehouses, namespaces, tables, views and generic tables are visible to Cedar policies, so access can follow classification. For example, keep `pii` data from everyone outside a compliance role, or open a namespace to readers once it is tagged `published`.

### How Tags Are Exposed to Cedar

Every Warehouse, Namespace, Table, View and GenericTable entity carries a `governance_tags` attribute of type `ResourceTags`. This is a Cedar entity with one Cedar tag per governance tag in effect on the object, each holding a `TagValue` record:

```cedar
type TagValue = {
    value:     String,       // the value in effect, as applied; "" for a marker tag
    values:    Set<String>,  // every value this tag has on the object or above it
    inherited: Bool,         // whether `value` comes from a namespace or warehouse above
}
```

The tags are the object's [effective tags](./tags.md#effective-inherited-tags): its own tags plus those inherited from the namespaces and the warehouse above it. When one tag is applied at several levels, the nearest one wins. Column tags are not included.

Keys are the tag's name exactly as defined, upper and lower case included: a tag named `PII` matches `hasTag("PII")`, not `hasTag("pii")`. Values keep their upper and lower case too.

```cedar
// The object, or anything above it, is tagged pii
resource.governance_tags.hasTag("pii")

// The value in effect
resource.governance_tags.hasTag("sensitivity") &&
resource.governance_tags.getTag("sensitivity").value == "restricted"

// Applied to this object itself, not inherited
resource.governance_tags.hasTag("sensitivity") &&
!resource.governance_tags.getTag("sensitivity").inherited
```

Guard every `getTag` with `hasTag`: any key may be missing, and Cedar rejects a policy that reads a tag without checking for it first.

Whoever can change the tags on an object can change what a tag-based policy decides for it.  `UpdateTag` can rename a tag, which changes its key on every object that carries it. Moving an object to another namespace changes the tags it inherits, and a move needs no tag action.

### Rules a Lower Level Cannot Weaken

The nearest value wins, so a tag applied to a table replaces the value the table would inherit. If namespace `finance` is tagged `sensitivity=restricted` and a table inside it `sensitivity=public`, the table's `value` is `public`. Anyone allowed to tag that table could lift a restriction set on the namespace.

When a rule must hold whatever is applied further down, check `values` instead. It holds every value of the tag on the object and on every level above it, and a lower level cannot remove one:

```cedar
resource.governance_tags.hasTag("sensitivity") &&
resource.governance_tags.getTag("sensitivity").values.contains("restricted")
```

## User Identity Derivations

User derivations take parts of a user's identity (`source_id` or `provider_id`) with a regular expression and let policies read them. For example, a policy can give each user full access to the namespace that is named like their username.

### How It Works

Each derivation rule specifies:

- **`source`**: which identity field to match against — `source_id` (the user's subject in the IdP) or `provider_id` (e.g. `oidc`, `kubernetes`)
- **`pattern`**: a regex with [named capture groups](https://docs.rs/regex/latest/regex/#grouping-and-flags) (`(?<name>...)`)
- **`transform`** *(optional)*: a transformation applied to every captured value before it becomes a Cedar tag — `none` (default), `lowercase`, or `uppercase`

Every named group that matches a non-empty substring becomes a Cedar tag with a string value on the `UserDerivedAttributes` entity.

Cedar compares strings exactly, upper and lower case included. Use the `lowercase` transform so that policies can compare captured values with lowercase literals. Capture groups that need different transforms go into separate derivations.

### Configuration

Configure derivations under `LAKEKEEPER__CEDAR__USER_DERIVATIONS`. Each derivation has a name, which appears in error messages, and sets `source`, `pattern` and optionally `transform`:

```sh
# Extract "username" and "domain" from source_id (e.g. "Alice@Example.COM"),
# lowercased so policies can compare against known-case literals.
LAKEKEEPER__CEDAR__USER_DERIVATIONS__EMAIL_PARTS__SOURCE=source_id
LAKEKEEPER__CEDAR__USER_DERIVATIONS__EMAIL_PARTS__PATTERN=^(?<username>[^@]+)@(?<domain>.+)$
LAKEKEEPER__CEDAR__USER_DERIVATIONS__EMAIL_PARTS__TRANSFORM=lowercase

# Extract Kubernetes service account parts from source_id (no transform needed)
LAKEKEEPER__CEDAR__USER_DERIVATIONS__K8S_SA__SOURCE=source_id
LAKEKEEPER__CEDAR__USER_DERIVATIONS__K8S_SA__PATTERN=^system:serviceaccount:(?<namespace>[^:]+):(?<sa_name>.+)$
```

An invalid pattern stops the server at startup with an error that names the derivation.

### Accessing Derived Attributes in Policies

Policies read derived attributes from the user's optional `derived_attributes` field with `hasTag()` and `getTag()`:

```cedar
// Guard with `has` since derived_attributes is optional
principal has derived_attributes &&
principal.derived_attributes.hasTag("username") &&
principal.derived_attributes.getTag("username") == "alice"
```

### Examples with derived attributes

**Grant users full access to their personal namespace in the `dev` warehouse:**

The `source_id` of your users is an email, such as `Alice@Example.COM`, and a derivation with the `lowercase` transform extracts `username`. The policy lets each user perform any action on the namespace named like their username in the `dev` warehouse. Tables, views and child namespaces inside need their own policies:

```cedar
permit(
  principal is Lakekeeper::User,
  action,
  resource is Lakekeeper::Namespace
) when {
  resource.warehouse.name == "dev" &&
  principal has derived_attributes &&
  principal.derived_attributes.hasTag("username") &&
  resource.name == principal.derived_attributes.getTag("username")
};
```

## Policy Examples

These examples show common policy patterns. Unless noted otherwise, they assume one project and do not check the project. Warehouse names are unique only within a project.

??? example "Allow everything for everyone"
    ```cedar
    permit (
        principal,
        action,
        resource
    );
    ```

??? example "Allow everything for all users in a role/group"

    **Option 1 — using the full Role entity ID**

    The Role ID has the form `<project-id>/<provider_id>~<source_id>`. You can look it up in the Lakekeeper UI or via the management API.

    ```cedar
    permit (
        principal in Lakekeeper::Role::"my-project/oidc~data-engineers",
        action,
        resource
    );
    ```

    **Option 2 — using `project_roles`**
    `project_roles` matches by provider and role name, so you need no project ID. At server actions use this option. It matches groups only, see [Role scope at server actions](#role-scope-at-server-actions).

    ```cedar
    permit (
        principal is Lakekeeper::User,
        action,
        resource
    )
    when {
        principal.project_roles.contains(
            {provider_id: "oidc", source_id: "data-engineers"}
        )
    };
    ```

??? example "Basic server and project permissions for all authenticated users"
    ```cedar
    permit (
        principal,
        action in [
            Lakekeeper::Action::"ProjectDescribeActions", // Applies to all projects unless resource is restricted
        ],
        resource
    );
    ```

??? example "Read and write access to a namespace and all its contents (recursive)"
    ```cedar
    permit (
        principal == Lakekeeper::User::"oidc~<user-id>",
        action in [
            Lakekeeper::Action::"UseWarehouse",
            Lakekeeper::Action::"GetConfig",
            Lakekeeper::Action::"GetWarehouseMetadata",
            Lakekeeper::Action::"ListNamespacesInWarehouse",
            Lakekeeper::Action::"IncludeWarehouseInList"
        ],
        resource is Lakekeeper::Warehouse
    ) when { resource.name == "dev" };

    permit (
        principal == Lakekeeper::User::"oidc~<user-id>",
        action in
            [Lakekeeper::Action::"NamespaceManageActions",
            Lakekeeper::Action::"TableManageActions",
            Lakekeeper::Action::"ViewManageActions"],
        resource
    ) when {
        ( resource is Lakekeeper::Namespace && resource.warehouse.name == "dev" && ( resource.name == "finance.revenue" || resource.name like "finance.revenue.*" ) ) ||
        ( resource is Lakekeeper::Table && resource.warehouse.name == "dev" && ( resource.namespace.name == "finance.revenue" || resource.namespace.name like "finance.revenue.*" ) ) ||
        ( resource is Lakekeeper::View && resource.warehouse.name == "dev" && ( resource.namespace.name == "finance.revenue" || resource.namespace.name like "finance.revenue.*" ) )
    };
    ```

    The user reaches `finance.revenue` by its name. To let them browse to it from the warehouse, also permit `IncludeNamespaceInList` and `ListNamespacesInNamespace` on the namespace `finance`.

??? example "Read access to a warehouse and all its contents for a group"

    **Option 1 — full Role ID:**

    ```cedar
    permit (
        principal in Lakekeeper::Role::"my-project/oidc~warehouse-readers",
        action in
            [
                Lakekeeper::Action::"WarehouseDescribeActions",
                Lakekeeper::Action::"NamespaceDescribeActions",
                Lakekeeper::Action::"TableSelectActions",
                Lakekeeper::Action::"ViewSelectActions"
            ],
        resource
    ) when {
        (resource has warehouse && resource.warehouse.name == "dev") ||
        (resource is Lakekeeper::Warehouse && resource.name == "dev")
    };
    ```

    **Option 2 — `project_roles`, no project ID needed:**

    ```cedar
    permit (
        principal is Lakekeeper::User,
        action in
            [
                Lakekeeper::Action::"WarehouseDescribeActions",
                Lakekeeper::Action::"NamespaceDescribeActions",
                Lakekeeper::Action::"TableSelectActions",
                Lakekeeper::Action::"ViewSelectActions"
            ],
        resource
    ) when {
        principal.project_roles.contains({provider_id: "oidc", source_id: "warehouse-readers"}) &&
        ((resource has warehouse && resource.warehouse.name == "dev") ||
         (resource is Lakekeeper::Warehouse && resource.name == "dev"))
    };
    ```

??? example "ABAC: Role-based table access using static role membership"

    These policies give read and manage access to tables whose `access-role-*` property names a role of the requesting user.

    ```cedar
    @id("abac-role-based-access-marketing-select")
    @description("ABAC: Let the marketing-select role read tables whose access-role-select property is marketing")
    permit (
        principal in Lakekeeper::Role::"my-project/lakekeeper~marketing-select",
        action in Lakekeeper::Action::"TableSelectActions",
        resource is Lakekeeper::Table
    )
    when
    {
        resource.properties.hasTag("access-role-select") &&
        resource.properties.getTag("access-role-select").raw == "marketing"
    };

    @id("abac-role-based-access-marketing-manage")
    @description("ABAC: Allow Manage access to tables whose access-role-manage property is marketing, but prevent removing or changing that property")
    permit (
        principal in Lakekeeper::Role::"my-project/lakekeeper~marketing-manage",
        action in Lakekeeper::Action::"TableManageActions",
        resource is Lakekeeper::Table
    )
    when
    {
        resource.properties.hasTag("access-role-manage") &&
        resource.properties.getTag("access-role-manage").raw == "marketing"
    }
    unless
    {
        // Prevent users from removing or changing the access-role-manage property.
        action == Lakekeeper::Action::"CommitTable" &&
        (context.table_properties_removal.contains("access-role-manage") ||
         context.table_properties_updates.hasTag("access-role-manage"))
    };

    @id("abac-role-based-access-marketing-admin")
    @description("ABAC: Allow full Manage access (including changing the access-role-manage property) to marketing-admin role")
    permit (
        principal in Lakekeeper::Role::"my-project/lakekeeper~marketing-admin",
        action in Lakekeeper::Action::"TableManageActions",
        resource is Lakekeeper::Table
    )
    when
    {
        resource.properties.hasTag("access-role-manage") &&
        resource.properties.getTag("access-role-manage").raw == "marketing"
    };
    ```

??? example "ABAC: Access control lists stored directly in table properties"

    Each table carries its own access control list in the properties `access-owners` and `access-readers`.

    **Set the table properties:**
    ```
    access-owners  = ["role-full:oidc~data-admins", "user:oidc~alice@example.com"]
    access-readers = ["role:analysts", "role-full:oidc~reporting-team"]
    ```

    **Cedar policies**, which name no role:
    ```cedar
    @id("abac-property-acl-select")
    @description("Allow read access to any table where the principal is listed in the access-readers property")
    permit (
        principal,
        action in Lakekeeper::Action::"TableSelectActions",
        resource is Lakekeeper::Table
    )
    when
    {
        resource.properties.hasTag("access-readers") &&
        (principal in resource.properties.getTag("access-readers").roles ||
         principal in resource.properties.getTag("access-readers").users)
    };

    @id("abac-property-acl-modify")
    @description("Allow Manage access to any table where the principal is listed in the access-owners property")
    permit (
        principal,
        action in Lakekeeper::Action::"TableManageActions",
        resource is Lakekeeper::Table
    )
    when
    {
        resource.properties.hasTag("access-owners") &&
        (principal in resource.properties.getTag("access-owners").roles ||
         principal in resource.properties.getTag("access-owners").users)
    }
    unless
    {
        // Owners can modify the table but cannot change the access-control properties themselves.
        // Grant the marketing-admin role a separate policy if escalation is needed.
        action == Lakekeeper::Action::"CommitTable" &&
        (context.table_properties_removal.contains("access-owners") ||
         context.table_properties_removal.contains("access-readers") ||
         context.table_properties_updates.hasTag("access-owners") ||
         context.table_properties_updates.hasTag("access-readers"))
    };
    ```

??? example "ABAC: Namespace-level access control inherited by all tables"

    Put the access control lists on the namespace, and they apply to every table in it.

    **Set the namespace properties**:
    ```
    access-readers = ["role-full:oidc~finance-readers"]
    access-writers = ["role-full:oidc~finance-engineers"]
    ```

    **Cedar policies**:
    ```cedar
    @id("abac-namespace-acl-select")
    @description("Allow read access to tables when the namespace has access-readers listing the principal")
    permit (
        principal,
        action in Lakekeeper::Action::"TableSelectActions",
        resource is Lakekeeper::Table
    )
    when
    {
        resource.namespace.properties.hasTag("access-readers") &&
        (principal in resource.namespace.properties.getTag("access-readers").roles ||
         principal in resource.namespace.properties.getTag("access-readers").users)
    };
    ```

??? example "Recommended permissions for the OPA bridge user"
    ```cedar
    @id("opa-permissions")
    @description("Grant global permission read access to OPA user")
    permit (
        principal == Lakekeeper::User::"oidc~<opa-user-id>", // OPA service account
        action in [
            Lakekeeper::Action::"IntrospectServerAuthorization",
            Lakekeeper::Action::"IntrospectProjectAuthorization",
            Lakekeeper::Action::"IntrospectRoleAuthorization",
            Lakekeeper::Action::"WarehouseDescribeActions",
            Lakekeeper::Action::"IntrospectWarehouseAuthorization",
            Lakekeeper::Action::"NamespaceDescribeActions",
            Lakekeeper::Action::"IntrospectNamespaceAuthorization",
            Lakekeeper::Action::"TableDescribeActions",
            Lakekeeper::Action::"IntrospectTableAuthorization",
            Lakekeeper::Action::"ViewDescribeActions",
            Lakekeeper::Action::"IntrospectViewAuthorization",
        ],
        resource
    );
    ```

## Role scope at server actions

A user holds two kinds of role:

- **Groups** come from a directory (LDAP, Entra ID, Okta), from token claims, or from an [admission gate](./admission.md).
- **Lakekeeper roles** are roles managed in Lakekeeper and `system` roles.

Which of them a policy sees depends on the action:

- **Actions inside a project** (project, warehouse and below): every role the user holds in that object's project, groups and Lakekeeper roles, with every role those are nested in.
- **Server actions** (every action on `Lakekeeper::Server`, user management included): only the user's groups, in `project_roles` and `global_role_ids`. `principal in Lakekeeper::Role::"…"` matches no user there.

To give access at server actions, name a group with the flat form, or give the users [server grants](#server-grants).

### Name groups with the flat form

The flat form works at every action:

```cedar
permit (
  principal is Lakekeeper::User,
  action in [Lakekeeper::Action::"ListUsers", Lakekeeper::Action::"UpdateUsers", Lakekeeper::Action::"DeleteUsers"],
  resource is Lakekeeper::Server
)
when { principal.project_roles.contains({provider_id: "ldap", source_id: "user-admins"}) };
```

### Server grants

Grant a user a privilege on the server (see [Where you can grant](./grants.md#where-you-can-grant)), and load these five permits, one per privilege. No predefined policy decides server actions, so without these permits a server grant gives no access to server actions. Inside projects the [predefined policies](#predefined-policies) already count it. `principal_privileges.direct` holds the privileges granted on the object itself, and `.inherited` those granted above it:

```cedar
permit (principal, action in Lakekeeper::Action::"ServerDescribeActions", resource is Lakekeeper::Server)
when { resource.principal_privileges.direct.describe };

permit (principal, action in Lakekeeper::Action::"ServerCreateActions", resource is Lakekeeper::Server)
when { resource.principal_privileges.direct.create };

permit (principal, action in Lakekeeper::Action::"ServerManageActions", resource is Lakekeeper::Server)
when { resource.principal_privileges.direct.manage };

permit (principal, action in Lakekeeper::Action::"ServerGrantActions", resource is Lakekeeper::Server)
when { resource.principal_privileges.direct.manage_grants };

permit (principal, action == Lakekeeper::Action::"ReadServerGrants", resource is Lakekeeper::Server)
when { resource.principal_privileges.direct.read_grants };
```

Server grants go to users only. To give a team server access, name its group with the flat form above. If nobody can reach server administration yet, an identity from [`LAKEKEEPER__INSTANCE_ADMINS`](./instance-admins.md) can set the first grant.

### Forbid a group

A `forbid` on a group with an unconstrained `action` holds at every action, server actions included. It also stops its members from assuming a role:

```cedar
forbid (principal is Lakekeeper::User, action, resource)
when { principal.project_roles.contains({provider_id: "ldap", source_id: "contractors"}) };
```

If the `forbid` lists actions, add `AssumeRole` to the list.

### Fix a `forbid` that names a group by its `Role` id

A `forbid` that names a group by its `Role` id stops no user at server actions. When Lakekeeper loads or reloads its policies and such a `forbid` covers a server action, it refuses the policy file, and the log names the policy and shows the fix. On a reload, the policies loaded before stay in use, see [Policy and Entity Management](#policy-and-entity-management).

To fix the `forbid`, split it in two: keep the original for actions inside projects, and add a copy for server actions that uses the flat form:

```cedar
forbid (principal in Lakekeeper::Role::"my-project/ldap~contractors", action, resource)
when { !(resource is Lakekeeper::Server) };

forbid (principal, action, resource is Lakekeeper::Server)
when { (principal is Lakekeeper::User && principal.project_roles.contains({provider_id: "ldap", source_id: "contractors"})) };
```

A `permit` whose `unless` names the group is split in the same way. To keep any policy away from server actions, add `!(resource is Lakekeeper::Server)` to its `when`.

### Act as yourself at server actions

A request that carries `x-assume-role` is denied at every server action; only actions on the caller's own user record are allowed. Send server requests without the header. A request that asks what a role may do is denied at server actions too.

## Policy and Entity Management

**Startup:** Lakekeeper loads all policy and entity files and validates them against the Cedar schema. If a file is unreadable or invalid, Lakekeeper does not start.

If you replace the built-in schema with `LAKEKEEPER__CEDAR__SCHEMA_FILE`, merge each release's schema changes into your file before you upgrade. Lakekeeper does not start if your file lacks a privilege, an attribute or a context field that the release sends.

During a rolling upgrade, store no project or warehouse policy that uses something new in the schema until every replica runs the new version. An older replica cannot validate such a policy. Remove such policies before you downgrade.

**Stored policies after an upgrade:**

A new release can change the Cedar schema. A policy that you stored earlier may then fail validation. The release notes name the changes that can cause this. Lakekeeper calls such a policy stale.

A stale policy stays active, and the other policies of the project or warehouse are not affected. If it fails on a request, a `permit` grants nothing and a `forbid` denies the request, as for [every policy that fails](#how-it-works).

You find stale policies in the policy list of the project or warehouse: each one has a `stale` field with the reason. The server also logs a warning, and `lakekeeper_cedar_stale_policies_total` counts them.

To fix a stale policy, correct it and save it. You need not fix the other stale policies in the same request.

**Refresh:** Lakekeeper checks the policy and entity files and ConfigMaps for changes every `LAKEKEEPER__CEDAR__REFRESH_INTERVAL_SECS` seconds (default: 5). When one of them changed, it loads all of them again. If one is unreadable or invalid, Lakekeeper keeps the previous version of all files and logs an error that names the file. The server stays in service, and stored policies keep refreshing. Monitor failures with the [Cedar policy refresh metrics](./monitoring.md#cedar-policy-refresh-metrics).

## Break-Glass

Only the operator can change the server policies. A project manages its own stored policies through the management API, so it can write a `forbid` that denies everyone, including the people who would remove it again. Break-glass is the way out.

A break-glass request is decided by the server policies only. Stored policies are not read, so a bad one cannot block the repair. Grants still count.

The operator writes the policy that says who may repair a project.

### Sending a Break-Glass Request

Add the `x-break-glass` header, with your reason as its value:

```bash
curl -X POST "https://lakekeeper.example.com/management/v1/permissions/cedar/project/policies" \
  -H "Authorization: Bearer $TOKEN" \
  -H "x-project-id: 01943e3d-43c5-7a4e-b6dd-a55c7796d9da" \
  -H "x-break-glass: INC-1234 removing the forbid that locked out the admins" \
  -H "Content-Type: application/json" \
  -d '{"writes": [], "replace": true}'
```

Any non-empty value turns break-glass on. The value goes into the audit event as `break_glass`, cut off at 256 bytes, so send your reason, such as a ticket reference. See the [Logging guide](./logging.md#audit-logs-and-rust_log).

Break-glass applies only to a user acting as themselves. A request that assumes a role with `x-assume-role`, and a check of what another user or role may do, are decided the normal way.

An [instance admin](./instance-admins.md) always needs the header with a reason to apply project or warehouse policies. Without the header, or with the value `true`, the request is refused with `403`.

### Checking Whether Break-Glass Is Available

Ask `break-glass-status` whether break-glass is available to you in a project:

```bash
curl "https://lakekeeper.example.com/management/v1/permissions/cedar/break-glass-status?project-id=01943e3d-43c5-7a4e-b6dd-a55c7796d9da" \
  -H "Authorization: Bearer $TOKEN"
# {"break-glass-available": true}
```

Anyone signed in can ask. The answer covers one project. To see whether you are an instance admin, read `is-instance-admin` from `/management/v1/whoami`.

## External Entity Management

**Default**: Lakekeeper builds the `Lakekeeper::User` entity from the user's token and a `Lakekeeper::Role` entity for every role the user holds, see [How it Works](#how-it-works).

**External management**: To manage users and roles yourself, provide them as external entities:

1. Set `LAKEKEEPER__CEDAR__EXTERNALLY_MANAGED_USER_AND_ROLES` to `true`
2. Provide entity definitions via `LAKEKEEPER__CEDAR__ENTITY_JSON_SOURCES*` configurations
3. Ensure your external entities conform to Lakekeeper's Cedar schema

See [Entity Definition Example](#entity-definition-example) below for the JSON format.

In this mode a user is exactly what your entities file declares, at project and server actions alike. A request with `x-assume-role` is denied at server actions in this mode too. The check of `Role` ids that runs when policies load, see [Fix a `forbid` that names a group by its `Role` id](#fix-a-forbid-that-names-a-group-by-its-role-id), does not run in this mode.

## Entity Definition Example

Lakekeeper gives Cedar these entities: Server, Project, Warehouse, Namespace, Table, View, the requesting User, and a Role for every role the user holds. To see them for one of your objects, call `POST /management/v1/permissions/cedar/resolve-entities`: it returns the entities that Lakekeeper builds for a request on that object. Lakekeeper can log the entities it gives to Cedar. See [Cedar Configuration](./configuration.md#cedar) to switch this on.

With `LAKEKEEPER__CEDAR__EXTERNALLY_MANAGED_USER_AND_ROLES=true` you provide the User and Role entities yourself, see [External Entity Management](#external-entity-management). This `entity.json` file assigns users to roles:

```json
[
    {
        "uid": {
            "type": "Lakekeeper::User",
            "id": "oidc~90471f73-e338-4032-9a6b-1e021cc3cb1e"
        },
        "attrs": {
            // Roles the user is a member of.
            // Use the `parents` array (not this set) to establish the hierarchy;
            // keep both in sync.
            "roles": [
                { "__entity": { "type": "Lakekeeper::Role", "id": "data-engineering" } }
            ],
            // Flat set of role identities relevant to the current project.
            // Enables principal.project_roles.contains({provider_id, source_id}) checks.
            // Provide these only in single project setups.
            "project_roles": [
                { "provider_id": "oidc", "source_id": "warehouse-1-admins" }
            ],
            // source_id of each provider-resolved role as plain strings.
            // Required by the schema; use [] when GLOBAL_ROLE_IDS_ENABLED is off.
            "global_role_ids": [],
            // Authentication provider and subject ID of this user.
            "provider_id": "oidc",
            "source_id": "90471f73-e338-4032-9a6b-1e021cc3cb1e"
        },
        "parents": [
            { "type": "Lakekeeper::Role", "id": "data-engineering" }
        ]
    },
    {
        "uid": {
            "type": "Lakekeeper::Role",
            "id": "data-engineering"
        },
        "attrs": {
            "project": {
                "__entity": {
                    "type": "Lakekeeper::Project",
                    "id": "<your-project-id>"
                }
            },
            "provider_id": "entities-file",
            "source_id": "data-engineering"
        },
        "parents": [
            { "type": "Lakekeeper::Role", "id": "warehouse-1-admins" }
        ]
    },
    {
        "uid": {
            "type": "Lakekeeper::Role",
            "id": "warehouse-1-admins"
        },
        "attrs": {
            "project": {
                "__entity": {
                    "type": "Lakekeeper::Project",
                    "id": "<your-project-id>"
                }
            },
            "provider_id": "entities-file",
            "source_id": "warehouse-1-admins"
        },
        "parents": []
    }
]
```

!!! tip "Required User attributes"
    Every `Lakekeeper::User` entity in an external file must include `roles`, `project_roles`, `provider_id`, `source_id` and `global_role_ids`. If one is missing, Lakekeeper fails to start with a schema validation error. Use `[]` for `global_role_ids` when you do not use it or `LAKEKEEPER__CEDAR__GLOBAL_ROLE_IDS_ENABLED` is off.

## Entity ID Formats

The ID of an entity is the `id` inside `uid` in entity JSON, and the string literal in a policy, such as `Lakekeeper::User::"oidc~alice"`.

| Entity type                                      | ID format                                   | Example |
|--------------------------------------------------|---------------------------------------------|-----|
| `Lakekeeper::Server`                             | UUID (auto-assigned, one per deployment)  | `019c192e-cc20-7a13-a1ac-2e3390f81908` |
| `Lakekeeper::Project`                            | String (alphanumeric, hyphens, underscores) | `my-project` or `019c192f-0613-7422-90f1-7dd6b09f033c` |
| `Lakekeeper::Warehouse`                          | UUID (assigned at warehouse creation)     | `d08dca76-ff69-11f0-9aa6-ab201d553ec5` |
| `Lakekeeper::Namespace`             | UUID (assigned at namespace creation)     | `019c192f-18c2-7f93-848f-542d8f32bc3c` |
| `Lakekeeper::Table`                              | `<warehouse-uuid>/<table-uuid>`             | `d08dca76-.../019c192f-...` |
| `Lakekeeper::View`                               | `<warehouse-uuid>/<view-uuid>`              | `d08dca76-.../019c192f-...` |
| `Lakekeeper::User`                               | `<provider_id>~<subject_in_idp>`            | `oidc~alice@example.com` |
| `Lakekeeper::Role`                               | `<project-id>/<provider_id>~<source_id>`    | `my-project/oidc~data-admins`, `my-project/lakekeeper~analysts` |
| `Lakekeeper::UserDerivedAttributes` | Same ID as the owning `User` (1:1)          | `oidc~alice@example.com` |

## Entity Hierarchy and Context

For each request, Lakekeeper gives Cedar every entity from the requested resource up to the server.

**Example**: When a user queries table `ns1.ns2.transactions` in warehouse `wh-1` within project `my-project`, Cedar sees the following entities:

- `Lakekeeper::Server::<server-id>` (root)
- `Lakekeeper::Project::"<project-my-project-id>"`
- `Lakekeeper::Warehouse::"<warehouse-wh-1-id>"` (parent: Project)
- `Lakekeeper::Namespace::"<namespace-ns1-id>"` (parent: Warehouse)
- `Lakekeeper::Namespace::"<namespace-ns2-id>"` (parent: ns1)
- `Lakekeeper::Table::"<table-transactions-id>"` (parent: ns2)

Names and paths reach Cedar in the upper and lower case they are stored in, whatever the request used. A table stored as `Orders` is `Orders` in Cedar, also when a query asks for `orders`, so write names in policies as they are stored. A name that a request gives, such as the name of a new table or the destination of a move, reaches Cedar as it will be stored.

## Cedar Actions

The tables below list every Cedar action.

The **Audit log `action_name`** column gives the name that the `action.action_name` field of an [audit log event](./logging.md#audit-logs) carries when the action is checked. The **Group** column names the narrowest group an action is in, or "none". Some requests ask several actions and need every one of them; the description then says "Also needs".

Several actions share one `action_name`, such as `delete`. Read `entity.entity_type` on the event to tell them apart. For example, `action_name = "read_data"` with `entity.entity_type = "table"` is `Lakekeeper::Action::"ReadTableData"`:

```json
{
  "action": { "action_name": "read_data" },
  "entity": {
    "entity_type": "table",
    "warehouse-id": "faac5cb2-5902-11f1-b9a7-1360e98a724d",
    "namespace": "finance",
    "table": "products"
  }
}
```

### How action groups are nested

A policy can name a group in place of every action in it. The schema has two sorts of groups.

**Steps.** A step is a group named after one of the [privileges](#what-each-privilege-allows) that grants give. Each level, meaning each type of object, has these steps:

| Level | Steps, from the narrowest to the widest |
|---|---|
| Server, Project, Warehouse, Namespace | `<Level>DescribeActions` < `<Level>CreateActions` < `<Level>ManageActions` |
| Table, View, GenericTable | `<Level>DescribeActions` < `<Level>SelectActions` < `<Level>WriteActions` < `<Level>ManageActions` |
| Tag | `TagDescribeActions` < `TagApplyActions` < `TagManageActions` |
| Role | No steps |

A wider step contains the narrower ones: a permit on `ProjectManageActions` also allows every create and describe action on the project. Permit the narrowest step that covers what you mean.

**Groups that are not steps.**

| Group | What it holds |
|---|---|
| `<Level>Actions` | Every step of the level. Also the actions of the level that are in no step, listed below this table |
| `RoleActions` | The actions on a role. `RoleReadActions` inside it holds the three that only read: `ReadRole`, `ReadRoleMetadata` and `ReadRoleAssignments` |
| `GrantActions` | Reading and changing grants on every level, see [Grant Administration Actions](#grant-administration-actions) |
| `CedarPolicyActions` | Reading and changing Cedar policies on the server, a project and a warehouse, see [Cedar Policy Actions](#cedar-policy-actions) |
| `DataPlaneActions` | The actions that hand out data or data-access credentials: `ReadTableData`, `WriteTableData`, `SelectView`, `ReadGenericTableData` and `WriteGenericTableData`. Each of them is also in a step of its level |

A permit on `<Level>ManageActions` does not allow the following actions, because they are in no step. Permit `<Level>Actions` or the action itself:

- The tag actions `Manage<Level>Tags` on their objects, and `CreateTag` on a project.
- `RestoreTableFromBackupInPlace` on a table.
- `UpdateWarehouseBackupStorage` on a warehouse, and with it `UpdateWarehouseBackupStorageCredential`.

On the server and on a tag, `<Level>Actions` holds the same as `<Level>ManageActions`. The actions that read and change grants and Cedar policies are in `GrantActions` and `CedarPolicyActions` only.

**Moves.** Seven actions are in no group, because a move changes which grants the object inherits, and so who has access to it: `MoveNamespace`, `MoveTable`, `MoveView`, `MoveGenericTable`, `AcceptMovedNamespaceInWarehouse`, `AcceptMovedNamespaceInNamespace` and `AcceptMovedTabularInNamespace`. Name them in your policy to allow or forbid a move. Moving a table, view or generic table to another namespace asks two actions on the object, its rename action and its `Move…` action, and two on the new namespace, its create action and `AcceptMovedTabularInNamespace`. A rename inside the namespace asks the rename action on the object and the create action on the namespace. Moving or renaming a namespace asks `MoveNamespace` on it. On the new parent namespace it asks `CreateNamespaceInNamespace` and `AcceptMovedNamespaceInNamespace`; at the top level of the warehouse it asks `CreateNamespaceInWarehouse` and `AcceptMovedNamespaceInWarehouse`.

A release can add actions to a group. The release notes say when an action joins or leaves a group.

`<Level>ModifyActions` is a deprecated name for `<Level>Actions`. Stored policies that use it keep working, and Lakekeeper logs a warning for each. The policy API refuses the name in new or changed policies.

Three actions each include a second action: `UpdateStorage` holds `UpdateStorageCredential`, `UpdateWarehouseBackupStorage` holds `UpdateWarehouseBackupStorageCredential`, and `ManageWarehouseBackups` holds `TriggerWarehouseBackupCapture`. Write `action in [Lakekeeper::Action::"UpdateStorage"]` to cover both actions: `action == Lakekeeper::Action::"UpdateStorage"` does not match `UpdateStorageCredential`.

### Which action groups to permit and forbid

**A team administers one warehouse.** Permit the `<Level>Actions` groups on the warehouse and on everything in it:

```cedar
permit (
    principal is Lakekeeper::User,
    action in
        [Lakekeeper::Action::"WarehouseActions", Lakekeeper::Action::"NamespaceActions",
         Lakekeeper::Action::"TableActions", Lakekeeper::Action::"ViewActions",
         Lakekeeper::Action::"GenericTableActions"],
    resource in Lakekeeper::Warehouse::"d08dca76-ff69-11f0-9aa6-ab201d553ec5"
)
when { principal.project_roles.contains({provider_id: "oidc", source_id: "warehouse-1-admins"}) };
```

Permit these groups only to a team that may do everything in the warehouse, including what later releases add. The policy does not allow changing grants or Cedar policies, or a [move](#how-action-groups-are-nested). Attaching a tag also needs `ApplyTag` on the tag.

**Nobody outside your platform team may change the tables of a warehouse.** To forbid, name `<Level>Actions` and exempt a step in the `unless`. A `forbid` on `TableManageActions` alone leaves `ManageTableTags` and `RestoreTableFromBackupInPlace` allowed.

```cedar
forbid (principal, action in Lakekeeper::Action::"TableActions", resource in Lakekeeper::Warehouse::"d08dca76-ff69-11f0-9aa6-ab201d553ec5")
unless {
    action in Lakekeeper::Action::"TableSelectActions" ||
    (principal is Lakekeeper::User &&
        principal.project_roles.contains({provider_id: "oidc", source_id: "platform"}))
};
```

`TableActions` also holds the actions that read a table, and the first line of the `unless` keeps reading open to everyone whom your other policies allow. To stop moves too, add `MoveTable` to the actions. The grants on a table are in `GrantActions`, and deleting a namespace with its tables is `DeleteNamespace` on the namespace.

#### Let one team change grants, roles and policies

Add this policy to your [server policies](#policy-and-entity-management) and replace the group in its last line with your team's group.

```cedar
forbid (
  principal,
  action in [
    Lakekeeper::Action::"GrantActions",
    Lakekeeper::Action::"RoleActions",
    Lakekeeper::Action::"CedarPolicyActions"
  ],
  resource
)
unless {
  action in [
    Lakekeeper::Action::"GrantReadActions",
    Lakekeeper::Action::"RoleReadActions",
    Lakekeeper::Action::"CedarPolicyReadActions",
    Lakekeeper::Action::"AssumeRole"
  ] ||
  (principal is Lakekeeper::User &&
    principal.project_roles.contains({provider_id: "oidc", source_id: "security"}))
};
```

Everyone outside the team is denied every action that changes grants, roles or Cedar policies, on the server and on every object. Reading them stays open to whoever your other policies allow. `AssumeRole` is exempt too, so that others can still act as a role. The policy permits nothing: the team and the readers still need a `permit` or a grant for what they do. A team member who acts as a role is denied too, because the principal of that request is the role.

#### Other actions that change who has access

These actions change who has access without changing a grant. So does a [move](#how-action-groups-are-nested).

- **Role members**: `ManageRoleAssignments` changes who is in a role, and `UpdateRoleSourceSystem` binds a role to another group of a provider. A role's members hold its grants. Both are in `RoleActions`, so the policy above keeps them with the team.
- **Tags**, where your policies [read governance tags](#tag-based-access-control): the tag actions of the objects, and `TagActions` on the tags.
- **Properties**, where your policies [read properties](#property-based-access-control): every action that sets them, such as `CommitTable` and `UpdateNamespaceProperties`.
- **Views that run as their owner**: `ChangeViewSecurityMode` switches a view between running as its owner and running as the caller.

### Server Actions

At server actions a policy sees the user's groups; see [Role scope at server actions](#role-scope-at-server-actions).

| Action | Audit log `action_name` | Group | Description |
|---|---|---|---|
| `ListUsers` | `list_users` | `ServerDescribeActions` | List the users this server knows about |
| `CreateProject` | `create_project` | `ServerCreateActions` | Create a project |
| `ProvisionUsers` | `provision_users` | `ServerManageActions` | Create a user record, through the API or at the user's first authenticated request |
| `UpdateUsers` | `update_users` | `ServerManageActions` | Change what Lakekeeper stores about a user |
| `DeleteUsers` | `delete_users` | `ServerManageActions` | Remove a user record |

Every user can update and delete their own user record; that needs no policy. Server grants are under [Grant Administration Actions](#grant-administration-actions), and the server's policy sources under [Cedar Policy Actions](#cedar-policy-actions).

### Project Actions

| Action | Audit log `action_name` | Group | Description |
|---|---|---|---|
| `GetProjectMetadata` | `get_metadata` | `ProjectDescribeActions` | View project details and configuration |
| `ListWarehouses` | `list_warehouses` | `ProjectDescribeActions` | List all warehouses in the project |
| `IncludeProjectInList` | `include_in_list` | `ProjectDescribeActions` | Show the project in project listings. The roles you hold in that project count |
| `ListRoles` | `list_roles` | `ProjectDescribeActions` | List all roles in the project |
| `SearchRoles` | `search_roles` | `ProjectDescribeActions` | Search for roles in the project |
| `ListTags` | `list_tags` | `ProjectDescribeActions` | List the project's tag definitions |
| `GetProjectEndpointStatistics` | `get_endpoint_statistics` | `ProjectDescribeActions` | View API usage statistics for the project |
| `GetProjectTaskQueueConfig` | `get_task_queue_config` | `ProjectDescribeActions` | View task queue configuration for the project |
| `GetProjectTasks` | `get_project_tasks` | `ProjectDescribeActions` | List background tasks in the project |
| `CreateWarehouse` | `create_warehouse` | `ProjectCreateActions` | Create a warehouse in the project |
| `DeleteProject` | `delete` | `ProjectManageActions` | Delete the project |
| `RenameProject` | `rename` | `ProjectManageActions` | Change the project's name |
| `ModifyProjectTaskQueueConfig` | `modify_task_queue_config` | `ProjectManageActions` | Update task queue configuration |
| `ControlProjectTasks` | `control_project_tasks` | `ProjectManageActions` | Manage background tasks (cancel, retry, etc.) |
| `CreateRole` | `create_role` | `ProjectGrantActions` | Create a role in the project |
| `CreateTag` | `create_tag` | `ProjectActions` | Create a tag definition in the project |
| `ReadUserRoleAssignments` | `read_role_assignments` | `ProjectDescribeActions` | List the roles a user holds in the project |

`CreateTag` is in `ProjectActions` and in no step. `CreateRole` is in `ProjectGrantActions`, see [Grant Administration Actions](#grant-administration-actions). Permit either by name to allow it alone.

### Role Actions

| Action | Audit log `action_name` | Group | Description |
|---|---|---|---|
| `AssumeRole` | `assume_role` | `RoleActions` | Act as this role for the request. It changes who the caller is, so permit it narrowly |
| `ReadRole` | `read` | `RoleReadActions` | Read the role: its name, description, provider and source id |
| `ReadRoleMetadata` | `read_metadata` | `RoleReadActions` | Read the role's name, project, provider and source id, without its description |
| `UpdateRole` | `update` | `RoleActions` | Change the role's name or description |
| `DeleteRole` | `delete` | `RoleActions` | Delete the role |
| `ManageRoleAssignments` | `manage_role_assignments` | `RoleActions` | Add or remove the role's members (users or roles) |
| `ReadRoleAssignments` | `read_role_assignments` | `RoleReadActions` | List the role's direct members and the roles it is a member of |
| `UpdateRoleSourceSystem` | `update_source_system` | `RoleActions` | Rebind the role to a different provider and source id |

### Tag Actions

| Action | Audit log `action_name` | Group | Description |
|---|---|---|---|
| `ReadTag` | `read` | `TagDescribeActions` | Read a tag definition (name, value kind, allowed values) |
| `ApplyTag` | `apply` | `TagApplyActions` | Attach the tag to an object, or change its value there |
| `RemoveTag` | `remove` | `TagApplyActions` | Detach the tag from an object |
| `UpdateTag` | `update` | `TagManageActions` | Rename the tag, widen its scope or add values |
| `DeleteTag` | `delete` | `TagManageActions` | Delete the tag definition |
| `ReadTagAttachments` | `read_attachments` | `TagManageActions` | List every object the tag is attached to |

Attaching or detaching a tag needs two permits: `ApplyTag` or `RemoveTag` on the tag, and the object's own tag action (`ManageWarehouseTags`, `ManageNamespaceTags`, `ManageTableTags`, `ManageViewTags` or `ManageGenericTableTags`).

### Warehouse Actions

| Action | Audit log `action_name` | Group | Description |
|---|---|---|---|
| `UseWarehouse` | `use` | `WarehouseDescribeActions` | Reach the warehouse. Requests against the warehouse check it first and, without it, answer as if the warehouse did not exist. |
| `ListNamespacesInWarehouse` | `list_namespaces` | `WarehouseDescribeActions` | List namespaces in the warehouse |
| `GetWarehouseMetadata` | `get_metadata` | `WarehouseDescribeActions` | View warehouse configuration and details |
| `GetConfig` | `get_config` | `WarehouseDescribeActions` | Read the Iceberg REST config that clients call when they connect |
| `IncludeWarehouseInList` | `include_in_list` | `WarehouseDescribeActions` | Include the warehouse in warehouse listings |
| `ListDeletedTabulars` | `list_deleted_tabulars` | `WarehouseDescribeActions` | List soft-deleted tables and views |
| `GetTaskQueueConfig` | `get_task_queue_config` | `WarehouseDescribeActions` | View task queue configuration |
| `GetAllTasks` | `get_all_tasks` | `WarehouseDescribeActions` | List all background tasks in the warehouse |
| `ListEverythingInWarehouse` | `list_everything` | `WarehouseDescribeActions` | List everything in warehouse-wide listings without the per-item `Include…InList` checks: namespaces at every level, the table and view search, soft-deleted tables and views, and background tasks |
| `GetWarehouseEndpointStatistics` | `get_endpoint_statistics` | `WarehouseDescribeActions` | View API usage statistics for the warehouse |
| `ListWarehouseTableHealth` | `list_table_health` | `WarehouseDescribeActions` | List the health of the tables in the warehouse, ranked. Without `ListEverythingInWarehouse`, the list has only the tables with `GetTableHealth` |
| `GetWarehouseTableHealthTotals` | `get_table_health_totals` | `WarehouseDescribeActions` | View the sizes of all tables in the warehouse, summed. Also needs `ListEverythingInWarehouse` |
| `CreateNamespaceInWarehouse` | `create_namespace` | `WarehouseCreateActions` | Create a namespace directly in the warehouse |
| `DeleteWarehouse` | `delete` | `WarehouseManageActions` | Delete the warehouse |
| `UpdateStorage` | `update_storage` | `WarehouseManageActions` | Replace or validate the storage profile, change its settings, or validate the storage the warehouse runs with. Replacing or validating the profile also needs `UpdateStorageCredential`. Changing settings also needs `GetWarehouseMetadata` |
| `UpdateStorageCredential` | `update_storage_credential` | `UpdateStorage` | Replace, clear or validate the storage credential |
| `DeactivateWarehouse` | `deactivate` | `WarehouseManageActions` | Deactivate the warehouse (suspend operations) |
| `ActivateWarehouse` | `activate` | `WarehouseManageActions` | Activate a deactivated warehouse |
| `RenameWarehouse` | `rename` | `WarehouseManageActions` | Change the warehouse's name |
| `ModifySoftDeletion` | `modify_soft_deletion` | `WarehouseManageActions` | Configure soft-deletion settings, and [skip soft deletion](./concepts.md#skipping-soft-deletion) |
| `RegisterTable` | `register_table` | `WarehouseManageActions` | Register a table from an existing metadata file, or create a generic table on a location that already holds files. Also needs `CreateTable` or `CreateGenericTableInNamespace` on the namespace |
| `RegisterView` | `register_view` | `WarehouseManageActions` | Register a view from an existing view metadata file. Also needs `CreateView` on the namespace |
| `ModifyTaskQueueConfig` | `modify_task_queue_config` | `WarehouseManageActions` | Update task queue configuration |
| `ControlAllTasks` | `control_all_tasks` | `WarehouseManageActions` | Manage all background tasks |
| `SetWarehouseProtection` | `set_protection` | `WarehouseManageActions` | Enable or disable deletion protection |
| `SetWarehouseFormatVersionPolicy` | `set_format_version_policy` | `WarehouseManageActions` | Change the warehouse's Iceberg format-version policy |
| `GetWarehouseBackupConfiguration` | `get_backup_configuration`, `preview_backup_retention` | `WarehouseDescribeActions` | See what the warehouse backs up and where its backups are stored |
| `ListWarehouseMissingBackups` | `list_missing_backups` | `WarehouseDescribeActions` | See which tables and views the last capture did not back up. Also needs `ListEverythingInWarehouse` |
| `ListWarehouseTablesWithoutBackupSelection` | `list_tables_without_backup_selection` | `WarehouseDescribeActions` | List the tables, views and generic tables that no backup covers. Also needs `ListEverythingInWarehouse` |
| `ManageWarehouseBackups` | `create_backup_selection`, `update_backup_selection`, `delete_backup_selection`, `unregister_backup_selection` | `WarehouseManageActions` | Choose what is backed up and how long backups are kept, which can remove backups |
| `TriggerWarehouseBackupCapture` | `trigger_backup_capture` | `ManageWarehouseBackups` | Start a backup now |
| `RestoreFromBackupInWarehouse` | `restore_from_backup` | `WarehouseManageActions` | Restore any table of the warehouse from its backups. Also needs `GetTableMetadata`, `CommitTable` and `GetTableTasks` on the table |
| `TakeOverWarehouseBackupLocation` | `take_over_backup_location` | `WarehouseManageActions` | Let this server write into the stored backup location again after backups stopped |
| `UpdateWarehouseBackupStorage` | `set_backup_storage`, `validate_backup_storage`, `get_backup_setup_recipe` | `WarehouseActions` | Choose where backups are stored. Setting or validating the storage also needs `UpdateWarehouseBackupStorageCredential` |
| `UpdateWarehouseBackupStorageCredential` | `set_backup_credential`, `set_backup_storage`, `validate_backup_storage` | `UpdateWarehouseBackupStorage` | Replace the credential of the backup storage |
| `ManageWarehouseTags` | `manage_tags` | `WarehouseActions` | Attach or detach tags on the warehouse |
| `AcceptMovedNamespaceInWarehouse` | `accept_moved_namespace` | none | Accept a namespace moved to the top level of the warehouse, see [moves](#how-action-groups-are-nested) |

### Namespace Actions

| Action | Audit log `action_name` | Group | Description |
|---|---|---|---|
| `ListEverythingInNamespace` | `list_everything` | `NamespaceDescribeActions` | List everything directly in the namespace without the per-item `Include…InList` checks: tables, views, generic tables and child namespaces. Allow it on `resource in Lakekeeper::Warehouse::"<id>"` to cover every namespace of a warehouse |
| `GetNamespaceMetadata` | `get_metadata` | `NamespaceDescribeActions` | View namespace properties and configuration |
| `IncludeNamespaceInList` | `include_in_list` | `NamespaceDescribeActions` | Include the namespace in namespace listings |
| `ListTables` | `list_tables` | `NamespaceDescribeActions` | List tables in the namespace |
| `ListViews` | `list_views` | `NamespaceDescribeActions` | List views in the namespace |
| `ListGenericTables` | `list_generic_tables` | `NamespaceDescribeActions` | List generic tables in the namespace |
| `ListNamespacesInNamespace` | `list_namespaces` | `NamespaceDescribeActions` | List child namespaces |
| `CreateTable` | `create_table` | `NamespaceCreateActions` | Create a table in the namespace. The response includes the same storage credentials that loading the new table would give |
| `CreateView` | `create_view` | `NamespaceCreateActions` | Create a view in the namespace |
| `CreateGenericTableInNamespace` | `create_generic_table` | `NamespaceCreateActions` | Create a generic table in the namespace |
| `CreateNamespaceInNamespace` | `create_namespace` | `NamespaceCreateActions` | Create a child namespace |
| `DeleteNamespace` | `delete` | `NamespaceManageActions` | Delete the namespace |
| `SetNamespaceProtection` | `set_protection` | `NamespaceManageActions` | Enable or disable deletion protection |
| `ManageNamespaceTags` | `manage_tags` | `NamespaceActions` | Attach or detach tags on the namespace |
| `UpdateNamespaceProperties` | `update_properties` | `NamespaceManageActions` | Modify namespace properties |
| `MoveNamespace` | `move` | none | Move or rename the namespace, see [moves](#how-action-groups-are-nested) |
| `AcceptMovedNamespaceInNamespace` | `accept_moved_namespace` | none | Accept a namespace moved in as a child, see [moves](#how-action-groups-are-nested) |
| `AcceptMovedTabularInNamespace` | `accept_moved_tabular` | none | Accept a table, view or generic table moved in from another namespace, see [moves](#how-action-groups-are-nested) |


### Table Actions

| Action | Audit log `action_name` | Group | Description |
|---|---|---|---|
| `GetTableMetadata` | `get_metadata` | `TableDescribeActions` | View table schema, metadata, and configuration |
| `IncludeTableInList` | `include_in_list` | `TableDescribeActions` | Include the table in table listings |
| `GetTableTasks` | `get_tasks` | `TableDescribeActions` | List background tasks for the table |
| `GetTableHealth` | `get_health` | `TableDescribeActions` | View the table's health: its sizes and findings |
| `ReadTableData` | `read_data` | `TableSelectActions` | Read data from the table |
| `WriteTableData` | `write_data` | `TableWriteActions` | Get write credentials for the table, together with `ReadTableData` |
| `CommitTable` | `commit` | `TableWriteActions` | Commit table changes (data, schema, properties). `context.data_commit` says whether the commit changes only data |
| `DropTable` | `drop` | `TableManageActions` | Delete the table |
| `RenameTable` | `rename` | `TableManageActions` | Change the table's name |
| `MoveTable` | `move` | none | Move the table to another namespace, see [moves](#how-action-groups-are-nested) |
| `UndropTable` | `undrop` | `TableManageActions` | Restore a soft-deleted table |
| `ControlTableTasks` | `control_tasks` | `TableManageActions` | Manage the table's background tasks |
| `SetTableProtection` | `set_protection` | `TableManageActions` | Enable or disable deletion protection |
| `ManageTableTags` | `manage_tags` | `TableActions` | Attach or detach tags on the table |
| `RestoreTableFromBackupInPlace` | `restore_from_backup` | `TableActions` | Restore the table in place from one of its own backups. Also needs `GetTableMetadata`, `CommitTable` and `GetTableTasks` on the table |

`TableWriteActions` lets a loading job write and commit. A commit can also change the schema. To allow only commits that change data, see [What a table commit changes](#what-a-table-commit-changes).

### View Actions

| Action | Audit log `action_name` | Group | Description |
|---|---|---|---|
| `GetViewMetadata` | `get_metadata` | `ViewDescribeActions` | View the view's definition and metadata |
| `IncludeViewInList` | `include_in_list` | `ViewDescribeActions` | Include the view in view listings |
| `GetViewTasks` | `get_tasks` | `ViewDescribeActions` | List background tasks for the view |
| `SelectView` | `select` | `ViewSelectActions` | Query the view. When a query reaches the view through other views (`referenced-by`), each view in that chain needs `SelectView` and `GetViewMetadata` |
| `CommitView` | `commit` | `ViewWriteActions` | Commit a new version of the view (definition, properties) |
| `DropView` | `drop` | `ViewManageActions` | Delete the view |
| `RenameView` | `rename` | `ViewManageActions` | Change the view's name |
| `MoveView` | `move` | none | Move the view to another namespace, see [moves](#how-action-groups-are-nested) |
| `UndropView` | `undrop` | `ViewManageActions` | Restore a soft-deleted view |
| `ControlViewTasks` | `control_tasks` | `ViewManageActions` | Manage the view's background tasks |
| `SetViewProtection` | `set_protection` | `ViewManageActions` | Enable or disable deletion protection |
| `ChangeViewSecurityMode` | `change_security_mode` | `ViewManageActions` | Switch the view between running as its owner and running as the caller. See [Property Protection](./view-security.md#property-protection) |
| `ManageViewTags` | `manage_tags` | `ViewActions` | Attach or detach tags on the view |

### Generic Table Actions

| Action | Audit log `action_name` | Group | Description |
|---|---|---|---|
| `GetGenericTableMetadata` | `get_metadata` | `GenericTableDescribeActions` | View the generic table's metadata |
| `IncludeGenericTableInList` | `include_in_list` | `GenericTableDescribeActions` | Include the generic table in listings |
| `GetGenericTableTasks` | `get_tasks` | `GenericTableDescribeActions` | List background tasks for the generic table |
| `ReadGenericTableData` | `read_data` | `GenericTableSelectActions` | Read data from the generic table |
| `WriteGenericTableData` | `write_data` | `GenericTableWriteActions` | Get write credentials for the generic table, together with `ReadGenericTableData` |
| `DropGenericTable` | `drop` | `GenericTableManageActions` | Delete the generic table |
| `RenameGenericTable` | `rename` | `GenericTableManageActions` | Change the generic table's name |
| `MoveGenericTable` | `move` | none | Move the generic table to another namespace, see [moves](#how-action-groups-are-nested) |
| `UndropGenericTable` | `undrop` | `GenericTableManageActions` | Restore a soft-deleted generic table |
| `ControlGenericTableTasks` | `control_tasks` | `GenericTableManageActions` | Manage the generic table's background tasks |
| `SetGenericTableProtection` | `set_protection` | `GenericTableManageActions` | Enable or disable deletion protection |
| `ManageGenericTableTags` | `manage_tags` | `GenericTableActions` | Attach or detach tags on the generic table |

### Grant Administration Actions

These actions decide who may read and hand out [grants](./grants.md). Name `GrantActions` (every level), `GrantReadActions` (the read-only part, every level), a `<Level>GrantActions` group or a single action.

| Level | Grant and revoke | Read grants | Ask about another principal |
|---|---|---|---|
| Server | `ManageServerGrants` | `ReadServerGrants` | `IntrospectServerAuthorization` |
| Project | `ManageProjectGrants` | `ReadProjectGrants` | `IntrospectProjectAuthorization` |
| Warehouse | `ManageWarehouseGrants` | `ReadWarehouseGrants` | `IntrospectWarehouseAuthorization` |
| Namespace | `ManageNamespaceGrants` | `ReadNamespaceGrants` | `IntrospectNamespaceAuthorization` |
| Table | `ManageTableGrants` | `ReadTableGrants` | `IntrospectTableAuthorization` |
| View | `ManageViewGrants` | `ReadViewGrants` | `IntrospectViewAuthorization` |
| GenericTable | `ManageGenericTableGrants` | `ReadGenericTableGrants` | `IntrospectGenericTableAuthorization` |
| Tag | `ManageTagGrants` | `ReadTagGrants` | `IntrospectTagAuthorization` |
| Role | — | — | `IntrospectRoleAuthorization` |

| Action | Audit log `action_name` | Group | Description |
|---|---|---|---|
| `Manage<Level>Grants` | `apply_grants` | `<Level>GrantActions` | Grant and revoke privileges on the object. Each privilege is decided on its own, with `context.privilege`, `context.grantee` and `context.direction` |
| `Read<Level>Grants` | `read_grants` | `<Level>GrantActions`, `GrantReadActions` | See who holds grants on the object. It also makes the object itself visible |
| `Introspect<Level>Authorization` | `introspect_authorization` | `<Level>GrantActions`, `GrantReadActions` | Ask what another principal may do on the object. `IntrospectRoleAuthorization` is in `GrantReadActions` only |

When a policy decides about another user, such as the user who receives a grant or the user that `Introspect<Level>Authorization` asks about, it sees that user's directory groups. With [persisted token roles](./configuration.md#token-role-provider) it also sees the token groups last stored for that user. Groups from an admission gate are known only on the user's own requests.

Grant administration for a whole subtree has five actions of its own. They are in `SubtreeGrantActions`, which is part of `GrantActions`, and the three that read are also in `GrantReadActions`. A request is decided once, on the project, warehouse or namespace it names; see [Clearing a subtree](./grants.md#clearing-a-subtree).

| Action | Audit log `action_name` | Group | Description |
|---|---|---|---|
| `ReadProjectSubtreeGrants` | `read_subtree_grants` | `SubtreeGrantReadActions` | List everything one user or role holds anywhere in the project |
| `ReadWarehouseSubtreeGrants` | `read_subtree_grants` | `SubtreeGrantReadActions` | List every grant at and under the warehouse |
| `RevokeWarehouseSubtreeGrants` | `revoke_subtree_grants` | `SubtreeGrantRevokeActions` | Revoke every grant at and under the warehouse. Permanent |
| `ReadNamespaceSubtreeGrants` | `read_subtree_grants` | `SubtreeGrantReadActions` | List every grant at and under the namespace |
| `RevokeNamespaceSubtreeGrants` | `revoke_subtree_grants` | `SubtreeGrantRevokeActions` | Revoke every grant at and under the namespace. Permanent |

### Cedar Policy Actions

These actions read and write Cedar policies. Name `CedarPolicyActions` (server, project and warehouse), `CedarPolicyReadActions` (the read-only part), a `<Level>CedarPolicyActions` group or a single action.

| Action | Audit log `action_name` | Group | Description |
|---|---|---|---|
| `ListServerCedarPolicySources` | `list_cedar_policy_sources` | `ServerCedarPolicyActions`, `CedarPolicyReadActions` | List the server's policy sources |
| `ListServerCedarEntitySources` | `list_cedar_entity_sources` | `ServerCedarPolicyActions`, `CedarPolicyReadActions` | List the server's entity sources |
| `ListCedarPoliciesFromServerSources` | `list_cedar_policies_from_server_sources` | `ServerCedarPolicyActions`, `CedarPolicyReadActions` | Read the policies the server's sources provide |
| `EvaluateCedarPolicies` | | `ServerCedarPolicyActions` | Test a policy without saving it. Not used by any request yet |
| `ListProjectCedarPolicies` | `list_cedar_policies` | `ProjectCedarPolicyActions`, `CedarPolicyReadActions` | List the project's policies |
| `GetProjectCedarPolicy` | `get_cedar_policy` | `ProjectCedarPolicyActions`, `CedarPolicyReadActions` | Read one of the project's policies |
| `ApplyProjectCedarPolicies` | `apply_cedar_policies` | `ProjectCedarPolicyActions` | Write the project's policies |
| `ToggleProjectPredefinedPolicy` | `toggle_predefined_policy` | `ProjectCedarPolicyActions` | Switch one predefined policy on or off for the project |
| `ResetProjectPredefinedPolicies` | `reset_predefined_policies` | `ProjectCedarPolicyActions` | Put the project back on the shipped predefined defaults |
| `ListWarehouseCedarPolicies` | `list_cedar_policies` | `WarehouseCedarPolicyActions`, `CedarPolicyReadActions` | List the warehouse's policies |
| `GetWarehouseCedarPolicy` | `get_cedar_policy` | `WarehouseCedarPolicyActions`, `CedarPolicyReadActions` | Read one of the warehouse's policies |
| `ApplyWarehouseCedarPolicies` | `apply_cedar_policies` | `WarehouseCedarPolicyActions` | Write the warehouse's policies |
| `ToggleWarehousePredefinedPolicy` | `toggle_predefined_policy` | `WarehouseCedarPolicyActions` | Switch one predefined policy on or off for the warehouse |
| `ResetWarehousePredefinedPolicies` | `reset_predefined_policies` | `WarehouseCedarPolicyActions` | Put the warehouse back on the shipped predefined defaults |

Requests for a warehouse's policies check `UseWarehouse` first, so permit it together with `WarehouseCedarPolicyActions`.

### Context-Aware Actions

For these actions a policy can read details of the request in `context`. A `?` marks a field that is not always present: test it with `context has <field>` before you read it.

Property fields have the type `ResourceProperties`, the same as `resource.properties`; see [How Properties Are Exposed to Cedar](#how-properties-are-exposed-to-cedar).

| Action                                    | Context fields                   |
|-------------------------------------------|----------------------------------|
| `CreateProject`                           | `project_name?: String`, `project_id?: String` |
| `CreateWarehouse`                         | `warehouse_name?: String`        |
| `CreateRole`                              | `role_name?: String`, `requested_provider_id?: String`, `requested_source_id?: String` |
| `CreateTag`                               | `tag_name?: String` |
| `UpdateRoleSourceSystem`                  | `requested_provider_id?: String`, `requested_source_id?: String` |
| `CreateNamespaceInWarehouse`              | `namespace_name?: String`, `initial_namespace_properties: ResourceProperties` |
| `CreateNamespaceInNamespace` | `namespace_name?: String`, `initial_namespace_properties: ResourceProperties` |
| `CreateTable`                             | `table_name?: String`, `table_id?: String`, `initial_table_properties: ResourceProperties` |
| `CreateView`                              | `view_name?: String`, `view_id?: String`, `initial_view_properties: ResourceProperties` |
| `UpdateWarehouseBackupStorage`, `UpdateWarehouseBackupStorageCredential`, `TakeOverWarehouseBackupLocation` | `backup_location: String`, `backup_storage_endpoint?: String` |
| `CreateGenericTableInNamespace`           | `generic_table_name?: String`, `generic_table_id?: String`, `format?: String`, `base_location?: String`, `initial_generic_table_properties: ResourceProperties` |
| `DeleteNamespace`                         | `force: Bool`, `purge: Bool`, `recursive: Bool` |
| `MoveNamespace`                           | `destination: String`, `force: Bool` |
| `MoveTable`, `MoveView`, `MoveGenericTable` | `destination: String` |
| `AcceptMovedNamespaceInWarehouse`, `AcceptMovedNamespaceInNamespace`, `AcceptMovedTabularInNamespace` | `source: String` |
| `DropTable`, `DropView`, `DropGenericTable` | `force: Bool`, `purge: Bool` |
| `UpdateNamespaceProperties`               | `namespace_properties_updates: ResourceProperties`, `namespace_properties_removal: Set<String>` |
| `CommitTable`                             | `table_properties_updates: ResourceProperties`, `table_properties_removal: Set<String>`, `data_commit: Bool`, `update_kinds: Set<TableUpdateKind>`, `target_refs: Set<String>` |
| `CommitView`                              | `view_properties_updates: ResourceProperties`, `view_properties_removal: Set<String>` |
| `Manage<Level>Grants`                     | `privilege: <Level>Privilege`, `grantee: Grantee`, `direction: GrantDirection` |
| `Read…SubtreeGrants`, `Revoke…SubtreeGrants` | `subtree?: SubtreeGrantScope` |
| `Toggle…PredefinedPolicy`                 | `policy_id: String`, `enabled: Bool` |
| The actions listed in [Navigation from grants](#navigation-from-grants) | `principal_has_privilege_below: Bool` |

**Example**: Prevent a table from being created with an `access-owners` property that doesn't include at least one owner from the `oidc~data-governance` role:

```cedar
forbid (
    principal,
    action == Lakekeeper::Action::"CreateTable",
    resource is Lakekeeper::Namespace
)
when {
    context.initial_table_properties.hasTag("access-owners") &&
    !(Lakekeeper::Role::"<project-id>/oidc~data-governance"
        in context.initial_table_properties.getTag("access-owners").roles)
};
```

#### What a table commit changes

The `CommitTable` context says what a commit changes:

- `data_commit` is true when the commit changes only data: it adds snapshots, creates or moves branches and Iceberg tags, turns a branch into an Iceberg tag and back, sets their retention, or records or removes statistics. A data commit can also roll a branch back to an earlier snapshot, and [snapshot expiry](./table-maintenance.md#expire-snapshots) follows the retention it sets. A commit that changes the schema, partitioning, sort order or properties, removes snapshots, or removes a branch or tag is not a data commit.
- `update_kinds` names each kind of update in the commit as the [Iceberg REST API](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml) spells it, for example `Lakekeeper::TableUpdateKind::"add-schema"`.
- `target_refs` holds the names of the branches and tags that the commit creates, moves or removes, for example `"main"`.

**Example**: Let the `loaders` group read and write the data of tables, and commit only changes to data:

```cedar
permit (
    principal in Lakekeeper::Role::"<project-id>/oidc~loaders",
    action in
        [Lakekeeper::Action::"TableSelectActions",
         Lakekeeper::Action::"WriteTableData",
         Lakekeeper::Action::"CommitTable"],
    resource is Lakekeeper::Table
)
unless { action == Lakekeeper::Action::"CommitTable" && !context.data_commit };
```
