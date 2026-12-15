# SCIM Provisioning

Lakekeeper can act as an inbound [SCIM 2.0](https://www.rfc-editor.org/rfc/rfc7644) service provider. An identity provider that supports SCIM provisioning can then create and update Lakekeeper users and push its groups as Lakekeeper roles. Groups can be granted privileges once in Lakekeeper, and membership changes from the identity provider keep those grants applied to the right users.

SCIM provisioning uses its own static bearer token and is independent of the OpenID Connect authentication used by catalog users. Enable it only on a server that is reachable from your identity provider.

## Configuration

Configure SCIM with `LAKEKEEPER__SCIM__*` environment variables or the matching TOML keys.

| Variable | Default | Description |
|---|---|---|
| `LAKEKEEPER__SCIM__ENABLED` | `false` | Serve the SCIM API. |
| `LAKEKEEPER__SCIM__TOKEN` | — | Static bearer token that authenticates SCIM requests. Set either this or `TOKEN_FILE` when SCIM is enabled. |
| `LAKEKEEPER__SCIM__TOKEN_FILE` | — | Regular file containing the static bearer token, at most 16 KiB. The file is read at startup; the token is trimmed. |
| `LAKEKEEPER__SCIM__IDP_ID` | `oidc` | Identity provider prefix for user IDs created by SCIM. When authentication is enabled, this must name a configured identity provider. |
| `LAKEKEEPER__SCIM__PROJECT_ID` | default project | Project that receives roles created from SCIM groups. If no default project is configured, set this explicitly. |
| `LAKEKEEPER__SCIM__PROVIDER_ID` | `scim` | Role provider namespace for SCIM-managed roles. Startup refuses `lakekeeper`, `system`, and a namespace already managed by another role provider. |
| `LAKEKEEPER__SCIM__SUBJECT_ATTRIBUTE` | `external_id` | SCIM User field that holds the subject of the Lakekeeper user ID: `external_id` uses `externalId`; `user_name` uses `userName`. |

The identity provider sends the token in an `Authorization: Bearer <token>` header to the SCIM base URL `<base-url>/scim/v2`. The token is not accepted by the management or catalog APIs, and an OpenID Connect token is not accepted by the SCIM API.

## Users

SCIM users have a server-generated `id`. Lakekeeper stores the user under the ID `<IDP_ID>~<subject>`, where the subject is the value of the configured subject attribute. The subject attribute must not change after a user is created.

`userName` is required and unique. `externalId` is unique when present and is required when `SUBJECT_ATTRIBUTE` is `external_id`. Creating a SCIM user for a Lakekeeper user ID that already exists adopts that user.

Setting `active` to `false` or deleting the user soft-deletes the Lakekeeper user and removes their role assignments and grants. Setting `active` to `true` creates an active user again without restoring old grants. Deleting a SCIM user also removes its SCIM mapping, so a later create returns a new SCIM ID.

## Groups

A SCIM group is a role in the configured project and role provider namespace. `displayName` is required and becomes the role name. The role's source ID is the group's `externalId` when present and otherwise the generated SCIM group ID. Creating a group adopts an existing role with the same project, provider, and source ID, keeping its grants. The `externalId` of an existing group cannot change.

Group `members` must reference SCIM user IDs that already exist. The member list is authoritative: creating or replacing a group converges the role's assignments to the listed members, removing users that were dropped. A request with an unknown member fails without changing the role or its members.

Deleting a SCIM group deletes the role and its grants. If the role was deleted through the management API, the next group update creates it again with a new role ID and without the old grants.

## Identity Provider Setup

Create a SCIM provisioning connection in your identity provider with these settings:

- SCIM base URL: `<base-url>/scim/v2`
- Authentication: bearer token, using the configured `TOKEN` or the contents of `TOKEN_FILE`
- User mapping: set `userName` and `displayName`; map `emails` for the email address; map `active`. Map `externalId` to the token subject used in Lakekeeper when `SUBJECT_ATTRIBUTE` is `external_id`, or set `SUBJECT_ATTRIBUTE=user_name` and use `userName` as the subject.
- Group push: enable pushing group display names and member lists. Lakekeeper does not create groups that the identity provider does not push.

The SCIM base URL serves the standard discovery, `Users`, `Groups`, and their resource endpoints. Filtering supports one `attribute eq "value"` expression on `id`, `userName`, and `externalId` for users and on `id`, `displayName`, and `externalId` for groups. Collection requests support `startIndex` (starting at 1) and `count` (at most 200; `0` returns totals only). PATCH supports `add`, `remove`, and `replace` for the user and group attributes that Lakekeeper maps. Bulk operations, sorting, ETags, password changes, and other filter operators are not supported.

## Authorization Backends

SCIM user provisioning works with every authorization backend. Group endpoints require role assignments to be stored in the catalog and answer `501` when the authorization backend owns role assignments, including OpenFGA. Use a [role provider](./configuration.md#role-provider) or manage roles through the management API with OpenFGA.

While SCIM is enabled, the configured role provider namespace is reported in `managed-role-providers` on the server information endpoint and is protected like other provider namespaces. The management API refuses creating roles in that namespace, renaming or rebinding its roles, and editing their members. Deleting a SCIM-managed role is allowed; the next group update creates the role again without its grants.
