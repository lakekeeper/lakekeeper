---
title: "Admission Gates"
description: "Configure admission gates in Lakekeeper Plus to allow or deny authenticated requests before they reach a handler, using an external entitlement service."
source: "https://docs.lakekeeper.io/docs/latest/admission/"
---

# Admission Gates { #admission-gates .lkp }

An **admission gate** makes a coarse allow/deny decision about an *already-authenticated* request **before it reaches any handler** — distinct from the per-resource [Authorizer](./authorization.md). Use one to consult an external control-plane entitlement service, or to suspend a tenant or principal.

Gates run on every authenticated request, in order, before the `x-assume-role` check and before any handler. The first rejection wins. A gate decides about the user: it sees the user's identity provider and subject and can check the claims of their token, never the project or warehouse of the request. The roles it grants hold in every project and at server actions, on the user's own requests. A gate returns either a terminal `403 Forbidden` or — when it fails closed because an upstream it depends on is unreachable — a `503` with a `Retry-After`.

The gate seam itself ([`AdmissionGate`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/service/admission.rs)) is a Rust trait; see [Customize](./customize.md) to implement your own. This page documents the **external enforce-endpoint gate** that ships ready-to-configure with Lakekeeper Plus.

## When to use it

This gate is for deployments whose IdP issues **broad, non-instance-scoped tokens**, where a separate service — not the token — is authoritative for whether the caller may use *this* Lakekeeper instance. After authentication, the gate asks that service, per caller, and either lets the request through or rejects it.

If your tokens already carry the entitlement of every user (claims, roles, audience), rely on [authentication](./authentication.md) with [required claims](./configuration.md#required-claims) and on [authorization](./authorization.md) alone. If they carry it for some users only, for example the members of one group, a check can [admit those users on their token](#satisfied-by-claims), give them the check's role, and ask the service about everyone else.

## How it works

The gate evaluates one or more named **checks** against a configured enforce endpoint. **A check carries its own complete request body** (any JSON shape), so the gate imposes no schema on the enforce API — you decide what the endpoint sees. Each check with a body is a single `POST`; the decision is the HTTP status:

| Upstream status                            | `kind = "gating"`                       | `kind = "role_granting"`      |
| ------------------------------------------ | --------------------------------------- | ----------------------------- |
| `2xx`                                      | admit + grant role                      | grant role                    |
| `403` (exactly)                            | **reject request (`403`)**              | withhold role, continue       |
| any other status, timeout, network error  | **`503` + `Retry-After`** (fail closed) | same — `503` fail closed      |

Only an exact `403` is read as an authoritative deny. Every other non-`2xx` status — including other `4xx` (e.g. `400`, `401`, `404`, `429`) and any `5xx` — is treated as the endpoint being unable to give a verdict, so the gate fails closed with a `503`. This is deliberate: a misconfigured or malfunctioning enforce endpoint must never silently admit. If your endpoint signals "denied" with a status other than `403`, map it to `403` on its side.

When the gate admits a request, each check that passed adds its role to the request's admission roles. Authorization then uses these roles. Under [Cedar](./authorization-cedar.md#role-matching-with-project_roles), name an admission role like any group, for example `principal.project_roles.contains({provider_id: "control-plane", source_id: "instance-access"})` for the [example](#example) below.

- **Operator-defined body.** A check's `body` is a JSON string of arbitrary shape, parsed and validated once at startup. The only substitutions the gate makes are the user-derived placeholders `{{subject}}` (the user's subject in its identity provider) and `{{idp_id}}` inside string values; everything else is sent literally. Invalid JSON or an unknown placeholder is rejected at startup. The gate models no "actions"/"resource" concepts — those are just whatever you write in the body.
- **IdP-scoped.** The gate only governs users of the configured `idp_id`. Users of any other identity provider pass through untouched and are reported as `skipped`, not `admitted`, so the requests the gate approved stay distinguishable from the ones it never examined. At startup the `idp_id` is checked against the providers the server authenticates. An id matching none of them would govern nobody while the gate still looked healthy, so the server refuses to start instead.
- **Cached.** Decisions are cached in memory per `(subject, check)` for `cache_ttl_secs`. Both allow *and* deny are cached, so a denied-but-authenticated caller triggers at most one upstream call per TTL and cannot amplify load; transient `5xx`/timeout results are never cached.
- **Satisfied by claims.** A check can list claim rules. A token that satisfies all of them passes the check without a call to the endpoint and gets the check's role. A check with claim rules and no body is decided by the token alone. See [Satisfied by claims](#satisfied-by-claims).
- **Fail closed.** Anything other than `2xx`/`403` becomes a `503` with `Retry-After`. Since Lakekeeper Plus 0.15.2, if a gating check rejects the request while another check fails closed, the caller gets `403`, not `503`.

## Monitoring

Every gate evaluation is timed as `lakekeeper_admission_gate_duration_seconds{gate, outcome}`, each enforce call as `lakekeeper_admission_enforce_call_duration_seconds{check, outcome}`, and the decision cache reports into the shared `lakekeeper_cache_*` series under `cache_type="admission_enforce"`. See [Monitoring > External Enforce Gate](./monitoring.md#external-enforce-gate) for the queries that matter — rejection rate, fail-closed rate, and the load the gate puts on your enforce endpoint.

## Configuration

The gate is **disabled unless an `[admission_enforce]` block is present**. Like [Cedar derivations](./authorization-cedar.md) and [role providers](./configuration.md#role-provider), this is nested config, so it is configured via a TOML file with full environment-variable parity — point `LAKEKEEPER__ADMISSION_ENFORCE_FILE` at a TOML file, and/or set `LAKEKEEPER__ADMISSION_ENFORCE__*` variables on top.

Unknown keys are refused: a typo in the gate block or in a check fails startup rather than leaving the setting it was meant to be at its default.

### `[admission_enforce]`

| Key                            | Required | Default | Description                                                       |
| ------------------------------ | -------- | ------- | ----------------------------------------------------------------- |
| `endpoint`                     | yes      | —       | Enforce endpoint URL (`POST`). Validated at startup.              |
| `idp_id`                       | yes      | —       | Only govern users of this IdP; others are admitted untouched. Must name a provider this server authenticates, or startup fails. |
| `role_provider_id`             | yes      | —       | Provider namespace for the synthesized admission roles.           |
| `cache_ttl_secs`               | no       | `60`    | TTL for cached allow/deny decisions.                              |
| `cache_max_entries`            | no       | `10000` | Max cached decisions.                                             |
| `request_timeout_secs`         | no       | `5`     | Per-request timeout.                                              |
| `connect_timeout_secs`         | no       | `2`     | Connection timeout.                                               |
| `unavailable_retry_after_secs` | no       | `5`     | `Retry-After` returned on the fail-closed `503`.                  |
| `headers`                      | no       | `{}`    | Extra static headers sent on every call (e.g. a service API key). |
| `checks`                       | yes      | —       | Named map of checks (at least one). See below.                   |

### `[admission_enforce.checks.<name>]`

Each check is keyed by a name you choose (used in the cache key and logs). Use lowercase letters, digits, and underscores, so the name round-trips through `…__CHECKS__<NAME>__…` environment variables.

| Key                | Required | Default          | Description                                                            |
| ------------------ | -------- | ---------------- | --------------------------------------------------------------------- |
| `kind`             | yes      | —                | `gating` (a deny rejects the request) or `role_granting` (a deny withholds the role). |
| `body`             | no       | —                | This check's complete request body as a JSON string (any shape; parsed at startup). `{{subject}}`/`{{idp_id}}` are substituted; everything else is literal. Required unless the check has `satisfied_by_claims`. |
| `role_source_id`   | yes      | —                | Source id of the admission role granted when the check passes.        |
| `role_provider_id` | no       | gate-level value | Override the role provider namespace for this check.                  |
| `satisfied_by_claims` | no    | —                | Claim rules, keyed by a rule name you choose, that pass this check without asking the endpoint. See [Satisfied by claims](#satisfied-by-claims). |

### Satisfied by claims { #satisfied-by-claims }

_Since Lakekeeper Plus 0.15.2, any check can have claim rules. They grant the check's role, and a check with claim rules needs no `body`._

A check passes without asking the endpoint when the request's token satisfies **all** of the check's `satisfied_by_claims` rules. The check then reads "the endpoint allows the user, **or** the token carries these claims". For example, a gating check can admit the members of an identity-provider group, while the endpoint decides for everyone else. A `role_granting` check can give the members of a group an admin role.

Each rule is written like a [required claim](./configuration.md#required-claims) and matches the same way: a `claim` path, exactly one of `any_of`, `all_of`, `none_of` or `exists`, and an optional `separator`.

- **Grants the check's role.** A user who passes on their token gets the check's role, as if the endpoint had allowed them.
- **Judged per request.** The claims belong to the token, so the result is never cached, and a cached deny does not hold back a token that carries the claims. A user who loses a claim in the identity provider keeps passing until their token expires.
- **Without a body, the token alone decides.** A token without the claims gets a deny: a gating check rejects the request, and a `role_granting` check withholds its role. A rejection gets the usual audit record. A withheld role gets none, because it would repeat on every request of every user without the claims. Only the [metrics](./monitoring.md#external-enforce-gate) count it.
- **Only its own check.** Every other check with a body still asks the endpoint, and still fails closed when it is unreachable.

The server refuses to start if a check has neither `body` nor `satisfied_by_claims`, if `satisfied_by_claims` is empty or holds a malformed rule, or if its rules only exclude (`none_of`, `exists = false`). Rules that only exclude would pass almost every token.

## Example

```toml
[admission_enforce]
endpoint         = "https://control-plane.internal/v1/authorize"
idp_id           = "oidc"
role_provider_id = "control-plane"
cache_ttl_secs   = 60

# A `403` here rejects the request outright.
[admission_enforce.checks.instance_access]
kind           = "gating"
role_source_id = "instance-access"
body = '''
{ "subject": "{{subject}}",
  "resource": "102befc3-424d-479e-b1f7-bb47c1e1a1a2",
  "resourceType": "project",
  "actions": ["workflows.instance.read"] }
'''

# Members of the `data-team` group pass `instance_access` on their token;
# the endpoint decides for everyone else.
[admission_enforce.checks.instance_access.satisfied_by_claims.data_team]
claim  = "groups"
any_of = ["data-team"]

# A `403` here only withholds the role; the request still proceeds.
[admission_enforce.checks.workflow_editor]
kind           = "role_granting"
role_source_id = "workflow-editor"
body = '''
{ "subject": "{{subject}}",
  "resource": "102befc3-424d-479e-b1f7-bb47c1e1a1a2",
  "resourceType": "project",
  "actions": ["workflows.instance.update", "workflows.instance.delete"] }
'''

# Members of the `platform-admins` group get the `admin` role. The check has
# no body: the token alone decides, and the endpoint is never asked.
[admission_enforce.checks.admins]
kind           = "role_granting"
role_source_id = "admin"

[admission_enforce.checks.admins.satisfied_by_claims.platform_admins]
claim  = "groups"
any_of = ["platform-admins"]
```

The body shape is entirely yours — a different enforce API (e.g. OPA-style `{"input": {...}}`) is just a different `body`, with no code change:

```toml
[admission_enforce.checks.can_read]
kind           = "gating"
role_source_id = "reader"
body = '''{ "input": { "user": "{{subject}}", "tenant": "acme", "verb": "read" } }'''
```

### Configuring via environment variables

Because the body is a single JSON string, the whole config — including bodies with arrays and mixed-case keys — round-trips through environment variables with full parity. The example above is equivalent to:

```bash
LAKEKEEPER__ADMISSION_ENFORCE__ENDPOINT='https://control-plane.internal/v1/authorize'
LAKEKEEPER__ADMISSION_ENFORCE__IDP_ID='oidc'
LAKEKEEPER__ADMISSION_ENFORCE__ROLE_PROVIDER_ID='control-plane'
LAKEKEEPER__ADMISSION_ENFORCE__CHECKS__INSTANCE_ACCESS__KIND='gating'
LAKEKEEPER__ADMISSION_ENFORCE__CHECKS__INSTANCE_ACCESS__ROLE_SOURCE_ID='instance-access'
LAKEKEEPER__ADMISSION_ENFORCE__CHECKS__INSTANCE_ACCESS__BODY='{"subject":"{{subject}}","resource":"102befc3-424d-479e-b1f7-bb47c1e1a1a2","resourceType":"project","actions":["workflows.instance.read"]}'
LAKEKEEPER__ADMISSION_ENFORCE__CHECKS__INSTANCE_ACCESS__SATISFIED_BY_CLAIMS__DATA_TEAM__CLAIM='groups'
LAKEKEEPER__ADMISSION_ENFORCE__CHECKS__INSTANCE_ACCESS__SATISFIED_BY_CLAIMS__DATA_TEAM__ANY_OF='["data-team"]'
LAKEKEEPER__ADMISSION_ENFORCE__CHECKS__WORKFLOW_EDITOR__KIND='role_granting'
LAKEKEEPER__ADMISSION_ENFORCE__CHECKS__WORKFLOW_EDITOR__ROLE_SOURCE_ID='workflow-editor'
LAKEKEEPER__ADMISSION_ENFORCE__CHECKS__WORKFLOW_EDITOR__BODY='{"subject":"{{subject}}","resource":"102befc3-424d-479e-b1f7-bb47c1e1a1a2","resourceType":"project","actions":["workflows.instance.update","workflows.instance.delete"]}'
LAKEKEEPER__ADMISSION_ENFORCE__CHECKS__ADMINS__KIND='role_granting'
LAKEKEEPER__ADMISSION_ENFORCE__CHECKS__ADMINS__ROLE_SOURCE_ID='admin'
LAKEKEEPER__ADMISSION_ENFORCE__CHECKS__ADMINS__SATISFIED_BY_CLAIMS__PLATFORM_ADMINS__CLAIM='groups'
LAKEKEEPER__ADMISSION_ENFORCE__CHECKS__ADMINS__SATISFIED_BY_CLAIMS__PLATFORM_ADMINS__ANY_OF='["platform-admins"]'
```

!!! note "Body is one variable"
    The entire body is a single JSON string, so set it as one `…__BODY` variable rather than per-field keys. This keeps arrays and mixed-case keys (e.g. `resourceType`) intact — a `__`-split native map cannot express either.

As with [role providers](./configuration.md#role-provider), the two approaches combine: load non-sensitive config from the file and inject secrets (e.g. a service API key in `headers`) via env vars on top.
