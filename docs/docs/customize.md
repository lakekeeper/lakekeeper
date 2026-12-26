---
description: "Extend Lakekeeper in Rust: swap backends and implement traits and hooks for authorization, secret storage, event publishing and custom endpoints."
---

# Customize

Customizability is one of the core features that sets Lakekeeper apart from other Iceberg REST Catalog implementations. Almost every part of the server is a Rust trait or an injectable hook, so you can replace a backend or extend behaviour — for example to grant access to tables via your company's data-governance solution, persist secrets in a vault you already operate, react to every table change, expose custom endpoints, or publish events to your messaging system.

There are two ways to extend Lakekeeper, and the canonical list of everything you can supply is the [`ServeConfiguration`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/serve.rs) struct passed to [`serve()`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/serve.rs).

## Compile-time backends (generic parameters)

These are the type parameters of `serve<C: CatalogStore, S: SecretStore, A: Authorizer, N: Authenticator>` and [`CatalogServer<C, A, S>`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/server/mod.rs). Choosing an implementation is a build-time decision, so an integration is type-checked when you compile the server — there is no runtime plugin loading.

| Component | Trait | Responsibility | Ships with |
|-----------|-------|----------------|------------|
| `Catalog` | [`CatalogStore`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/service/catalog_store.rs) | Persistence for Warehouses, Namespaces, Tables, Views, and other entities. | Postgres (`lakekeeper-storage-postgres`) |
| `SecretStore` | [`SecretStore`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/service/secrets.rs) | Secure storage for storage credentials and other secrets. | Postgres, HashiCorp Vault-compatible KV v2 (`lakekeeper-secrets-kv2`) |
| `Authorizer` | [`Authorizer`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/service/authz/mod.rs) | The permission system. May expose its own management APIs. Default: `AllowAllAuthorizer`. | `AllowAll`, OpenFGA |
| `Authenticator` | [`limes::Authenticator`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/serve.rs) | Token authentication chain. Lakekeeper reads the user's name, email, user type and roles from the identity that the authenticator returns, as described in [Authentication](./authentication.md#openid-provider). The `ROLES_CLAIM` and `DISPLAY_NAME_TEMPLATE` settings of an OpenID provider apply to tokens whose IdP id is the id of that provider: `oidc` for `LAKEKEEPER__OPENID_PROVIDER_URI`, and `<IDP_ID>` for `LAKEKEEPER__OPENID_PROVIDERS__<IDP_ID>__URI`. A Kubernetes identity has no roles. The [authentication cache](./configuration.md#authentication-cache) covers the authenticators that `get_default_authenticator_from_config` builds. To cache a custom authenticator, wrap it in `limes::cache::CachedAuthenticator`. Default: `AuthenticatorEnum`. | OIDC/OAuth2, Kubernetes |

## Runtime extension points (`ServeConfiguration`)

These are fields of `ServeConfiguration`, set with its builder when the server starts. Several accept a list, so multiple implementations can be active at once.

| Field | Trait / type | What it lets you do |
|-------|--------------|---------------------|
| `event_dispatcher` | [`EventListener`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/service/events/dispatch.rs) | React to strongly-typed domain events — table created/dropped/renamed/registered, transaction committed, view changes, and more. Override only the events you care about. Lakekeeper does not call `transaction_committed` for a table commit that changes nothing. |
| `cloud_event_sinks` | [`CloudEventBackend`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/service/events/publisher.rs) | Receive those changes as serialized [CloudEvents](https://cloudevents.io) and forward them somewhere. Ships with Kafka, NATS, and tracing sinks. |
| `contract_verification` | [`ContractVerification`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/service/contract_verification.rs) | Veto table/view changes — for example when a data contract would be violated. Implementations are collected into `ContractVerifiers`. |
| `admission_gates` | [`AdmissionGate`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/service/admission.rs) | Accept or reject an already-authenticated request before it reaches any handler — e.g. consult an external entitlement service, or suspend a tenant or principal. Gates run before the assume-role check; they are evaluated in order and the first rejection wins. |
| `stats` | [`EndpointStatisticsSink`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/service/endpoint_statistics.rs) | Consume per-project, per-endpoint API call statistics — for chargeback, quotas, or your own monitoring pipeline. |
| `modify_router_fn` | `fn(axum::Router) -> axum::Router` | Modify the HTTP router before serving: add custom routes, middleware, or layers. (The built-in UI is injected exactly this way.) Routes added here have no authentication. For authenticated management routes, use `management_api_extensions`. |
| `management_api_extensions` | [`ManagementApiExtension`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/api/management/v1/extension.rs) | Add your own endpoints to the management API under `/management/v1/`. They are authenticated, checked by the admission gates and counted in endpoint statistics like Lakekeeper's own management endpoints, and they appear in the management OpenAPI document. Lakekeeper does not authorize them: each handler authorizes its request and records it in the audit log itself, for example with the `record_authorization_result` method of [`APIEventContext`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/service/events/context.rs). That method takes an allowed result as an `Authorized` value: the value together with the authorization decisions behind it, which the audit record lists. Name a warehouse path parameter `{warehouse_id}`, so that statistics count the call for that warehouse. The server does not start if an extension breaks a rule, for example if a route overlaps a Lakekeeper route, or if the OpenAPI document of the extension does not describe exactly the routes of the extension. A test can run the same checks with `validate_management_api_extensions`. |
| `register_additional_task_queues_fn` | [`RegisterTaskQueueFn`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/serve.rs) | Register custom background task queues alongside the built-in soft-delete expiration and purge queues. |
| `register_additional_background_services_fn` | [`RegisterBackgroundServiceFn`](https://github.com/lakekeeper/lakekeeper/blob/main/crates/lakekeeper/src/serve.rs) | Spawn arbitrary additional background services / futures that share the server's graceful-shutdown lifecycle. |
| `enable_built_in_task_queues` | `bool` | Disable the built-in task queues if you want to run them out-of-process. |

`ServeConfiguration` also accepts `license_status`, `build_info`, and `system_roles`, which downstream binaries (such as Lakekeeper Plus) use to inject build metadata and seed catalog-managed system roles.

### Two layers of event handling

Reacting to changes has two levels, depending on what you need:

* Implement an **`EventListener`** when you want to run typed Rust logic in-process on specific events (the default trait methods are no-ops, so you override only what you care about). Register it via the `EventDispatcher`.
* Provide a **`CloudEventBackend`** when you just want changes shipped out as CloudEvents. The built-in CloudEvents publisher is itself an `EventListener` that fans every event out to all configured `cloud_event_sinks`.

## What the hooks are for

A few common reasons to reach for each one:

* **Custom task queues** run persisted, scheduled background work on Lakekeeper's own task infrastructure — the tasks are stored in the database and picked up by workers across your Lakekeeper instances, so you don't have to stand up a separate scheduler or worry about a single worker dying mid-job. Beyond the built-in soft-delete expiration and purge queues, typical uses include triggering table maintenance/compaction, custom retention and cleanup policies, recomputing statistics, refreshing downstream materialized views, running data-quality or lineage scans, and pushing periodic digests to external systems.
* **Event listeners / cloud-event sinks** keep external systems in step with the catalog without polling — feeding data-discovery and lineage tools, audit pipelines, cache invalidation, or webhooks.
* **Contract verification** enforces organisational rules at write time, for example rejecting a schema change that would break a published data contract.
* **Admission gates** allow or deny an already-authenticated principal before any handler runs. This is separate from the per-resource `Authorizer`. Use one to ask an external control plane whether a caller may use this instance, or to suspend a tenant or principal. A gate sees the user it admits (`AdmissionContext::user_id`) and can test their token against a claim rule (`AdmissionContext::token_claims`) without reading any claim value. It never sees the request's project or warehouse, so the roles it grants hold in every project. A gate returns a terminal `403`, or a `503` with a `Retry-After` when it fails closed because an upstream it needs is unreachable. If a gate governs only some principals — one identity provider or tenant — return `GateDecision::not_applicable()` for the rest instead of `GateDecision::admit()`. Both let the request through, but only the first keeps the requests the gate approved apart from the ones it never examined. Gates run on every authenticated request, so cache aggressively and set your own timeouts. A claim test belongs to the request's token, so never cache its outcome per user. Every gate evaluation is timed for you (`lakekeeper_admission_gate_duration_seconds`); a gate's own cache can report into Lakekeeper's shared `lakekeeper_cache_*` series via the helpers in `lakekeeper::service::cache_metrics`. See [Monitoring](./monitoring.md#admission-gate-metrics).
* **Endpoint-statistics sinks** route usage data into billing/chargeback, per-tenant quotas, or your own dashboards.
* **Router modifications** expose extra endpoints without authentication (custom health/readiness checks) or middleware alongside the catalog — this is how the built-in UI is mounted. For admin endpoints that need authentication, use management API extensions.

## Adding a custom implementation

Extending Lakekeeper always follows the same shape:

1. **Implement the trait.** Each extension point above links to its trait definition — that source is the authoritative, always-current signature.
2. **Wire it in.** For a runtime hook, pass your implementation to the matching `ServeConfiguration` builder field (for example `.cloud_event_sinks(...)`, `.stats(...)`, or `.modify_router_fn(...)`). For a compile-time backend, pass your type as the generic parameter to `serve()` (`CatalogStore`, `SecretStore`, `Authorizer`, `Authenticator`).

The best examples are the implementations Lakekeeper ships — they are compiled against the current traits and never drift out of date:

* **Event sinks** — the Kafka (`lakekeeper-events-kafka`) and NATS (`lakekeeper-events-nats`) crates, plus the in-tree `TracingPublisher`.
* **Catalog & secrets** — `lakekeeper-storage-postgres` and `lakekeeper-secrets-kv2`.
* **Authorizer** — the OpenFGA implementation in [`crates/authz-openfga`](https://github.com/lakekeeper/lakekeeper/tree/main/crates/authz-openfga).

See the [Developer Guide](./developer-guide.md) for building Lakekeeper from sources.
