<!-- Title must start with feat, fix, docs or chore, optionally followed by a scope; other types fail the title check. Put ! before the colon when, and only when, the Breaking changes section lists a change. -->

## Summary
<!-- What changes for users and why. Release notes are written from this. -->

## Related issue
Closes #

## How was this tested?
- [ ] Unit tests added or updated
- [ ] Integration tests added or updated
- Query engine (Spark / Trino / PyIceberg / StarRocks):
- Storage (S3 / MinIO / ADLS / GCS):
- Authorization (None / OpenFGA / OPA):

## Checklist
- [ ] CI passes (tests, clippy, formatting)
- [ ] SQL queries changed: updated `.sqlx/` folder committed
- [ ] Database schema changed: new migration added, no released migration edited
- [ ] New or changed endpoint: authorization check added and OpenAPI spec updated
- [ ] Permissions changed: OpenFGA model updated
- [ ] Audit log fields changed: change note added in `audit-format/unreleased/`
- [ ] Docs updated
- [ ] CLA signed

## Breaking changes
<!-- List a change here when, and only when, some users or operators must act to keep what they already use working as before. Examples: the REST APIs, the CLI, configuration, defaults, metrics, images, authorization decisions, or the audit log (a `major` change note). Say who is affected and what they must do. A change that only code building on the crates must adapt to, such as a Rust API change or a change to the actions a handler checks, is not breaking: list it under Downstream follow-up. A new relation that custom OpenFGA models must define is not breaking either: name it in the Summary. Write "None" if there are none. -->

## Downstream follow-up
<!-- Changes that code building on the crates must adapt to, such as public items renamed, removed or changed in signature or behavior, new required trait methods, new fields or variants of exhaustive structs and enums, changes to the actions a handler checks, incompatible upgrades of crates that lakekeeper re-exports, and changed [patch] entries in Cargo.toml. Write "None" if there are none. -->
