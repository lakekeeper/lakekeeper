<!-- Title must start with feat, fix, docs or chore; it may include an optional scope, and ! before the colon for a breaking change as described under Breaking changes. Other types fail the title check. -->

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
<!-- Only behaviour changes that users or operators see: the REST APIs, configuration, defaults, authorization decisions or the audit log. Who is affected and what they must do. Write "None" if not applicable. A change to the Rust API is not a breaking change: list it under Downstream follow-up. -->

## Downstream follow-up
<!-- Public Rust items added, renamed, removed or changed, for code that builds on the crates. Write "None" if not applicable. -->
