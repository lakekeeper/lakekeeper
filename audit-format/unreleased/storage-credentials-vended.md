---
level: minor
---

A response that carries vended storage credentials can write an operation record with the new `operation` value `storage_credentials_vended` and the `outcome` `success`. The record is off by default. `LAKEKEEPER__AUDIT__TRACING__RECORD_VENDED_CREDENTIALS=true` turns it on.

New `context` of the record:

```text
warehouse_id, resource_type, resource_id, namespace, name, location, storage_permissions,
credential_type, credential_id (optional), expires_at (optional), from_cache, endpoint
```

New value sets:

- `credential_type`: `s3_sts`, `r2_temporary_credentials`, `aliyun_sts`, `adls_service_sas`, `adls_user_delegation_sas`, `onelake_user_delegation_sas`, `gcs_downscoped_token`.
- `storage_permissions`: `read`, `read_write`, `read_write_delete`.
- `endpoint`: `load_table`, `load_table_credentials`, `create_table`, `register_table`, `load_generic_table`, `load_generic_table_credentials`.

`resource_type` takes its values from the grant records' `resource_type`.

**What to do:** Nothing, while the record is off. When you turn it on, accept the new `operation` value and its `context`.
