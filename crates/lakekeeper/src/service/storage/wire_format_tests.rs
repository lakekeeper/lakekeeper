//! The JSON of every storage profile type: what a client sends and what the server stores.

use serde_json::{Value, json};

use super::StorageProfile;

fn assert_keeps_its_wire_format(request: Value, stored: &Value) {
    let profile: StorageProfile = serde_json::from_value(request).unwrap();
    assert_eq!(&serde_json::to_value(&profile).unwrap(), stored);
    let again: StorageProfile = serde_json::from_value(stored.clone()).unwrap();
    assert_eq!(&serde_json::to_value(&again).unwrap(), stored);
}

fn assert_minimal_gets_defaults(minimal: Value, stored: &Value) {
    let profile: StorageProfile = serde_json::from_value(minimal).unwrap();
    assert_eq!(&serde_json::to_value(&profile).unwrap(), stored);
}

// Every field has a value other than the one it gets when the key is missing. The request uses
// the aliases `s3-url-detection-mode` and `minio`.
pub(super) fn s3_request() -> Value {
    json!({
        "type": "s3",
        "bucket": "wf-bucket",
        "key-prefix": "wf/prefix",
        "assume-role-arn": "arn:aws:iam::123456789012:role/wf-assume",
        "endpoint": "https://s3.wf.example.com/",
        "region": "eu-west-1",
        "path-style-access": true,
        "sts-role-arn": "arn:aws:iam::123456789012:role/wf-sts",
        "sts-endpoint": "https://sts.wf.example.com/",
        "sts-enabled": true,
        "sts-token-validity-seconds": 7200,
        "sts-session-tags": {"team": "wf"},
        "sts-session-policy-principal": true,
        "flavor": "minio",
        "allow-alternative-protocols": true,
        "allow-object-tagging": true,
        "s3-url-detection-mode": "path",
        "push-s3-delete-disabled": false,
        "aws-kms-key-arn": "arn:aws:kms:eu-west-1:123456789012:key/00000000-0000-4000-8000-000000000000",
        "remote-signing-enabled": false,
        "legacy-md5-behavior": true,
        "storage-layout": {
            "type": "full-hierarchy",
            "namespace": "{name}-{uuid}",
            "tabular": "{name}-{uuid}"
        }
    })
}

pub(super) fn s3_stored() -> Value {
    json!({
        "type": "s3",
        "bucket": "wf-bucket",
        "key-prefix": "wf/prefix",
        "assume-role-arn": "arn:aws:iam::123456789012:role/wf-assume",
        "endpoint": "https://s3.wf.example.com/",
        "region": "eu-west-1",
        "path-style-access": true,
        "sts-role-arn": "arn:aws:iam::123456789012:role/wf-sts",
        "sts-endpoint": "https://sts.wf.example.com/",
        "sts-enabled": true,
        "sts-token-validity-seconds": 7200,
        "sts-session-tags": {"team": "wf"},
        "sts-session-policy-principal": true,
        "flavor": "s3-compat",
        "allow-alternative-protocols": true,
        "allow-object-tagging": true,
        "remote-signing-url-style": "path",
        "push-s3-delete-disabled": false,
        "aws-kms-key-arn": "arn:aws:kms:eu-west-1:123456789012:key/00000000-0000-4000-8000-000000000000",
        "remote-signing-enabled": false,
        "legacy-md5-behavior": true,
        "storage-layout": {
            "type": "full-hierarchy",
            "namespace": "{name}-{uuid}",
            "tabular": "{name}-{uuid}"
        }
    })
}

pub(super) fn stackit_request() -> Value {
    json!({
        "type": "stackit",
        "bucket": "wf-bucket",
        "key-prefix": "wf/prefix",
        "region": "eu01",
        "storage-service": "data-platform",
        "endpoint": "https://dataplatform.wf.example.com/",
        "sts-enabled": false,
        "credentials-group-urn": "urn:sgws:identity::123456789012:group/wf",
        "sts-token-validity-seconds": 7200,
        "remote-signing-enabled": false,
        "push-s3-delete-disabled": false,
        "storage-layout": {"type": "tabular-only", "tabular": "{name}-{uuid}"}
    })
}

pub(super) fn stackit_stored() -> Value {
    json!({
        "type": "stackit",
        "bucket": "wf-bucket",
        "key-prefix": "wf/prefix",
        "region": "eu01",
        "storage-service": "data-platform",
        "endpoint": "https://dataplatform.wf.example.com/",
        "sts-enabled": false,
        "credentials-group-urn": "urn:sgws:identity::123456789012:group/wf",
        "sts-token-validity-seconds": 7200,
        "remote-signing-enabled": false,
        "push-s3-delete-disabled": false,
        "storage-layout": {"type": "tabular-only", "tabular": "{name}-{uuid}"}
    })
}

pub(super) fn gcs_request() -> Value {
    json!({
        "type": "gcs",
        "bucket": "wf-bucket",
        "key-prefix": "wf/prefix",
        "sts-enabled": false,
        "storage-layout": {
            "type": "full-hierarchy",
            "namespace": "{name}-{uuid}",
            "tabular": "{name}-{uuid}"
        }
    })
}

pub(super) fn gcs_stored() -> Value {
    json!({
        "type": "gcs",
        "bucket": "wf-bucket",
        "key-prefix": "wf/prefix",
        "sts-enabled": false,
        "storage-layout": {
            "type": "full-hierarchy",
            "namespace": "{name}-{uuid}",
            "tabular": "{name}-{uuid}"
        }
    })
}

// The request names the type `azdls`; the stored form says `adls`.
pub(super) fn adls_request() -> Value {
    json!({
        "type": "azdls",
        "filesystem": "wf-filesystem",
        "key-prefix": "wf/prefix",
        "account-name": "wfaccount",
        "authority-host": "https://login.wf.example.com/",
        "host": "dfs.wf.example.com",
        "sas-token-validity-seconds": 7200,
        "allow-alternative-protocols": true,
        "sas-enabled": false,
        "storage-layout": {"type": "tabular-only", "tabular": "{name}-{uuid}"}
    })
}

pub(super) fn adls_stored() -> Value {
    json!({
        "type": "adls",
        "filesystem": "wf-filesystem",
        "key-prefix": "wf/prefix",
        "account-name": "wfaccount",
        "authority-host": "https://login.wf.example.com/",
        "host": "dfs.wf.example.com",
        "sas-token-validity-seconds": 7200,
        "allow-alternative-protocols": true,
        "sas-enabled": false,
        "storage-layout": {"type": "tabular-only", "tabular": "{name}-{uuid}"}
    })
}

// `OneLake` accepts only the default storage layout when it normalizes; plain serde accepts any.
pub(super) fn onelake_request() -> Value {
    json!({
        "type": "onelake",
        "workspace-id": "11111111-1111-4111-8111-111111111111",
        "lakehouse-id": "22222222-2222-4222-8222-222222222222",
        "directory-rel-path": "wf/dir",
        "top-level-folder": "Tables",
        "endpoint-mode": {"type": "regional", "region": "westus"},
        "sas-token-validity-seconds": 1800,
        "sas-enabled": false,
        "authority-host": "https://login.wf.example.com/",
        "storage-layout": {"type": "default"}
    })
}

pub(super) fn onelake_stored() -> Value {
    json!({
        "type": "onelake",
        "workspace-id": "11111111-1111-4111-8111-111111111111",
        "lakehouse-id": "22222222-2222-4222-8222-222222222222",
        "directory-rel-path": "wf/dir",
        "top-level-folder": "Tables",
        "endpoint-mode": {"type": "regional", "region": "westus"},
        "sas-token-validity-seconds": 1800,
        "sas-enabled": false,
        "authority-host": "https://login.wf.example.com/",
        "storage-layout": {"type": "default"}
    })
}

#[cfg(feature = "test-utils")]
pub(super) fn memory_request() -> Value {
    json!({
        "type": "memory",
        "base-location": "memory://wf-location",
        "storage-layout": {
            "type": "full-hierarchy",
            "namespace": "{name}-{uuid}",
            "tabular": "{name}-{uuid}"
        }
    })
}

#[cfg(feature = "test-utils")]
pub(super) fn memory_stored() -> Value {
    json!({
        "type": "memory",
        "base-location": "memory://wf-location",
        "storage-layout": {
            "type": "full-hierarchy",
            "namespace": "{name}-{uuid}",
            "tabular": "{name}-{uuid}"
        }
    })
}

// The connection part of each stored profile above, with its type.
pub(super) fn s3_connection() -> Value {
    json!({
        "type": "s3",
        "bucket": "wf-bucket",
        "key-prefix": "wf/prefix",
        "region": "eu-west-1",
        "endpoint": "https://s3.wf.example.com/",
        "flavor": "s3-compat",
        "path-style-access": true,
        "legacy-md5-behavior": true,
        "assume-role-arn": "arn:aws:iam::123456789012:role/wf-assume",
        "sts-endpoint": "https://sts.wf.example.com/",
        "sts-session-tags": {"team": "wf"},
        "aws-kms-key-arn": "arn:aws:kms:eu-west-1:123456789012:key/00000000-0000-4000-8000-000000000000"
    })
}

pub(super) fn stackit_connection() -> Value {
    json!({
        "type": "stackit",
        "bucket": "wf-bucket",
        "key-prefix": "wf/prefix",
        "region": "eu01",
        "storage-service": "data-platform",
        "endpoint": "https://dataplatform.wf.example.com/"
    })
}

pub(super) fn gcs_connection() -> Value {
    json!({
        "type": "gcs",
        "bucket": "wf-bucket",
        "key-prefix": "wf/prefix"
    })
}

pub(super) fn adls_connection() -> Value {
    json!({
        "type": "adls",
        "filesystem": "wf-filesystem",
        "key-prefix": "wf/prefix",
        "account-name": "wfaccount",
        "authority-host": "https://login.wf.example.com/",
        "host": "dfs.wf.example.com"
    })
}

pub(super) fn onelake_connection() -> Value {
    json!({
        "type": "onelake",
        "workspace-id": "11111111-1111-4111-8111-111111111111",
        "lakehouse-id": "22222222-2222-4222-8222-222222222222",
        "directory-rel-path": "wf/dir",
        "top-level-folder": "Tables",
        "endpoint-mode": {"type": "regional", "region": "westus"},
        "authority-host": "https://login.wf.example.com/"
    })
}

#[cfg(feature = "test-utils")]
pub(super) fn memory_connection() -> Value {
    json!({
        "type": "memory",
        "base-location": "memory://wf-location"
    })
}

#[test]
fn s3_profile_keeps_its_wire_format() {
    assert_keeps_its_wire_format(s3_request(), &s3_stored());
}

#[test]
fn s3_minimal_profile_gets_todays_defaults() {
    assert_minimal_gets_defaults(
        json!({"type": "s3", "bucket": "b", "region": "r", "sts-enabled": true}),
        &json!({
            "type": "s3",
            "bucket": "b",
            "key-prefix": null,
            "assume-role-arn": null,
            "endpoint": null,
            "region": "r",
            "path-style-access": null,
            "sts-role-arn": null,
            "sts-endpoint": null,
            "sts-enabled": true,
            "sts-token-validity-seconds": 3600,
            "sts-session-tags": {},
            "sts-session-policy-principal": null,
            "flavor": "aws",
            "allow-alternative-protocols": null,
            "allow-object-tagging": null,
            "remote-signing-url-style": "auto",
            "push-s3-delete-disabled": true,
            "aws-kms-key-arn": null,
            "remote-signing-enabled": true,
            "legacy-md5-behavior": null,
            "storage-layout": null
        }),
    );
}

#[test]
fn stackit_profile_keeps_its_wire_format() {
    assert_keeps_its_wire_format(stackit_request(), &stackit_stored());
}

#[test]
fn stackit_minimal_profile_gets_todays_defaults() {
    assert_minimal_gets_defaults(
        json!({"type": "stackit", "bucket": "b", "region": "eu01"}),
        &json!({
            "type": "stackit",
            "bucket": "b",
            "key-prefix": null,
            "region": "eu01",
            "storage-service": "object-storage",
            "endpoint": null,
            "sts-enabled": true,
            "credentials-group-urn": null,
            "sts-token-validity-seconds": 3600,
            "remote-signing-enabled": true,
            "push-s3-delete-disabled": true,
            "storage-layout": null
        }),
    );
}

#[test]
fn gcs_profile_keeps_its_wire_format() {
    assert_keeps_its_wire_format(gcs_request(), &gcs_stored());
}

#[test]
fn gcs_minimal_profile_gets_todays_defaults() {
    assert_minimal_gets_defaults(
        json!({"type": "gcs", "bucket": "b"}),
        &json!({
            "type": "gcs",
            "bucket": "b",
            "key-prefix": null,
            "sts-enabled": true,
            "storage-layout": null
        }),
    );
}

#[test]
fn adls_profile_keeps_its_wire_format() {
    assert_keeps_its_wire_format(adls_request(), &adls_stored());
}

#[test]
fn adls_minimal_profile_gets_todays_defaults() {
    assert_minimal_gets_defaults(
        json!({"type": "adls", "filesystem": "f", "account-name": "a"}),
        &json!({
            "type": "adls",
            "filesystem": "f",
            "key-prefix": null,
            "account-name": "a",
            "authority-host": null,
            "host": null,
            "sas-token-validity-seconds": null,
            "allow-alternative-protocols": false,
            "sas-enabled": true,
            "storage-layout": null
        }),
    );
}

#[test]
fn onelake_profile_keeps_its_wire_format() {
    assert_keeps_its_wire_format(onelake_request(), &onelake_stored());
}

#[test]
fn onelake_minimal_profile_gets_todays_defaults() {
    assert_minimal_gets_defaults(
        json!({
            "type": "onelake",
            "workspace-id": "11111111-1111-4111-8111-111111111111",
            "lakehouse-id": "22222222-2222-4222-8222-222222222222"
        }),
        &json!({
            "type": "onelake",
            "workspace-id": "11111111-1111-4111-8111-111111111111",
            "lakehouse-id": "22222222-2222-4222-8222-222222222222",
            "directory-rel-path": null,
            "top-level-folder": "Files",
            "endpoint-mode": {"type": "default"},
            "sas-token-validity-seconds": null,
            "sas-enabled": true,
            "authority-host": null,
            "storage-layout": null
        }),
    );
}

#[cfg(feature = "test-utils")]
#[test]
fn memory_profile_keeps_its_wire_format() {
    assert_keeps_its_wire_format(memory_request(), &memory_stored());
}

#[cfg(feature = "test-utils")]
#[test]
fn memory_minimal_profile_gets_todays_defaults() {
    assert_minimal_gets_defaults(
        json!({"type": "memory", "base-location": "memory://x"}),
        &json!({
            "type": "memory",
            "base-location": "memory://x",
            "storage-layout": null
        }),
    );
}
