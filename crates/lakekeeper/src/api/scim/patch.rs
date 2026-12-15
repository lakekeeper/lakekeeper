use serde::{Deserialize, Deserializer};

use super::{
    error::{ScimError, ScimResult},
    filter::{ParsedFilter, parse_filter},
    types::{deserialize_normalized, normalize_object_keys, normalize_scim_object_value},
};

#[derive(Debug, Clone)]
pub(crate) struct ScimPatchRequest {
    pub(crate) schemas: Vec<String>,
    pub(crate) operations: Vec<ScimPatchOperation>,
}

#[derive(Deserialize)]
struct ScimPatchRequestWire {
    #[serde(default, rename = "schemas")]
    schemas: Vec<String>,
    #[serde(rename = "Operations")]
    operations: Vec<ScimPatchOperation>,
}

impl<'de> Deserialize<'de> for ScimPatchRequest {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = deserialize_normalized::<_, ScimPatchRequestWire, _>(deserializer, |value| {
            normalize_object_keys(value, &["schemas", "Operations"], |_, _| {});
        })?;
        Ok(Self {
            schemas: wire.schemas,
            operations: wire.operations,
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ScimPatchOperation {
    pub(crate) op: String,
    pub(crate) path: Option<String>,
    pub(crate) value: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct ScimPatchOperationWire {
    #[serde(rename = "op")]
    op: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    value: Option<serde_json::Value>,
}

impl<'de> Deserialize<'de> for ScimPatchOperation {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = deserialize_normalized::<_, ScimPatchOperationWire, _>(deserializer, |value| {
            normalize_object_keys(value, &["op", "path", "value"], |key, child| {
                if key == "value" {
                    normalize_scim_object_value(child);
                }
            });
        })?;
        Ok(Self {
            op: wire.op,
            path: wire.path,
            value: wire.value,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PatchOpKind {
    Add,
    Remove,
    Replace,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PatchPath {
    Root,
    Active,
    UserName,
    ExternalId,
    DisplayName,
    Name,
    NameFormatted,
    NameGivenName,
    NameFamilyName,
    Emails,
    EmailValue { r#type: Option<String> },
    Members,
    MembersByValue(String),
}

#[derive(Debug, Clone)]
pub(crate) struct ParsedPatchOperation {
    pub(crate) op: PatchOpKind,
    pub(crate) path: PatchPath,
    pub(crate) value: Option<serde_json::Value>,
}

pub(crate) fn parse_patch_request(
    request: &ScimPatchRequest,
) -> ScimResult<Vec<ParsedPatchOperation>> {
    if !request
        .schemas
        .iter()
        .any(|schema| schema == super::types::URN_SCIM_PATCH_OP)
    {
        return Err(ScimError::invalid_syntax(
            "PATCH request must declare the PatchOp schema.",
        ));
    }
    if request.operations.is_empty() {
        return Err(ScimError::invalid_syntax(
            "PATCH request must contain at least one operation.",
        ));
    }
    request
        .operations
        .iter()
        .map(parse_patch_operation)
        .collect()
}

fn parse_patch_operation(operation: &ScimPatchOperation) -> ScimResult<ParsedPatchOperation> {
    let op = match operation.op.to_ascii_lowercase().as_str() {
        "add" => PatchOpKind::Add,
        "remove" => PatchOpKind::Remove,
        "replace" => PatchOpKind::Replace,
        _ => {
            return Err(ScimError::invalid_syntax(format!(
                "Unsupported PATCH op `{}`.",
                operation.op
            )));
        }
    };
    let path = match operation.path.as_deref() {
        None => PatchPath::Root,
        Some(path) => parse_patch_path(path)?,
    };
    if matches!(op, PatchOpKind::Add | PatchOpKind::Replace) && operation.value.is_none() {
        return Err(ScimError::invalid_syntax(
            "PATCH add and replace require a value.",
        ));
    }
    Ok(ParsedPatchOperation {
        op,
        path,
        value: operation.value.clone(),
    })
}

fn parse_patch_path(path: &str) -> ScimResult<PatchPath> {
    let path = path.trim();
    if path.is_empty() {
        return Ok(PatchPath::Root);
    }
    match path.to_ascii_lowercase().as_str() {
        "active" => Ok(PatchPath::Active),
        "username" => Ok(PatchPath::UserName),
        "externalid" => Ok(PatchPath::ExternalId),
        "displayname" => Ok(PatchPath::DisplayName),
        "name" => Ok(PatchPath::Name),
        "name.formatted" => Ok(PatchPath::NameFormatted),
        "name.givenname" => Ok(PatchPath::NameGivenName),
        "name.familyname" => Ok(PatchPath::NameFamilyName),
        "emails" => Ok(PatchPath::Emails),
        "emails.value" => Ok(PatchPath::EmailValue { r#type: None }),
        "members" => Ok(PatchPath::Members),
        _ => parse_filtered_path(path),
    }
}

fn strip_prefix_ascii_ci<'a>(value: &'a str, prefix: &str) -> Option<&'a str> {
    value
        .get(..prefix.len())
        .filter(|head| head.eq_ignore_ascii_case(prefix))
        .map(|_| &value[prefix.len()..])
}

fn strip_suffix_ascii_ci<'a>(value: &'a str, suffix: &str) -> Option<&'a str> {
    let split = value.len().checked_sub(suffix.len())?;
    value
        .get(split..)
        .filter(|tail| tail.eq_ignore_ascii_case(suffix))
        .map(|_| &value[..split])
}

fn parse_filtered_path(path: &str) -> ScimResult<PatchPath> {
    if let Some(inner) =
        strip_prefix_ascii_ci(path, "members[").and_then(|rest| strip_suffix_ascii_ci(rest, "]"))
    {
        let ParsedFilter::Eq { attribute, value } = parse_filter(inner)
            .map_err(|_| ScimError::invalid_path(format!("Unsupported PATCH path `{path}`.")))?;
        if attribute.eq_ignore_ascii_case("value") {
            return Ok(PatchPath::MembersByValue(value));
        }
        return Err(ScimError::invalid_path(format!(
            "Unsupported PATCH path `{path}`."
        )));
    }
    if let Some(inner) = strip_prefix_ascii_ci(path, "emails[")
        .and_then(|rest| strip_suffix_ascii_ci(rest, "].value"))
    {
        let ParsedFilter::Eq { attribute, value } = parse_filter(inner)
            .map_err(|_| ScimError::invalid_path(format!("Unsupported PATCH path `{path}`.")))?;
        if attribute.eq_ignore_ascii_case("type") {
            return Ok(PatchPath::EmailValue {
                r#type: Some(value),
            });
        }
    }
    Err(ScimError::invalid_path(format!(
        "Unsupported PATCH path `{path}`."
    )))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn patch_parses_group_member_remove() {
        let request: ScimPatchRequest = serde_json::from_value(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "remove",
                "path": r#"members[value eq "6d5e3c33-1111-2222-3333-444444444444"]"#
            }]
        }))
        .unwrap();
        let ops = parse_patch_request(&request).unwrap();
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0].op, PatchOpKind::Remove);
        assert_eq!(
            ops[0].path,
            PatchPath::MembersByValue("6d5e3c33-1111-2222-3333-444444444444".to_string())
        );
        assert_eq!(ops[0].value, None);
    }

    #[test]
    fn patch_rejects_unsupported_path_and_missing_value() {
        let request: ScimPatchRequest = serde_json::from_value(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{"op": "replace", "path": "password", "value": "x"}]
        }))
        .unwrap();
        let err = parse_patch_request(&request).unwrap_err();
        assert_eq!(err.status.as_u16(), 400);
        assert_eq!(err.scim_type, Some("invalidPath"));

        let request: ScimPatchRequest = serde_json::from_value(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{"op": "replace", "path": "active"}]
        }))
        .unwrap();
        let err = parse_patch_request(&request).unwrap_err();
        assert_eq!(err.status.as_u16(), 400);
        assert_eq!(err.scim_type, Some("invalidSyntax"));
    }

    #[test]
    fn patch_paths_are_case_insensitive_and_accept_emails_value() {
        let request: ScimPatchRequest = serde_json::from_value(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [
                {"op": "replace", "path": "ACTIVE", "value": true},
                {"op": "replace", "path": "Emails.Value", "value": "a@b.c"},
                {"op": "replace", "path": r#"EMAILS[TYPE EQ "Work"].VALUE"#, "value": "w@b.c"},
                {"op": "remove", "path": r#"MEMBERS[VALUE eq "AB"]"#}
            ]
        }))
        .unwrap();
        let ops = parse_patch_request(&request).unwrap();
        assert_eq!(ops[0].path, PatchPath::Active);
        assert_eq!(ops[1].path, PatchPath::EmailValue { r#type: None });
        assert_eq!(
            ops[2].path,
            PatchPath::EmailValue {
                r#type: Some("Work".to_string())
            }
        );
        assert_eq!(ops[3].path, PatchPath::MembersByValue("AB".to_string()));
    }

    #[test]
    fn patch_parses_root_replace_and_email_path() {
        let request: ScimPatchRequest = serde_json::from_value(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [
                {"op": "Replace", "value": {"displayName": "Thing"}},
                {"op": "add", "path": r#"emails[type eq "work"].value"#, "value": "a@b.c"}
            ]
        }))
        .unwrap();
        let ops = parse_patch_request(&request).unwrap();
        assert_eq!(ops[0].op, PatchOpKind::Replace);
        assert_eq!(ops[0].path, PatchPath::Root);
        assert_eq!(
            ops[1].path,
            PatchPath::EmailValue {
                r#type: Some("work".to_string())
            }
        );
    }

    #[test]
    fn patch_envelope_operations_and_root_values_are_case_insensitive() {
        let request: ScimPatchRequest = serde_json::from_value(json!({
            "SCHEMAS": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "OPERATIONS": [
                {"OP": "Replace", "PATH": "DisplayName", "VALUE": "Thing"},
                {
                    "op": "replace",
                    "value": {
                        "USERNAME": "Alice@Example.COM",
                        "NAME": {"GIVENNAME": "Alice", "FAMILYNAME": "Example", "FORMATTED": "Alice Example"},
                        "EMAILS": [{"VALUE": "alice@example.com", "TYPE": "work", "PRIMARY": true}],
                        "ACTIVE": false
                    }
                }
            ]
        }))
        .unwrap();
        let ops = parse_patch_request(&request).unwrap();
        assert_eq!(ops[0].op, PatchOpKind::Replace);
        assert_eq!(ops[0].path, PatchPath::DisplayName);
        assert_eq!(ops[1].path, PatchPath::Root);
        let value = ops[1].value.as_ref().unwrap();
        assert_eq!(value["userName"], "Alice@Example.COM");
        assert_eq!(value["name"]["givenName"], "Alice");
        assert_eq!(value["name"]["familyName"], "Example");
        assert_eq!(value["name"]["formatted"], "Alice Example");
        assert_eq!(value["emails"][0]["value"], "alice@example.com");
        assert_eq!(value["emails"][0]["type"], "work");
        assert_eq!(value["emails"][0]["primary"], true);
        assert_eq!(value["active"], false);
    }
}
