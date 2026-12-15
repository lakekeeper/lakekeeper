use serde::Deserialize;

use super::{
    error::{ScimError, ScimResult},
    filter::{ParsedFilter, parse_filter},
};

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimPatchRequest {
    #[serde(default)]
    pub(crate) schemas: Vec<String>,
    #[serde(rename = "Operations", alias = "operations")]
    pub(crate) operations: Vec<ScimPatchOperation>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimPatchOperation {
    #[serde(rename = "op")]
    pub(crate) op: String,
    #[serde(default)]
    pub(crate) path: Option<String>,
    #[serde(default)]
    pub(crate) value: Option<serde_json::Value>,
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
    match path {
        "active" => Ok(PatchPath::Active),
        "userName" => Ok(PatchPath::UserName),
        "externalId" => Ok(PatchPath::ExternalId),
        "displayName" => Ok(PatchPath::DisplayName),
        "name" => Ok(PatchPath::Name),
        "name.formatted" => Ok(PatchPath::NameFormatted),
        "name.givenName" => Ok(PatchPath::NameGivenName),
        "name.familyName" => Ok(PatchPath::NameFamilyName),
        "emails" => Ok(PatchPath::Emails),
        "members" => Ok(PatchPath::Members),
        _ => parse_filtered_path(path),
    }
}

fn parse_filtered_path(path: &str) -> ScimResult<PatchPath> {
    if let Some(inner) = path
        .strip_prefix("members[")
        .and_then(|rest| rest.strip_suffix(']'))
    {
        let ParsedFilter::Eq { attribute, value } = parse_filter(inner)
            .map_err(|_| ScimError::invalid_path(format!("Unsupported PATCH path `{path}`.")))?;
        if attribute == "value" {
            return Ok(PatchPath::MembersByValue(value));
        }
        return Err(ScimError::invalid_path(format!(
            "Unsupported PATCH path `{path}`."
        )));
    }
    if let Some(inner) = path
        .strip_prefix("emails[")
        .and_then(|rest| rest.strip_suffix("].value"))
    {
        let ParsedFilter::Eq { attribute, value } = parse_filter(inner)
            .map_err(|_| ScimError::invalid_path(format!("Unsupported PATCH path `{path}`.")))?;
        if attribute == "type" {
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
}
