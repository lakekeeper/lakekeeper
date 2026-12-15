use chrono::{DateTime, Utc};
use lakekeeper::service::{ScimGroup, ScimUser};
use serde::{Deserialize, Serialize};

use super::error::{ScimError, ScimResult};

pub(crate) const URN_SCIM_USER: &str = "urn:ietf:params:scim:schemas:core:2.0:User";
pub(crate) const URN_SCIM_GROUP: &str = "urn:ietf:params:scim:schemas:core:2.0:Group";
pub(crate) const URN_SCIM_LIST_RESPONSE: &str =
    "urn:ietf:params:scim:api:messages:2.0:ListResponse";
pub(crate) const URN_SCIM_PATCH_OP: &str = "urn:ietf:params:scim:api:messages:2.0:PatchOp";
pub(crate) const URN_SCIM_ERROR: &str = "urn:ietf:params:scim:api:messages:2.0:Error";
pub(crate) const URN_SCIM_SERVICE_PROVIDER_CONFIG: &str =
    "urn:ietf:params:scim:schemas:core:2.0:ServiceProviderConfig";
pub(crate) const URN_SCIM_RESOURCE_TYPES: &str =
    "urn:ietf:params:scim:schemas:core:2.0:ResourceTypes";
pub(crate) const URN_SCIM_SCHEMAS: &str = "urn:ietf:params:scim:schemas:core:2.0:Schemas";

/// SCIM pagination parameters (`startIndex` is 1-based).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimPagination {
    pub(crate) start_index: usize,
    pub(crate) count: usize,
}

impl Default for ScimPagination {
    fn default() -> Self {
        Self {
            start_index: 1,
            count: 100,
        }
    }
}

impl ScimPagination {
    pub(crate) const MAX_COUNT: usize = 200;

    pub(crate) fn parse(start_index: Option<&str>, count: Option<&str>) -> ScimResult<Self> {
        let start_index = match start_index {
            Some(value) => value
                .trim()
                .parse::<usize>()
                .map_err(|_| ScimError::invalid_value("startIndex must be a positive integer."))?,
            None => 1,
        };
        if start_index == 0 {
            return Err(ScimError::invalid_value(
                "startIndex must be greater than or equal to 1.",
            ));
        }
        let count = match count {
            Some(value) => value
                .trim()
                .parse::<usize>()
                .map_err(|_| ScimError::invalid_value("count must be a non-negative integer."))?,
            None => Self::default().count,
        };
        Ok(Self {
            start_index,
            count: count.min(Self::MAX_COUNT),
        })
    }

    pub(crate) fn offset(&self) -> i64 {
        i64::try_from(self.start_index.saturating_sub(1)).unwrap_or(i64::MAX)
    }

    pub(crate) fn limit(&self) -> i64 {
        i64::try_from(self.count).unwrap_or(i64::MAX)
    }
}

/// Query parameters supported by SCIM collection endpoints.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimListQuery {
    #[serde(default)]
    pub(crate) filter: Option<String>,
    #[serde(default)]
    pub(crate) start_index: Option<String>,
    #[serde(default)]
    pub(crate) count: Option<String>,
}

impl ScimListQuery {
    pub(crate) fn pagination(&self) -> ScimResult<ScimPagination> {
        ScimPagination::parse(self.start_index.as_deref(), self.count.as_deref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimName {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) formatted: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) given_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) family_name: Option<String>,
}

impl ScimName {
    pub(crate) fn formatted_name(&self) -> Option<String> {
        if let Some(formatted) = self
            .formatted
            .as_deref()
            .filter(|value| !value.is_empty())
        {
            return Some(formatted.to_string());
        }
        let given = self.given_name.as_deref().unwrap_or("").trim();
        let family = self.family_name.as_deref().unwrap_or("").trim();
        let combined = format!("{given} {family}").trim().to_string();
        (!combined.is_empty()).then_some(combined)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimEmail {
    pub(crate) value: String,
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub(crate) r#type: Option<String>,
    #[serde(default)]
    pub(crate) primary: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimUserRequest {
    #[serde(default)]
    pub(crate) schemas: Vec<String>,
    #[serde(default)]
    pub(crate) id: Option<String>,
    #[serde(default)]
    pub(crate) external_id: Option<String>,
    #[serde(default)]
    pub(crate) user_name: Option<String>,
    #[serde(default)]
    pub(crate) name: Option<ScimName>,
    #[serde(default)]
    pub(crate) display_name: Option<String>,
    #[serde(default)]
    pub(crate) emails: Vec<ScimEmail>,
    #[serde(default)]
    pub(crate) active: Option<bool>,
}

impl ScimUserRequest {
    pub(crate) fn primary_email(&self) -> Option<String> {
        self.emails
            .iter()
            .find(|email| email.primary)
            .or_else(|| self.emails.first())
            .map(|email| email.value.clone())
            .filter(|value| !value.is_empty())
    }

    pub(crate) fn display_name(&self) -> Option<String> {
        self.display_name
            .clone()
            .filter(|value| !value.is_empty())
            .or_else(|| {
                self.name
                    .as_ref()
                    .and_then(ScimName::formatted_name)
            })
            .or_else(|| self.user_name.clone())
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimGroupRequest {
    #[serde(default)]
    pub(crate) schemas: Vec<String>,
    #[serde(default)]
    pub(crate) id: Option<String>,
    #[serde(default)]
    pub(crate) external_id: Option<String>,
    #[serde(default)]
    pub(crate) display_name: Option<String>,
    #[serde(default)]
    pub(crate) members: Vec<ScimGroupMemberRequest>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimGroupMemberRequest {
    pub(crate) value: String,
    #[serde(default)]
    pub(crate) display: Option<String>,
    #[serde(default, rename = "$ref")]
    pub(crate) reference: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimMeta {
    resource_type: &'static str,
    created: DateTime<Utc>,
    last_modified: DateTime<Utc>,
    location: String,
}

impl ScimMeta {
    fn new(
        resource_type: &'static str,
        created: DateTime<Utc>,
        last_modified: DateTime<Utc>,
        location: String,
    ) -> Self {
        Self {
            resource_type,
            created,
            last_modified,
            location,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimUserResponse {
    schemas: [&'static str; 1],
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    external_id: Option<String>,
    user_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<ScimName>,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
    emails: Vec<ScimEmail>,
    active: bool,
    meta: ScimMeta,
}

impl ScimUserResponse {
    pub(crate) fn from_user(user: &ScimUser, location: impl Into<String>) -> Self {
        let name = if user.given_name.is_some() || user.family_name.is_some() {
            Some(ScimName {
                formatted: Some(user.display_name.clone()),
                given_name: user.given_name.clone(),
                family_name: user.family_name.clone(),
            })
        } else {
            None
        };
        let emails = user
            .email
            .clone()
            .map(|value| {
                vec![ScimEmail {
                    value,
                    r#type: Some("work".to_string()),
                    primary: true,
                }]
            })
            .unwrap_or_default();
        Self {
            schemas: [URN_SCIM_USER],
            id: user.id.to_string(),
            external_id: user.external_id.clone(),
            user_name: user.user_name.clone(),
            name,
            display_name: Some(user.display_name.clone()),
            emails,
            active: user.active,
            meta: ScimMeta::new(
                "User",
                user.created_at,
                user.updated_at,
                location.into(),
            ),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimGroupMemberResponse {
    value: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    display: Option<String>,
    #[serde(rename = "$ref", skip_serializing_if = "Option::is_none")]
    reference: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimGroupResponse {
    schemas: [&'static str; 1],
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    external_id: Option<String>,
    display_name: String,
    members: Vec<ScimGroupMemberResponse>,
    meta: ScimMeta,
}

impl ScimGroupResponse {
    pub(crate) fn from_group(
        group: &ScimGroup,
        members: &[ScimUser],
        location: impl Into<String>,
        user_base: &str,
    ) -> Self {
        let members = members
            .iter()
            .map(|user| ScimGroupMemberResponse {
                value: user.id.to_string(),
                display: Some(user.display_name.clone()),
                reference: Some(format!("{user_base}/{}", user.id)),
            })
            .collect();
        Self {
            schemas: [URN_SCIM_GROUP],
            id: group.id.to_string(),
            external_id: group.external_id.clone(),
            display_name: group.display_name.clone(),
            members,
            meta: ScimMeta::new(
                "Group",
                group.created_at,
                group.updated_at,
                location.into(),
            ),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScimListResponse<T> {
    schemas: [&'static str; 1],
    total_results: usize,
    start_index: usize,
    items_per_page: usize,
    #[serde(rename = "Resources")]
    resources: Vec<T>,
}

impl<T> ScimListResponse<T> {
    pub(crate) fn new(
        resources: Vec<T>,
        total_results: usize,
        pagination: &ScimPagination,
    ) -> Self {
        let items_per_page = resources.len();
        Self {
            schemas: [URN_SCIM_LIST_RESPONSE],
            total_results,
            start_index: pagination.start_index,
            items_per_page,
            resources,
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use lakekeeper::service::{RoleProviderId, RoleSourceId, ScimGroup, ScimUser};
    use uuid::Uuid;

    use super::*;

    #[test]
    fn pagination_rejects_zero_start_index() {
        let err = ScimPagination::parse(Some("0"), None).unwrap_err();
        assert_eq!(err.status.as_u16(), 400);
        assert_eq!(err.scim_type, Some("invalidValue"));
        assert_eq!(
            ScimPagination::parse(None, None).unwrap(),
            ScimPagination {
                start_index: 1,
                count: 100
            }
        );
        assert_eq!(
            ScimPagination::parse(Some("1"), Some("0")).unwrap(),
            ScimPagination {
                start_index: 1,
                count: 0
            }
        );
        assert_eq!(
            ScimPagination::parse(None, Some("999")).unwrap().count,
            200
        );
        assert_eq!(
            ScimPagination::parse(Some("abc"), None)
                .unwrap_err()
                .status
                .as_u16(),
            400
        );
        assert_eq!(
            ScimPagination::parse(None, Some("abc"))
                .unwrap_err()
                .status
                .as_u16(),
            400
        );
    }

    #[test]
    fn user_and_group_serialization_uses_scim_shapes() {
        let now = Utc::now();
        let user = ScimUser {
            id: Uuid::now_v7(),
            user_id: lakekeeper::service::UserId::new_unchecked("oidc", "alice"),
            user_name: "alice@example.com".to_string(),
            external_id: Some("sub-1".to_string()),
            display_name: "Alice".to_string(),
            given_name: Some("Alice".to_string()),
            family_name: Some("Example".to_string()),
            email: Some("alice@example.com".to_string()),
            active: true,
            created_at: now,
            updated_at: now,
        };
        let response = ScimUserResponse::from_user(&user, "https://lk/scim/v2/Users/1");
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(
            value["schemas"],
            serde_json::json!(["urn:ietf:params:scim:schemas:core:2.0:User"])
        );
        assert_eq!(value["id"], user.id.to_string());
        assert_eq!(value["userName"], "alice@example.com");
        assert_eq!(value["externalId"], "sub-1");
        assert_eq!(value["displayName"], "Alice");
        assert_eq!(value["name"]["givenName"], "Alice");
        assert_eq!(value["name"]["familyName"], "Example");
        assert_eq!(value["emails"][0]["value"], "alice@example.com");
        assert_eq!(value["emails"][0]["primary"], true);
        assert_eq!(value["active"], true);
        assert_eq!(value["meta"]["resourceType"], "User");
        assert_eq!(value["meta"]["location"], "https://lk/scim/v2/Users/1");
        assert!(!value.as_object().unwrap().contains_key("password"));

        let group = ScimGroup {
            id: Uuid::now_v7(),
            project_id: std::sync::Arc::new(lakekeeper::ProjectId::new_random()),
            provider_id: RoleProviderId::try_new("scim").unwrap(),
            source_id: RoleSourceId::try_new("group-1").unwrap(),
            external_id: None,
            display_name: "Data Eng".to_string(),
            created_at: now,
            updated_at: now,
        };
        let group_response = ScimGroupResponse::from_group(
            &group,
            &[user],
            "https://lk/scim/v2/Groups/1",
            "https://lk/scim/v2/Users",
        );
        let value = serde_json::to_value(&group_response).unwrap();
        assert_eq!(
            value["schemas"],
            serde_json::json!(["urn:ietf:params:scim:schemas:core:2.0:Group"])
        );
        assert_eq!(value["displayName"], "Data Eng");
        assert_eq!(
            value["members"][0]["value"],
            group_response.members[0].value
        );
        assert_eq!(value["members"][0]["display"], "Alice");
        assert!(value.get("externalId").is_none());

        let list = ScimListResponse::new(vec![response], 1, &ScimPagination::default());
        let value = serde_json::to_value(&list).unwrap();
        assert_eq!(
            value["schemas"],
            serde_json::json!(["urn:ietf:params:scim:api:messages:2.0:ListResponse"])
        );
        assert_eq!(value["totalResults"], 1);
        assert_eq!(value["startIndex"], 1);
        assert_eq!(value["itemsPerPage"], 1);
        assert_eq!(value["Resources"].as_array().unwrap().len(), 1);
    }
}
