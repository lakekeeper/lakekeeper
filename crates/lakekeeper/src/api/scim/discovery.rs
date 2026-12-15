use axum::{
    Extension,
    extract::Path,
    response::{IntoResponse, Response},
};
use lakekeeper::request_metadata::RequestMetadata;
use serde_json::json;

use super::{
    error::ScimError,
    json_response,
    types::{
        URN_SCIM_GROUP, URN_SCIM_LIST_RESPONSE, URN_SCIM_SERVICE_PROVIDER_CONFIG, URN_SCIM_USER,
    },
};

pub(crate) async fn service_provider_config(
    Extension(metadata): Extension<RequestMetadata>,
) -> Response {
    let base = metadata.base_url();
    json_response(json!({
        "schemas": [URN_SCIM_SERVICE_PROVIDER_CONFIG],
        "documentationUri": "https://docs.lakekeeper.io/",
        "patch": {"supported": true},
        "bulk": {"supported": false, "maxOperations": 0, "maxPayloadSize": 0},
        "filter": {"supported": true, "maxResults": 200},
        "changePassword": {"supported": false},
        "sort": {"supported": false},
        "etag": {"supported": false},
        "authenticationSchemes": [{
            "type": "oauthbearer",
            "name": "OAuth Bearer Token",
            "description": "Static bearer token configured for SCIM provisioning.",
            "primary": true
        }],
        "meta": {
            "resourceType": "ServiceProviderConfig",
            "location": format!("{base}/scim/v2/ServiceProviderConfig")
        }
    }))
}

fn resource_type_value(
    base: &str,
    id: &'static str,
    endpoint: &'static str,
    schema: &'static str,
) -> serde_json::Value {
    json!({
        "schemas": ["urn:ietf:params:scim:schemas:core:2.0:ResourceType"],
        "id": id,
        "name": id,
        "endpoint": endpoint,
        "schema": schema,
        "meta": {
            "resourceType": "ResourceType",
            "location": format!("{base}/scim/v2/ResourceTypes/{id}")
        }
    })
}

pub(crate) async fn resource_types(Extension(metadata): Extension<RequestMetadata>) -> Response {
    let base = metadata.base_url();
    let resources = vec![
        resource_type_value(base, "User", "/Users", URN_SCIM_USER),
        resource_type_value(base, "Group", "/Groups", URN_SCIM_GROUP),
    ];
    let items_per_page = resources.len();
    json_response(json!({
        "schemas": [URN_SCIM_LIST_RESPONSE],
        "totalResults": items_per_page,
        "startIndex": 1,
        "itemsPerPage": items_per_page,
        "Resources": resources
    }))
}

pub(crate) async fn resource_type(
    Path(id): Path<String>,
    Extension(metadata): Extension<RequestMetadata>,
) -> Response {
    let base = metadata.base_url();
    match id.as_str() {
        "User" => json_response(resource_type_value(base, "User", "/Users", URN_SCIM_USER)),
        "Group" => json_response(resource_type_value(
            base,
            "Group",
            "/Groups",
            URN_SCIM_GROUP,
        )),
        _ => ScimError::not_found(format!("Resource type `{id}` not found.")).into_response(),
    }
}

fn string_schema_attribute(
    name: &str,
    description: &str,
    required: bool,
    case_exact: bool,
    mutability: &str,
    uniqueness: &str,
) -> serde_json::Value {
    json!({
        "name": name,
        "type": "string",
        "multiValued": false,
        "description": description,
        "required": required,
        "caseExact": case_exact,
        "mutability": mutability,
        "returned": "default",
        "uniqueness": uniqueness
    })
}

fn complex_schema_attribute(
    name: &str,
    description: &str,
    multi_valued: bool,
    required: bool,
    mutability: &str,
    sub_attributes: &serde_json::Value,
) -> serde_json::Value {
    json!({
        "name": name,
        "type": "complex",
        "multiValued": multi_valued,
        "description": description,
        "required": required,
        "mutability": mutability,
        "returned": "default",
        "uniqueness": "none",
        "subAttributes": sub_attributes
    })
}

fn boolean_schema_attribute(name: &str, description: &str, mutability: &str) -> serde_json::Value {
    json!({
        "name": name,
        "type": "boolean",
        "multiValued": false,
        "description": description,
        "required": false,
        "mutability": mutability,
        "returned": "default",
        "uniqueness": "none"
    })
}

fn user_schema_attributes() -> serde_json::Value {
    json!([
        string_schema_attribute(
            "externalId",
            "Identifier assigned by the provisioning client.",
            false,
            true,
            "readWrite",
            "server"
        ),
        string_schema_attribute(
            "userName",
            "Unique user name used by the provisioning client.",
            true,
            false,
            "readWrite",
            "server"
        ),
        complex_schema_attribute(
            "name",
            "Components of the user's name.",
            false,
            false,
            "readWrite",
            &json!([
                string_schema_attribute(
                    "formatted",
                    "Full formatted name.",
                    false,
                    false,
                    "readWrite",
                    "none"
                ),
                string_schema_attribute(
                    "givenName",
                    "Given name.",
                    false,
                    false,
                    "readWrite",
                    "none"
                ),
                string_schema_attribute(
                    "familyName",
                    "Family name.",
                    false,
                    false,
                    "readWrite",
                    "none"
                )
            ])
        ),
        string_schema_attribute(
            "displayName",
            "Name displayed for the user.",
            false,
            false,
            "readWrite",
            "none"
        ),
        complex_schema_attribute(
            "emails",
            "Email addresses for the user.",
            true,
            false,
            "readWrite",
            &json!([
                string_schema_attribute(
                    "value",
                    "Email address.",
                    false,
                    false,
                    "readWrite",
                    "none"
                ),
                string_schema_attribute(
                    "type",
                    "Email address type such as work or home.",
                    false,
                    false,
                    "readWrite",
                    "none"
                ),
                boolean_schema_attribute(
                    "primary",
                    "Whether this is the primary email address.",
                    "readWrite"
                )
            ])
        ),
        boolean_schema_attribute("active", "Whether the user account is active.", "readWrite")
    ])
}

fn group_schema_attributes() -> serde_json::Value {
    json!([
        {
            "name": "externalId",
            "type": "string",
            "multiValued": false,
            "description": "Identifier assigned by the provisioning client.",
            "required": false,
            "caseExact": true,
            "mutability": "immutable",
            "returned": "default",
            "uniqueness": "server"
        },
        string_schema_attribute(
            "displayName",
            "Display name of the group.",
            true,
            false,
            "readWrite",
            "none"
        ),
        complex_schema_attribute(
            "members",
            "Users that are members of the group.",
            true,
            false,
            "readWrite",
            &json!([
                string_schema_attribute(
                    "value",
                    "SCIM identifier of the member user.",
                    true,
                    true,
                    "readWrite",
                    "none"
                ),
                string_schema_attribute(
                    "display",
                    "Display name of the member user.",
                    false,
                    false,
                    "readOnly",
                    "none"
                ),
                {
                    "name": "$ref",
                    "type": "reference",
                    "multiValued": false,
                    "description": "URI of the member user resource.",
                    "required": false,
                    "caseExact": true,
                    "mutability": "readOnly",
                    "returned": "default",
                    "uniqueness": "none"
                }
            ])
        )
    ])
}

fn schema_value(
    base: &str,
    id: &'static str,
    name: &'static str,
    description: &'static str,
    attributes: &serde_json::Value,
) -> serde_json::Value {
    json!({
        "schemas": ["urn:ietf:params:scim:schemas:core:2.0:Schema"],
        "id": id,
        "name": name,
        "description": description,
        "attributes": attributes,
        "meta": {
            "resourceType": "Schema",
            "location": format!("{base}/scim/v2/Schemas/{id}")
        }
    })
}

pub(crate) async fn schemas(Extension(metadata): Extension<RequestMetadata>) -> Response {
    let base = metadata.base_url();
    let resources = vec![
        schema_value(
            base,
            URN_SCIM_USER,
            "User",
            "SCIM User resource supported by Lakekeeper provisioning.",
            &user_schema_attributes(),
        ),
        schema_value(
            base,
            URN_SCIM_GROUP,
            "Group",
            "SCIM Group resource supported by Lakekeeper provisioning.",
            &group_schema_attributes(),
        ),
    ];
    let items_per_page = resources.len();
    json_response(json!({
        "schemas": [URN_SCIM_LIST_RESPONSE],
        "totalResults": items_per_page,
        "startIndex": 1,
        "itemsPerPage": items_per_page,
        "Resources": resources
    }))
}

pub(crate) async fn schema(
    Path(id): Path<String>,
    Extension(metadata): Extension<RequestMetadata>,
) -> Response {
    let base = metadata.base_url();
    match id.as_str() {
        URN_SCIM_USER => json_response(schema_value(
            base,
            URN_SCIM_USER,
            "User",
            "SCIM User resource supported by Lakekeeper provisioning.",
            &user_schema_attributes(),
        )),
        URN_SCIM_GROUP => json_response(schema_value(
            base,
            URN_SCIM_GROUP,
            "Group",
            "SCIM Group resource supported by Lakekeeper provisioning.",
            &group_schema_attributes(),
        )),
        _ => ScimError::not_found(format!("Schema `{id}` not found.")).into_response(),
    }
}
