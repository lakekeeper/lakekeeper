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

fn schema_value(base: &str, id: &'static str, name: &'static str) -> serde_json::Value {
    json!({
        "schemas": ["urn:ietf:params:scim:schemas:core:2.0:Schema"],
        "id": id,
        "name": name,
        "description": format!("SCIM {name} schema"),
        "attributes": [],
        "meta": {
            "resourceType": "Schema",
            "location": format!("{base}/scim/v2/Schemas/{id}")
        }
    })
}

pub(crate) async fn schemas(Extension(metadata): Extension<RequestMetadata>) -> Response {
    let base = metadata.base_url();
    let resources = vec![
        schema_value(base, URN_SCIM_USER, "User"),
        schema_value(base, URN_SCIM_GROUP, "Group"),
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
        URN_SCIM_USER => json_response(schema_value(base, URN_SCIM_USER, "User")),
        URN_SCIM_GROUP => json_response(schema_value(base, URN_SCIM_GROUP, "Group")),
        _ => ScimError::not_found(format!("Schema `{id}` not found.")).into_response(),
    }
}
