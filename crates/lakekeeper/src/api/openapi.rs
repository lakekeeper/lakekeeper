use utoipa::{
    PartialSchema, ToSchema,
    openapi::{Content, OpenApi, Ref, RefOr, response::ResponseBuilder},
};

use super::IcebergErrorResponse;

/// Fills in the missing client and server error ranges in an assembled API document.
pub(super) fn add_iceberg_error_responses(openapi: &mut OpenApi) {
    let components = openapi.components.get_or_insert_default();
    let schema_name = IcebergErrorResponse::name();
    let json_content = Content::new(Some(Ref::from_schema_name(schema_name.as_ref())));
    let plain_text = Content::new(Some(String::schema()));
    let mut error_schemas = vec![(schema_name.into_owned(), IcebergErrorResponse::schema())];
    IcebergErrorResponse::schemas(&mut error_schemas);
    for (name, schema) in error_schemas {
        components.schemas.entry(name).or_insert(schema);
    }

    for (status, name, description) in [
        (
            "4XX",
            "IcebergClientError",
            "Client error. Request rejections may have a plain text or empty body.",
        ),
        (
            "5XX",
            "IcebergServerError",
            "Server error. Failures outside the handler may have a plain text or empty body.",
        ),
    ] {
        components
            .responses
            .entry(name.to_owned())
            .or_insert_with(|| {
                ResponseBuilder::new()
                    .description(description)
                    .content("application/json", json_content.clone())
                    .content("text/plain", plain_text.clone())
                    .into()
            });
        let response = Ref::from_response_name(name);
        for path in openapi.paths.paths.values_mut() {
            // HEAD responses have no body.
            for operation in [
                &mut path.get,
                &mut path.put,
                &mut path.post,
                &mut path.delete,
                &mut path.options,
                &mut path.patch,
                &mut path.trace,
            ]
            .into_iter()
            .flatten()
            {
                let documented = operation
                    .responses
                    .responses
                    .entry(status.to_owned())
                    .or_insert_with(|| response.clone().into());
                if status == "4XX"
                    && let RefOr::T(existing) = documented
                    && existing.content.contains_key("application/json")
                {
                    existing
                        .content
                        .entry("text/plain".to_owned())
                        .or_insert_with(|| plain_text.clone());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    #[test]
    fn adds_error_ranges_without_replacing_explicit_responses() {
        let mut doc: OpenApi = serde_json::from_value(json!({
            "openapi": "3.1.0",
            "info": {"title": "Test API", "version": "0.1.0"},
            "paths": {
                "/table": {
                    "get": {"responses": {
                        "200": {"description": "Table"},
                        "409": {"description": "Table is locked"},
                        "4XX": {
                            "description": "Table request failed",
                            "content": {"application/json": {"schema": {"type": "object"}}}
                        }
                    }},
                    "post": {"responses": {"204": {"description": "Created"}}},
                    "head": {"responses": {"404": {"description": "Not found"}}}
                }
            }
        }))
        .unwrap();

        add_iceberg_error_responses(&mut doc);

        let doc = serde_json::to_value(doc).unwrap();
        let client = json!({"$ref": "#/components/responses/IcebergClientError"});
        let server = json!({"$ref": "#/components/responses/IcebergServerError"});
        assert_eq!(
            doc["paths"]["/table"]["get"]["responses"],
            json!({
                "200": {"description": "Table"},
                "409": {"description": "Table is locked"},
                "4XX": {
                    "description": "Table request failed",
                    "content": {
                        "application/json": {"schema": {"type": "object"}},
                        "text/plain": {"schema": {"type": "string"}}
                    }
                },
                "5XX": server,
            })
        );
        assert_eq!(
            doc["paths"]["/table"]["post"]["responses"],
            json!({
                "204": {"description": "Created"},
                "4XX": client,
                "5XX": server,
            })
        );
        assert_eq!(
            doc["paths"]["/table"]["head"]["responses"],
            json!({"404": {"description": "Not found"}})
        );
        let components = &doc["components"];
        for name in ["IcebergClientError", "IcebergServerError"] {
            assert_eq!(
                components["responses"][name]["content"]["application/json"]["schema"]["$ref"],
                "#/components/schemas/IcebergErrorResponse"
            );
            assert_eq!(
                components["responses"][name]["content"]["text/plain"]["schema"],
                json!({"type": "string"})
            );
        }
        assert_eq!(
            components["schemas"]["IcebergErrorResponse"]["properties"]["error"]["$ref"],
            "#/components/schemas/ErrorModel"
        );
        assert!(components["schemas"]["ErrorModel"].is_object());
    }

    fn resolve_response<'a>(doc: &'a Value, response: &'a Value) -> &'a Value {
        response["$ref"].as_str().map_or(response, |reference| {
            doc.pointer(reference.strip_prefix('#').unwrap()).unwrap()
        })
    }

    fn assert_error_ranges(doc: &Value) {
        let paths = doc["paths"].as_object().unwrap();
        assert!(!paths.is_empty());
        for (uri, path) in paths {
            for (method, op) in path.as_object().unwrap() {
                if method == "head" || !op["responses"].is_object() {
                    continue;
                }
                for status in ["4XX", "5XX"] {
                    let response = resolve_response(doc, &op["responses"][status]);
                    let content = &response["content"];
                    assert_eq!(
                        content["application/json"]["schema"]["$ref"],
                        "#/components/schemas/IcebergErrorResponse",
                        "{method} {uri} {status}"
                    );
                    assert_eq!(
                        content["text/plain"]["schema"]["type"], "string",
                        "{method} {uri} {status}"
                    );
                }
            }
        }
    }

    #[test]
    fn generated_apis_document_error_ranges_and_server_info_authentication() {
        use crate::{
            api::{
                data::v1::generic_tables, management::v1::openapi::spec_integrity::management_spec,
            },
            service::authz::AllowAllAuthorizer,
        };

        let management = management_spec::<AllowAllAuthorizer>();
        assert_error_ranges(&management);
        let info = &management["paths"]["/management/v1/info"]["get"]["responses"];
        assert_eq!(
            info["401"]["content"]["application/json"]["schema"]["$ref"],
            "#/components/schemas/IcebergErrorResponse"
        );

        let tables = serde_json::to_value(generic_tables::api_doc()).unwrap();
        assert_error_ranges(&tables);
    }

    #[test]
    fn rest_catalog_error_responses_match_the_iceberg_envelope() {
        let spec = include_str!("../../../../docs/docs/api/rest-catalog-open-api.yaml");
        let doc: Value = serde_norway::from_str(spec).unwrap();
        let components = &doc["components"]["responses"];
        for name in ["BadRequestErrorResponse", "ClientErrorResponse"] {
            assert_eq!(
                components[name]["content"]["text/plain"]["schema"]["type"], "string",
                "{name}"
            );
        }
        let oauth_error = json!({"$ref": "#/components/responses/OAuthErrorResponse"});
        assert_eq!(
            doc["paths"]["/v1/oauth/tokens"]["post"]["responses"],
            json!({
                "200": {"$ref": "#/components/responses/OAuthTokenResponse"},
                "400": oauth_error,
                "401": oauth_error,
                "5XX": oauth_error,
            })
        );
        assert_eq!(
            components["OAuthErrorResponse"]["content"]["application/json"]["schema"]["$ref"],
            "#/components/schemas/OAuthError"
        );

        for (uri, path) in doc["paths"].as_object().unwrap() {
            if uri == "/v1/oauth/tokens" {
                // OAuth uses its own error schema; Lakekeeper does not serve this route.
                continue;
            }
            for (method, op) in path.as_object().unwrap() {
                let Some(responses) = op["responses"].as_object() else {
                    continue;
                };
                assert!(responses.contains_key("4XX"), "{method} {uri}");
                assert!(responses.contains_key("5XX"), "{method} {uri}");
                for (status, response) in responses {
                    if !status.starts_with(['4', '5']) {
                        continue;
                    }
                    let response = resolve_response(&doc, response);
                    if method == "head" {
                        assert!(response.get("content").is_none(), "HEAD {uri} {status}");
                    } else if let Some(json) = response["content"].get("application/json") {
                        assert_eq!(
                            json["schema"]["$ref"], "#/components/schemas/IcebergErrorResponse",
                            "{method} {uri} {status}"
                        );
                    }
                }
            }
        }
    }
}
