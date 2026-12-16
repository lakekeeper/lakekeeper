use axum::{
    Json,
    response::{IntoResponse, Response},
};
use http::{StatusCode, header};
use serde::Serialize;

use crate::service::events::AuthorizationFailureReason;

pub(crate) type ScimResult<T> = Result<T, ScimError>;

/// A SCIM protocol error rendered with the SCIM error schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ScimError {
    pub(crate) status: StatusCode,
    pub(crate) scim_type: Option<&'static str>,
    pub(crate) detail: String,
    failure_reason: AuthorizationFailureReason,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ScimErrorBody {
    schemas: [&'static str; 1],
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    scim_type: Option<&'static str>,
    detail: String,
}

impl ScimError {
    fn new(
        status: StatusCode,
        scim_type: Option<&'static str>,
        detail: impl Into<String>,
        failure_reason: AuthorizationFailureReason,
    ) -> Self {
        Self {
            status,
            scim_type,
            detail: detail.into(),
            failure_reason,
        }
    }

    pub(crate) fn unauthorized(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            None,
            detail,
            AuthorizationFailureReason::ActionForbidden,
        )
    }

    pub(crate) fn not_found(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            None,
            detail,
            AuthorizationFailureReason::ResourceNotFound,
        )
    }

    pub(crate) fn conflict_unique(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::CONFLICT,
            Some("uniqueness"),
            detail,
            AuthorizationFailureReason::InvalidRequestData,
        )
    }

    pub(crate) fn invalid_value(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            Some("invalidValue"),
            detail,
            AuthorizationFailureReason::InvalidRequestData,
        )
    }

    pub(crate) fn invalid_filter(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            Some("invalidFilter"),
            detail,
            AuthorizationFailureReason::InvalidRequestData,
        )
    }

    pub(crate) fn invalid_path(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            Some("invalidPath"),
            detail,
            AuthorizationFailureReason::InvalidRequestData,
        )
    }

    pub(crate) fn invalid_syntax(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            Some("invalidSyntax"),
            detail,
            AuthorizationFailureReason::InvalidRequestData,
        )
    }

    pub(crate) fn mutability(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            Some("mutability"),
            detail,
            AuthorizationFailureReason::InvalidRequestData,
        )
    }

    pub(crate) fn no_target(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            Some("noTarget"),
            detail,
            AuthorizationFailureReason::InvalidRequestData,
        )
    }

    pub(crate) fn unsupported(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::NOT_IMPLEMENTED,
            Some("unsupported"),
            detail,
            AuthorizationFailureReason::InvalidRequestData,
        )
    }

    pub(crate) fn internal(detail: impl Into<String>) -> Self {
        Self::internal_with_reason(
            detail,
            AuthorizationFailureReason::InternalAuthorizationError,
        )
    }

    pub(crate) fn internal_with_reason(
        detail: impl Into<String>,
        failure_reason: AuthorizationFailureReason,
    ) -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            None,
            detail,
            failure_reason,
        )
    }

    pub(crate) fn authorizer_failure_from_model(
        error: &iceberg_ext::catalog::rest::ErrorModel,
    ) -> AuthorizationFailureReason {
        match error.code {
            401 | 403 => AuthorizationFailureReason::ActionForbidden,
            404 => AuthorizationFailureReason::ResourceNotFound,
            500.. => AuthorizationFailureReason::InternalAuthorizationError,
            _ => AuthorizationFailureReason::InvalidRequestData,
        }
    }
}

impl crate::service::events::AuthorizationFailureSource for ScimError {
    fn to_failure_reason(&self) -> crate::service::events::AuthorizationFailureReason {
        self.failure_reason.clone()
    }

    fn into_error_model(self) -> iceberg_ext::catalog::rest::ErrorModel {
        iceberg_ext::catalog::rest::ErrorModel::builder()
            .code(self.status.as_u16())
            .r#type("ScimError".to_string())
            .message(self.detail)
            .build()
    }
}

impl IntoResponse for ScimError {
    fn into_response(self) -> Response {
        let body = ScimErrorBody {
            schemas: [crate::api::scim::types::URN_SCIM_ERROR],
            status: self.status.as_u16().to_string(),
            scim_type: self.scim_type,
            detail: self.detail,
        };
        let mut response = Json(body).into_response();
        *response.status_mut() = self.status;
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            header::HeaderValue::from_static("application/scim+json"),
        );
        response
    }
}

#[cfg(test)]
mod tests {
    use axum::response::IntoResponse;
    use http::{StatusCode, header};

    use super::*;

    #[test]
    fn error_response_serializes_scim_error() {
        let response = ScimError::invalid_value("bad").into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/scim+json"
        );
        let body = futures::executor::block_on(async {
            axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
        });
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            value["schemas"],
            serde_json::json!(["urn:ietf:params:scim:api:messages:2.0:Error"])
        );
        assert_eq!(value["status"], "400");
        assert_eq!(value["scimType"], "invalidValue");
        assert_eq!(value["detail"], "bad");
    }

    #[test]
    fn uniqueness_conflict_is_409() {
        let err = ScimError::conflict_unique("duplicate");
        assert_eq!(err.status, StatusCode::CONFLICT);
        assert_eq!(err.scim_type, Some("uniqueness"));
    }

    #[test]
    fn no_target_is_400() {
        let err = ScimError::no_target("missing");
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert_eq!(err.scim_type, Some("noTarget"));
    }
}

#[cfg(test)]
mod failure_reason_tests {
    use super::*;
    use crate::service::events::{AuthorizationFailureReason, AuthorizationFailureSource as _};

    #[test]
    fn failure_reasons_are_explicit_for_audit_classification() {
        assert_eq!(
            ScimError::invalid_value("bad").to_failure_reason(),
            AuthorizationFailureReason::InvalidRequestData
        );
        assert_eq!(
            ScimError::not_found("missing").to_failure_reason(),
            AuthorizationFailureReason::ResourceNotFound
        );
        assert_eq!(
            ScimError::internal("failed").to_failure_reason(),
            AuthorizationFailureReason::InternalAuthorizationError
        );
        assert_eq!(
            ScimError::internal_with_reason(
                "catalog failed",
                AuthorizationFailureReason::InternalCatalogError
            )
            .to_failure_reason(),
            AuthorizationFailureReason::InternalCatalogError
        );
        let forbidden = iceberg_ext::catalog::rest::ErrorModel::forbidden("denied", "Denied", None);
        assert_eq!(
            ScimError::authorizer_failure_from_model(&forbidden),
            AuthorizationFailureReason::ActionForbidden
        );
        let unavailable = iceberg_ext::catalog::rest::ErrorModel::internal("down", "Down", None);
        assert_eq!(
            ScimError::authorizer_failure_from_model(&unavailable),
            AuthorizationFailureReason::InternalAuthorizationError
        );
    }
}
