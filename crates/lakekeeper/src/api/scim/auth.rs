use std::sync::Arc;

use axum::{
    extract::{Request, State},
    middleware::Next,
    response::{IntoResponse, Response},
};
use http::header;

use super::error::ScimError;
use crate::{config::ScimRuntimeConfig, request_metadata::RequestMetadata};

pub(crate) fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let mut diff = left.len() ^ right.len();
    let max_len = left.len().max(right.len());
    for index in 0..max_len {
        let left_byte = left.get(index).copied().unwrap_or(0);
        let right_byte = right.get(index).copied().unwrap_or(0);
        diff |= usize::from(left_byte ^ right_byte);
    }
    diff == 0
}

pub(crate) async fn scim_auth_middleware(
    State(config): State<Arc<ScimRuntimeConfig>>,
    mut request: Request,
    next: Next,
) -> Response {
    let Some(header_value) = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    else {
        return ScimError::unauthorized("Missing or invalid Authorization header.").into_response();
    };
    let Some((scheme, credentials)) = header_value.split_once(' ') else {
        return ScimError::unauthorized("Missing or invalid Authorization header.").into_response();
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return ScimError::unauthorized("Missing or invalid Authorization header.").into_response();
    }
    let token = credentials.trim();
    if token.is_empty() {
        return ScimError::unauthorized("Missing or invalid Authorization header.").into_response();
    }
    if !constant_time_eq(token.as_bytes(), config.token.as_bytes()) {
        return ScimError::unauthorized("Invalid bearer token.").into_response();
    }
    if let Some(metadata) = request.extensions_mut().get_mut::<RequestMetadata>() {
        metadata.set_scim_actor();
    }
    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::constant_time_eq;

    #[test]
    fn constant_time_eq_matches_and_rejects() {
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secrex"));
        assert!(!constant_time_eq(b"secret", b"secret-longer"));
        assert!(!constant_time_eq(b"", b"x"));
        assert!(constant_time_eq(b"", b""));
    }
}
