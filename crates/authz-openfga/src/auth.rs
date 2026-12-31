use std::sync::Arc;

use http::header::AUTHORIZATION;
use http_body_util::BodyExt as _;
use openfga_client::{
    middle,
    tonic::{self, Code, Status, body::Body, codegen::StdError, transport::Channel},
};
use tower::Service;

/// The tonic service used by Lakekeeper's `OpenFGA` clients.
///
/// It adds the `Authorization` header from `authorizer` to each request. When `OpenFGA` rejects the
/// token with `UNAUTHENTICATED`, the token is invalidated so that `middle` reads it again before
/// the next request. `middle` waits at least one second after requesting the rejected token, and
/// longer after repeated rejections. A request can wait up to `middle`'s timeout while a refresh is
/// pending.
#[derive(Clone, Debug)]
pub struct OpenFgaAuthService {
    inner: AuthService<Channel>,
}

impl OpenFgaAuthService {
    /// Creates a service that sends requests over `inner`.
    ///
    /// Callers can configure `inner` with their own TLS roots, client certificates and transport
    /// timeouts. When `authorizer` is set, the service adds its `Authorization` header to requests
    /// that do not already carry one, and invalidates the token after `OpenFGA` rejects it with
    /// `UNAUTHENTICATED`.
    pub fn new(inner: Channel, authorizer: Option<middle::Authorizer>) -> Self {
        Self {
            inner: AuthService::new(inner, authorizer),
        }
    }
}

impl Service<http::Request<Body>> for OpenFgaAuthService {
    type Response = http::Response<Body>;
    type Error = StdError;
    type Future = futures::future::BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        self.inner.call(request)
    }
}

/// The generic form of [`OpenFgaAuthService`], used by tests with another inner service.
#[derive(Clone, Debug)]
struct AuthService<S> {
    inner: S,
    authorizer: Option<middle::Authorizer>,
}

impl<S> AuthService<S> {
    fn new(inner: S, authorizer: Option<middle::Authorizer>) -> Self {
        Self { inner, authorizer }
    }
}

impl<S> Service<http::Request<Body>> for AuthService<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = StdError;
    type Future = futures::future::BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        let mut inner = self.inner.clone();
        let authorizer = self.authorizer.clone();

        Box::pin(async move {
            let authenticated = match authorizer {
                Some(authorizer) if !request.headers().contains_key(AUTHORIZATION) => {
                    match authorizer.wait_for_header().await {
                        Ok(token) => {
                            request
                                .headers_mut()
                                .insert(AUTHORIZATION, token.header().clone());
                            Some((authorizer, token))
                        }
                        Err(error) => {
                            let error: StdError = Box::new(token_error(error));
                            return Err(error);
                        }
                    }
                }
                _ => None,
            };

            std::future::poll_fn(|cx| inner.poll_ready(cx))
                .await
                .map_err(Into::into)?;
            let response = inner.call(request).await.map_err(Into::into)?;

            let Some((authorizer, token)) = authenticated else {
                return Ok(response);
            };

            let mut invalidated = response_is_unauthenticated(&response);
            if invalidated {
                authorizer.invalidate(&token);
            }

            let (parts, body) = response.into_parts();
            let body = body.map_frame(move |frame| {
                if !invalidated
                    && let Some(trailers) = frame.trailers_ref()
                    && is_unauthenticated_headers(trailers)
                {
                    invalidated = true;
                    authorizer.invalidate(&token);
                }
                frame
            });
            Ok(http::Response::from_parts(parts, Body::new(body)))
        })
    }
}

fn token_error(error: middle::Error) -> Status {
    let mut status = if error.is_retryable() {
        Status::unavailable(error.to_string())
    } else {
        Status::unauthenticated(error.to_string())
    };
    status.set_source(Arc::new(error));
    status
}

fn response_is_unauthenticated<B>(response: &http::Response<B>) -> bool {
    response.status() == http::StatusCode::UNAUTHORIZED
        || is_unauthenticated_headers(response.headers())
}

fn is_unauthenticated_headers(headers: &http::HeaderMap) -> bool {
    headers
        .get(tonic::Status::GRPC_STATUS)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<i32>().ok())
        == Some(Code::Unauthenticated as i32)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        convert::Infallible,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use http::{HeaderMap, HeaderValue, Request, Response, StatusCode, header::AUTHORIZATION};
    use http_body_util::Full;
    use lakekeeper::tokio;
    use openfga_client::tonic::{self, body::Body, codegen::Bytes};
    use tower::{Service, ServiceExt as _};

    use super::*;
    use crate::token_file::token_file_authorizer;

    #[derive(Clone)]
    struct FakeService {
        authorization_headers: Arc<Mutex<Vec<Option<String>>>>,
        responses: Arc<Mutex<VecDeque<Response<Body>>>>,
    }

    impl FakeService {
        fn new(responses: impl IntoIterator<Item = Response<Body>>) -> Self {
            Self {
                authorization_headers: Arc::new(Mutex::new(Vec::new())),
                responses: Arc::new(Mutex::new(responses.into_iter().collect())),
            }
        }

        fn authorization_headers(&self) -> Vec<Option<String>> {
            self.authorization_headers.lock().unwrap().clone()
        }
    }

    impl Service<Request<Body>> for FakeService {
        type Response = Response<Body>;
        type Error = tonic::Status;
        type Future = futures::future::BoxFuture<'static, Result<Response<Body>, tonic::Status>>;

        fn poll_ready(
            &mut self,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request<Body>) -> Self::Future {
            let header = request
                .headers()
                .get(AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            self.authorization_headers.lock().unwrap().push(header);
            let response = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("a response for every request");
            Box::pin(async move { Ok(response) })
        }
    }

    fn request() -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri("http://localhost/openfga.v1.OpenFGAService/Check")
            .body(Body::empty())
            .unwrap()
    }

    fn trailers_only_response(code: tonic::Code) -> Response<Body> {
        Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/grpc")
            .header("grpc-status", (code as i32).to_string())
            .body(Body::empty())
            .unwrap()
    }

    fn response_with_trailers(code: tonic::Code) -> Response<Body> {
        let mut trailers = HeaderMap::new();
        trailers.insert(
            "grpc-status",
            HeaderValue::from_str(&(code as i32).to_string()).unwrap(),
        );
        let body =
            Full::new(Bytes::new())
                .with_trailers(std::future::ready(Some(Ok::<_, Infallible>(trailers))));
        Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/grpc")
            .body(Body::new(body))
            .unwrap()
    }

    fn http_unauthorized_response() -> Response<Body> {
        Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .body(Body::empty())
            .unwrap()
    }

    async fn send(
        service: &mut AuthService<FakeService>,
        request: Request<Body>,
    ) -> Response<Body> {
        let response = service.ready().await.unwrap().call(request).await.unwrap();
        let (parts, body) = response.into_parts();
        body.collect().await.expect("the response body can be read");
        Response::from_parts(parts, Body::empty())
    }

    fn token_file(content: &str) -> tempfile::NamedTempFile {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), content).unwrap();
        file
    }

    async fn headers_after_two_requests(responses: [Response<Body>; 2]) -> Vec<Option<String>> {
        let file = token_file("first-token");
        let authorizer = token_file_authorizer(file.path(), Duration::from_secs(60))
            .await
            .unwrap();
        let fake = FakeService::new(responses);
        let mut service = AuthService::new(fake.clone(), Some(authorizer));

        std::fs::write(file.path(), "second-token").unwrap();
        drop(send(&mut service, request()).await);
        drop(send(&mut service, request()).await);

        fake.authorization_headers()
    }

    #[tokio::test(start_paused = true)]
    async fn test_each_unauthenticated_response_reads_the_token_file_again() {
        for (case, response) in [
            (
                "gRPC status header",
                trailers_only_response(tonic::Code::Unauthenticated),
            ),
            (
                "gRPC trailers",
                response_with_trailers(tonic::Code::Unauthenticated),
            ),
            ("HTTP 401", http_unauthorized_response()),
        ] {
            let headers =
                headers_after_two_requests([response, trailers_only_response(tonic::Code::Ok)])
                    .await;

            assert_eq!(
                headers,
                [
                    Some("Bearer first-token".to_string()),
                    Some("Bearer second-token".to_string()),
                ],
                "{case}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_other_responses_keep_the_token() {
        for (case, response) in [
            (
                "gRPC OK status header",
                trailers_only_response(tonic::Code::Ok),
            ),
            (
                "gRPC permission denied status header",
                trailers_only_response(tonic::Code::PermissionDenied),
            ),
            ("gRPC OK trailers", response_with_trailers(tonic::Code::Ok)),
            (
                "gRPC permission denied trailers",
                response_with_trailers(tonic::Code::PermissionDenied),
            ),
        ] {
            let headers =
                headers_after_two_requests([response, trailers_only_response(tonic::Code::Ok)])
                    .await;

            assert_eq!(
                headers,
                [
                    Some("Bearer first-token".to_string()),
                    Some("Bearer first-token".to_string()),
                ],
                "{case}"
            );
        }
    }

    #[tokio::test]
    async fn test_an_existing_authorization_header_is_kept() {
        let file = token_file("file-token");
        let authorizer = token_file_authorizer(file.path(), Duration::from_secs(60))
            .await
            .unwrap();
        let fake = FakeService::new([trailers_only_response(tonic::Code::Ok)]);
        let mut service = AuthService::new(fake.clone(), Some(authorizer));
        let mut request = request();
        request
            .headers_mut()
            .insert(AUTHORIZATION, HeaderValue::from_static("Bearer own-token"));

        drop(send(&mut service, request).await);

        assert_eq!(
            fake.authorization_headers(),
            [Some("Bearer own-token".to_string())]
        );
    }

    #[tokio::test]
    async fn test_an_anonymous_request_is_sent_without_an_authorization_header() {
        let fake = FakeService::new([trailers_only_response(tonic::Code::Ok)]);
        let mut service = AuthService::new(fake.clone(), None);

        let response = send(&mut service, request()).await;

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(fake.authorization_headers(), [None]);
    }

    #[tokio::test(start_paused = true)]
    async fn test_the_openfga_client_reads_the_token_file_again_after_unauthenticated() {
        let file = token_file("first-token");
        let authorizer = token_file_authorizer(file.path(), Duration::from_secs(60))
            .await
            .unwrap();
        let fake = FakeService::new([
            trailers_only_response(tonic::Code::Unauthenticated),
            trailers_only_response(tonic::Code::Unauthenticated),
        ]);
        let mut client = openfga_client::client::OpenFgaServiceClient::new(AuthService::new(
            fake.clone(),
            Some(authorizer),
        ));

        std::fs::write(file.path(), "second-token").unwrap();
        let error = client.get_store_by_name("store").await.unwrap_err();
        assert!(
            matches!(
                &error,
                openfga_client::error::Error::RequestFailed(status)
                    if status.code() == tonic::Code::Unauthenticated
            ),
            "{error:?}"
        );
        let error = client.get_store_by_name("store").await.unwrap_err();
        assert!(
            matches!(
                &error,
                openfga_client::error::Error::RequestFailed(status)
                    if status.code() == tonic::Code::Unauthenticated
            ),
            "{error:?}"
        );

        assert_eq!(
            fake.authorization_headers(),
            [
                Some("Bearer first-token".to_string()),
                Some("Bearer second-token".to_string()),
            ]
        );
    }

    #[test]
    fn test_a_token_error_becomes_the_same_status_as_middle_makes() {
        for (error, expected_code) in [
            (middle::Error::TokenExpired, tonic::Code::Unavailable),
            (
                middle::Error::InvalidHeaderValue,
                tonic::Code::Unauthenticated,
            ),
        ] {
            let expected_message = error.to_string();
            let status = token_error(error);

            assert_eq!(status.code(), expected_code);
            assert_eq!(status.message(), expected_message);
            assert!(std::error::Error::source(&status).is_some());
        }
    }
}
