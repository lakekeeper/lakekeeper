//! A bearer token for `OpenFGA` that another process keeps fresh in a file.

use std::{
    io::Read as _,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use lakekeeper::tokio;
use openfga_client::middle;

use crate::{OpenFGAError, OpenFGAResult};

/// Build the authorizer that sends the token in the file at `path`.
/// middle reads the file again before the token's lifetime ends: at the latest `refresh_interval`
/// after the last read, or earlier if the token is a JWT whose `exp` comes first.
///
/// # Errors
/// - The file cannot be read, is not a regular file, is empty, holds something that cannot follow
///   `Bearer `, holds a JWT whose `exp` is not a positive number, or holds an expired JWT. middle
///   retries the first read a few times before it gives up.
pub(crate) async fn token_file_authorizer(
    path: &Path,
    refresh_interval: Duration,
) -> OpenFGAResult<middle::Authorizer> {
    middle::Authorizer::from_source(TokenFile {
        path: path.to_path_buf(),
        refresh_interval,
    })
    .build()
    .await
    .map_err(OpenFGAError::TokenFile)
}

/// The largest token file that is read. A file of this size or larger is an error.
const MAX_TOKEN_FILE_BYTES: u64 = 64 * 1024;

/// Why the token file could not be used. No variant holds anything read from the file: a
/// `FromUtf8Error` would own the bytes, and a `base64` or `serde_json` error can quote the input,
/// so each is replaced by a variant without fields, or dropped, at the point of failure.
#[derive(Debug, thiserror::Error)]
enum TokenFileError {
    #[error("OpenFGA token file `{}`: the read panicked", .path.display())]
    ReadPanicked { path: PathBuf },
    #[error("OpenFGA token file `{}`: the read did not finish", .path.display())]
    ReadDidNotFinish { path: PathBuf },
    #[error("OpenFGA token file `{}`: cannot read it: {}", .path.display(), .source.kind())]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("OpenFGA token file `{}`: it is not a regular file", .path.display())]
    NotARegularFile { path: PathBuf },
    #[error(
        "OpenFGA token file `{}`: it holds {MAX_TOKEN_FILE_BYTES} bytes or more",
        .path.display()
    )]
    TooLarge { path: PathBuf },
    #[error("OpenFGA token file `{}`: it is not UTF-8", .path.display())]
    NotUtf8 { path: PathBuf },
    #[error(
        "OpenFGA token file `{}`: it is empty or holds a character that cannot follow `Bearer `",
        .path.display()
    )]
    InvalidHeaderValue { path: PathBuf },
    #[error("OpenFGA token file `{}`: the JWT in it has expired", .path.display())]
    Expired { path: PathBuf },
    #[error(
        "OpenFGA token file `{}`: it holds a JWT whose `exp` is not a positive number",
        .path.display()
    )]
    MalformedJwt { path: PathBuf },
}

/// middle shows the message and logs it with the cause. Only an I/O error keeps its cause.
impl From<TokenFileError> for middle::SourceError {
    fn from(error: TokenFileError) -> Self {
        let message = error.to_string();
        match error {
            TokenFileError::Io { source, .. } => {
                middle::SourceError::new(message).with_source(source)
            }
            _ => middle::SourceError::new(message),
        }
    }
}

/// Reads the token through `path` on every read, so that a file that Kubernetes replaces through
/// the `..data` symlink is followed. `Debug` shows the path and the interval, never the token.
#[derive(Debug)]
struct TokenFile {
    path: PathBuf,
    refresh_interval: Duration,
}

impl middle::TokenSource for TokenFile {
    async fn token(
        &self,
        _context: &middle::TokenContext,
    ) -> Result<middle::AccessToken, middle::SourceError> {
        // middle asks when the token is due, so every call reads the file. Lakekeeper never calls
        // `invalidate`, so a token that OpenFGA rejects is not read again before that.
        Ok(self.read_token().await?)
    }
}

impl TokenFile {
    async fn read_token(&self) -> Result<middle::AccessToken, TokenFileError> {
        // The read blocks, so it runs on a thread for blocking work. If middle drops this future,
        // the read finishes on that thread and its result is dropped.
        let path = self.path.clone();
        let content = tokio::task::spawn_blocking(move || read_bounded(&path))
            .await
            .map_err(|e| {
                let path = self.path.clone();
                if e.is_panic() {
                    TokenFileError::ReadPanicked { path }
                } else {
                    TokenFileError::ReadDidNotFinish { path }
                }
            })??;
        let token = content.trim();
        let access_token =
            middle::AccessToken::new(token).map_err(|_| TokenFileError::InvalidHeaderValue {
                path: self.path.clone(),
            })?;

        // The shape is decided before any claim is read: an opaque token has no `exp`.
        let exp = match jwt_payload(token) {
            Some(claims) => jwt_expiry(&self.path, &claims)?,
            None => None,
        };
        let now = SystemTime::now();
        match exp {
            Some(exp) if exp <= now => Err(TokenFileError::Expired {
                path: self.path.clone(),
            }),
            // A lifetime never ends after the `exp` of the JWT.
            Some(exp)
                if now
                    .checked_add(self.refresh_interval)
                    .is_none_or(|end| exp < end) =>
            {
                Ok(access_token.with_expires_at(exp))
            }
            // Set for every other token, so that the `exp` of a JWT that lives longer than the
            // interval does not delay the next read.
            _ => Ok(access_token.with_expires_in(self.refresh_interval)),
        }
    }
}

/// Reads at most [`MAX_TOKEN_FILE_BYTES`] of the file at `path`.
///
/// `path` must lead to a regular file, through symlinks if any. Anything else, such as a
/// directory, a FIFO or `/dev/zero`, is an error before it is opened, so that opening a FIFO
/// without a writer cannot block the read for good. The opened file is checked again, which leaves
/// one race open: a path that becomes a FIFO between the check and the open, which needs someone
/// who can already rewrite the path.
///
/// A read that reaches that bound is an error, so a misconfigured path such as a log file does not
/// grow memory.
fn read_bounded(path: &Path) -> Result<String, TokenFileError> {
    let io_error = |source: std::io::Error| TokenFileError::Io {
        path: path.to_path_buf(),
        source,
    };
    let not_a_regular_file = || TokenFileError::NotARegularFile {
        path: path.to_path_buf(),
    };
    if !std::fs::metadata(path).map_err(io_error)?.is_file() {
        return Err(not_a_regular_file());
    }
    let file = std::fs::File::open(path).map_err(io_error)?;
    if !file.metadata().map_err(io_error)?.is_file() {
        return Err(not_a_regular_file());
    }
    let mut content = Vec::new();
    file.take(MAX_TOKEN_FILE_BYTES)
        .read_to_end(&mut content)
        .map_err(io_error)?;
    if content.len() as u64 >= MAX_TOKEN_FILE_BYTES {
        return Err(TokenFileError::TooLarge {
            path: path.to_path_buf(),
        });
    }
    String::from_utf8(content).map_err(|_| TokenFileError::NotUtf8 {
        path: path.to_path_buf(),
    })
}

/// The payload of `token` as a JSON object if `token` is a JWT: exactly three `.`-separated
/// parts, none empty, the middle one unpadded base64url of a JSON object. Any other token is
/// opaque, a five-part JWE and a three-part token with any other middle part included, and its
/// claims are never read. No claim is looked at to decide this.
fn jwt_payload(token: &str) -> Option<serde_json::Map<String, serde_json::Value>> {
    let mut parts = token.split('.');
    let payload = match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(header), Some(payload), Some(signature), None)
            if !header.is_empty() && !payload.is_empty() && !signature.is_empty() =>
        {
            payload
        }
        _ => return None,
    };
    // The errors are dropped: they can quote the token.
    let payload = URL_SAFE_NO_PAD.decode(payload).ok()?;
    serde_json::from_slice(&payload).ok()
}

/// The `exp` claim in the `claims` of a JWT from the file at `path`. Reads `exp` without checking
/// the signature. The result only shortens the lifetime or rejects an expired token.
///
/// `exp` may be fractional (RFC 7519, section 2). A fractional `exp` is rounded down to whole
/// seconds, which can only end the lifetime earlier.
///
/// Returns `Ok(None)` if there is no `exp` claim.
/// Returns `Ok(Some(exp))` if `exp` is a positive number that is at least 1 once rounded down.
/// Returns `Err` if `exp` is not a positive number, rounds down to 0, or is too large for a
/// [`SystemTime`].
fn jwt_expiry(
    path: &Path,
    claims: &serde_json::Map<String, serde_json::Value>,
) -> Result<Option<SystemTime>, TokenFileError> {
    let malformed = || TokenFileError::MalformedJwt {
        path: path.to_path_buf(),
    };
    let Some(exp) = claims.get("exp") else {
        return Ok(None);
    };
    let exp = match exp.as_u64() {
        // An integer is read exactly.
        Some(exp) => Duration::from_secs(exp),
        // `try_from_secs_f64` does not panic: it rejects a negative, non-finite or too large value.
        None => exp
            .as_f64()
            .filter(|exp| exp.is_finite())
            .map(f64::floor)
            .and_then(|exp| Duration::try_from_secs_f64(exp).ok())
            .ok_or_else(malformed)?,
    };
    if exp.is_zero() {
        return Err(malformed());
    }
    UNIX_EPOCH.checked_add(exp).map(Some).ok_or_else(malformed)
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use openfga_client::tonic::{self, service::Interceptor as _};

    use super::*;

    const INTERVAL: Duration = Duration::from_secs(60);

    fn token_file(content: &str) -> tempfile::NamedTempFile {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(content.as_bytes()).unwrap();
        file
    }

    fn header(authorizer: &middle::Authorizer) -> String {
        authorizer
            .authorization_header()
            .unwrap()
            .to_str()
            .unwrap()
            .to_string()
    }

    /// A JWT with the claim `exp`, signed with nothing that matters here.
    fn jwt(exp: SystemTime) -> String {
        let exp = exp.duration_since(UNIX_EPOCH).unwrap().as_secs();
        format!(
            "{}.{}.c2lnbmF0dXJl",
            URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256"}"#),
            URL_SAFE_NO_PAD.encode(format!(r#"{{"sub":"lakekeeper","exp":{exp}}}"#))
        )
    }

    fn source(path: &Path, refresh_interval: Duration) -> TokenFile {
        TokenFile {
            path: path.to_path_buf(),
            refresh_interval,
        }
    }

    async fn read(source: &TokenFile) -> Result<middle::AccessToken, middle::SourceError> {
        middle::TokenSource::token(
            source,
            &middle::TokenContext::new(middle::TokenReason::Refresh),
        )
        .await
    }

    #[tokio::test]
    async fn test_the_token_in_the_file_is_the_header() {
        let file = token_file("file-token\n");

        let authorizer = token_file_authorizer(file.path(), INTERVAL).await.unwrap();

        let mut interceptor = openfga_client::client::BasicAuthInterceptor::from(&authorizer);
        let request = interceptor.call(tonic::Request::new(())).unwrap();
        let value = request.metadata().get("authorization").unwrap();
        assert_eq!(value.to_str().unwrap(), "Bearer file-token");
        assert!(value.is_sensitive());
    }

    #[tokio::test(start_paused = true)]
    async fn test_a_rewritten_token_is_read_within_the_refresh_interval() {
        let file = token_file("first-token");
        let authorizer = token_file_authorizer(file.path(), INTERVAL).await.unwrap();

        std::fs::write(file.path(), "second-token").unwrap();
        assert_eq!(header(&authorizer), "Bearer first-token");

        tokio::time::sleep(INTERVAL).await;
        assert_eq!(header(&authorizer), "Bearer second-token");
    }

    #[tokio::test(start_paused = true)]
    async fn test_a_configured_refresh_interval_is_honoured() {
        let refresh_interval = Duration::from_secs(600);
        let file = token_file("first-token");
        let authorizer = token_file_authorizer(file.path(), refresh_interval)
            .await
            .unwrap();
        std::fs::write(file.path(), "second-token").unwrap();

        // Not read again before half the interval, and read again by the end of it.
        tokio::time::sleep(refresh_interval / 2).await;
        assert_eq!(header(&authorizer), "Bearer first-token");
        tokio::time::sleep(refresh_interval / 2).await;
        assert_eq!(header(&authorizer), "Bearer second-token");
    }

    #[tokio::test]
    async fn test_the_lifetime_is_the_refresh_interval_for_an_opaque_token() {
        let file = token_file("opaque-token");

        let token = read(&source(file.path(), INTERVAL)).await.unwrap();

        assert_eq!(token.expires_in(), Some(INTERVAL));
        assert_eq!(token.expires_at(), None);
    }

    #[tokio::test]
    async fn test_the_lifetime_is_the_refresh_interval_for_a_jwt_that_lives_longer() {
        let file = token_file(&jwt(SystemTime::now() + Duration::from_secs(3600)));

        let token = read(&source(file.path(), INTERVAL)).await.unwrap();

        assert_eq!(token.expires_in(), Some(INTERVAL));
        assert_eq!(token.expires_at(), None);
    }

    #[tokio::test]
    async fn test_the_lifetime_ends_at_the_exp_of_a_jwt_that_expires_within_the_refresh_interval() {
        let exp = UNIX_EPOCH
            + Duration::from_secs(
                (SystemTime::now() + Duration::from_secs(30))
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs(),
            );
        let file = token_file(&jwt(exp));

        let token = read(&source(file.path(), INTERVAL)).await.unwrap();

        assert_eq!(token.expires_in(), None);
        assert_eq!(token.expires_at(), Some(exp));
    }

    #[tokio::test]
    async fn test_an_expired_jwt_is_an_error() {
        let file = token_file(&jwt(SystemTime::now() - Duration::from_secs(10)));

        let error = read(&source(file.path(), INTERVAL)).await.unwrap_err();

        assert_eq!(
            error.to_string(),
            format!(
                "OpenFGA token file `{}`: the JWT in it has expired",
                file.path().display()
            )
        );
    }

    /// Documents middle's behaviour when `invalidate` is called: it asks the source again at once.
    /// Lakekeeper never calls `invalidate`, so in Lakekeeper a token that `OpenFGA` rejects is
    /// replaced only when it is due.
    #[tokio::test(start_paused = true)]
    async fn test_middle_reads_the_file_again_when_invalidate_is_called() {
        let file = token_file("first-token");
        let authorizer = token_file_authorizer(file.path(), INTERVAL).await.unwrap();
        std::fs::write(file.path(), "second-token").unwrap();

        assert!(authorizer.invalidate(&authorizer.token_header().unwrap()));
        let replaced = authorizer.wait_for_header().await.unwrap();

        assert_eq!(replaced.header().to_str().unwrap(), "Bearer second-token");
    }

    #[tokio::test(start_paused = true)]
    async fn test_a_missing_file_fails_at_build() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing");

        let error = token_file_authorizer(&path, INTERVAL).await.unwrap_err();

        assert_eq!(
            error.to_string(),
            format!(
                "OpenFGA token file `{}`: cannot read it: entity not found",
                path.display()
            )
        );
        assert!(!error.to_string().contains("Client Credentials"));
        let OpenFGAError::TokenFile(middle::Error::Source(source_error)) = error else {
            panic!("expected a source error, got {error:?}");
        };
        let io_error = std::error::Error::source(&source_error)
            .and_then(|e| e.downcast_ref::<std::io::Error>())
            .unwrap();
        assert_eq!(io_error.kind(), std::io::ErrorKind::NotFound);
    }

    #[tokio::test(start_paused = true)]
    async fn test_an_empty_file_fails_at_build() {
        let file = token_file(" \n");

        let error = token_file_authorizer(file.path(), INTERVAL)
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            format!(
                "OpenFGA token file `{}`: it is empty or holds a character that cannot follow `Bearer `",
                file.path().display()
            )
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_a_read_error_keeps_the_last_token_while_it_is_valid() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "first-token").unwrap();
        let authorizer = token_file_authorizer(&path, INTERVAL).await.unwrap();

        std::fs::remove_file(&path).unwrap();
        // Three quarters into the interval, a read was due and failed. The token lives until the
        // interval ends.
        tokio::time::sleep(INTERVAL.mul_f64(0.75)).await;
        assert_eq!(header(&authorizer), "Bearer first-token");
    }

    #[tokio::test(start_paused = true)]
    async fn test_a_request_without_a_valid_token_fails_and_is_not_sent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "first-token").unwrap();
        let authorizer = token_file_authorizer(&path, INTERVAL).await.unwrap();
        std::fs::remove_file(&path).unwrap();

        tokio::time::sleep(INTERVAL + Duration::from_secs(1)).await;

        let mut interceptor = openfga_client::client::BasicAuthInterceptor::from(&authorizer);
        let status = interceptor.call(tonic::Request::new(())).unwrap_err();
        // A read error is one a retry can fix, so the request fails with `unavailable`.
        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    /// middle logs a failed read with the message of the error and its sources, and shows the
    /// `Debug` output of the source in that of the authorizer.
    #[tokio::test]
    async fn test_the_token_is_not_in_errors_or_debug_output() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        let token = uuid::Uuid::new_v4().to_string();
        std::fs::write(&path, &token).unwrap();
        let authorizer = token_file_authorizer(&path, INTERVAL).await.unwrap();

        let shown = format!("{authorizer:?}");
        assert!(shown.contains(&path.display().to_string()));
        assert!(!shown.contains(&token));

        // A token that cannot follow `Bearer `.
        std::fs::write(&path, format!("{token} {token}")).unwrap();
        let error = read(&source(&path, INTERVAL)).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            format!(
                "OpenFGA token file `{}`: it is empty or holds a character that cannot follow `Bearer `",
                path.display()
            )
        );
        assert!(std::error::Error::source(&error).is_none());
    }

    /// A token of `parts` joined with `.`, the second part the base64url of `claims`.
    fn token_with_claims(claims: &str, parts: usize) -> String {
        let mut token = vec![URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256"}"#)];
        token.push(URL_SAFE_NO_PAD.encode(claims));
        token.extend((2..parts).map(|_| "c2lnbmF0dXJl".to_string()));
        token.join(".")
    }

    /// A token of three parts with `payload` as its middle part.
    fn three_parts(payload: &str) -> String {
        format!(
            "{}.{payload}.c2lnbmF0dXJl",
            URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256"}"#)
        )
    }

    #[test]
    fn test_jwt_payload_decides_the_shape() {
        let claims = jwt_payload(&token_with_claims(r#"{"sub":"lakekeeper"}"#, 3)).unwrap();
        assert_eq!(
            claims.get("sub").and_then(|v| v.as_str()),
            Some("lakekeeper")
        );
        assert_eq!(
            jwt_payload(&token_with_claims("{}", 3)),
            Some(serde_json::Map::new())
        );

        // Three parts, but the middle part is not unpadded base64url of a JSON object.
        assert_eq!(jwt_payload("header.not-base64!.signature"), None);
        assert_eq!(
            jwt_payload(&three_parts(&URL_SAFE_NO_PAD.encode("not json"))),
            None
        );
        assert_eq!(
            jwt_payload(&three_parts(&URL_SAFE_NO_PAD.encode("[1]"))),
            None
        );
        assert_eq!(
            jwt_payload(&three_parts(&URL_SAFE_NO_PAD.encode(r#""x""#))),
            None
        );
        // `{}` with padding.
        assert_eq!(jwt_payload(&three_parts("e30=")), None);

        assert_eq!(jwt_payload("opaque-token"), None);
        assert_eq!(jwt_payload("header.payload"), None);
        assert_eq!(jwt_payload("header.payload.signature.d.e"), None);
        assert_eq!(jwt_payload("header..signature"), None);
        assert_eq!(jwt_payload(".payload.signature"), None);
        assert_eq!(jwt_payload("header.payload."), None);
        assert_eq!(jwt_payload(""), None);
    }

    #[test]
    fn test_jwt_expiry_reads_the_exp_claim() {
        let exp = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
        let token = jwt(exp);

        let claims = jwt_payload(&token).unwrap();

        assert_eq!(jwt_expiry(Path::new("/token"), &claims).unwrap(), Some(exp));

        // A fractional `exp` about an hour ahead is rounded down to whole seconds.
        let seconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 3600;
        let token = token_with_claims(&format!(r#"{{"exp":{seconds}.75}}"#), 3);

        let claims = jwt_payload(&token).unwrap();

        assert_eq!(
            jwt_expiry(Path::new("/token"), &claims).unwrap(),
            Some(UNIX_EPOCH + Duration::from_secs(seconds))
        );
    }

    #[tokio::test]
    async fn test_a_jwt_without_exp_lives_for_the_refresh_interval() {
        let token = token_with_claims(r#"{"sub":"lakekeeper"}"#, 3);
        let claims = jwt_payload(&token).unwrap();
        assert_eq!(jwt_expiry(Path::new("/token"), &claims).unwrap(), None);

        let file = token_file(&token);
        let token = read(&source(file.path(), INTERVAL)).await.unwrap();

        assert_eq!(token.expires_in(), Some(INTERVAL));
        assert_eq!(token.expires_at(), None);
    }

    /// The second part holds an `exp` that has passed, so a token whose `exp` was read would be
    /// an error. A token that is not a JWT is never read for `exp`.
    #[tokio::test]
    async fn test_a_token_of_two_or_five_parts_is_opaque() {
        for parts in [2, 5] {
            let token = token_with_claims(r#"{"exp":1}"#, parts);
            assert_eq!(jwt_payload(&token), None, "{parts} parts");
            let file = token_file(&token);

            let token = read(&source(file.path(), INTERVAL)).await.unwrap();

            assert_eq!(token.expires_in(), Some(INTERVAL), "{parts} parts");
            assert_eq!(token.expires_at(), None, "{parts} parts");
        }
    }

    /// A three-part token whose middle part is not unpadded base64url of a JSON object is not a
    /// JWT, so it is sent as it is and read again after the interval, like any opaque token.
    #[tokio::test]
    async fn test_a_three_part_token_without_a_json_object_payload_is_opaque() {
        for (case, token) in [
            ("not base64url", "header.not-base64!.signature".to_string()),
            ("not JSON", three_parts(&URL_SAFE_NO_PAD.encode("not json"))),
            ("a JSON array", three_parts(&URL_SAFE_NO_PAD.encode("[1]"))),
            (
                "a JSON string",
                three_parts(&URL_SAFE_NO_PAD.encode(r#""x""#)),
            ),
        ] {
            assert_eq!(jwt_payload(&token), None, "{case}");
            let file = token_file(&token);

            let read_token = read(&source(file.path(), INTERVAL)).await.unwrap();

            assert_eq!(read_token.expires_in(), Some(INTERVAL), "{case}");
            assert_eq!(read_token.expires_at(), None, "{case}");
            assert_eq!(read_token.as_str(), token, "{case}");
        }
    }

    #[tokio::test]
    async fn test_a_jwt_that_cannot_be_read_is_an_error_naming_the_path_only() {
        for (case, token) in [
            (
                "exp a string",
                token_with_claims(r#"{"exp":"1765300000"}"#, 3),
            ),
            ("exp negative", token_with_claims(r#"{"exp":-1}"#, 3)),
            ("exp -1.5", token_with_claims(r#"{"exp":-1.5}"#, 3)),
            ("exp 0", token_with_claims(r#"{"exp":0}"#, 3)),
            ("exp 0.5", token_with_claims(r#"{"exp":0.5}"#, 3)),
            ("exp 1e300", token_with_claims(r#"{"exp":1e300}"#, 3)),
        ] {
            let file = token_file(&token);
            let expected = format!(
                "OpenFGA token file `{}`: it holds a JWT whose `exp` is not a positive number",
                file.path().display()
            );

            let error = jwt_expiry(file.path(), &jwt_payload(&token).unwrap()).unwrap_err();
            assert!(
                matches!(error, TokenFileError::MalformedJwt { .. }),
                "{case}"
            );
            assert_eq!(error.to_string(), expected, "{case}");

            let error = read(&source(file.path(), INTERVAL)).await.unwrap_err();
            assert_eq!(error.to_string(), expected, "{case}");
            assert!(std::error::Error::source(&error).is_none(), "{case}");
        }
    }

    /// Every variant of [`TokenFileError`], built from a file that holds the token. The `match`
    /// has no wildcard arm, so a new variant does not compile until this test builds it.
    #[tokio::test]
    async fn test_no_token_file_error_holds_the_token() {
        fn name(error: &TokenFileError) -> &'static str {
            match error {
                TokenFileError::ReadPanicked { .. } => "ReadPanicked",
                TokenFileError::ReadDidNotFinish { .. } => "ReadDidNotFinish",
                TokenFileError::Io { .. } => "Io",
                TokenFileError::NotARegularFile { .. } => "NotARegularFile",
                TokenFileError::TooLarge { .. } => "TooLarge",
                TokenFileError::NotUtf8 { .. } => "NotUtf8",
                TokenFileError::InvalidHeaderValue { .. } => "InvalidHeaderValue",
                TokenFileError::Expired { .. } => "Expired",
                TokenFileError::MalformedJwt { .. } => "MalformedJwt",
            }
        }
        fn assert_not_in(error: &(dyn std::error::Error + 'static), sentinel: &str, case: &str) {
            let mut next = Some(error);
            while let Some(error) = next {
                assert!(!error.to_string().contains(sentinel), "{case}: {error}");
                assert!(
                    !format!("{error:?}").contains(sentinel),
                    "{case}: {error:?}"
                );
                next = error.source();
            }
        }

        let sentinel = uuid::Uuid::new_v4().to_string();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        assert!(!path.display().to_string().contains(&sentinel));
        let size = usize::try_from(MAX_TOKEN_FILE_BYTES).unwrap();
        let expired = format!(
            "{}.{}.{sentinel}",
            URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256"}"#),
            URL_SAFE_NO_PAD.encode(format!(r#"{{"sub":"{sentinel}","exp":1}}"#))
        );
        let with_file = |content: &[u8]| {
            std::fs::write(&path, content).unwrap();
            source(&path, INTERVAL)
        };

        let mut errors = vec![
            // A `JoinError` is never kept, so these are built as the read builds them.
            TokenFileError::ReadPanicked { path: path.clone() },
            TokenFileError::ReadDidNotFinish { path: path.clone() },
        ];
        // The file holds the token; a path through it as a directory cannot be opened.
        with_file(sentinel.as_bytes());
        let through_file = source(&path.join("child"), INTERVAL);
        errors.push(through_file.read_token().await.unwrap_err());
        // The directory that holds the file.
        errors.push(source(dir.path(), INTERVAL).read_token().await.unwrap_err());
        for content in [
            sentinel.repeat(size / sentinel.len() + 1).into_bytes(),
            [sentinel.as_bytes(), &[0xff]].concat(),
            format!("{sentinel} {sentinel}").into_bytes(),
            expired.into_bytes(),
            token_with_claims(&format!(r#"{{"exp":"{sentinel}"}}"#), 3).into_bytes(),
        ] {
            errors.push(with_file(&content).read_token().await.unwrap_err());
        }

        let mut names = errors.iter().map(name).collect::<Vec<_>>();
        names.dedup();
        assert_eq!(
            names,
            [
                "ReadPanicked",
                "ReadDidNotFinish",
                "Io",
                "NotARegularFile",
                "TooLarge",
                "NotUtf8",
                "InvalidHeaderValue",
                "Expired",
                "MalformedJwt",
            ]
        );
        for error in errors {
            let case = name(&error);
            assert_not_in(&error, &sentinel, case);
            let error = middle::SourceError::from(error);
            assert_not_in(&error, &sentinel, case);
        }
    }

    #[tokio::test]
    async fn test_a_file_of_64_kib_or_more_is_an_error() {
        let size = usize::try_from(MAX_TOKEN_FILE_BYTES).unwrap();
        let file = token_file(&"a".repeat(size));

        let error = read(&source(file.path(), INTERVAL)).await.unwrap_err();

        assert_eq!(
            error.to_string(),
            format!(
                "OpenFGA token file `{}`: it holds 65536 bytes or more",
                file.path().display()
            )
        );
        assert!(std::error::Error::source(&error).is_none());

        std::fs::write(file.path(), "a".repeat(size - 1)).unwrap();
        let token = read(&source(file.path(), INTERVAL)).await.unwrap();
        assert_eq!(token.expires_in(), Some(INTERVAL));
    }

    #[tokio::test]
    async fn test_a_directory_is_not_a_regular_file() {
        let dir = tempfile::tempdir().unwrap();

        let error = read(&source(dir.path(), INTERVAL)).await.unwrap_err();

        assert_eq!(
            error.to_string(),
            format!(
                "OpenFGA token file `{}`: it is not a regular file",
                dir.path().display()
            )
        );
        assert!(std::error::Error::source(&error).is_none());
    }

    /// Opening a FIFO without a writer blocks, and middle cannot stop a blocking read. The FIFO is
    /// made with `mkfifo`, as the crate has no dependency that makes one; without `mkfifo` the
    /// test is skipped.
    /// It also guards the shutdown: Tokio waits for a blocked read when the runtime is dropped, so a
    /// failed start with a FIFO path would not let the process exit.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_a_fifo_is_not_a_regular_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        match std::process::Command::new("mkfifo").arg(&path).status() {
            Ok(status) => assert!(status.success(), "mkfifo failed: {status}"),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                eprintln!("skipped: mkfifo is not available: {error}");
                return;
            }
            Err(error) => panic!("cannot run mkfifo: {error}"),
        }

        let result =
            tokio::time::timeout(Duration::from_secs(5), read(&source(&path, INTERVAL))).await;

        let Ok(result) = result else {
            // Opening the FIFO for writing lets the blocked open return, so that the runtime,
            // which waits for blocking reads when it shuts down, does not hang the test.
            drop(std::fs::OpenOptions::new().write(true).open(&path));
            panic!("the read of a FIFO did not return");
        };
        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "OpenFGA token file `{}`: it is not a regular file",
                path.display()
            )
        );
    }

    /// Kubernetes mounts a projected token as `token -> ..data/token`, with `..data` a symlink to a
    /// timestamped directory. It replaces the token by renaming a new symlink over `..data`.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn test_a_token_replaced_through_a_data_symlink_is_read_again() {
        let dir = tempfile::tempdir().unwrap();
        for (name, token) in [("first", "first-token"), ("second", "second-token")] {
            std::fs::create_dir(dir.path().join(name)).unwrap();
            std::fs::write(dir.path().join(name).join("token"), token).unwrap();
        }
        std::os::unix::fs::symlink("first", dir.path().join("..data")).unwrap();
        std::os::unix::fs::symlink("..data/token", dir.path().join("token")).unwrap();
        let authorizer = token_file_authorizer(&dir.path().join("token"), INTERVAL)
            .await
            .unwrap();
        assert_eq!(header(&authorizer), "Bearer first-token");

        std::os::unix::fs::symlink("second", dir.path().join("..data_tmp")).unwrap();
        std::fs::rename(dir.path().join("..data_tmp"), dir.path().join("..data")).unwrap();
        assert_eq!(header(&authorizer), "Bearer first-token");

        tokio::time::sleep(INTERVAL).await;
        assert_eq!(header(&authorizer), "Bearer second-token");
    }
}
