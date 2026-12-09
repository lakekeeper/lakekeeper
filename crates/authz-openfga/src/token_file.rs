//! A bearer token for `OpenFGA` that another process keeps fresh in a file.

use std::{
    io::Read as _,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use lakekeeper::tokio;
use openfga_client::{error::Error as OpenFGAClientError, middle};

/// Build the authorizer that sends the token in the file at `path`.
/// middle reads the file again before the token's lifetime ends: at the latest `refresh_interval`
/// after the last read, or earlier if the token is a JWT whose `exp` comes first.
///
/// # Errors
/// - The file cannot be read, is empty, holds something that cannot follow `Bearer `, or holds an
///   expired JWT. middle retries the first read a few times before it gives up.
pub(crate) async fn token_file_authorizer(
    path: &Path,
    refresh_interval: Duration,
) -> Result<middle::Authorizer, OpenFGAClientError> {
    middle::Authorizer::from_source(TokenFile {
        path: path.to_path_buf(),
        refresh_interval,
    })
    .build()
    .await
    .map_err(OpenFGAClientError::CredentialRefreshError)
}

/// The largest token file that is read. A file of this size or larger is an error.
const MAX_TOKEN_FILE_BYTES: u64 = 64 * 1024;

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
        // The read blocks, so it runs on a thread for blocking work. If middle drops this future,
        // the read finishes on that thread and its result is dropped.
        let path = self.path.clone();
        let content = tokio::task::spawn_blocking(move || read_bounded(&path))
            .await
            .map_err(|e| {
                if e.is_panic() {
                    self.error("the read panicked")
                } else {
                    self.error("the read did not finish")
                }
            })?
            .map_err(|e| match e {
                ReadError::Io(e) => self
                    .error(format_args!("cannot read it: {}", e.kind()))
                    .with_source(e),
                ReadError::TooLarge => self.error(format_args!(
                    "it holds {MAX_TOKEN_FILE_BYTES} bytes or more"
                )),
                ReadError::NotUtf8 => self.error("it is not UTF-8"),
            })?;
        let token = content.trim();
        let access_token = middle::AccessToken::new(token).map_err(|_| {
            self.error("it is empty or holds a character that cannot follow `Bearer `")
        })?;

        let now = SystemTime::now();
        match jwt_expiry(token) {
            Some(exp) if exp <= now => Err(self.error("the JWT in it has expired")),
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

impl TokenFile {
    /// An error that names the file. `reason` never holds anything read from the file.
    fn error(&self, reason: impl std::fmt::Display) -> middle::SourceError {
        middle::SourceError::new(format!(
            "OpenFGA token file `{}`: {reason}",
            self.path.display()
        ))
    }
}

enum ReadError {
    Io(std::io::Error),
    TooLarge,
    NotUtf8,
}

/// Reads at most [`MAX_TOKEN_FILE_BYTES`] of the file at `path`. A read that fills that buffer is
/// an error, so a misconfigured path such as a log file or `/dev/zero` does not grow memory.
fn read_bounded(path: &Path) -> Result<String, ReadError> {
    let mut content = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(MAX_TOKEN_FILE_BYTES).read_to_end(&mut content))
        .map_err(ReadError::Io)?;
    if content.len() as u64 >= MAX_TOKEN_FILE_BYTES {
        return Err(ReadError::TooLarge);
    }
    String::from_utf8(content).map_err(|_| ReadError::NotUtf8)
}

/// The `exp` claim of `token` if it is a JWT. Reads `exp` without checking the signature: any
/// token whose second part, split at `.`, is unpadded base64url of a JSON object with a positive
/// numeric `exp` counts. The result only shortens the lifetime or rejects an expired token.
fn jwt_expiry(token: &str) -> Option<SystemTime> {
    let payload = URL_SAFE_NO_PAD.decode(token.split('.').nth(1)?).ok()?;
    let claims: serde_json::Value = serde_json::from_slice(&payload).ok()?;
    let exp = claims
        .get("exp")?
        .as_f64()
        .filter(|exp| exp.is_finite() && *exp > 0.0)?;
    UNIX_EPOCH.checked_add(Duration::try_from_secs_f64(exp).ok()?)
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
                "Failed to fetch or refresh Client Credentials: OpenFGA token file `{}`: cannot read it: entity not found",
                path.display()
            )
        );
        let OpenFGAClientError::CredentialRefreshError(middle::Error::Source(source_error)) = error
        else {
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
                "Failed to fetch or refresh Client Credentials: OpenFGA token file `{}`: it is empty or holds a character that cannot follow `Bearer `",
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

    #[test]
    fn test_jwt_expiry_reads_the_exp_claim() {
        let exp = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
        assert_eq!(jwt_expiry(&jwt(exp)), Some(exp));
        assert_eq!(jwt_expiry("opaque-token"), None);
        assert_eq!(jwt_expiry("a.not-base64!.c"), None);
        let without_exp = format!(
            "{}.{}.c2lnbmF0dXJl",
            URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256"}"#),
            URL_SAFE_NO_PAD.encode(r#"{"sub":"lakekeeper"}"#)
        );
        assert_eq!(jwt_expiry(&without_exp), None);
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
