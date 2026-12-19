use crate::{ErrorKind, IOError};

/// Maps an error of the `OpenDAL` Hugging Face service to an [`IOError`].
///
/// The reason holds the service's own message, and the source the kind, and nothing else:
/// `OpenDAL` adds the request URI and the redirect target to its error, and a redirect names
/// the download address it issued.
pub(crate) fn parse_error(err: &opendal::Error, location: &str) -> IOError {
    let kind = error_kind(err);
    let io_error = IOError::new(
        kind,
        format!("Hugging Face request failed: {}", err.message()),
        location.to_string(),
    );
    io_error.set_source(Box::new(ServiceError {
        kind: err.kind(),
        message: err.message().to_string(),
    }))
}

/// The part of an [`opendal::Error`] that stays in the error chain.
#[derive(Debug, thiserror::Error)]
#[error("Hugging Face service error ({kind:?}): {message}")]
struct ServiceError {
    kind: opendal::ErrorKind,
    message: String,
}

fn error_kind(err: &opendal::Error) -> ErrorKind {
    match err.kind() {
        opendal::ErrorKind::NotFound => ErrorKind::NotFound,
        opendal::ErrorKind::PermissionDenied => ErrorKind::PermissionDenied,
        opendal::ErrorKind::RateLimited => ErrorKind::RateLimited,
        opendal::ErrorKind::ConfigInvalid => ErrorKind::ConfigInvalid,
        opendal::ErrorKind::ConditionNotMatch
        | opendal::ErrorKind::Conflict
        | opendal::ErrorKind::AlreadyExists => ErrorKind::ConditionNotMatch,
        opendal::ErrorKind::Unsupported => ErrorKind::Unsupported,
        // The kind enum is non-exhaustive, and every kind this backend can return that is
        // not named above is an error of unknown cause.
        _ => ErrorKind::Unexpected,
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    #[test]
    fn service_kinds_map_to_io_kinds() {
        for (service_kind, kind) in [
            (opendal::ErrorKind::NotFound, ErrorKind::NotFound),
            (
                opendal::ErrorKind::PermissionDenied,
                ErrorKind::PermissionDenied,
            ),
            (opendal::ErrorKind::RateLimited, ErrorKind::RateLimited),
            (opendal::ErrorKind::ConfigInvalid, ErrorKind::ConfigInvalid),
            (
                opendal::ErrorKind::ConditionNotMatch,
                ErrorKind::ConditionNotMatch,
            ),
            (opendal::ErrorKind::Conflict, ErrorKind::ConditionNotMatch),
            (
                opendal::ErrorKind::AlreadyExists,
                ErrorKind::ConditionNotMatch,
            ),
            (opendal::ErrorKind::Unsupported, ErrorKind::Unsupported),
            (opendal::ErrorKind::Unexpected, ErrorKind::Unexpected),
            (opendal::ErrorKind::IsADirectory, ErrorKind::Unexpected),
        ] {
            let err = opendal::Error::new(service_kind, "test");
            assert_eq!(error_kind(&err), kind, "{service_kind:?}");
        }
    }

    #[test]
    fn the_source_holds_no_request_context() {
        let err = opendal::Error::new(opendal::ErrorKind::PermissionDenied, "invalid token")
            .with_context("path", "warehouse/file.parquet")
            .with_context("uri", "https://cdn-lfs.hf.co/x?signature=secret");
        let io_error = parse_error(&err, "hf://buckets/org/bucket/warehouse/file.parquet");
        let source = io_error.source().expect("a source").to_string();
        assert_eq!(
            source,
            "Hugging Face service error (PermissionDenied): invalid token"
        );
        assert!(!source.contains("signature"), "{source}");
    }

    #[test]
    fn message_keeps_only_the_service_message() {
        let err = opendal::Error::new(opendal::ErrorKind::NotFound, "path not found");
        let io_error = parse_error(&err, "hf://buckets/org/bucket/warehouse/file");
        assert_eq!(
            io_error.reason(),
            "Hugging Face request failed: path not found"
        );
        assert_eq!(io_error.kind(), ErrorKind::NotFound);
    }
}
