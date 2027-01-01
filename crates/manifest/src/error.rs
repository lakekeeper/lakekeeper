use apache_avro::error::Details;
use lakekeeper_io::ReadError as IoReadError;
pub use lakekeeper_io::{
    DeleteBatchError, DeleteError, IOError, InternalError, InvalidLocationError, RetryableError,
    RetryableErrorKind,
};

/// Why a file can't be parsed or rewritten.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseErrorKind {
    /// The content is not valid, or an edit sets a value that the file does not hold or cannot
    /// hold.
    Invalid,
    /// A part of the file, or of the file a rewrite writes, is larger than the readers accept.
    /// The content can be valid.
    TooLarge,
}

#[derive(thiserror::Error, Debug)]
#[error("Failed to parse content of file `{path}` as {target_type} - {reason}")]
pub struct ParseError {
    pub kind: ParseErrorKind,
    pub target_type: String,
    pub reason: String,
    pub path: String,
}

/// Why a file or a block of it is refused.
#[derive(Debug)]
pub(crate) struct Refusal {
    kind: ParseErrorKind,
    reason: String,
}

impl Refusal {
    pub(crate) fn too_large(reason: String) -> Self {
        Self {
            kind: ParseErrorKind::TooLarge,
            reason,
        }
    }
}

impl From<String> for Refusal {
    fn from(reason: String) -> Self {
        Self {
            kind: ParseErrorKind::Invalid,
            reason,
        }
    }
}

impl From<&str> for Refusal {
    fn from(reason: &str) -> Self {
        reason.to_string().into()
    }
}

/// Why apache-avro does not decode a record.
impl From<apache_avro::Error> for Refusal {
    fn from(error: apache_avro::Error) -> Self {
        match error.details() {
            Details::MemoryAllocation { maximum, .. } => Self::too_large(format!(
                "a record takes more than {maximum} bytes of memory"
            )),
            Details::DecodeRecursionLimit { maximum } => Self::too_large(format!(
                "a record holds more than {maximum} levels of values inside each other"
            )),
            _ => error.to_string().into(),
        }
    }
}

/// Builds the [`ParseError`]s of one file.
#[derive(Debug, Clone, Copy)]
pub struct ParseErrors<'a> {
    target_type: &'static str,
    path: &'a str,
}

impl<'a> ParseErrors<'a> {
    /// The errors of the file at `path`. `target_type` names the kind of file, such as
    /// `Manifest List`.
    #[must_use]
    pub fn new(target_type: &'static str, path: &'a str) -> Self {
        Self { target_type, path }
    }

    pub(crate) fn manifest_list(path: &'a str) -> Self {
        Self::new("Manifest List", path)
    }

    pub(crate) fn manifest(path: &'a str) -> Self {
        Self::new("Manifest (Avro)", path)
    }

    pub(crate) fn position_delete_file(path: &'a str) -> Self {
        Self::new("Position Delete File (Avro)", path)
    }

    /// An error of kind [`ParseErrorKind::Invalid`].
    #[must_use]
    pub fn invalid(&self, reason: impl Into<String>) -> ParseError {
        self.of(reason.into())
    }

    /// An error of kind [`ParseErrorKind::TooLarge`].
    #[must_use]
    pub fn too_large(&self, reason: impl Into<String>) -> ParseError {
        self.of(Refusal::too_large(reason.into()))
    }

    pub(crate) fn of(&self, refusal: impl Into<Refusal>) -> ParseError {
        let Refusal { kind, reason } = refusal.into();
        ParseError {
            kind,
            target_type: self.target_type.to_string(),
            reason,
            path: self.path.to_string(),
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum ReadError {
    #[error("{0}")]
    InvalidLocationError(#[from] InvalidLocationError),
    #[error("{0}")]
    IOError(#[from] IOError),
    #[error("{0}")]
    ParseError(#[from] ParseError),
    #[error("{0}")]
    InternalError(#[from] InternalError),
    /// The caller stopped reading.
    #[error("{0}")]
    Cancelled(#[from] CancelledError),
}

impl From<IoReadError> for ReadError {
    fn from(error: IoReadError) -> Self {
        match error {
            IoReadError::InvalidLocation(e) => e.into(),
            IoReadError::IOError(e) => e.into(),
        }
    }
}

impl RetryableError for ReadError {
    fn retryable_error_kind(&self) -> RetryableErrorKind {
        match self {
            ReadError::InvalidLocationError(e) => e.retryable_error_kind(),
            ReadError::IOError(e) => e.kind().retryable_error_kind(),
            ReadError::ParseError(_) | ReadError::Cancelled(_) => RetryableErrorKind::Permanent,
            ReadError::InternalError(e) => e.retryable,
        }
    }
}

#[derive(Debug, Clone, thiserror::Error)]
#[error("Task was cancelled before completion.")]
pub struct CancelledError {}
