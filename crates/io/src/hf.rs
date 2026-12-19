//! Hugging Face Storage Bucket support.
//!
//! A Hugging Face Bucket holds objects outside of a git repository, so Lakekeeper writes and
//! deletes them without creating a commit. Models, datasets and Spaces are git repositories
//! and record one commit per write; [`HfLocation`] accepts buckets only.

mod hf_error;
mod hf_location;
mod hf_storage;
mod hf_writer;

use std::sync::Once;

pub use hf_location::{HF_SCHEME, HfLocation, InvalidHfRepoId, validate_repo_id};
pub use hf_storage::HfStorage;
use opendal::{Operator, services::Hf};

/// Most entries one listing page holds.
const MAX_PAGE_SIZE: usize = 1000;
/// Repository type the operator addresses. A bucket is an object store; the other types are
/// git repositories.
const BUCKET_REPO_TYPE: &str = "bucket";

/// How Lakekeeper authenticates to the Hugging Face Hub.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HfAuth {
    /// A user access token. A fine-grained token scoped to the bucket grants the least.
    AccessToken { token: String },
    /// The token configured on the system that runs Lakekeeper: `HF_TOKEN`, or the token file
    /// of `hf auth login`.
    SystemIdentity {},
}

/// Installs `OpenDAL`'s default HTTP transport, which its services need before they can send
/// a request. The `auto-register-services` feature would do this from a process constructor,
/// which this crate leaves off to decide when the transport is installed.
static TRANSPORT: Once = Once::new();

/// Build the operator of one repository.
///
/// The Hub endpoint is `HF_ENDPOINT`, or `https://huggingface.co` if it is not set.
pub(crate) fn build_operator(repo_id: &str, auth: &HfAuth) -> opendal::Result<Operator> {
    TRANSPORT.call_once(opendal::install_default);
    let mut builder = Hf::default().repo_type(BUCKET_REPO_TYPE).repo_id(repo_id);
    if let HfAuth::AccessToken { token } = auth {
        builder = builder.token(token);
    }
    Operator::new(builder)
}
