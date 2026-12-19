use std::str::FromStr;

use crate::{InvalidLocationError, Location};

/// Scheme of Hugging Face locations.
pub const HF_SCHEME: &str = "hf";
/// Host that names the Hugging Face Buckets repository type.
const HF_BUCKETS_HOST: &str = "buckets";

#[derive(Debug, thiserror::Error)]
#[error("Invalid Hugging Face repository id `{repo_id}`: {reason}")]
pub struct InvalidHfRepoId {
    pub reason: String,
    pub repo_id: String,
}

/// Validate a Hugging Face repository id of the form `<namespace>/<name>`.
///
/// Lakekeeper writes Iceberg metadata, so a warehouse needs write access and the repository
/// must be a Bucket: models, datasets and Spaces are git repositories that record a commit
/// per write.
///
/// # Errors
/// Fails if the id is not exactly two segments of allowed characters, one of which is not
/// `.` or `..`.
pub fn validate_repo_id(repo_id: &str) -> Result<(), InvalidHfRepoId> {
    let invalid = |reason: &str| {
        Err(InvalidHfRepoId {
            reason: reason.to_string(),
            repo_id: repo_id.to_string(),
        })
    };

    let Some((namespace, name)) = repo_id.split_once('/') else {
        return invalid("must be of the form `<namespace>/<name>`");
    };
    if name.contains('/') {
        return invalid("must be of the form `<namespace>/<name>`");
    }

    for segment in [namespace, name] {
        if segment.is_empty() {
            return invalid("neither the namespace nor the name may be empty");
        }
        if segment.len() > 96 {
            return invalid("the namespace and the name must be at most 96 characters long");
        }
        if segment == "." || segment == ".." {
            return invalid("`.` and `..` are reserved path segments");
        }
        if !segment
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        {
            return invalid(
                "may consist only of letters, numbers, dots (.), underscores (_), and hyphens (-)",
            );
        }
    }

    Ok(())
}

/// A location in a Hugging Face Storage Bucket: `hf://buckets/<namespace>/<name>/<path>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct HfLocation {
    location: Location,
    repo_id: String,
    path: String,
}

impl HfLocation {
    /// Create a new [`HfLocation`] below `repo_id`.
    ///
    /// # Errors
    /// Fails if `repo_id` is invalid, or if the location the path segments build is not a
    /// [`Location`]. That rejects an empty segment, which would let two prefixes name the
    /// same objects, and a segment that carries a query, a fragment or a character the
    /// parser refuses.
    pub fn new(repo_id: &str, path: &[&str]) -> Result<Self, InvalidLocationError> {
        validate_repo_id(repo_id)
            .map_err(|e| InvalidLocationError::new(format!("hf://{repo_id}"), e.to_string()))?;

        if path.iter().any(|segment| segment.contains('/')) {
            return Err(InvalidLocationError::new(
                format!("{path:?}"),
                "Hugging Face path segment contains unescaped slashes (/)".to_string(),
            ));
        }
        // A single empty segment is a trailing slash, which the parser accepts but which
        // names the same objects as the repository root under another location string.
        if path.iter().any(|segment| segment.is_empty()) {
            return Err(InvalidLocationError::new(
                format!("{path:?}"),
                "Hugging Face path contains an empty segment (consecutive `/`)".to_string(),
            ));
        }

        // The whole location is parsed, not only its base: the segments come from a storage
        // profile's key prefix and must meet the same rules as any other location.
        let full = match path {
            [] => format!("{HF_SCHEME}://{HF_BUCKETS_HOST}/{repo_id}"),
            path => format!(
                "{HF_SCHEME}://{HF_BUCKETS_HOST}/{repo_id}/{}",
                path.join("/")
            ),
        };
        let location = Location::from_str(&full).map_err(|e| {
            InvalidLocationError::new(
                full.clone(),
                format!("Failed to parse as Location - {}", e.reason),
            )
        })?;

        Ok(Self {
            location,
            repo_id: repo_id.to_string(),
            path: path.join("/"),
        })
    }

    /// The repository id, `<namespace>/<name>`.
    #[must_use]
    pub fn repo_id(&self) -> &str {
        &self.repo_id
    }

    /// The path below the repository root, without a leading slash.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    #[must_use]
    pub fn location(&self) -> &Location {
        &self.location
    }

    #[must_use]
    pub fn into_location(self) -> Location {
        self.location
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        self.location.as_str()
    }

    /// Parse a [`HfLocation`] from a [`Location`].
    ///
    /// # Errors
    /// Fails if the location is not a valid Hugging Face bucket location.
    pub fn try_from_location(location: &Location) -> Result<Self, InvalidLocationError> {
        if location.scheme() != HF_SCHEME {
            return Err(InvalidLocationError::new(
                location.to_string(),
                format!(
                    "Hugging Face location must use {HF_SCHEME} protocol. Found: {}",
                    location.scheme()
                ),
            ));
        }
        if location.host_str() != Some(HF_BUCKETS_HOST) {
            return Err(InvalidLocationError::new(
                location.to_string(),
                format!(
                    "Hugging Face location must address `{HF_SCHEME}://{HF_BUCKETS_HOST}/`. Found host: {}",
                    location.host_str().unwrap_or_default()
                ),
            ));
        }

        let segments = location.path_segments();
        let [namespace, name, path @ ..] = segments.as_slice() else {
            return Err(InvalidLocationError::new(
                location.to_string(),
                format!(
                    "Hugging Face location must name a repository below `{HF_SCHEME}://{HF_BUCKETS_HOST}/`"
                ),
            ));
        };
        let repo_id = format!("{namespace}/{name}");
        let path: Vec<&str> = path
            .iter()
            .copied()
            .filter(|segment| !segment.is_empty())
            .collect();

        Self::new(&repo_id, &path)
    }

    /// Parse a [`HfLocation`] from a string.
    ///
    /// # Errors
    /// Fails if the string is not a valid Hugging Face bucket location.
    pub fn try_from_str(s: &str) -> Result<Self, InvalidLocationError> {
        let location = Location::from_str(s).map_err(|e| {
            InvalidLocationError::new(
                s.to_string(),
                format!("Could not parse Hugging Face location from string: {e}"),
            )
        })?;
        Self::try_from_location(&location)
    }
}

impl std::fmt::Display for HfLocation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.location)
    }
}

impl FromStr for HfLocation {
    type Err = InvalidLocationError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_from_str(s)
    }
}

impl TryFrom<&Location> for HfLocation {
    type Error = InvalidLocationError;

    fn try_from(location: &Location) -> Result<Self, Self::Error> {
        Self::try_from_location(location)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_a_bucket_location() {
        let location =
            HfLocation::new("my-org/my-bucket", &["warehouse", "table", "metadata.json"]).unwrap();
        assert_eq!(
            location.as_str(),
            "hf://buckets/my-org/my-bucket/warehouse/table/metadata.json"
        );
        assert_eq!(location.repo_id(), "my-org/my-bucket");
        assert_eq!(location.path(), "warehouse/table/metadata.json");

        let parsed = HfLocation::try_from_str(location.as_str()).unwrap();
        assert_eq!(parsed, location);
    }

    #[test]
    fn parses_a_repository_root() {
        let location = HfLocation::try_from_str("hf://buckets/my-org/my-bucket").unwrap();
        assert_eq!(location.repo_id(), "my-org/my-bucket");
        assert_eq!(location.path(), "");
    }

    #[test]
    fn keeps_trailing_slashes_out_of_the_path() {
        let location =
            HfLocation::try_from_str("hf://buckets/my-org/my-bucket/warehouse/").unwrap();
        assert_eq!(location.path(), "warehouse");
        assert_eq!(location.as_str(), "hf://buckets/my-org/my-bucket/warehouse");
    }

    #[test]
    fn rejects_other_repository_types() {
        for location in [
            "hf://datasets/my-org/my-dataset/warehouse",
            "hf://models/my-org/model/warehouse",
            "hf://spaces/my-org/space/warehouse",
        ] {
            assert!(HfLocation::try_from_str(location).is_err(), "{location}");
        }
    }

    #[test]
    fn rejects_segments_the_location_parser_refuses() {
        for path in [
            &["file?x"][..],
            &["file#x"][..],
            &[".."][..],
            &["."][..],
            &["file\u{7}"][..],
        ] {
            assert!(
                HfLocation::new("my-org/my-bucket", path).is_err(),
                "{path:?}"
            );
        }
    }

    #[test]
    fn rejects_empty_path_segments() {
        // `a//b` and `a/b` would otherwise name the same objects under two prefixes.
        assert!(HfLocation::new("my-org/my-bucket", &["a", "", "b"]).is_err());
        assert!(HfLocation::new("my-org/my-bucket", &[""]).is_err());
        assert!(HfLocation::try_from_str("hf://buckets/my-org/my-bucket/a//b").is_err());
    }

    #[test]
    fn rejects_locations_without_a_repository() {
        for location in ["hf://buckets/my-org", "hf://buckets/", "gs://bucket/key"] {
            assert!(HfLocation::try_from_str(location).is_err(), "{location}");
        }
    }

    #[test]
    fn rejects_invalid_repository_ids() {
        for repo_id in [
            "",
            "my-org",
            "my-org/",
            "/my-bucket",
            "my-org/my-bucket/extra",
            "my org/my-bucket",
            "my-org/my bucket",
            "my-org/..",
        ] {
            assert!(validate_repo_id(repo_id).is_err(), "{repo_id}");
        }
    }

    #[test]
    fn accepts_valid_repository_ids() {
        for repo_id in [
            "my-org/my-bucket",
            "my.org/my_bucket",
            "a/b",
            "My-Org/My-Bucket-1",
        ] {
            assert!(validate_repo_id(repo_id).is_ok(), "{repo_id}");
        }
    }
}
