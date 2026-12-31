//! Parse JSON and refuse the keys that the target type does not know.

use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

/// Why [`from_value_strict`] refused a JSON value.
#[derive(Debug, thiserror::Error)]
pub enum StrictJsonError {
    #[error(transparent)]
    Invalid(#[from] serde_json::Error),
    #[error("Unknown fields: {}", .0.join(", "))]
    UnknownKeys(Vec<String>),
}

/// Parse `value` as a `T`, write the result back to JSON, and refuse every top-level key of
/// `value` that the written JSON lacks. Serde ignores keys that a type does not know; this
/// function names them.
///
/// It works only for types that write every field under the name they read it from: no
/// `skip_serializing`, `skip_serializing_if` or key `alias` on any field. Otherwise it refuses
/// keys that the type reads.
///
/// # Errors
/// - [`StrictJsonError::Invalid`] if `value` is not a valid `T`.
/// - [`StrictJsonError::UnknownKeys`] with the refused keys, in the order of `value`.
pub fn from_value_strict<T: Serialize + DeserializeOwned>(
    value: Value,
) -> Result<T, StrictJsonError> {
    let keys: Vec<String> = value
        .as_object()
        .map(|object| object.keys().cloned().collect())
        .unwrap_or_default();
    let parsed: T = serde_json::from_value(value)?;
    let written = serde_json::to_value(&parsed)?;
    let unknown: Vec<String> = keys
        .into_iter()
        .filter(|key| written.get(key).is_none())
        .collect();
    if unknown.is_empty() {
        Ok(parsed)
    } else {
        Err(StrictJsonError::UnknownKeys(unknown))
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;
    use serde_json::json;

    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Ab {
        a: i64,
        b: Option<i64>,
    }

    #[test]
    fn from_value_strict_names_unknown_keys() {
        let Err(StrictJsonError::UnknownKeys(keys)) =
            from_value_strict::<Ab>(json!({"a": 1, "c": 2}))
        else {
            panic!("`c` is not a field of `Ab`");
        };
        assert_eq!(keys, vec!["c".to_string()]);
    }

    #[test]
    fn from_value_strict_accepts_known_keys() {
        let ab: Ab = from_value_strict(json!({"a": 1, "b": 2})).unwrap();
        assert_eq!(ab, Ab { a: 1, b: Some(2) });
    }
}
