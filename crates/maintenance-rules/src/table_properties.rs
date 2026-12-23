//! Table properties that maintenance reads, and the values it doesn't use as written.

use std::{collections::HashMap, hash::BuildHasher, str::FromStr};

use iceberg::spec::TableProperties;

use crate::{
    MAX_TARGET_FILE_SIZE_BYTES, MIN_TARGET_FILE_SIZE_BYTES,
    expire_snapshots::LAKEKEEPER_MIN_SNAPSHOTS_TO_EXPIRE_PROPERTY,
    rewrite_manifests::table_target_size_bytes,
};

/// A table property whose value is not used as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropertyWarning {
    pub key: &'static str,
    pub value: String,
    /// What happens instead, as a sentence fragment.
    pub effect: &'static str,
}

/// Every table property that sets a size, a retention value or the number of snapshots that
/// makes an expiry due, and whose value isn't used as written, in a fixed order. A value is
/// checked whether or not maintenance runs on the table.
#[must_use]
pub fn property_warnings<S: BuildHasher>(
    properties: &HashMap<String, String, S>,
) -> Vec<PropertyWarning> {
    let mut warnings = Vec::new();
    let manifest_target = TableProperties::PROPERTY_COMMIT_MANIFEST_TARGET_SIZE_BYTES;
    if let Some(value) = properties.get(manifest_target)
        && table_target_size_bytes(properties).is_none()
    {
        warnings.push(PropertyWarning {
            key: manifest_target,
            value: value.clone(),
            effect: "not a positive whole number; the warehouse default is used",
        });
    }
    table_target_file_size(properties, &mut warnings);
    let expire_refused =
        "not a whole number in the allowed range, so snapshot expiry refuses this table";
    whole_number::<i64, _>(
        properties,
        TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS,
        expire_refused,
        &mut warnings,
    );
    whole_number::<i64, _>(
        properties,
        TableProperties::PROPERTY_MAX_REF_AGE_MS,
        expire_refused,
        &mut warnings,
    );
    let min_to_keep = TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP;
    if let Some(value) = properties.get(min_to_keep)
        && whole_number::<i32, _>(properties, min_to_keep, expire_refused, &mut warnings)
            .is_some_and(|n| n < 1)
    {
        warnings.push(PropertyWarning {
            key: min_to_keep,
            value: value.clone(),
            effect: "below 1, so snapshot expiry refuses this table",
        });
    }
    table_min_snapshots_to_expire(properties, &mut warnings);
    warnings
}

/// The table's `write.target-file-size-bytes`, moved into the accepted bounds. `None` when
/// absent or not a positive integer; the latter adds a warning, like a moved value.
pub fn table_target_file_size<S: BuildHasher>(
    properties: &HashMap<String, String, S>,
    warnings: &mut Vec<PropertyWarning>,
) -> Option<u64> {
    let key = TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES;
    let value = properties.get(key)?;
    let (target, effect) = match value.parse::<u64>() {
        Ok(0) | Err(_) => (
            None,
            "not a positive integer; the warehouse default is used",
        ),
        Ok(target) if target < MIN_TARGET_FILE_SIZE_BYTES => (
            Some(MIN_TARGET_FILE_SIZE_BYTES),
            "below 32 MiB; 32 MiB is used",
        ),
        Ok(target) if target > MAX_TARGET_FILE_SIZE_BYTES => (
            Some(MAX_TARGET_FILE_SIZE_BYTES),
            "above 2 GiB; 2 GiB is used",
        ),
        Ok(target) => return Some(target),
    };
    warnings.push(PropertyWarning {
        key,
        value: value.clone(),
        effect,
    });
    target
}

/// The table's `lakekeeper.history.expire.min-snapshots-to-expire`. `None` when absent or not a
/// whole number; the latter adds a warning.
pub fn table_min_snapshots_to_expire<S: BuildHasher>(
    properties: &HashMap<String, String, S>,
    warnings: &mut Vec<PropertyWarning>,
) -> Option<u32> {
    whole_number(
        properties,
        LAKEKEEPER_MIN_SNAPSHOTS_TO_EXPIRE_PROPERTY,
        "not a whole number from 0 to 4294967295; the warehouse default is used",
        warnings,
    )
}

/// The whole-number property `key`, parsed as Java's Iceberg parses it. A value that doesn't
/// parse adds a warning with `effect`.
fn whole_number<T: FromStr, S: BuildHasher>(
    properties: &HashMap<String, String, S>,
    key: &'static str,
    effect: &'static str,
    warnings: &mut Vec<PropertyWarning>,
) -> Option<T> {
    whole_number_property(properties, key)
        .inspect_err(|invalid| {
            warnings.push(PropertyWarning {
                key,
                value: invalid.value.clone(),
                effect,
            });
        })
        .ok()
        .flatten()
}

/// A table property whose value is not a whole number in the range of its type.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "Table property `{key}` has the value `{value}`, which is not a whole number in the allowed range"
)]
pub struct InvalidTablePropertyError {
    pub key: &'static str,
    pub value: String,
}

/// The whole-number table property `key`, parsed as Java's Iceberg parses it, or `None` if the
/// table does not set it.
///
/// # Errors
/// A value that does not parse, which Java's Iceberg refuses as well.
pub fn whole_number_property<T: FromStr, S: BuildHasher>(
    properties: &HashMap<String, String, S>,
    key: &'static str,
) -> Result<Option<T>, InvalidTablePropertyError> {
    properties
        .get(key)
        .map(|value| {
            value.parse().map_err(|_| InvalidTablePropertyError {
                key,
                value: value.clone(),
            })
        })
        .transpose()
}

/// Whether a boolean table property's value means true, as Lakekeeper reads it.
#[must_use]
pub fn is_truthy(value: &str) -> bool {
    ["true", "t", "1", "on"].contains(&value.to_lowercase().as_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn warnings(key: &str, value: &str) -> Vec<PropertyWarning> {
        property_warnings(&HashMap::from([(key.to_string(), value.to_string())]))
    }

    fn effects(key: &str, value: &str) -> Vec<&'static str> {
        warnings(key, value).iter().map(|w| w.effect).collect()
    }

    #[test]
    fn values_used_as_written_warn_nothing() {
        assert_eq!(property_warnings(&HashMap::new()), vec![]);
        for (key, value) in [
            (
                TableProperties::PROPERTY_COMMIT_MANIFEST_TARGET_SIZE_BYTES,
                "1048576",
            ),
            (
                TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES,
                "536870912",
            ),
            (TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS, "-1"),
            (TableProperties::PROPERTY_MAX_REF_AGE_MS, "+1"),
            (TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP, "1"),
            ("other", "8MB"),
        ] {
            assert_eq!(warnings(key, value), vec![], "{key}={value:?}");
        }
    }

    #[test]
    fn each_value_not_used_as_written_warns_with_what_happens_instead() {
        assert_eq!(
            warnings(
                TableProperties::PROPERTY_COMMIT_MANIFEST_TARGET_SIZE_BYTES,
                "8MB"
            ),
            vec![PropertyWarning {
                key: TableProperties::PROPERTY_COMMIT_MANIFEST_TARGET_SIZE_BYTES,
                value: "8MB".to_string(),
                effect: "not a positive whole number; the warehouse default is used",
            }]
        );
        let file_size = TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES;
        assert_eq!(
            effects(file_size, "0"),
            ["not a positive integer; the warehouse default is used"]
        );
        assert_eq!(effects(file_size, "1024"), ["below 32 MiB; 32 MiB is used"]);
        assert_eq!(
            effects(file_size, "4294967296"),
            ["above 2 GiB; 2 GiB is used"]
        );
        let expire_refused =
            "not a whole number in the allowed range, so snapshot expiry refuses this table";
        for key in [
            TableProperties::PROPERTY_MAX_SNAPSHOT_AGE_MS,
            TableProperties::PROPERTY_MAX_REF_AGE_MS,
            TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP,
        ] {
            assert_eq!(effects(key, "5d"), [expire_refused], "{key}");
        }
        assert_eq!(
            effects(TableProperties::PROPERTY_MIN_SNAPSHOTS_TO_KEEP, "0"),
            ["below 1, so snapshot expiry refuses this table"]
        );
    }

    #[test]
    fn min_snapshots_to_expire_is_a_whole_number_from_zero() {
        let parse = |value: &str| {
            let mut warnings = Vec::new();
            let properties = HashMap::from([(
                "lakekeeper.history.expire.min-snapshots-to-expire".to_string(),
                value.to_string(),
            )]);
            let parsed = table_min_snapshots_to_expire(&properties, &mut warnings);
            (parsed, warnings)
        };
        assert_eq!(parse("0"), (Some(0), vec![]));
        assert_eq!(parse("7"), (Some(7), vec![]));
        for value in ["-1", "x"] {
            assert_eq!(
                parse(value),
                (
                    None,
                    vec![PropertyWarning {
                        key: "lakekeeper.history.expire.min-snapshots-to-expire",
                        value: value.to_string(),
                        effect: "not a whole number from 0 to 4294967295; the warehouse default \
                                 is used",
                    }]
                ),
                "{value}"
            );
        }
        let mut warnings = Vec::new();
        assert_eq!(
            table_min_snapshots_to_expire(&HashMap::new(), &mut warnings),
            None
        );
        assert_eq!(warnings, vec![]);
    }

    #[test]
    fn every_value_not_used_as_written_warns_in_a_fixed_order() {
        let properties = HashMap::from([
            (
                TableProperties::PROPERTY_MAX_REF_AGE_MS.to_string(),
                "x".to_string(),
            ),
            (
                TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES.to_string(),
                "x".to_string(),
            ),
            (
                LAKEKEEPER_MIN_SNAPSHOTS_TO_EXPIRE_PROPERTY.to_string(),
                "x".to_string(),
            ),
        ]);

        let keys: Vec<_> = property_warnings(&properties)
            .iter()
            .map(|w| w.key)
            .collect();

        assert_eq!(
            keys,
            [
                TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES,
                TableProperties::PROPERTY_MAX_REF_AGE_MS,
                LAKEKEEPER_MIN_SNAPSHOTS_TO_EXPIRE_PROPERTY,
            ]
        );
    }
}
