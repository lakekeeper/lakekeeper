//! Which data manifests a manifest rewrite packs together, and whether that cuts their number.

use std::collections::HashMap;

use iceberg::spec::{ManifestContentType, TableProperties};

/// Target manifest size when neither the table nor the warehouse sets one.
pub const DEFAULT_TARGET_MANIFEST_SIZE_BYTES: u64 = 8 * 1024 * 1024;

/// Fewest selected manifests a rewrite takes.
pub const MIN_INPUT_MANIFESTS: u32 = 5;

/// The `commit.manifest.target-size-bytes` table property, if it is a positive integer.
#[must_use]
pub fn table_target_size_bytes<S: std::hash::BuildHasher>(
    properties: &HashMap<String, String, S>,
) -> Option<u64> {
    properties
        .get(TableProperties::PROPERTY_COMMIT_MANIFEST_TARGET_SIZE_BYTES)
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0)
}

/// The manifests a rewrite considers: data manifests of the current spec that carry live (added
/// or existing) entries. `has_live_files` is true when either count is missing.
#[must_use]
pub fn is_rewritable(
    content: ManifestContentType,
    partition_spec_id: i32,
    has_live_files: bool,
    default_spec_id: i32,
) -> bool {
    content == ManifestContentType::Data && partition_spec_id == default_spec_id && has_live_files
}

/// Whether a manifest of `manifest_length` bytes is below half of `target`.
#[must_use]
pub fn is_small(manifest_length: i64, target: u64) -> bool {
    u64::try_from(manifest_length).is_ok_and(|len| len < target / 2)
}

/// Lower bound on the number of output manifests: `ceil(total_len / target)`, at least 1. The
/// action packs the inputs of each schema separately, so it may write more.
#[must_use]
pub fn manifest_target_count(total_len: i64, target: u64) -> usize {
    if target == 0 {
        return 1;
    }
    let total_len = u64::try_from(total_len).unwrap_or(0);
    usize::try_from(total_len.div_ceil(target))
        .unwrap_or(usize::MAX)
        .max(1)
}

/// Whether rewriting `selected` manifests of `total_len` bytes together is worth it: at least
/// `min_input_manifests` of them, packing into fewer manifests at `target` bytes.
#[must_use]
pub fn has_work(selected: usize, total_len: i64, target: u64, min_input_manifests: u32) -> bool {
    selected >= min_input_manifests as usize && manifest_target_count(total_len, target) < selected
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1024 * 1024;

    #[test]
    fn only_data_manifests_of_the_current_spec_with_live_files_are_rewritable() {
        assert!(is_rewritable(ManifestContentType::Data, 1, true, 1));
        assert!(!is_rewritable(ManifestContentType::Deletes, 1, true, 1));
        assert!(!is_rewritable(ManifestContentType::Data, 0, true, 1));
        assert!(!is_rewritable(ManifestContentType::Data, 1, false, 1));
    }

    #[test]
    fn a_manifest_below_half_the_target_is_small() {
        assert!(is_small(4 * 1024 * 1024 - 1, 8 * MIB));
        assert!(!is_small(4 * 1024 * 1024, 8 * MIB));
        assert!(!is_small(-1, 8 * MIB));
    }

    #[test]
    fn the_target_count_rounds_up_and_is_at_least_one() {
        assert_eq!(manifest_target_count(0, 8 * MIB), 1);
        assert_eq!(manifest_target_count(1, 0), 1);
        assert_eq!(manifest_target_count(8 * 1024 * 1024 + 1, 8 * MIB), 2);
    }

    #[test]
    fn work_needs_enough_manifests_that_pack_into_fewer() {
        assert!(has_work(5, 5 * 1024 * 1024, 8 * MIB, 5));
        assert!(!has_work(4, 4 * 1024, 8 * MIB, 5));
        // Five manifests of nearly 4 MiB still need three outputs at 8 MiB: fewer than five.
        assert!(has_work(5, 5 * (4 * 1024 * 1024 - 1), 8 * MIB, 5));
        // Five manifests that need five outputs.
        assert!(!has_work(5, 33 * 1024 * 1024, 8 * MIB, 5));
    }

    #[test]
    fn the_table_target_must_be_a_positive_integer() {
        let props = |v: &str| {
            HashMap::from([(
                TableProperties::PROPERTY_COMMIT_MANIFEST_TARGET_SIZE_BYTES.to_string(),
                v.to_string(),
            )])
        };
        assert_eq!(table_target_size_bytes(&props("1024")), Some(1024));
        assert_eq!(table_target_size_bytes(&props("0")), None);
        assert_eq!(table_target_size_bytes(&props("8MB")), None);
        assert_eq!(table_target_size_bytes(&HashMap::new()), None);
    }
}
