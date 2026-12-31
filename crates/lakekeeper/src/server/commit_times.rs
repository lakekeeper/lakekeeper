//! The times Lakekeeper stores for new snapshots and view versions.
//!
//! Iceberg Java and iceberg-rust clients refuse table metadata whose history goes back in time
//! by more than a minute, and refuse to commit to a table whose history is more than a minute
//! ahead of their own clock. The history of a table is its `last-updated-ms`, its snapshot log
//! and its metadata log. Lakekeeper therefore corrects the times in the updates of a commit
//! before it applies them.

use iceberg::{
    TableUpdate,
    spec::{TableMetadata, ViewMetadata, ViewVersionLog},
};
use iceberg_ext::catalog::rest::ViewUpdate;

use crate::WarehouseId;

/// Times moved by more than this are logged: one minute, the clock skew Iceberg clients tolerate.
const LOGGED_TIME_SHIFT_MS: u64 = 60_000;

/// The `last-updated-ms` of a commit to `base`: the server clock, raised to just after the
/// table's history. No snapshot time of the commit passes it.
pub(crate) fn table_commit_time_ms(base: &TableMetadata, now_ms: i64) -> i64 {
    now_ms.max(after_table_history_ms(base))
}

/// `updates` with the times of the new snapshots corrected by [`place_times`], to follow the
/// history of `base`.
pub(crate) fn place_snapshot_times(
    updates: Vec<TableUpdate>,
    base: &TableMetadata,
    now_ms: i64,
) -> Vec<TableUpdate> {
    place_times(updates, after_table_history_ms(base), now_ms)
}

/// `updates` with the times of the new view versions corrected by [`place_times`], to follow the
/// version log of `base`.
pub(crate) fn place_view_version_times(
    updates: Vec<ViewUpdate>,
    base: &ViewMetadata,
    now_ms: i64,
) -> Vec<ViewUpdate> {
    let log_end_ms = base
        .history()
        .iter()
        .map(ViewVersionLog::timestamp_ms)
        .max();
    let floor_ms = log_end_ms.map_or(i64::MIN, |end_ms| end_ms.saturating_add(1));
    place_times(updates, floor_ms, now_ms)
}

/// Log each time that `stored` holds more than one minute away from the time in `sent`, the
/// updates of the client. Call it once the commit is stored.
pub(crate) fn warn_of_moved_times<U: TimedUpdate>(
    sent: &[U],
    stored: &[U],
    warehouse_id: WarehouseId,
    tabular_id: impl std::fmt::Display,
) {
    for (sent, stored) in sent.iter().zip(stored) {
        if let (Some((id, client_ms)), Some((_, stored_ms))) = (sent.new_time(), stored.new_time())
            && client_ms.abs_diff(stored_ms) > LOGGED_TIME_SHIFT_MS
        {
            tracing::warn!(
                %warehouse_id,
                %tabular_id,
                client_timestamp_ms = client_ms,
                stored_timestamp_ms = stored_ms,
                "Moved the time of {} {id} to {} ms {} than the client sent",
                U::TIMED,
                client_ms.abs_diff(stored_ms),
                if stored_ms < client_ms { "earlier" } else { "later" },
            );
        }
    }
}

/// An update that can add something with a time: a snapshot or a view version.
pub(crate) trait TimedUpdate: Sized {
    /// What has the time, in messages.
    const TIMED: &'static str;

    /// The id and the time of what this update adds.
    fn new_time(&self) -> Option<(i64, i64)>;

    /// This update, with the time of what it adds set to `timestamp_ms`.
    fn with_new_time(self, timestamp_ms: i64) -> Self;
}

impl TimedUpdate for TableUpdate {
    const TIMED: &'static str = "snapshot";

    fn new_time(&self) -> Option<(i64, i64)> {
        match self {
            Self::AddSnapshot { snapshot } => {
                Some((snapshot.snapshot_id(), snapshot.timestamp_ms()))
            }
            _ => None,
        }
    }

    fn with_new_time(self, timestamp_ms: i64) -> Self {
        match self {
            Self::AddSnapshot { snapshot } => Self::AddSnapshot {
                snapshot: snapshot.with_timestamp_ms(timestamp_ms),
            },
            update => update,
        }
    }
}

impl TimedUpdate for ViewUpdate {
    const TIMED: &'static str = "view version";

    fn new_time(&self) -> Option<(i64, i64)> {
        match self {
            Self::AddViewVersion { view_version } => Some((
                i64::from(view_version.version_id()),
                view_version.timestamp_ms(),
            )),
            _ => None,
        }
    }

    fn with_new_time(self, timestamp_ms: i64) -> Self {
        match self {
            Self::AddViewVersion { view_version } => Self::AddViewVersion {
                view_version: view_version.with_timestamp_ms(timestamp_ms),
            },
            update => update,
        }
    }
}

/// Correct the times in the updates of one commit. A time ahead of the server clock is lowered to
/// the server clock, and a time before `floor_ms` is raised to it, which wins over the server
/// clock. The floor rises to each corrected time, so the times of the commit stay in order.
fn place_times<U: TimedUpdate>(updates: Vec<U>, mut floor_ms: i64, now_ms: i64) -> Vec<U> {
    updates
        .into_iter()
        .map(|update| {
            let Some((_, client_ms)) = update.new_time() else {
                return update;
            };
            floor_ms = floor_ms.max(client_ms.min(now_ms));
            update.with_new_time(floor_ms)
        })
        .collect()
}

/// The first time after the table's history: after `last-updated-ms`, the snapshot log and the
/// metadata log.
fn after_table_history_ms(metadata: &TableMetadata) -> i64 {
    let snapshot_log = metadata.history().iter().map(|entry| entry.timestamp_ms);
    let metadata_log = metadata
        .metadata_log()
        .iter()
        .map(|entry| entry.timestamp_ms);
    snapshot_log
        .chain(metadata_log)
        .fold(metadata.last_updated_ms(), i64::max)
        .saturating_add(1)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::HashMap;

    use iceberg::{
        TableUpdate,
        spec::{MAIN_BRANCH, TableMetadata},
    };
    use iceberg_ext::spec::TableMetadataBuilder;

    use super::{after_table_history_ms, place_times, warn_of_moved_times};
    use crate::{
        WarehouseId,
        server::commit_tables::tests::{branch_ref, snapshot_at, test_metadata_with_properties},
        service::TableId,
    };

    pub(crate) const HOUR_MS: i64 = 60 * 60 * 1000;

    fn add_snapshot(snapshot_id: i64, timestamp_ms: i64) -> TableUpdate {
        TableUpdate::AddSnapshot {
            snapshot: snapshot_at(snapshot_id, None, 1, timestamp_ms),
        }
    }

    #[test]
    fn a_time_is_lowered_to_the_server_clock_and_raised_to_the_floor() {
        let now = 1_000_000_000;
        let cases = [
            ("between both", now - 10, now - 100, now - 10),
            ("ahead of the clock", now + 5 * HOUR_MS, now - 100, now),
            ("before the floor", now - 200, now - 100, now - 100),
            ("floor ahead of the clock", now + 30, now + 100, now + 100),
        ];
        for (case, client, floor, expected) in cases {
            assert_eq!(
                place_times(vec![add_snapshot(1, client)], floor, now),
                [add_snapshot(1, expected)],
                "{case}"
            );
        }
    }

    /// The second snapshot is dated before the first, so it gets the time of the first.
    #[test]
    fn the_times_of_one_commit_stay_in_order() {
        let now = 1_000_000_000;
        let updates = vec![add_snapshot(1, now - 10), add_snapshot(2, now - 50)];
        assert_eq!(
            place_times(updates, now - 100, now),
            [add_snapshot(1, now - 10), add_snapshot(2, now - 10)]
        );
    }

    /// The warning names the warehouse, the table, the snapshot and both times. A time moved by
    /// exactly one minute gets none.
    #[test]
    #[tracing_test::traced_test]
    fn a_time_moved_by_more_than_one_minute_is_logged() {
        let now = 1_000_000_000;
        warn_of_moved_times(
            &[
                add_snapshot(7, now + HOUR_MS),
                add_snapshot(8, now + 60_000),
                add_snapshot(9, now - 60_001),
            ],
            &[7, 8, 9].map(|id| add_snapshot(id, now)),
            WarehouseId::new(uuid::Uuid::from_u128(1)),
            TableId::from(uuid::Uuid::from_u128(2)),
        );
        logs_assert(|lines: &[&str]| {
            let warnings: Vec<&str> = lines
                .iter()
                .filter_map(|line| line.split_once("commit_times: ").map(|(_, rest)| rest))
                .collect();
            assert_eq!(
                warnings,
                [
                    "Moved the time of snapshot 7 to 3600000 ms earlier than the client sent warehouse_id=00000000-0000-0000-0000-000000000001 tabular_id=00000000-0000-0000-0000-000000000002 client_timestamp_ms=1003600000 stored_timestamp_ms=1000000000",
                    "Moved the time of snapshot 9 to 60001 ms later than the client sent warehouse_id=00000000-0000-0000-0000-000000000001 tabular_id=00000000-0000-0000-0000-000000000002 client_timestamp_ms=999939999 stored_timestamp_ms=1000000000"
                ]
            );
            Ok(())
        });
    }

    /// A table with `last-updated-ms` at `last_updated_ms` and nothing else.
    fn table_updated_at(last_updated_ms: i64) -> TableMetadata {
        TableMetadataBuilder::new_from_metadata(test_metadata_with_properties(HashMap::new()), None)
            .set_last_updated_ms(last_updated_ms)
            .build()
            .unwrap()
            .metadata
    }

    /// Each of `last-updated-ms`, the snapshot log and the metadata log counts on its own: every
    /// table below holds the time `latest` in one of them only. In the snapshot log it is not the
    /// last entry.
    #[test]
    fn history_ends_at_the_latest_time_of_its_three_sources() {
        let latest = 1_000_000_000;
        let earlier = latest - 30_000;
        let last_updated = table_updated_at(latest);
        let on_branch = TableMetadataBuilder::new_from_metadata(table_updated_at(earlier), None)
            .add_snapshot(snapshot_at(1, None, 1, earlier))
            .unwrap()
            .set_ref("b", branch_ref(1))
            .unwrap()
            .set_last_updated_ms(earlier)
            .build()
            .unwrap()
            .metadata;
        let logged = TableMetadataBuilder::new_from_metadata(on_branch, None)
            .set_last_updated_ms(latest)
            .set_ref(MAIN_BRANCH, branch_ref(1))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let snapshot_log = TableMetadataBuilder::new_from_metadata(logged, None)
            .set_last_updated_ms(earlier)
            .set_branch_snapshot(snapshot_at(2, Some(1), 2, earlier), MAIN_BRANCH)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let metadata_log = TableMetadataBuilder::new_from_metadata(
            table_updated_at(latest),
            Some("s3://bucket/table/metadata/00000-previous.metadata.json".to_string()),
        )
        .set_last_updated_ms(earlier)
        .build()
        .unwrap()
        .metadata;
        for (case, metadata) in [
            ("last-updated-ms", last_updated),
            ("snapshot log", snapshot_log),
            ("metadata log", metadata_log),
        ] {
            assert_eq!(after_table_history_ms(&metadata), latest + 1, "{case}");
        }
    }
}
