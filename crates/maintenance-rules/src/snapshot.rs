//! Walks over a table's snapshot history.

use std::{borrow::Borrow, collections::HashSet};

use iceberg::spec::SnapshotRef;

/// `start` and its ancestors, newest first, as `&SnapshotRef` or `SnapshotRef`, whichever `lookup`
/// returns. Ends at a snapshot without a parent, at a parent `lookup` cannot find, or at a snapshot
/// already walked: parents come from client commits and may loop back.
pub(crate) fn ancestors_from<S: Borrow<SnapshotRef>>(
    start: Option<S>,
    lookup: impl Fn(i64) -> Option<S>,
) -> impl Iterator<Item = S> {
    let mut visited = HashSet::new();
    std::iter::successors(start, move |snapshot| {
        let snapshot: &SnapshotRef = snapshot.borrow();
        snapshot.parent_snapshot_id().and_then(&lookup)
    })
    .take_while(move |snapshot| {
        let snapshot: &SnapshotRef = snapshot.borrow();
        let first_visit = visited.insert(snapshot.snapshot_id());
        if !first_visit {
            tracing::warn!(
                "Snapshot {} is its own ancestor; stopping the walk",
                snapshot.snapshot_id()
            );
        }
        first_visit
    })
}
