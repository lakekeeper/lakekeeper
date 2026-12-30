//! Splits a long authorization record into parts.
//!
//! Log pipelines cut or drop long lines, and a cut line is no record. A record whose line would
//! be longer than [`MAX_LINE_BYTES`] is written as several records, its parts. Each part holds
//! whole entries of `authorizations` and repeats what the record says about the request, so each
//! can be read alone. The parts share the id in their `split` object.

use std::collections::{BTreeSet, HashMap};

use serde::Serialize;

use super::{
    parts::{ActionRecord, DecisionRecord, EntityRecord, EventId, SplitRecord},
    shapes::{AuditFields, AuthorizationRecord},
};

/// The longest log line of a part. A part with a single entry can be longer: no entry is cut.
pub(super) const MAX_LINE_BYTES: usize = 8 * 1024;

/// What a line holds besides the record: the keys the log adds, such as `timestamp`, `level` and
/// the `spans` of the request.
pub(super) const LOG_KEYS_BYTES: usize = 1024;

/// The longest record of a part, as JSON.
pub(super) const MAX_RECORD_BYTES: usize = MAX_LINE_BYTES - LOG_KEYS_BYTES;

/// The longest `actions` list, as JSON, that every part repeats in full.
const MAX_REPEATED_ACTIONS_BYTES: usize = 1024;

/// The fields of `record`, or of each of its parts if its line would be too long.
///
/// Every entry is in exactly one part, in order. A part names the entities its entries are about,
/// each once. An entity that no entry is about is in the first part. Every part names all actions
/// of the request: in full if the list is short. Otherwise, it has in full those its entries are
/// about, and the name of the others.
///
/// A record stays whole if what each part repeats would take more than half of it: the parts
/// would mostly hold copies.
pub(super) fn into_parts(mut record: AuthorizationRecord<'_>) -> Vec<AuditFields> {
    if record.authorizations.len() < 2 {
        return vec![record.into_fields()];
    }
    let entries = std::mem::take(&mut record.authorizations);
    let entities = std::mem::take(&mut record.entities);
    let actions = std::mem::take(&mut record.actions);

    let entry_lens: Vec<usize> = entries.iter().map(|entry| json(entry).len()).collect();
    let unsplit = json(&record.clone().into_fields()).len()
        + list_len(entry_lens.iter().copied())
        + list_len(entities.iter().map(|entity| json(entity).len()))
        + list_len(actions.iter().map(|action| json(action).len()));
    let repeated = AuthorizationRecord {
        split: Some(SplitRecord::longest(record.event_id)),
        ..record.clone()
    };
    let repeated_len = json(&repeated.into_fields()).len();
    let shared_actions = SharedActions::of(&actions);
    let repeated_len = repeated_len + shared_actions.len();
    if unsplit <= MAX_RECORD_BYTES || repeated_len > MAX_RECORD_BYTES / 2 {
        let whole = AuthorizationRecord {
            authorizations: entries,
            entities,
            actions,
            ..record
        };
        return vec![whole.into_fields()];
    }

    let entities = Named::by_entries(entities, entries.iter().map(|entry| json(&entry.entity)));
    let actions = PartActions {
        by_entry: Named::by_entries(actions, entries.iter().map(|entry| json(&entry.action))),
        shared: shared_actions,
    };
    let parts = plan(repeated_len, &entry_lens, &entities, &actions);
    build(&record, entries, &entities, &actions, parts)
}

/// The entities or the actions of a record, each once, and which entries are about them.
struct Named<T> {
    /// Each item with the length of its JSON, in the order of the record.
    items: Vec<(T, usize)>,
    /// The position in `items` of the one each entry is about, if the record names it.
    of_entry: Vec<Option<usize>>,
    /// The positions in `items` of those no entry is about.
    unmatched: BTreeSet<usize>,
}

impl<T: Serialize + Clone> Named<T> {
    /// `items`, matched by value with the item of each entry, given as JSON.
    fn by_entries(items: Vec<T>, of_entries: impl Iterator<Item = String>) -> Self {
        let mut positions = HashMap::with_capacity(items.len());
        let mut distinct = Vec::new();
        for item in items {
            let json = json(&item);
            let len = json.len();
            positions.entry(json).or_insert_with(|| {
                distinct.push((item, len));
                distinct.len() - 1
            });
        }
        let of_entry: Vec<Option<usize>> = of_entries
            .map(|json| positions.get(&json).copied())
            .collect();
        let matched: BTreeSet<usize> = of_entry.iter().copied().flatten().collect();
        let unmatched = (0..distinct.len())
            .filter(|position| !matched.contains(position))
            .collect();
        Self {
            items: distinct,
            of_entry,
            unmatched,
        }
    }

    /// What the items at `positions` add to a part's length.
    fn len_of(&self, positions: impl IntoIterator<Item = usize>) -> usize {
        positions
            .into_iter()
            .map(|position| self.items[position].1 + 1)
            .sum()
    }

    /// The items at `positions`, in the order of the record.
    fn pick(&self, positions: &BTreeSet<usize>) -> Vec<T> {
        positions
            .iter()
            .map(|position| self.items[*position].0.clone())
            .collect()
    }
}

/// What every part says about the actions of the request.
enum SharedActions {
    /// Each action, in full.
    Full(Vec<ActionRecord>),
    /// Each distinct name.
    Names(Vec<ActionRecord>),
}

impl SharedActions {
    fn of(actions: &[ActionRecord]) -> Self {
        if json(actions).len() <= MAX_REPEATED_ACTIONS_BYTES {
            return Self::Full(actions.to_vec());
        }
        let mut names = Vec::new();
        for action in actions {
            let name = ActionRecord {
                action_name: action.action_name,
                context: std::iter::empty().collect(),
            };
            if !names.contains(&name) {
                names.push(name);
            }
        }
        Self::Names(names)
    }

    fn len(&self) -> usize {
        let (Self::Full(actions) | Self::Names(actions)) = self;
        list_len(actions.iter().map(|action| json(action).len()))
    }
}

/// The actions of the parts of a record.
struct PartActions {
    by_entry: Named<ActionRecord>,
    shared: SharedActions,
}

impl PartActions {
    /// The position of the action that the entry at `entry` is about, if a part with that entry
    /// has to name it in full.
    fn of_entry(&self, entry: usize) -> Option<usize> {
        match self.shared {
            SharedActions::Full(_) => None,
            SharedActions::Names(_) => self.by_entry.of_entry[entry],
        }
    }

    /// Each action once, in full.
    fn all(&self) -> Vec<ActionRecord> {
        let items = self.by_entry.items.iter();
        items.map(|(action, _)| action.clone()).collect()
    }

    /// The actions of a part whose entries are about those at `positions`.
    fn pick(&self, positions: &BTreeSet<usize>) -> Vec<ActionRecord> {
        match &self.shared {
            SharedActions::Full(actions) => actions.clone(),
            SharedActions::Names(names) => {
                let mut picked = self.by_entry.pick(positions);
                let others = names.iter().filter(|name| {
                    !positions.iter().any(|position| {
                        self.by_entry.items[*position].0.action_name == name.action_name
                    })
                });
                picked.extend(others.cloned());
                picked
            }
        }
    }
}

/// What one part holds.
struct PartPlan {
    /// How many entries, following those of the part before.
    entries: usize,
    entities: BTreeSet<usize>,
    actions: BTreeSet<usize>,
    /// The length of the part's JSON, at most.
    len: usize,
}

/// Fills one part after the other with the entries, in order, up to [`MAX_RECORD_BYTES`].
fn plan(
    repeated_len: usize,
    entry_lens: &[usize],
    entities: &Named<EntityRecord<'_>>,
    actions: &PartActions,
) -> Vec<PartPlan> {
    let part_with = |entities_in_part: &BTreeSet<usize>| PartPlan {
        entries: 0,
        entities: entities_in_part.clone(),
        actions: BTreeSet::new(),
        len: repeated_len + entities.len_of(entities_in_part.iter().copied()),
    };
    let mut parts = Vec::new();
    let mut part = part_with(&entities.unmatched);
    for (position, entry_len) in entry_lens.iter().enumerate() {
        let entity = entities.of_entry[position];
        let action = actions.of_entry(position);
        let added_to = |part: &PartPlan| {
            entry_len
                + 1
                + entities.len_of(entity.filter(|entity| !part.entities.contains(entity)))
                + actions
                    .by_entry
                    .len_of(action.filter(|action| !part.actions.contains(action)))
        };
        if part.entries > 0 && part.len + added_to(&part) > MAX_RECORD_BYTES {
            let next = part_with(&BTreeSet::new());
            parts.push(std::mem::replace(&mut part, next));
        }
        part.len += added_to(&part);
        part.entries += 1;
        part.entities.extend(entity);
        part.actions.extend(action);
    }
    parts.push(part);
    parts
}

/// The fields of each of `parts`. `record` holds the fields that every part repeats; its
/// `event_id` becomes the id the parts share. A single part is the record itself.
fn build<'a>(
    record: &AuthorizationRecord<'a>,
    entries: Vec<DecisionRecord<'a>>,
    entities: &Named<EntityRecord<'a>>,
    actions: &PartActions,
    parts: Vec<PartPlan>,
) -> Vec<AuditFields> {
    let total = parts.len();
    let mut entries = entries.into_iter();
    parts
        .into_iter()
        .enumerate()
        .map(|(position, part)| {
            let (event_id, split) = if total == 1 {
                (record.event_id, None)
            } else {
                let split = SplitRecord {
                    id: record.event_id,
                    index: position + 1,
                    total,
                };
                (EventId::at(record.time), Some(split))
            };
            AuthorizationRecord {
                event_id,
                split,
                authorizations: entries.by_ref().take(part.entries).collect(),
                entities: entities.pick(&part.entities),
                actions: if total == 1 {
                    actions.all()
                } else {
                    actions.pick(&part.actions)
                },
                ..record.clone()
            }
            .into_fields()
        })
        .collect()
}

/// `value` as the JSON a record's line holds.
fn json<T: Serialize + ?Sized>(value: &T) -> String {
    serde_json::to_string(value).expect("audit types serialize to JSON")
}

/// What items of these lengths add to an empty JSON list: themselves and the commas between.
fn list_len(items: impl ExactSizeIterator<Item = usize>) -> usize {
    let commas = items.len().saturating_sub(1);
    items.sum::<usize>() + commas
}

#[cfg(test)]
mod tests;
