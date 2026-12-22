//! Which decisions each entry of an `authorization` record carries.
//!
//! A record names its objects (its entities) and its actions, and has one entry per object
//! and action, unless the handler gave its own entries. The decisions come from an allowed
//! result, an [`Authorized`](crate::service::authz::Authorized), or from a refusal, its
//! [`RefusingDecisions`]. [`add_decisions_to_entries`] puts the factors and errors of each
//! decision on the entries of the object it is about:
//!
//! - In a record that names one object, every entry carries every decision.
//! - In a record that names several objects, object i's entries carry the decisions about
//!   object i, and every entry carries the decisions about none of them. A refusal of object
//!   i is on object i's entries only.
//! - Entries the handler gave keep their own factors and errors, and also carry the
//!   decisions for every entry (an `Authorized`'s `decisions`) and a refusal's. Decisions by
//!   object do not match given entries.
//! - An entry lists each factor and each error once.

use crate::service::{
    authz::{AuthorizationDecision, RefusingDecisions, push_missing},
    events::Authorization,
};

/// The decisions that the entries of one record carry.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DecisionsForEntries<'a> {
    /// An allowed result's: `decisions` for every entry and, in a batch, the decisions about
    /// each object, in request order.
    Allowed {
        decisions: &'a [AuthorizationDecision],
        decisions_by_object: &'a [Vec<AuthorizationDecision>],
    },
    /// A refusal's, or `None` when no decision refused.
    Refused(Option<&'a RefusingDecisions>),
}

/// The entries of one record.
#[derive(Debug, Clone, Copy)]
pub(crate) enum RecordEntries {
    /// One entry per object and action, as `synthesise_authorizations` builds them: the
    /// objects in the record's order, the entries of one object next to each other.
    PerObject { objects: usize },
    /// The entries the handler gave with `set_authorizations`.
    Given,
}

/// Decisions about single objects that do not match the objects of a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DecisionsMismatch {
    /// `groups` groups of decisions by object, for the entries of `objects` objects, or for
    /// given entries (`None`).
    GroupCount {
        objects: Option<usize>,
        groups: usize,
    },
    /// A refusal of the object at `position`, in a record of `objects` objects.
    RefusedPosition { objects: usize, position: usize },
}

/// Adds to each of `entries` the factors and errors of the decisions it carries, by the rules
/// of this module. On a mismatch, no entry changes.
pub(crate) fn add_decisions_to_entries(
    entries: &mut [Authorization],
    layout: RecordEntries,
    carried: DecisionsForEntries<'_>,
) -> Result<(), DecisionsMismatch> {
    match carried {
        DecisionsForEntries::Refused(None) => {}
        DecisionsForEntries::Refused(Some(refused)) => match (layout, refused.object_position) {
            (RecordEntries::PerObject { objects }, Some(position)) if objects > 1 => {
                if position >= objects {
                    return Err(DecisionsMismatch::RefusedPosition { objects, position });
                }
                if let Some(refused_entries) = entries_by_object(entries, objects).nth(position) {
                    carry(refused_entries, &refused.decisions);
                }
            }
            _ => carry(entries, &refused.decisions),
        },
        DecisionsForEntries::Allowed {
            decisions,
            decisions_by_object,
        } => {
            let groups = decisions_by_object.len();
            match layout {
                _ if groups == 0 => carry(entries, decisions),
                RecordEntries::Given => {
                    return Err(DecisionsMismatch::GroupCount {
                        objects: None,
                        groups,
                    });
                }
                RecordEntries::PerObject { objects } if objects <= 1 => {
                    carry(
                        entries,
                        decisions.iter().chain(decisions_by_object.iter().flatten()),
                    );
                }
                RecordEntries::PerObject { objects } if objects == groups => {
                    for (object_entries, group) in
                        entries_by_object(entries, objects).zip(decisions_by_object)
                    {
                        carry(object_entries, decisions.iter().chain(group));
                    }
                }
                RecordEntries::PerObject { objects } => {
                    return Err(DecisionsMismatch::GroupCount {
                        objects: Some(objects),
                        groups,
                    });
                }
            }
        }
    }
    Ok(())
}

/// The entries of each of `objects` objects, in the record's order.
fn entries_by_object(
    entries: &mut [Authorization],
    objects: usize,
) -> std::slice::ChunksMut<'_, Authorization> {
    // A record without actions has no entries, and `chunks_mut` needs a length above zero.
    entries.chunks_mut((entries.len() / objects).max(1))
}

/// Adds the factors and errors of `decisions` to each of `entries`, each one once.
fn carry<'d>(
    entries: &mut [Authorization],
    decisions: impl IntoIterator<Item = &'d AuthorizationDecision>,
) {
    for decision in decisions {
        for entry in &mut *entries {
            push_missing(
                &mut entry.determined_by,
                decision.determined_by.iter().cloned(),
            );
            push_missing(
                &mut entry.evaluation_errors,
                decision.evaluation_errors.iter().cloned(),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::service::{
        authz::{
            ActionDescriptor, CatalogTableAction, DeterminingFactor, EventAction, PolicyEffect,
            PolicyEvaluationError, PolicyEvaluationErrorKind,
        },
        events::context::{
            EntityDescriptor, EntityField, EntityType, EventEntities, synthesise_authorizations,
        },
    };

    /// The entries of a record of `objects` tables and two actions, as the record call
    /// builds them: object 0's two entries first.
    fn entries_of(objects: usize, allowed: bool) -> Vec<Authorization> {
        let entities = EventEntities::many((0..objects).map(|position| {
            EntityDescriptor::new(EntityType::Table).field(EntityField::TableId, &position)
        }));
        let actions: Arc<Vec<ActionDescriptor>> = Arc::new(vec![
            CatalogTableAction::GetMetadata.action_descriptor(),
            CatalogTableAction::ReadData.action_descriptor(),
        ]);
        synthesise_authorizations(&entities, &actions, None, Some(allowed))
    }

    /// An allowing decision with a policy factor per name of `policies`, and an evaluation
    /// error per name of `errors`.
    fn decision(policies: &[&str], errors: &[&str]) -> AuthorizationDecision {
        AuthorizationDecision {
            allowed: true,
            determined_by: policies
                .iter()
                .map(|policy| DeterminingFactor::Policy {
                    policy_id: (*policy).to_string(),
                    name: None,
                    effect: PolicyEffect::Permit,
                    source: None,
                })
                .collect(),
            evaluation_errors: errors
                .iter()
                .map(|policy| PolicyEvaluationError {
                    policy_id: (*policy).to_string(),
                    name: None,
                    effect: PolicyEffect::Forbid,
                    source: None,
                    kind: PolicyEvaluationErrorKind::AttributeDoesNotExist,
                })
                .collect(),
        }
    }

    /// The policy of each factor of `entry`, in order.
    fn policies(entry: &Authorization) -> Vec<&str> {
        entry
            .determined_by
            .iter()
            .map(|factor| match factor {
                DeterminingFactor::Policy { policy_id, .. } => policy_id.as_str(),
                other => panic!("a test decision has only policy factors, not {other:?}"),
            })
            .collect()
    }

    /// The policy of each evaluation error of `entry`, in order.
    fn errors(entry: &Authorization) -> Vec<&str> {
        entry
            .evaluation_errors
            .iter()
            .map(|error| error.policy_id.as_str())
            .collect()
    }

    fn allowed<'a>(
        decisions: &'a [AuthorizationDecision],
        decisions_by_object: &'a [Vec<AuthorizationDecision>],
    ) -> DecisionsForEntries<'a> {
        DecisionsForEntries::Allowed {
            decisions,
            decisions_by_object,
        }
    }

    #[test]
    fn test_the_entries_of_one_object_carry_every_decision_each_factor_once() {
        let mut entries = entries_of(1, true);
        let decisions = [
            decision(&["a", "shared"], &["skipped"]),
            decision(&["b", "shared"], &["skipped"]),
        ];

        add_decisions_to_entries(
            &mut entries,
            RecordEntries::PerObject { objects: 1 },
            allowed(&decisions, &[]),
        )
        .unwrap();

        assert_eq!(entries.len(), 2);
        for entry in &entries {
            assert_eq!(policies(entry), ["a", "shared", "b"]);
            assert_eq!(errors(entry), ["skipped"]);
        }
    }

    #[test]
    fn test_the_entries_of_one_object_carry_every_group_of_decisions_by_object() {
        let mut entries = entries_of(1, true);
        let by_object = [vec![decision(&["a"], &[])], vec![decision(&["b"], &[])]];

        add_decisions_to_entries(
            &mut entries,
            RecordEntries::PerObject { objects: 1 },
            allowed(&[decision(&["w"], &[])], &by_object),
        )
        .unwrap();

        for entry in &entries {
            assert_eq!(policies(entry), ["w", "a", "b"]);
        }
    }

    #[test]
    fn test_each_object_entries_carry_its_own_group_and_the_shared_decisions() {
        let mut entries = entries_of(2, true);
        let by_object = [
            vec![decision(&["a"], &["a-skipped"])],
            vec![decision(&["b"], &["b-skipped"])],
        ];

        add_decisions_to_entries(
            &mut entries,
            RecordEntries::PerObject { objects: 2 },
            allowed(&[decision(&["w"], &[])], &by_object),
        )
        .unwrap();

        // The table id names the entry's object, so a record that lists its entries action by
        // action fails here too.
        let carried: Vec<(&str, Vec<&str>, Vec<&str>)> = entries
            .iter()
            .map(|entry| {
                let table_id = entry.entity.fields[0].value.as_str();
                (table_id, policies(entry), errors(entry))
            })
            .collect();
        assert_eq!(
            carried,
            [
                ("0", vec!["w", "a"], vec!["a-skipped"]),
                ("0", vec!["w", "a"], vec!["a-skipped"]),
                ("1", vec!["w", "b"], vec!["b-skipped"]),
                ("1", vec!["w", "b"], vec!["b-skipped"]),
            ]
        );
    }

    /// The undrop shape: three objects and one action, so an object's entries are not as many
    /// as the objects.
    #[test]
    fn test_each_object_entries_carry_its_own_group_with_one_action() {
        let entities = EventEntities::many((0..3).map(|position| {
            EntityDescriptor::new(EntityType::Table).field(EntityField::TableId, &position)
        }));
        let actions = [CatalogTableAction::Undrop.action_descriptor()];
        let mut entries = synthesise_authorizations(&entities, &actions, None, Some(true));
        let by_object = [
            vec![decision(&["a"], &[])],
            vec![decision(&["b"], &[])],
            vec![decision(&["c"], &[])],
        ];

        add_decisions_to_entries(
            &mut entries,
            RecordEntries::PerObject { objects: 3 },
            allowed(&[decision(&["w"], &[])], &by_object),
        )
        .unwrap();

        let carried: Vec<Vec<&str>> = entries.iter().map(policies).collect();
        assert_eq!(carried, [vec!["w", "a"], vec!["w", "b"], vec!["w", "c"]]);
    }

    #[test]
    fn test_groups_that_do_not_match_the_objects_put_no_decision_on_any_entry() {
        let mut entries = entries_of(2, true);
        let by_object = [
            vec![decision(&["a"], &[])],
            vec![decision(&["b"], &[])],
            vec![decision(&["c"], &[])],
        ];

        let matched = add_decisions_to_entries(
            &mut entries,
            RecordEntries::PerObject { objects: 2 },
            allowed(&[decision(&["w"], &[])], &by_object),
        );

        assert_eq!(
            matched,
            Err(DecisionsMismatch::GroupCount {
                objects: Some(2),
                groups: 3
            })
        );
        assert!(entries.iter().all(|entry| entry.determined_by.is_empty()));
    }

    #[test]
    fn test_a_refusal_of_one_object_is_on_its_entries_only() {
        let refused = RefusingDecisions {
            decisions: vec![decision(&["refusing"], &["skipped"])],
            object_position: Some(1),
        };
        let mut entries = entries_of(2, false);

        add_decisions_to_entries(
            &mut entries,
            RecordEntries::PerObject { objects: 2 },
            DecisionsForEntries::Refused(Some(&refused)),
        )
        .unwrap();

        let carried: Vec<(Option<bool>, Vec<&str>, Vec<&str>)> = entries
            .iter()
            .map(|entry| (entry.allowed, policies(entry), errors(entry)))
            .collect();
        assert_eq!(
            carried,
            [
                (Some(false), vec![], vec![]),
                (Some(false), vec![], vec![]),
                (Some(false), vec!["refusing"], vec!["skipped"]),
                (Some(false), vec!["refusing"], vec!["skipped"]),
            ]
        );
    }

    #[test]
    fn test_a_refusal_goes_to_every_entry_unless_it_names_one_of_several_objects() {
        let refusal = |object_position| RefusingDecisions {
            decisions: vec![decision(&["refusing"], &[])],
            object_position,
        };
        // (objects, the refused object's position): the refusal is on every entry.
        for (objects, position) in [(1, Some(0)), (1, Some(3)), (2, None)] {
            let refused = refusal(position);
            let mut entries = entries_of(objects, false);
            add_decisions_to_entries(
                &mut entries,
                RecordEntries::PerObject { objects },
                DecisionsForEntries::Refused(Some(&refused)),
            )
            .unwrap();
            assert_eq!(entries.len(), 2 * objects);
            for entry in &entries {
                assert_eq!(
                    policies(entry),
                    ["refusing"],
                    "objects: {objects}, position: {position:?}"
                );
            }
        }

        let refused = refusal(Some(2));
        let mut entries = entries_of(2, false);
        let matched = add_decisions_to_entries(
            &mut entries,
            RecordEntries::PerObject { objects: 2 },
            DecisionsForEntries::Refused(Some(&refused)),
        );
        assert_eq!(
            matched,
            Err(DecisionsMismatch::RefusedPosition {
                objects: 2,
                position: 2
            })
        );
        assert!(entries.iter().all(|entry| entry.determined_by.is_empty()));
    }

    #[test]
    fn test_given_entries_keep_their_factors_and_carry_the_shared_and_refusing_decisions() {
        let given = || {
            let mut entries = entries_of(2, true);
            entries[0].determined_by = decision(&["own"], &[]).determined_by;
            entries
        };

        let mut entries = given();
        add_decisions_to_entries(
            &mut entries,
            RecordEntries::Given,
            allowed(&[decision(&["w", "own"], &[])], &[]),
        )
        .unwrap();
        // The given factor that the shared decision repeats is listed once.
        assert_eq!(policies(&entries[0]), ["own", "w"]);
        assert_eq!(policies(&entries[3]), ["w", "own"]);

        let refused = RefusingDecisions {
            decisions: vec![decision(&["refusing"], &[])],
            object_position: Some(1),
        };
        let mut entries = given();
        add_decisions_to_entries(
            &mut entries,
            RecordEntries::Given,
            DecisionsForEntries::Refused(Some(&refused)),
        )
        .unwrap();
        assert_eq!(policies(&entries[0]), ["own", "refusing"]);
        assert_eq!(policies(&entries[1]), ["refusing"]);

        let mut entries = given();
        let matched = add_decisions_to_entries(
            &mut entries,
            RecordEntries::Given,
            allowed(&[decision(&["w"], &[])], &[vec![decision(&["a"], &[])]]),
        );
        assert_eq!(
            matched,
            Err(DecisionsMismatch::GroupCount {
                objects: None,
                groups: 1
            })
        );
        assert_eq!(policies(&entries[0]), ["own"]);
        assert_eq!(policies(&entries[1]), Vec::<&str>::new());
    }
}
