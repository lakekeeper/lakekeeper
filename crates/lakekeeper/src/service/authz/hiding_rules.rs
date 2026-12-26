//! What a decision answers when the caller may not see the object it names, or may not act
//! on it.
//!
//! The rules:
//!
//! 1. A request answers "not found" for the object it names when the caller may not see it.
//! 2. An object the caller may see, with the action refused, answers "forbidden".
//! 3. With several objects, the first one in request order that is missing or hidden
//!    answers, before any forbidden one.
//! 4. The record names the requested object. Its reason is `resource_not_found`,
//!    `cannot_see_resource` or `action_forbidden`.
//!
//! A decision method asks whether the caller can see an object in the same call as its
//! actions, in the order of [`require_asks`], and turns the decisions into an
//! [`ObjectAccessOutcome`] with [`conclude_require`], for rules 1 and 2. It turns the outcome
//! into its kind's error for rule 4. [`apply_hiding_rules`] holds rule 3. [`decided_together`]
//! holds it for two objects decided at the same time; there, an error that decides nothing,
//! such as an authorizer that could not answer, answers before both.

use crate::service::{
    authz::AuthorizationDecision,
    events::{AuthorizationFailureReason, AuthorizationFailureSource},
};

/// What a decision concluded for one object, with the decision that refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ObjectAccessOutcome<A> {
    /// The caller may perform every action of the decision on the object.
    Allowed,
    /// The caller cannot see the object, by this "can see" decision. It answers like a
    /// missing one.
    Hidden(AuthorizationDecision),
    /// The caller can see the object but may not perform this action, the first refused
    /// one, by this decision.
    Forbidden(A, AuthorizationDecision),
}

/// Tells whether an action on a warehouse, namespace, table, view or generic table reads the
/// grants on its object.
pub trait ReadsGrants {
    /// Whether this action reads the grants on its object, which also makes the object
    /// visible.
    fn reads_grants(&self) -> bool;
}

/// The actions a `require` asks, in this order: `can_see`, then each of `actions` that is
/// not `can_see`.
pub(super) fn require_asks<A: Clone + PartialEq>(can_see: &A, actions: &[A]) -> Vec<A> {
    std::iter::once(can_see)
        .chain(actions.iter().filter(|action| *action != can_see))
        .cloned()
        .collect()
}

/// The outcome of a `require` for one object that was found, from each action it asked
/// with its decision, in the order of [`require_asks`]: the first decides whether the
/// caller can see the object.
///
/// The actions that read the object's grants also make the object visible: reading who
/// holds access discloses more than that the object exists. Without this, a caller who
/// manages only grants could write grants but never read them back. [`ReadsGrants`] tells
/// those actions. They stand in for the first decision only if the caller did not require the
/// can-see action itself: `can_see_is_required` tells whether it did, because
/// [`require_asks`] asks that action once.
pub(super) fn conclude_require<'d, A: ReadsGrants>(
    decided: impl IntoIterator<Item = (A, &'d AuthorizationDecision)>,
    can_see_is_required: bool,
) -> ObjectAccessOutcome<A> {
    let mut decided = decided.into_iter();
    let can_see = decided.next().map(|(_, decision)| decision);
    let can_see_allowed = can_see.is_some_and(|decision| decision.allowed);
    let decided: Vec<(A, &AuthorizationDecision)> = decided.collect();
    let only_reads_grants = !can_see_is_required
        && !decided.is_empty()
        && decided.iter().all(|(action, _)| action.reads_grants());
    match decided.into_iter().find(|(_, decision)| !decision.allowed) {
        Some((action, decision)) if can_see_allowed => {
            ObjectAccessOutcome::Forbidden(action, decision.clone())
        }
        None if can_see_allowed || only_reads_grants => ObjectAccessOutcome::Allowed,
        // Only an empty answer lacks the "can see" decision; it hides the object.
        _ => ObjectAccessOutcome::Hidden(
            can_see.cloned().unwrap_or_else(AuthorizationDecision::deny),
        ),
    }
}

/// The refusal of one object of a request that names several, with the error that answers
/// for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Refusal<E> {
    /// The object is missing, or the caller cannot see it.
    Hides(E),
    /// The caller can see the object but may not act on it.
    Forbids(E),
}

impl<E: AuthorizationFailureSource> Refusal<E> {
    /// The refusal that `error` states, or `error` itself if it decides nothing, such as an
    /// authorizer that could not answer.
    pub(super) fn of(error: E) -> Result<Self, E> {
        match error.to_failure_reason() {
            AuthorizationFailureReason::ResourceNotFound
            | AuthorizationFailureReason::CannotSeeResource => Ok(Self::Hides(error)),
            AuthorizationFailureReason::ActionForbidden => Ok(Self::Forbids(error)),
            AuthorizationFailureReason::InternalAuthorizationError
            | AuthorizationFailureReason::InternalCatalogError
            | AuthorizationFailureReason::InvalidRequestData => Err(error),
        }
    }
}

impl<E> Refusal<E> {
    /// The error that answers for this refusal.
    fn into_error(self) -> E {
        match self {
            Self::Hides(error) | Self::Forbids(error) => error,
        }
    }
}

/// The results of two objects a request decided at the same time, given in request order, or
/// the error that answers for them: an error that decides nothing first, such as an
/// authorizer that could not answer, then an object that is missing or hidden, then a
/// refusal. Within each kind, `first` answers before `second`.
pub(crate) fn decided_together<T, U, E: AuthorizationFailureSource>(
    first: Result<T, E>,
    second: Result<U, E>,
) -> Result<(T, U), E> {
    match (first, second) {
        (Ok(first), Ok(second)) => Ok((first, second)),
        (Err(error), Ok(_)) | (Ok(_), Err(error)) => Err(error),
        (Err(first), Err(second)) => {
            Err(answering_refusal(Refusal::of(first)?, Refusal::of(second)?).into_error())
        }
    }
}

/// Of two refusals in request order, the one that answers: `second` if it hides its object
/// and `first` only forbids, `first` otherwise.
fn answering_refusal<E>(first: Refusal<E>, second: Refusal<E>) -> Refusal<E> {
    match (first, second) {
        (Refusal::Forbids(_), hides @ Refusal::Hides(_)) => hides,
        (first, _) => first,
    }
}

/// The error that answers a request that names several objects, from the refusals of its
/// refused objects in request order: the first that hides its object, before any forbidden
/// one. `None` if no object is refused.
pub(super) fn apply_hiding_rules<E>(refusals: impl IntoIterator<Item = Refusal<E>>) -> Option<E> {
    refusals
        .into_iter()
        .reduce(answering_refusal)
        .map(Refusal::into_error)
}

#[cfg(test)]
mod tests {
    use ObjectAccessOutcome::{Allowed, Forbidden, Hidden};

    use super::*;
    use crate::service::authz::{DeterminingFactor, PolicyEffect};

    #[test]
    fn test_require_asks_can_see_first_and_once() {
        assert_eq!(
            require_asks(&"see", &["drop", "see", "rename"]),
            ["see", "drop", "rename"]
        );
        assert_eq!(require_asks(&"see", &[]), ["see"]);
    }

    /// An action of a test `require`.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Action {
        CanSee,
        Drop,
        Rename,
        ReadGrants,
    }

    impl ReadsGrants for Action {
        fn reads_grants(&self) -> bool {
            *self == Action::ReadGrants
        }
    }

    /// What a test `require` concludes, naming a decision by the position of its action.
    #[derive(Debug, Clone, Copy)]
    enum Expected {
        Allowed,
        /// Hidden by the decision at position 0, "can see".
        Hidden,
        Forbidden(Action, usize),
    }

    /// The decision on the action asked at `position`, with a factor that names the position.
    fn decision_at(position: usize, allowed: bool) -> AuthorizationDecision {
        let factor = DeterminingFactor::Policy {
            policy_id: position.to_string(),
            name: None,
            effect: if allowed {
                PolicyEffect::Permit
            } else {
                PolicyEffect::Forbid
            },
            source: None,
        };
        AuthorizationDecision::new(allowed, vec![factor])
    }

    #[test]
    fn test_require_hides_what_the_caller_cannot_see() {
        use Action::{CanSee, Drop, ReadGrants, Rename};

        /// (each action asked with its verdict, "can see" first; whether the caller
        /// required "can see" itself; expected)
        type Case = (&'static [(Action, bool)], bool, Expected);

        let cases: [Case; 13] = [
            (&[(CanSee, true)], false, Expected::Allowed),
            (
                &[(CanSee, true), (Drop, true), (Rename, true)],
                false,
                Expected::Allowed,
            ),
            // The first refused action answers, not the last.
            (
                &[(CanSee, true), (Drop, false), (Rename, false)],
                false,
                Expected::Forbidden(Drop, 1),
            ),
            (
                &[(CanSee, true), (Drop, true), (Rename, false)],
                false,
                Expected::Forbidden(Rename, 2),
            ),
            (&[(CanSee, false)], false, Expected::Hidden),
            (&[(CanSee, false), (Drop, true)], false, Expected::Hidden),
            (
                &[(CanSee, false), (ReadGrants, true)],
                false,
                Expected::Allowed,
            ),
            (
                &[(CanSee, false), (ReadGrants, false)],
                false,
                Expected::Hidden,
            ),
            (
                &[(CanSee, false), (ReadGrants, true), (Drop, true)],
                false,
                Expected::Hidden,
            ),
            // A grant read does not stand in for a required "can see".
            (
                &[(CanSee, false), (ReadGrants, true)],
                true,
                Expected::Hidden,
            ),
            (
                &[(CanSee, true), (ReadGrants, true)],
                true,
                Expected::Allowed,
            ),
            (
                &[(CanSee, true), (ReadGrants, false)],
                true,
                Expected::Forbidden(ReadGrants, 1),
            ),
            (&[(CanSee, false)], true, Expected::Hidden),
        ];
        for (verdicts, can_see_is_required, expected) in cases {
            let decided: Vec<(Action, AuthorizationDecision)> = verdicts
                .iter()
                .enumerate()
                .map(|(position, &(action, allowed))| (action, decision_at(position, allowed)))
                .collect();
            let expected = match expected {
                Expected::Allowed => Allowed,
                Expected::Hidden => Hidden(decided[0].1.clone()),
                Expected::Forbidden(action, position) => {
                    Forbidden(action, decided[position].1.clone())
                }
            };
            let concluded = conclude_require(
                decided.iter().map(|(action, decision)| (*action, decision)),
                can_see_is_required,
            );
            assert_eq!(
                concluded, expected,
                "verdicts: {verdicts:?}, can see required: {can_see_is_required}"
            );
        }
    }

    #[test]
    fn test_the_first_hidden_object_answers_before_a_forbidden_one() {
        use Refusal::{Forbids, Hides};

        // (the refusals in request order, the one that answers)
        let cases = [
            (vec![], None),
            (vec![Forbids("a"), Forbids("b")], Some("a")),
            (vec![Forbids("a"), Hides("b")], Some("b")),
            (vec![Hides("a"), Forbids("b"), Hides("c")], Some("a")),
        ];
        for (refusals, expected) in cases {
            assert_eq!(
                apply_hiding_rules(refusals.clone()),
                expected,
                "{refusals:?}"
            );
        }
    }

    /// An error of a test, which answers with its reason.
    #[derive(Debug)]
    struct Answer(&'static str, AuthorizationFailureReason);

    impl AuthorizationFailureSource for Answer {
        fn to_failure_reason(&self) -> AuthorizationFailureReason {
            self.1.clone()
        }

        fn refusing_decisions(&self) -> Option<&crate::service::authz::RefusingDecisions> {
            None
        }

        fn into_error_model(self) -> iceberg_ext::catalog::rest::ErrorModel {
            iceberg_ext::catalog::rest::ErrorModel::internal(self.0, "TestAnswer", None)
        }
    }

    /// Two objects decided at the same time answer like two in a row, after an error that
    /// decides nothing, whichever object has it.
    #[test]
    fn test_two_objects_decided_together_answer_by_the_hiding_rules() {
        use AuthorizationFailureReason::{
            ActionForbidden, CannotSeeResource, InternalAuthorizationError, ResourceNotFound,
        };

        let first = |reason| Err::<(), _>(Answer("first", reason));
        let second = |reason| Err::<(), _>(Answer("second", reason));
        // (the first object's result, the second's, the error that answers)
        let cases = [
            (Ok(()), Ok(()), None),
            (first(ActionForbidden), Ok(()), Some("first")),
            (Ok(()), second(ResourceNotFound), Some("second")),
            (
                first(ActionForbidden),
                second(ActionForbidden),
                Some("first"),
            ),
            (
                first(ActionForbidden),
                second(CannotSeeResource),
                Some("second"),
            ),
            (
                first(ResourceNotFound),
                second(CannotSeeResource),
                Some("first"),
            ),
            (
                first(CannotSeeResource),
                second(ActionForbidden),
                Some("first"),
            ),
            (
                first(ResourceNotFound),
                second(InternalAuthorizationError),
                Some("second"),
            ),
            (
                first(InternalAuthorizationError),
                second(ResourceNotFound),
                Some("first"),
            ),
            (
                first(InternalAuthorizationError),
                second(InternalAuthorizationError),
                Some("first"),
            ),
        ];
        for (first, second, expected) in cases {
            let case = format!("{first:?}, {second:?}");
            let answered = decided_together(first, second)
                .err()
                .map(|Answer(name, _)| name);
            assert_eq!(answered, expected, "{case}");
        }
    }
}
