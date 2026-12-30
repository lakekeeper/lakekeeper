//! What the guards (`require_*`) share: the questions they ask on one object, and which answers
//! had an effect when two of them ran at the same time.

use super::{
    AskedAction, AuthorizationDecision, DecidingRequest, IsAllowedActionError, MustUse,
    hiding_rules::{ObjectAccessOutcome, ReadsGrants, conclude_require, second_answers},
};
use crate::service::events::AuthorizationFailureSource;

/// Two guards that ran at the same time, each in its step, given in request order. The errors
/// answer in the order of [`second_answers`]. If both refuse, the answers of the one that does
/// not answer had no effect.
pub(crate) fn both_allowed<T, U, E: AuthorizationFailureSource>(
    [first_step, second_step]: &[DecidingRequest<'_>; 2],
    first: Result<T, E>,
    second: Result<U, E>,
) -> Result<(T, U), E> {
    match (first, second) {
        (Ok(first), Ok(second)) => Ok((first, second)),
        (Err(first), Err(second)) if second_answers(&first, &second) => {
            first_step.had_no_effect();
            Err(second)
        }
        (Err(first), _) => {
            second_step.had_no_effect();
            Err(first)
        }
        (Ok(_), Err(second)) => Err(second),
    }
}

/// The guard `guarded`, asked in `step` at the same time as `gate`, which answers first if it
/// refuses.
pub(crate) fn behind_gate<T, E>(
    step: &DecidingRequest<'_>,
    gate: Result<(), E>,
    guarded: Result<T, E>,
) -> Result<T, E> {
    if gate.is_err() {
        step.had_no_effect();
    }
    gate.and(guarded)
}

/// The first decision of `decisions`, the answer to a single question. A missing one refuses.
pub(crate) fn single_answer(
    decisions: Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError>,
) -> Result<bool, IsAllowedActionError> {
    let decision = decisions?.into_inner().into_iter().next();
    Ok(decision.is_some_and(|decision| decision.allowed))
}

/// Requires the answer to a single question, or answers `forbidden`.
pub(super) fn require_answer<E: From<IsAllowedActionError>>(
    decisions: Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError>,
    forbidden: impl FnOnce() -> E,
) -> Result<(), E> {
    if single_answer(decisions)? {
        Ok(())
    } else {
        Err(forbidden())
    }
}

/// The actions a guard requires of one object, with the question whether the caller can see it.
pub(super) struct RequiredActions<A> {
    /// "Can see" first, then each other action in the order given.
    asked: Vec<AskedAction<A>>,
    /// Whether "can see" is itself one of the required actions.
    can_see_is_required: bool,
}

impl<A: Clone + PartialEq> RequiredActions<A> {
    pub(super) fn new(can_see: AskedAction<A>, required: &[AskedAction<A>]) -> Self {
        let is_can_see = |asked: &AskedAction<A>| asked.action == can_see.action;
        let required_can_see = required.iter().find(|asked| is_can_see(asked)).cloned();
        let can_see_is_required = required_can_see.is_some();
        let others: Vec<_> = required
            .iter()
            .filter(|asked| !is_can_see(asked))
            .cloned()
            .collect();
        let can_see = required_can_see.unwrap_or_else(|| can_see.required());
        Self {
            asked: std::iter::once(can_see).chain(others).collect(),
            can_see_is_required,
        }
    }

    /// The actions to ask the authorizer, in order.
    pub(super) fn asked(&self) -> &[AskedAction<A>] {
        &self.asked
    }

    /// What `decisions` conclude, the answers in the order of [`Self::asked`], asked in `step`.
    /// A refused "can see" that a grant read stood in for had no effect. An object the caller
    /// cannot see refuses alone: the answers on its other actions had none.
    pub(super) fn conclude(
        self,
        step: &DecidingRequest<'_>,
        decisions: &[AuthorizationDecision],
    ) -> ObjectAccessOutcome<AskedAction<A>>
    where
        A: ReadsGrants,
    {
        let can_see = self.asked[0].recorded_as.clone();
        let verdicts = self
            .asked
            .into_iter()
            .zip(decisions)
            .map(|(asked, decision)| (asked, decision.allowed));
        let outcome = conclude_require(verdicts, self.can_see_is_required);
        match outcome {
            ObjectAccessOutcome::Allowed => step.had_no_effect_where(|logged| {
                logged.action == can_see && logged.allowed == Some(false)
            }),
            ObjectAccessOutcome::Hidden => {
                step.had_no_effect_where(|logged| logged.action != can_see);
            }
            ObjectAccessOutcome::Forbidden(_) => {}
        }
        outcome
    }
}
