//! Selects what a record shows of the decision log of its request.
//!
//! A record lists what was decided. It leaves something out only for size, volume or secrecy,
//! and it never adds a decision that nobody made. The rules:
//!
//! 1. An answer without effect on the request is left out, unless it answers the requested
//!    action or a policy failed in it.
//! 2. A question that was not answered is left out, unless it is the requested action. That
//!    entry has no `allowed`.
//! 3. A needed answer that thousands of requests in a row repeat is listed if it refuses, or if
//!    a policy failed in it.
//! 4. A listing lists the objects it shows. Of the hidden ones it lists those in which a policy
//!    failed, and counts all of them.
//! 5. If a "yes" that is needed on each object of the request rests on the same policies for the
//!    same principal, the first one is listed and the others are counted.
//! 6. A question asked twice is listed once. The refusal by a rule of Lakekeeper stands beside
//!    the answer of the authorizer.

use std::collections::HashMap;

use super::{Authorization, context::EntityDescriptor};
use crate::service::authz::{DecisionRole, DeterminingFactor, LoggedDecision};

/// What a record shows of a decision log.
#[derive(Debug, Default)]
pub(crate) struct AssembledDecisions {
    /// The entries, the requested action first.
    pub(crate) entries: Vec<Authorization>,
    /// How many objects a listing left out because the caller may not see them. `None` if the
    /// request decided on no listed object.
    pub(crate) hidden_objects: Option<u64>,
    /// How many decisions are left out because they equal a listed one but for their object.
    /// `None` if there are none.
    pub(crate) repeated_decisions: Option<u64>,
}

/// What a record shows of `log`, the decisions of its request in request order.
pub(crate) fn assemble(log: Vec<LoggedDecision>) -> AssembledDecisions {
    let mut hidden_objects = None;
    let mut entries: Vec<Authorization> = Vec::with_capacity(log.len());
    let mut asked_per_object = Vec::with_capacity(log.len());
    // By entity: a request can name thousands of objects, but asks few questions on each.
    let mut by_entity: HashMap<EntityDescriptor, Vec<usize>> = HashMap::new();
    for logged in log {
        if logged.role == DecisionRole::Listed && logged.decision.allowed.is_some() {
            let hidden = hidden_objects.get_or_insert(0);
            if logged.had_effect && logged.decision.allowed == Some(false) {
                *hidden += 1;
            }
        }
        if !is_listed(&logged) {
            continue;
        }
        let mut entry = logged.decision;
        entry.purpose = logged.role.purpose();
        let positions = by_entity.entry(entry.entity.clone()).or_default();
        let known = positions
            .iter()
            .copied()
            .find(|&position| same_question(&entries[position], &entry));
        if let Some(position) = known {
            merge_answers(&mut entries[position], entry);
        } else {
            positions.push(entries.len());
            entries.push(entry);
            asked_per_object.push(logged.role == DecisionRole::PerObject);
        }
    }
    let (mut entries, repeated_decisions) = without_repeated(entries, &asked_per_object);
    entries.sort_by_key(|entry| entry.purpose);
    AssembledDecisions {
        entries,
        hidden_objects,
        repeated_decisions,
    }
}

/// `entries` with only the first of the ones asked per object that differ in nothing but the
/// object, and the number of the others. A refusal and an answer in which a policy failed always
/// stay.
fn without_repeated(
    entries: Vec<Authorization>,
    asked_per_object: &[bool],
) -> (Vec<Authorization>, Option<u64>) {
    let mut repeated = 0;
    let mut first_of_kind: Vec<usize> = Vec::new();
    let mut kept: Vec<Authorization> = Vec::with_capacity(entries.len());
    for (entry, asked_per_object) in entries.into_iter().zip(asked_per_object) {
        if *asked_per_object && entry.allowed == Some(true) && entry.evaluation_errors.is_empty() {
            if first_of_kind
                .iter()
                .any(|&first| differs_only_in_object(&kept[first], &entry))
            {
                repeated += 1;
                continue;
            }
            first_of_kind.push(kept.len());
        }
        kept.push(entry);
    }
    (kept, (repeated > 0).then_some(repeated))
}

fn differs_only_in_object(a: &Authorization, b: &Authorization) -> bool {
    a.id == b.id
        && a.for_principal == b.for_principal
        && a.action == b.action
        && a.determined_by.len() == b.determined_by.len()
        && a.determined_by
            .iter()
            .all(|by| b.determined_by.contains(by))
}

fn is_listed(logged: &LoggedDecision) -> bool {
    let requested = logged.role == DecisionRole::Requested;
    if requested || !logged.decision.evaluation_errors.is_empty() {
        return true;
    }
    let Some(allowed) = logged.decision.allowed else {
        return false;
    };
    logged.had_effect
        && match logged.role {
            DecisionRole::Requested
            | DecisionRole::Required
            | DecisionRole::PerObject
            | DecisionRole::Extra => true,
            DecisionRole::Routine => !allowed,
            DecisionRole::Listed => allowed,
        }
}

fn same_question(a: &Authorization, b: &Authorization) -> bool {
    a.id == b.id
        && a.for_principal == b.for_principal
        && a.action == b.action
        && a.entity == b.entity
        && is_decided_by_rule(a) == is_decided_by_rule(b)
}

fn is_decided_by_rule(entry: &Authorization) -> bool {
    entry
        .determined_by
        .iter()
        .any(|factor| matches!(factor, DeterminingFactor::CatalogRule { .. }))
}

/// Puts the second answer to a question into the entry of the first. If they differ, the answer
/// that decided the request counts: a refusal before a "yes", and any answer before none. Equal
/// answers keep the policies of both. A policy that failed in either answer is kept.
fn merge_answers(known: &mut Authorization, again: Authorization) {
    let purpose = known.purpose.min(again.purpose);
    let refusal_first = |allowed: Option<bool>| match allowed {
        Some(false) => 0,
        Some(true) => 1,
        None => 2,
    };
    if known.allowed == again.allowed {
        for factor in again.determined_by {
            if !known.determined_by.contains(&factor) {
                known.determined_by.push(factor);
            }
        }
    } else if refusal_first(again.allowed) < refusal_first(known.allowed) {
        known.allowed = again.allowed;
        known.determined_by = again.determined_by;
    }
    for error in again.evaluation_errors {
        if !known.evaluation_errors.contains(&error) {
            known.evaluation_errors.push(error);
        }
    }
    known.purpose = purpose;
}
