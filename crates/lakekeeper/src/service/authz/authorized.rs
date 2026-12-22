//! What a decision method answers: the value it allowed with the decisions that allowed it,
//! or a refusal with the decisions that refused. The record call writes these decisions on
//! the entries of the request's `authorization` record.

use super::{AuthorizationDecision, MustUse};
use crate::service::events::entry_decisions::DecisionsForEntries;

/// What a decision method allowed, with the decisions that allowed it.
///
/// `T` is the allowed value: for a `require_*`, the decision scope of the object; for a load
/// chain, the scope and the load output; `()` where nothing comes back. A handler turns it
/// with [`Authorized::map`] into what its block returns, and the record call hands that back
/// untouched.
#[must_use]
#[derive(Debug)]
pub struct Authorized<T> {
    allowed_value: T,
    /// Every entry of the record carries these: all decisions about the one object, or, in a
    /// batch, the decisions every object needed, such as the warehouse's `use` in an undrop.
    decisions: Vec<AuthorizationDecision>,
    /// In a batch, the decisions about each object, in request order. Empty otherwise.
    decisions_by_object: Vec<Vec<AuthorizationDecision>>,
}

impl<T> Authorized<T> {
    /// `allowed_value`, allowed by `decisions`. Only decision methods put decisions in.
    pub(in crate::service::authz) fn new(
        allowed_value: T,
        decisions: Vec<AuthorizationDecision>,
    ) -> Self {
        Self {
            allowed_value,
            decisions,
            decisions_by_object: Vec::new(),
        }
    }

    /// An allowed value that no decision is behind: bootstrap, the instance-admin bypass, a
    /// record with given entries.
    pub fn without_decisions(allowed_value: T) -> Self {
        Self::new(allowed_value, Vec::new())
    }

    /// An allowed value whose decisions this call site does not hand to its record yet, so
    /// the record's entries carry none.
    #[doc(hidden)]
    pub fn decisions_not_carried(allowed_value: T) -> Self {
        Self::new(allowed_value, Vec::new())
    }

    /// The allowed value, with the decisions left in place.
    pub fn allowed_value(&self) -> &T {
        &self.allowed_value
    }

    /// The same decisions, with `f` applied to the allowed value.
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Authorized<U> {
        Authorized {
            allowed_value: f(self.allowed_value),
            decisions: self.decisions,
            decisions_by_object: self.decisions_by_object,
        }
    }

    /// Both allowed values, and the decisions of both. Decisions by object come from at most
    /// one side.
    pub fn and<U>(mut self, other: Authorized<U>) -> Authorized<(T, U)> {
        debug_assert!(
            self.decisions_by_object.is_empty() || other.decisions_by_object.is_empty(),
            "both answers hold decisions by object"
        );
        self.decisions.extend(other.decisions);
        self.decisions_by_object.extend(other.decisions_by_object);
        Authorized {
            allowed_value: (self.allowed_value, other.allowed_value),
            decisions: self.decisions,
            decisions_by_object: self.decisions_by_object,
        }
    }

    /// The allowed value, and the decisions alone as an `Authorized<()>`, for a handler that
    /// moves the value into its next decision. It joins them back with [`Authorized::and`]
    /// before the record call.
    pub fn split(self) -> (T, Authorized<()>) {
        let decisions = Authorized {
            allowed_value: (),
            decisions: self.decisions,
            decisions_by_object: self.decisions_by_object,
        };
        (self.allowed_value, decisions)
    }

    /// The allowed value, for a check that writes no record, such as the S3 signer's
    /// warehouse `use` check.
    pub fn discard_decisions(self) -> T {
        self.allowed_value
    }

    /// The decisions, for the entries of the record.
    pub(crate) fn decisions_for_entries(&self) -> DecisionsForEntries<'_> {
        DecisionsForEntries::Allowed {
            decisions: &self.decisions,
            decisions_by_object: &self.decisions_by_object,
        }
    }

    /// The allowed value, once the record's entries carry the decisions.
    pub(crate) fn into_recorded_value(self) -> T {
        self.allowed_value
    }
}

impl MustUse<Vec<AuthorizationDecision>> {
    /// The verdicts with their decisions, for a handler whose allow needs the verdicts, such
    /// as table health's `may_get_health`.
    pub fn into_authorized_verdicts(self) -> Authorized<Vec<bool>> {
        let verdicts = self.0.iter().map(|decision| decision.allowed).collect();
        Authorized::new(verdicts, self.0)
    }
}

/// The decisions that refused, carried by a refusal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusingDecisions {
    /// Usually one: the can-see decision of a hidden object, or the decision on the first
    /// refused action. Several where one refusal covers several refused actions, such as the
    /// privileges of one grant.
    pub decisions: Vec<AuthorizationDecision>,
    /// In a batch, the request position of the refused object.
    pub object_position: Option<usize>,
}
