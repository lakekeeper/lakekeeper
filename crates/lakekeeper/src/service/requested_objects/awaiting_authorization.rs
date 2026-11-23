//! What a resolve returns: the objects of one decision, which only the decision methods
//! open.

use super::DecisionScope;
use crate::{WarehouseId, service::events::context::EntityType};

/// The level of a request's objects that is missing. When several levels are missing, the
/// top one counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingObjectLevel {
    Warehouse,
    Namespace,
}

impl MissingObjectLevel {
    /// The type of the missing entity, as the audit log names it.
    #[must_use]
    pub fn entity_type(self) -> EntityType {
        match self {
            Self::Warehouse => EntityType::Warehouse,
            Self::Namespace => EntityType::Namespace,
        }
    }
}

/// An object a request named that is missing, or whose warehouse is missing, and how the
/// request named it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingObject<R> {
    level: MissingObjectLevel,
    warehouse_id: WarehouseId,
    requested: R,
}

impl<R> MissingObject<R> {
    #[must_use]
    pub fn level(&self) -> MissingObjectLevel {
        self.level
    }

    #[must_use]
    pub fn warehouse_id(&self) -> WarehouseId {
        self.warehouse_id
    }

    /// The object as the request named it. An answer names it the same way, so that it
    /// never tells the name of an object the caller named by id.
    pub fn into_requested(self) -> R {
        self.requested
    }
}

/// The objects of one decision, which only the decision methods open, or the fact that one
/// of them is missing.
///
/// Only code in `service` can open it, and the handlers live outside it, so a handler
/// cannot use what was loaded without a decision. A decision scope from an earlier decision
/// turns back into one for a follow-up question, with [`From`].
#[must_use]
#[derive(Debug, Clone)]
pub struct AwaitingAuthorization<S: DecisionScope> {
    found_or_missing: FoundOrMissing<S>,
}

/// An [`AwaitingAuthorization`], opened for a decision.
#[derive(Debug, Clone)]
pub enum FoundOrMissing<S: DecisionScope> {
    Found(S),
    Missing(MissingObject<S::Requested>),
}

impl<S: DecisionScope> AwaitingAuthorization<S> {
    pub(in crate::service) fn missing(
        level: MissingObjectLevel,
        warehouse_id: WarehouseId,
        requested: S::Requested,
    ) -> Self {
        Self {
            found_or_missing: FoundOrMissing::Missing(MissingObject {
                level,
                warehouse_id,
                requested,
            }),
        }
    }

    /// Opens it for a decision. The decision methods call this.
    pub(in crate::service) fn open_for_decision(self) -> FoundOrMissing<S> {
        self.found_or_missing
    }
}

impl<S: DecisionScope> From<S> for AwaitingAuthorization<S> {
    fn from(scope: S) -> Self {
        Self {
            found_or_missing: FoundOrMissing::Found(scope),
        }
    }
}
