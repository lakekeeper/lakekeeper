//! What a resolve returns: the objects of one decision, which a handler cannot open.

use super::DecisionScope;
use crate::{WarehouseId, service::events::context::EntityType};

/// An object a request named that is missing, or whose warehouse or namespace is missing,
/// and how the request named it. An object the request may not reach, such as one in a
/// warehouse of another project, counts as missing too: it is hidden.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingObject<R> {
    warehouse_id: WarehouseId,
    requested: R,
    missing_parent: Option<EntityType>,
    hidden: bool,
}

impl<R> MissingObject<R> {
    /// `requested` in `warehouse_id`, missing itself, or below a missing parent of type
    /// `missing_parent`.
    pub(in crate::service) fn new(
        warehouse_id: WarehouseId,
        requested: R,
        missing_parent: Option<EntityType>,
    ) -> Self {
        Self {
            warehouse_id,
            requested,
            missing_parent,
            hidden: false,
        }
    }

    /// `requested` below the warehouse `warehouse_id`, which is missing, or, if `hidden`, which
    /// the request may not reach.
    pub(in crate::service) fn below_warehouse(
        warehouse_id: WarehouseId,
        requested: R,
        hidden: bool,
    ) -> Self {
        Self {
            warehouse_id,
            requested,
            missing_parent: Some(EntityType::Warehouse),
            hidden,
        }
    }

    /// The same missing object, named as `name` names it.
    pub(in crate::service) fn map_requested<T>(
        self,
        name: impl FnOnce(R) -> T,
    ) -> MissingObject<T> {
        MissingObject {
            warehouse_id: self.warehouse_id,
            requested: name(self.requested),
            missing_parent: self.missing_parent,
            hidden: self.hidden,
        }
    }

    #[must_use]
    pub fn warehouse_id(&self) -> WarehouseId {
        self.warehouse_id
    }

    /// The type of the missing parent: the warehouse, or the namespace of a tabular. `None`
    /// if the object itself is missing. When several levels are missing, the top one counts.
    #[must_use]
    pub fn missing_parent(&self) -> Option<EntityType> {
        self.missing_parent
    }

    /// Whether the object, or its missing parent, exists but the request may not reach it,
    /// such as a warehouse of another project. It answers like a missing object; the record
    /// says the caller cannot see it.
    #[must_use]
    pub fn is_hidden(&self) -> bool {
        self.hidden
    }

    /// The object as the request named it.
    #[must_use]
    pub fn requested(&self) -> &R {
        &self.requested
    }

    /// The object as the request named it. An answer names it the same way, so that it
    /// never tells the name of an object the caller named by id.
    pub fn into_requested(self) -> R {
        self.requested
    }
}

/// The objects of one decision, which a handler cannot open, or the fact that one of them is
/// missing.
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
    Missing(S::Missing),
}

impl<S: DecisionScope> AwaitingAuthorization<S> {
    /// The requested object is missing, as `missing` describes it.
    pub(in crate::service) fn from_missing(missing: S::Missing) -> Self {
        Self {
            found_or_missing: FoundOrMissing::Missing(missing),
        }
    }

    /// Opens it for a decision. The decision methods call this, and a resolve that wraps the
    /// objects in an [`AwaitingAuthorization`] of another scope.
    pub(in crate::service) fn open_for_decision(self) -> FoundOrMissing<S> {
        self.found_or_missing
    }

    /// Opens it for a decision, or gives `answer` of the missing object.
    pub(in crate::service) fn open_or<E>(
        self,
        answer: impl FnOnce(S::Missing) -> E,
    ) -> Result<S, E> {
        match self.found_or_missing {
            FoundOrMissing::Found(scope) => Ok(scope),
            FoundOrMissing::Missing(missing) => Err(answer(missing)),
        }
    }
}

/// The scopes whose missing object is a [`MissingObject`]: the objects of one warehouse.
impl<S> AwaitingAuthorization<S>
where
    S: DecisionScope<Missing = MissingObject<<S as DecisionScope>::Requested>>,
{
    /// The requested object is missing.
    pub(in crate::service) fn missing(warehouse_id: WarehouseId, requested: S::Requested) -> Self {
        Self::from_missing(MissingObject::new(warehouse_id, requested, None))
    }

    /// The parent of type `parent` of the requested object is missing.
    pub(in crate::service) fn missing_parent(
        parent: EntityType,
        warehouse_id: WarehouseId,
        requested: S::Requested,
    ) -> Self {
        Self::from_missing(MissingObject::new(warehouse_id, requested, Some(parent)))
    }

    /// The requested object, or its parent of type `parent`, exists but the request may not
    /// reach it, such as a warehouse of another project.
    pub(in crate::service) fn hidden(
        parent: Option<EntityType>,
        warehouse_id: WarehouseId,
        requested: S::Requested,
    ) -> Self {
        let mut missing = MissingObject::new(warehouse_id, requested, parent);
        missing.hidden = true;
        Self::from_missing(missing)
    }
}

impl<S: DecisionScope> From<S> for AwaitingAuthorization<S> {
    fn from(scope: S) -> Self {
        Self {
            found_or_missing: FoundOrMissing::Found(scope),
        }
    }
}
