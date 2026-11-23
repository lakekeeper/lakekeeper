//! The objects of one decision.
//!
//! Only the `resolve_…` functions build a decision scope: the constructors are open to code
//! in `service` only, so a handler cannot build a scope from objects it loaded itself. A
//! decision method takes the scope out of an
//! [`AwaitingAuthorization`](super::AwaitingAuthorization) and hands it back once the caller
//! may act on it. Tests outside `service` build scopes with the constructors of the
//! `test-utils` feature.

use crate::{WarehouseId, service::ArcResolvedWarehouse};

/// Implemented by every decision scope that a resolve can return.
pub trait DecisionScope {
    /// How the request named the object of the decision.
    type Requested: Clone + std::fmt::Debug + Send + Sync;
}

/// A warehouse, for a decision on it.
#[derive(Debug, Clone)]
pub struct WarehouseDecisionScope {
    warehouse: ArcResolvedWarehouse,
}

impl WarehouseDecisionScope {
    pub(in crate::service) fn new(warehouse: ArcResolvedWarehouse) -> Self {
        Self { warehouse }
    }

    /// A scope for `warehouse`, for tests outside `service`.
    #[cfg(feature = "test-utils")]
    #[must_use]
    pub fn new_for_tests(warehouse: ArcResolvedWarehouse) -> Self {
        Self::new(warehouse)
    }

    #[must_use]
    pub fn warehouse(&self) -> &ArcResolvedWarehouse {
        &self.warehouse
    }

    #[must_use]
    pub fn into_warehouse(self) -> ArcResolvedWarehouse {
        self.warehouse
    }
}

impl DecisionScope for WarehouseDecisionScope {
    type Requested = WarehouseId;
}

/// The warehouses a listing returned, for a decision on each.
#[derive(Debug, Clone)]
pub struct ListedWarehousesDecisionScope {
    warehouses: Vec<ArcResolvedWarehouse>,
}

impl ListedWarehousesDecisionScope {
    pub(in crate::service) fn new(warehouses: Vec<ArcResolvedWarehouse>) -> Self {
        Self { warehouses }
    }

    #[must_use]
    pub fn warehouses(&self) -> &[ArcResolvedWarehouse] {
        &self.warehouses
    }

    #[must_use]
    pub fn into_warehouses(self) -> Vec<ArcResolvedWarehouse> {
        self.warehouses
    }
}

/// Helpers for the unit tests of the resolve functions and the decisions.
#[cfg(test)]
pub(crate) mod test_objects {
    use crate::service::{
        authz::AuthZError,
        events::{AuthorizationFailureReason, AuthorizationFailureSource as _},
    };

    /// The client's status and error type for a refusal, and the reason its record carries.
    pub(crate) fn answer(
        error: impl Into<AuthZError>,
    ) -> (u16, String, AuthorizationFailureReason) {
        let error = error.into();
        let reason = error.to_failure_reason();
        let model = error.into_error_model();
        (model.code, model.r#type, reason)
    }
}
