//! The one access check that every decision method runs around its call of the authorizer.
//!
//! [`are_allowed_actions`] decides a list of actions for one principal. Its rules:
//!
//! 1. Actions for the caller's own user are actions for the caller.
//! 2. An action on an object of another warehouse than the request's is refused without
//!    asking the authorizer.
//! 3. An action of an instance admin is allowed without asking the authorizer, except for
//!    actions that read or write data. An action of Lakekeeper's internal actor is allowed.
//!    Neither applies to an action for another principal.
//! 4. An action in a catalog request of a trusted engine that skips authorization is allowed
//!    without asking the authorizer, including actions that read or write data. This does not
//!    apply to an action for another principal.
//! 5. The remaining actions go to the authorizer in one call.
//! 6. The authorizer returns one decision per action it was asked.

use futures::future::BoxFuture;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::authz::{
        AuthorizationCountMismatch, AuthorizationDecision, IsAllowedActionError, UserOrRole,
    },
};

/// Who the actions of a decision are decided for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActingPrincipal {
    /// The principal whose rights decide; `None` for the caller.
    pub(super) user: Option<UserOrRole>,
    /// True for the owner of a DEFINER view, whose rights a load uses after that view.
    pub(super) is_delegated_execution: bool,
}

impl ActingPrincipal {
    /// The caller.
    #[must_use]
    pub fn caller() -> Self {
        Self::default()
    }

    /// `user`, whose rights a check asks about; the caller if `None`.
    #[must_use]
    pub fn for_user(user: Option<&UserOrRole>) -> Self {
        Self {
            user: user.cloned(),
            is_delegated_execution: false,
        }
    }

    /// `owner`, the owner of a DEFINER view, whose rights decide on what the view runs.
    #[must_use]
    pub fn definer_view_owner(owner: UserOrRole) -> Self {
        Self {
            user: Some(owner),
            is_delegated_execution: true,
        }
    }

    /// The principal whose rights decide; `None` for the caller.
    #[must_use]
    pub fn user(&self) -> Option<&UserOrRole> {
        self.user.as_ref()
    }

    /// Whether the principal is the owner of a DEFINER view. A decision for that owner needs
    /// no right of the caller to inspect the owner's permissions.
    #[must_use]
    pub fn is_delegated_execution(&self) -> bool {
        self.is_delegated_execution
    }
}

/// What the access check needs to know about the object of one action.
#[derive(Debug, Clone, Copy)]
pub(super) struct AccessCheckFacts {
    /// The warehouse that holds the object: set for a namespace or a tabular. `None` for
    /// every other object, including a warehouse itself.
    pub(super) warehouse_id: Option<WarehouseId>,
    /// Whether the action reads or writes data.
    pub(super) data_plane: bool,
}

impl AccessCheckFacts {
    /// An action on an object outside every warehouse, or on a warehouse itself, that reads
    /// and writes no data.
    pub(super) const CONTROL_PLANE: Self = Self {
        warehouse_id: None,
        data_plane: false,
    };
}

/// The decisions of the authorizer on the actions no rule decided: one per action, in order.
pub(super) type AuthorizerDecisions<'a> =
    BoxFuture<'a, Result<Vec<AuthorizationDecision>, IsAllowedActionError>>;

/// Decides `actions` for `principal`, one decision per action in order. The rules of this
/// module decide what they can. `ask_authorizer` receives the rest, in order, with the
/// principal they are decided for, and decides them in one call. `request_warehouse` is the
/// warehouse the request is about, if any. `kind` names the kind of object in a count
/// mismatch.
///
/// # Errors
/// The error of `ask_authorizer`, or [`AuthorizationCountMismatch`] if it does not return one
/// decision per action it received.
pub(super) async fn are_allowed_actions<'a, C: Send + 'a>(
    metadata: &RequestMetadata,
    request_warehouse: Option<WarehouseId>,
    principal: ActingPrincipal,
    kind: &'static str,
    actions: Vec<(C, AccessCheckFacts)>,
    ask_authorizer: impl FnOnce(Vec<C>, ActingPrincipal) -> AuthorizerDecisions<'a>,
) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
    let principal = treat_own_user_as_caller(metadata, principal);
    let mut decided = Vec::with_capacity(actions.len());
    let mut undecided = Vec::new();
    for (action, facts) in actions {
        let decision =
            decide_without_authorizer(metadata, request_warehouse, principal.user.as_ref(), facts);
        if decision.is_none() {
            undecided.push(action);
        }
        decided.push(decision);
    }

    let asked = undecided.len();
    let from_authorizer = if undecided.is_empty() {
        Vec::new()
    } else {
        ask_authorizer(undecided, principal).await?
    };
    if from_authorizer.len() != asked {
        return Err(AuthorizationCountMismatch::new(asked, from_authorizer.len(), kind).into());
    }
    let mut from_authorizer = from_authorizer.into_iter();
    Ok(decided
        .into_iter()
        .map(|decision| {
            decision
                .or_else(|| from_authorizer.next())
                .unwrap_or_else(AuthorizationDecision::deny)
        })
        .collect())
}

/// `principal`, with the caller's own user as the caller. An action for another principal
/// asks what that principal could do; an action for the caller's own user is an ordinary
/// action of the caller.
fn treat_own_user_as_caller(
    metadata: &RequestMetadata,
    principal: ActingPrincipal,
) -> ActingPrincipal {
    if metadata.actor().to_user_or_role() == principal.user {
        ActingPrincipal {
            user: None,
            ..principal
        }
    } else {
        principal
    }
}

/// The decision of an action that needs no authorizer, if there is one.
fn decide_without_authorizer(
    metadata: &RequestMetadata,
    request_warehouse: Option<WarehouseId>,
    for_user: Option<&UserOrRole>,
    facts: AccessCheckFacts,
) -> Option<AuthorizationDecision> {
    if let (Some(request), Some(object)) = (request_warehouse, facts.warehouse_id)
        && request != object
    {
        tracing::warn!(
            "Object of warehouse `{object}` checked in a request for warehouse `{request}`. Denying access."
        );
        return Some(AuthorizationDecision::deny());
    }

    let bypass = metadata.bypasses_control_plane_authz(for_user)
        && (metadata.is_lakekeeper_internal() || !facts.data_plane);
    let engine_bypass = for_user.is_none() && metadata.trusted_engine_skips_authorization();
    (bypass || engine_bypass).then(AuthorizationDecision::allow)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::{UserId, authz::DeterminingFactor};

    fn caller() -> UserId {
        UserId::new_unchecked("test", "caller")
    }

    fn other_user() -> UserOrRole {
        UserOrRole::User(UserId::new_unchecked("test", "other"))
    }

    fn facts(warehouse_id: Option<WarehouseId>, data_plane: bool) -> AccessCheckFacts {
        AccessCheckFacts {
            warehouse_id,
            data_plane,
        }
    }

    /// Runs the access check on `actions` for `principal`, with an authorizer that answers
    /// `answers`. Also returns what the authorizer received; `None` if it was not asked.
    async fn run_access_check<C: Send>(
        metadata: &RequestMetadata,
        request_warehouse: Option<WarehouseId>,
        principal: ActingPrincipal,
        actions: Vec<(C, AccessCheckFacts)>,
        answers: Vec<AuthorizationDecision>,
    ) -> (
        Result<Vec<AuthorizationDecision>, IsAllowedActionError>,
        Option<(Vec<C>, ActingPrincipal)>,
    ) {
        let mut asked = None;
        let result = are_allowed_actions(
            metadata,
            request_warehouse,
            principal,
            "test",
            actions,
            |undecided, principal| {
                asked = Some((undecided, principal));
                Box::pin(async move { Ok(answers) })
            },
        )
        .await;
        (result, asked)
    }

    fn allow() -> AuthorizationDecision {
        AuthorizationDecision::allow()
    }

    #[tokio::test]
    async fn test_an_action_for_the_caller_is_asked_for_the_caller() {
        let metadata = RequestMetadata::test_user(caller());
        let own = ActingPrincipal::for_user(Some(&UserOrRole::User(caller())));
        let other = ActingPrincipal::for_user(Some(&other_user()));
        let delegated_own = ActingPrincipal {
            is_delegated_execution: true,
            ..own.clone()
        };

        // (principal, principal the authorizer is asked for)
        let cases = [
            (ActingPrincipal::caller(), ActingPrincipal::caller()),
            (own, ActingPrincipal::caller()),
            (other.clone(), other),
            (
                delegated_own,
                ActingPrincipal {
                    user: None,
                    is_delegated_execution: true,
                },
            ),
        ];
        for (principal, expected) in cases {
            let (result, asked) = run_access_check(
                &metadata,
                None,
                principal.clone(),
                vec![((), AccessCheckFacts::CONTROL_PLANE)],
                vec![allow()],
            )
            .await;
            assert_eq!(result.unwrap(), vec![true], "principal: {principal:?}");
            assert_eq!(
                asked.map(|(_, asked)| asked),
                Some(expected),
                "principal: {principal:?}"
            );
        }
    }

    #[test]
    fn test_an_object_of_another_warehouse_is_refused_without_the_authorizer() {
        let request = WarehouseId::new_random();
        let other = WarehouseId::new_random();
        let admin = RequestMetadata::test_instance_admin(caller());
        let user = RequestMetadata::test_user(caller());

        // (metadata, warehouse of the request, warehouse of the object, expected)
        let cases = [
            (&user, Some(request), Some(other), Some(false)),
            (&admin, Some(request), Some(other), Some(false)),
            (&user, Some(request), Some(request), None),
            (&user, Some(request), None, None),
            (&user, None, Some(other), None),
        ];
        for (metadata, request_warehouse, object_warehouse, expected) in cases {
            let decision = decide_without_authorizer(
                metadata,
                request_warehouse,
                None,
                facts(object_warehouse, false),
            )
            .map(|decision| decision.allowed);
            assert_eq!(
                decision, expected,
                "request: {request_warehouse:?}, object: {object_warehouse:?}"
            );
        }
    }

    #[test]
    fn test_the_bypass_covers_control_plane_actions_for_the_caller() {
        let internal = RequestMetadata::new_lakekeeper_internal(uuid::Uuid::now_v7());
        let admin = RequestMetadata::test_instance_admin(caller());
        let user = RequestMetadata::test_user(caller());
        let other = other_user();

        // (name, metadata, for user, data plane, expected)
        let cases = [
            ("internal", &internal, None, false, Some(true)),
            ("internal", &internal, None, true, Some(true)),
            ("internal", &internal, Some(&other), false, None),
            ("admin", &admin, None, false, Some(true)),
            ("admin", &admin, None, true, None),
            ("admin", &admin, Some(&other), false, None),
            ("user", &user, None, false, None),
            ("user", &user, None, true, None),
        ];
        for (name, metadata, for_user, data_plane, expected) in cases {
            let decision =
                decide_without_authorizer(metadata, None, for_user, facts(None, data_plane))
                    .map(|decision| decision.allowed);
            assert_eq!(
                decision, expected,
                "{name}, for_user: {for_user:?}, data_plane: {data_plane}"
            );
        }
    }

    #[test]
    fn test_a_trusted_engine_that_skips_authorization_is_allowed_on_catalog_endpoints() {
        use crate::{
            api::endpoints::{CatalogV1Endpoint, Endpoint, ManagementV1Endpoint},
            config::{TrinoEngineConfig, TrustedEngine},
        };

        let request = |endpoint: Endpoint, skip_authorization| {
            RequestMetadata::test_trusted_engine(
                caller(),
                endpoint,
                TrustedEngine::Trino(TrinoEngineConfig {
                    owner_property: "trino.run-as-owner".to_string(),
                    identities: std::collections::HashMap::new(),
                    skip_authorization,
                }),
            )
        };
        let catalog = request(CatalogV1Endpoint::LoadTable.into(), true);
        let management = request(ManagementV1Endpoint::ServerInfo.into(), true);
        let checked = request(CatalogV1Endpoint::LoadTable.into(), false);
        let other = other_user();

        // (name, metadata, for user, data plane, expected)
        let cases = [
            ("catalog", &catalog, None, false, Some(true)),
            ("catalog", &catalog, None, true, Some(true)),
            ("catalog", &catalog, Some(&other), false, None),
            ("catalog", &catalog, Some(&other), true, None),
            ("management", &management, None, false, None),
            ("management", &management, None, true, None),
            ("checked engine", &checked, None, false, None),
            ("checked engine", &checked, None, true, None),
        ];
        for (name, metadata, for_user, data_plane, expected) in cases {
            let decision =
                decide_without_authorizer(metadata, None, for_user, facts(None, data_plane))
                    .map(|decision| decision.allowed);
            assert_eq!(
                decision, expected,
                "{name}, for_user: {for_user:?}, data_plane: {data_plane}"
            );
        }

        // An object of another warehouse than the request's stays refused.
        let request_warehouse = WarehouseId::new_random();
        let decision = decide_without_authorizer(
            &catalog,
            Some(request_warehouse),
            None,
            facts(Some(WarehouseId::new_random()), true),
        )
        .map(|decision| decision.allowed);
        assert_eq!(decision, Some(false));
    }

    #[tokio::test]
    async fn test_the_authorizer_decisions_are_merged_in_order() {
        let request = WarehouseId::new_random();
        let other = WarehouseId::new_random();
        let metadata = RequestMetadata::test_instance_admin(caller());
        let actions = vec![
            ("read data", facts(Some(request), true)),
            ("other warehouse", facts(Some(other), true)),
            ("bypassed", facts(Some(request), false)),
            ("write data", facts(Some(request), true)),
        ];
        let factor = DeterminingFactor::SystemAuthority {
            source: Some("test".to_string()),
            reason: None,
        };
        let allowed_by_factor = AuthorizationDecision::new(true, vec![factor]);

        let (result, asked) = run_access_check(
            &metadata,
            Some(request),
            ActingPrincipal::caller(),
            actions,
            vec![allowed_by_factor.clone(), AuthorizationDecision::deny()],
        )
        .await;

        assert_eq!(
            result.unwrap(),
            vec![
                allowed_by_factor,
                AuthorizationDecision::deny(),
                allow(),
                AuthorizationDecision::deny(),
            ]
        );
        assert_eq!(
            asked.map(|(actions, _)| actions),
            Some(vec!["read data", "write data"])
        );
    }

    #[tokio::test]
    async fn test_actions_decided_without_the_authorizer_do_not_ask_it() {
        let metadata = RequestMetadata::test_instance_admin(caller());

        let (result, asked) = run_access_check(
            &metadata,
            None,
            ActingPrincipal::caller(),
            vec![((), AccessCheckFacts::CONTROL_PLANE)],
            Vec::new(),
        )
        .await;

        assert_eq!(result.unwrap(), vec![true]);
        assert_eq!(asked, None);
    }

    #[tokio::test]
    async fn test_a_decision_count_other_than_the_action_count_fails() {
        let metadata = RequestMetadata::test_user(caller());

        for count in [0, 1, 3] {
            let (result, _) = run_access_check(
                &metadata,
                None,
                ActingPrincipal::caller(),
                vec![
                    ((), AccessCheckFacts::CONTROL_PLANE),
                    ((), AccessCheckFacts::CONTROL_PLANE),
                ],
                vec![allow(); count],
            )
            .await;

            let Err(IsAllowedActionError::CountMismatch(error)) = result else {
                panic!("expected a count mismatch for {count} decisions, got {result:?}");
            };
            assert_eq!(error, AuthorizationCountMismatch::new(2, count, "test"));
        }
    }
}
