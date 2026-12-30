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
//! 4. The caller learns what another principal may do on an object only with the right to
//!    inspect permissions there. The authorizer decides that right with the remaining actions.
//!    No bypass applies to it. The owner of a DEFINER view needs no inspection: the load uses
//!    the owner's rights and does not report them.
//! 5. The remaining actions go to the authorizer in one call.
//! 6. The authorizer returns one decision per question it was asked.

use std::collections::HashSet;

use futures::future::BoxFuture;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::authz::{
        AuthorizationCountMismatch, AuthorizationDecision, CannotInspectPermissions,
        DecidingRequest, IsAllowedActionError, UserOrRole, UserOrRoleId, decision_log::Question,
    },
};

/// One question to an authorizer about one object, in a call that decides for a principal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorizerQuestion<A> {
    /// May the caller know what the principal of the call may do on the object? Decided for
    /// the caller. Lakekeeper asks it before the actions on an object, in the same call, when a
    /// caller asks about another principal. If the answer is no, Lakekeeper refuses the request
    /// and reads no other answer of the call.
    InspectPermissions,
    /// May the principal of the call take this action on the object?
    Action(A),
}

impl<A> AuthorizerQuestion<A> {
    /// The same question, with its action as `to` gives it.
    pub fn map_action<B>(self, to: impl FnOnce(A) -> B) -> AuthorizerQuestion<B> {
        match self {
            Self::InspectPermissions => AuthorizerQuestion::InspectPermissions,
            Self::Action(action) => AuthorizerQuestion::Action(to(action)),
        }
    }
}

impl<A> From<A> for AuthorizerQuestion<A> {
    fn from(action: A) -> Self {
        Self::Action(action)
    }
}

/// Which writes to the authorizer a decision must see. Only the decision methods for tables,
/// views and generic tables receive it. The other decision methods receive only a user, so the
/// authorizer answers them with its default consistency.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DecisionConsistency {
    /// The authorizer may answer from data that lags behind its latest writes.
    #[default]
    Eventual,
    /// The decision must see what this request wrote to the authorizer through its hooks before
    /// the decision, such as the relations an authorizer writes in [`Authorizer::create_table`].
    /// An authorizer whose reads can lag behind its writes answers from data that includes these
    /// writes.
    ///
    /// [`Authorizer::create_table`]: crate::service::authz::Authorizer::create_table
    ReadYourWrites,
}

/// Who the actions of a decision are decided for, and how the decision is made.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActingPrincipal {
    /// The principal whose rights decide; `None` for the caller.
    pub(super) user: Option<UserOrRole>,
    /// True for the owner of a DEFINER view, whose rights a load uses after that view.
    pub(super) is_delegated_execution: bool,
    /// Which writes to the authorizer the decision must see.
    consistency: DecisionConsistency,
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
            ..Self::default()
        }
    }

    /// `owner`, the owner of a DEFINER view, whose rights decide on what the view runs.
    #[must_use]
    pub fn definer_view_owner(owner: UserOrRole) -> Self {
        Self {
            user: Some(owner),
            is_delegated_execution: true,
            ..Self::default()
        }
    }

    /// This principal, with the consistency its decisions need.
    #[must_use]
    pub fn with_consistency(self, consistency: DecisionConsistency) -> Self {
        Self {
            consistency,
            ..self
        }
    }

    /// The principal whose rights decide; `None` for the caller.
    #[must_use]
    pub fn user(&self) -> Option<&UserOrRole> {
        self.user.as_ref()
    }

    /// The principal as the entries of its decisions name it; `None` for the caller.
    pub(super) fn named_beside_caller(&self, metadata: &RequestMetadata) -> Option<UserOrRoleId> {
        treat_own_user_as_caller(metadata, self.clone())
            .user
            .as_ref()
            .map(UserOrRoleId::from)
    }

    /// Whether the principal is the owner of a DEFINER view. A decision for that owner needs
    /// no right of the caller to inspect the owner's permissions.
    #[must_use]
    pub fn is_delegated_execution(&self) -> bool {
        self.is_delegated_execution
    }

    /// Which writes to the authorizer the decision must see.
    #[must_use]
    pub fn consistency(&self) -> DecisionConsistency {
        self.consistency
    }
}

/// Whether `for_user` is a principal other than the caller, so that an answer about it tells
/// the caller something about someone else.
pub(crate) fn is_another_principal(
    metadata: &RequestMetadata,
    for_user: Option<&UserOrRole>,
) -> bool {
    for_user.is_some() && metadata.actor().to_user_or_role().as_ref() != for_user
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

/// One action to decide on an object.
pub(super) struct ActionToDecide<O, A> {
    pub(super) object: O,
    pub(super) action: A,
    pub(super) facts: AccessCheckFacts,
    /// What the decision is logged as.
    pub(super) question: Option<Question>,
}

/// A kind of object, for the errors that name an object of it.
pub(super) struct ObjectKind<F> {
    pub(super) name: &'static str,
    /// The id of an object.
    pub(super) id: F,
}

/// The decisions of the authorizer on the questions it was asked: one per question, in order.
pub(super) type AuthorizerDecisions<'a> =
    BoxFuture<'a, Result<Vec<AuthorizationDecision>, IsAllowedActionError>>;

/// Decides `actions` for `principal`, one decision per action in order. The rules of this
/// module decide what they can. `ask_authorizer` receives the rest, in order, with the
/// principal they are decided for, and decides them in one call. If the caller asks about
/// another principal, the right to inspect permissions on each object comes first in that call.
/// `request_warehouse` is the warehouse the request is about, if any.
///
/// Every decision goes to the log of `deciding` here, under the question that comes with its
/// action. If the authorizer fails, or the caller may not inspect permissions, each action is
/// logged without an answer.
///
/// # Errors
/// The error of `ask_authorizer`, [`CannotInspectPermissions`] for the first object on which the
/// caller may not inspect permissions, or [`AuthorizationCountMismatch`] if `ask_authorizer`
/// does not return one decision per question it received.
pub(super) async fn are_allowed_actions<'a, O: Copy + Send + 'a, A: Send + 'a>(
    deciding: &DecidingRequest<'_>,
    request_warehouse: Option<WarehouseId>,
    principal: ActingPrincipal,
    kind: ObjectKind<impl Fn(&O) -> String + Send>,
    actions: Vec<ActionToDecide<O, A>>,
    ask_authorizer: impl FnOnce(
        Vec<(O, AuthorizerQuestion<A>)>,
        ActingPrincipal,
    ) -> AuthorizerDecisions<'a>,
) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
    let for_principal = principal.named_beside_caller(deciding);
    let principal = treat_own_user_as_caller(deciding, principal);
    let needs_inspection = principal.user.is_some() && !principal.is_delegated_execution;

    let mut decided = Vec::with_capacity(actions.len());
    let mut asked = Vec::with_capacity(actions.len());
    let mut questions = Vec::with_capacity(actions.len());
    let mut inspected = Vec::new();
    let mut inspections = Vec::new();
    let mut seen = HashSet::new();
    for check in actions {
        let user = principal.user.as_ref();
        let decision = decide_without_authorizer(deciding, request_warehouse, user, check.facts);
        if decision.is_none() {
            let id = needs_inspection.then(|| (kind.id)(&check.object));
            if let Some(id) = id.filter(|id| seen.insert(id.clone())) {
                inspected.push((id, check.object));
                inspections.push(deciding.inspection(check.question.as_ref()));
            }
            asked.push((check.object, AuthorizerQuestion::Action(check.action)));
        }
        decided.push(decision);
        questions.push(check.question);
    }

    let n_asked = inspected.len() + asked.len();
    let from_authorizer = if asked.is_empty() {
        Ok(Vec::new())
    } else {
        let asked = inspected
            .iter()
            .map(|(_, object)| (*object, AuthorizerQuestion::InspectPermissions))
            .chain(asked)
            .collect();
        ask_authorizer(asked, principal).await
    };
    let from_authorizer = from_authorizer.and_then(|decisions| {
        if decisions.len() == n_asked {
            Ok(decisions)
        } else {
            Err(AuthorizationCountMismatch::new(n_asked, decisions.len(), kind.name).into())
        }
    });

    let for_principal = for_principal.as_ref();
    let mut from_authorizer = match from_authorizer {
        Ok(from_authorizer) => from_authorizer,
        Err(error) => {
            deciding.answered(inspections, for_principal, None);
            deciding.answered(questions, for_principal, None);
            return Err(error);
        }
    };
    let on_actions = from_authorizer.split_off(inspected.len());
    deciding.answered(inspections, for_principal, Some(&from_authorizer));
    let refused = from_authorizer
        .iter()
        .position(|decision| !decision.allowed);
    if let Some(refused) = refused {
        deciding.answered(questions, for_principal, None);
        let (id, _) = &inspected[refused];
        return Err(CannotInspectPermissions::new(kind.name, id).into());
    }

    let mut on_actions = on_actions.into_iter();
    let decisions: Vec<_> = decided
        .into_iter()
        .map(|decision| {
            decision
                .or_else(|| on_actions.next())
                .unwrap_or_else(AuthorizationDecision::deny)
        })
        .collect();
    deciding.answered(questions, for_principal, Some(&decisions));
    Ok(decisions)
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
    bypass.then(AuthorizationDecision::allow)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::service::{
        UserId,
        authz::{
            AskedAction, CatalogProjectAction, DecisionLog, DeterminingFactor, EventAction as _,
        },
        events::context::{EntityDescriptor, EntityType, FIELD_NAME_PROJECT_ID},
    };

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
    async fn run_access_check<A: Send>(
        metadata: &RequestMetadata,
        request_warehouse: Option<WarehouseId>,
        principal: ActingPrincipal,
        actions: Vec<(A, AccessCheckFacts)>,
        answers: Vec<AuthorizationDecision>,
    ) -> (
        Result<Vec<AuthorizationDecision>, IsAllowedActionError>,
        Option<(Vec<AuthorizerQuestion<A>>, ActingPrincipal)>,
    ) {
        let actions = actions
            .into_iter()
            .map(|(action, facts)| ("object", action, facts))
            .collect();
        let deciding = DecidingRequest::unrecorded(metadata);
        let (result, asked) =
            check_on_objects(&deciding, request_warehouse, principal, actions, answers).await;
        let asked = asked.map(|(questions, principal)| {
            let questions = questions.into_iter().map(|(_, question)| question);
            (questions.collect(), principal)
        });
        (result, asked)
    }

    type AskedOnObjects<A> = (Vec<(&'static str, AuthorizerQuestion<A>)>, ActingPrincipal);

    /// Like [`run_access_check`], for actions on several objects, with a log.
    async fn check_on_objects<A: Send>(
        deciding: &DecidingRequest<'_>,
        request_warehouse: Option<WarehouseId>,
        principal: ActingPrincipal,
        actions: Vec<(&'static str, A, AccessCheckFacts)>,
        answers: Vec<AuthorizationDecision>,
    ) -> (
        Result<Vec<AuthorizationDecision>, IsAllowedActionError>,
        Option<AskedOnObjects<A>>,
    ) {
        let mut asked = None;
        let read: AskedAction<()> =
            AskedAction::named((), CatalogProjectAction::GetMetadata.action_descriptor());
        let actions = actions
            .into_iter()
            .map(|(object, action, facts)| ActionToDecide {
                object,
                action,
                facts,
                question: deciding.question(&read.clone().extra(), || {
                    EntityDescriptor::new(EntityType::Project).field(FIELD_NAME_PROJECT_ID, &object)
                }),
            })
            .collect();
        let result = are_allowed_actions(
            deciding,
            request_warehouse,
            principal,
            ObjectKind {
                name: "test",
                id: |object: &&'static str| (*object).to_string(),
            },
            actions,
            |undecided, principal| {
                asked = Some((undecided, principal));
                Box::pin(async move { Ok(answers) })
            },
        )
        .await;
        (result, asked)
    }

    /// One line per logged decision: role, action, object, principal and answer.
    fn log_lines(log: &DecisionLog) -> Vec<String> {
        log.take()
            .into_iter()
            .map(|logged| {
                let decision = logged.decision;
                let principal = decision
                    .for_principal
                    .map(|principal| format!("{principal:?}"));
                format!(
                    "{:?} {} {} other={} allowed={:?}",
                    logged.role,
                    decision.action.action_name,
                    decision.entity.fields[0].value,
                    principal.is_some(),
                    decision.allowed,
                )
            })
            .collect()
    }

    /// The right to inspect permissions on each object is asked once, before the actions, in
    /// the same call. An instance admin is asked for it too.
    #[tokio::test]
    async fn test_a_question_about_another_principal_asks_for_the_right_to_inspect() {
        let facts = AccessCheckFacts::CONTROL_PLANE;
        for metadata in [
            RequestMetadata::test_user(caller()),
            RequestMetadata::test_instance_admin(caller()),
        ] {
            let log = Arc::new(DecisionLog::default());
            let deciding = DecidingRequest::logged(&metadata, log.clone());
            let (result, asked) = check_on_objects(
                &deciding,
                None,
                ActingPrincipal::for_user(Some(&other_user())),
                vec![("a", 1, facts), ("b", 2, facts), ("a", 3, facts)],
                vec![
                    allow(),
                    allow(),
                    allow(),
                    AuthorizationDecision::deny(),
                    allow(),
                ],
            )
            .await;

            assert_eq!(result.unwrap(), vec![true, false, true]);
            assert_eq!(
                asked.map(|(questions, _)| questions),
                Some(vec![
                    ("a", AuthorizerQuestion::InspectPermissions),
                    ("b", AuthorizerQuestion::InspectPermissions),
                    ("a", AuthorizerQuestion::Action(1)),
                    ("b", AuthorizerQuestion::Action(2)),
                    ("a", AuthorizerQuestion::Action(3)),
                ])
            );
            assert_eq!(
                log_lines(&log),
                [
                    "Requested introspect_permissions a other=true allowed=Some(true)",
                    "Requested introspect_permissions b other=true allowed=Some(true)",
                    "Extra get_metadata a other=true allowed=Some(true)",
                    "Extra get_metadata b other=true allowed=Some(false)",
                    "Extra get_metadata a other=true allowed=Some(true)",
                ]
            );
        }
    }

    /// Without the right on one object the whole question is refused, and no answer about the
    /// other principal is returned or logged.
    #[tokio::test]
    async fn test_without_the_right_to_inspect_no_answer_is_given() {
        let facts = AccessCheckFacts::CONTROL_PLANE;
        let metadata = RequestMetadata::test_user(caller());
        let log = Arc::new(DecisionLog::default());
        let deciding = DecidingRequest::logged(&metadata, log.clone());
        let (result, _) = check_on_objects(
            &deciding,
            None,
            ActingPrincipal::for_user(Some(&other_user())),
            vec![("a", (), facts), ("b", (), facts)],
            vec![allow(), AuthorizationDecision::deny(), allow(), allow()],
        )
        .await;

        let Err(IsAllowedActionError::CannotInspectPermissions(refusal)) = result else {
            panic!("expected a refusal, got {result:?}");
        };
        assert_eq!(refusal, CannotInspectPermissions::new("test", &"b"));
        assert_eq!(
            log_lines(&log),
            [
                "Requested introspect_permissions a other=true allowed=Some(true)",
                "Requested introspect_permissions b other=true allowed=Some(false)",
                "Extra get_metadata a other=true allowed=None",
                "Extra get_metadata b other=true allowed=None",
            ]
        );
    }

    /// The owner of a DEFINER view, and the caller's own user, need no right to inspect.
    #[tokio::test]
    async fn test_a_view_owner_and_the_caller_need_no_right_to_inspect() {
        let metadata = RequestMetadata::test_user(caller());
        for principal in [
            ActingPrincipal::caller(),
            ActingPrincipal::for_user(Some(&UserOrRole::User(caller()))),
            ActingPrincipal::definer_view_owner(other_user()),
        ] {
            let (result, asked) = run_access_check(
                &metadata,
                None,
                principal.clone(),
                vec![("read", AccessCheckFacts::CONTROL_PLANE)],
                vec![allow()],
            )
            .await;
            assert_eq!(result.unwrap(), vec![true], "principal: {principal:?}");
            assert_eq!(
                asked.map(|(questions, _)| questions),
                Some(vec![AuthorizerQuestion::Action("read")]),
                "principal: {principal:?}"
            );
        }
    }

    /// A step that logs only inspections drops the decisions its caller lists itself.
    #[tokio::test]
    async fn test_a_step_can_log_only_the_inspections() {
        let metadata = RequestMetadata::test_user(caller());
        let log = Arc::new(DecisionLog::default());
        let deciding = DecidingRequest::logged(&metadata, log.clone())
            .required()
            .only_inspections();
        let (result, _) = check_on_objects(
            &deciding,
            None,
            ActingPrincipal::for_user(Some(&other_user())),
            vec![("a", (), AccessCheckFacts::CONTROL_PLANE)],
            vec![allow(), allow()],
        )
        .await;
        assert_eq!(result.unwrap(), vec![true]);
        assert_eq!(
            log_lines(&log),
            ["PerObject introspect_permissions a other=true allowed=Some(true)"]
        );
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
        let reads_own_writes = |principal: ActingPrincipal| {
            principal.with_consistency(DecisionConsistency::ReadYourWrites)
        };

        // (principal, principal the authorizer is asked for)
        let cases = [
            (ActingPrincipal::caller(), ActingPrincipal::caller()),
            (own.clone(), ActingPrincipal::caller()),
            (other.clone(), other.clone()),
            (
                delegated_own,
                ActingPrincipal {
                    user: None,
                    is_delegated_execution: true,
                    ..ActingPrincipal::default()
                },
            ),
            (
                reads_own_writes(own),
                reads_own_writes(ActingPrincipal::caller()),
            ),
            (reads_own_writes(other.clone()), reads_own_writes(other)),
        ];
        for (principal, expected) in cases {
            // The other user's actions come with the right to inspect permissions.
            let n_questions = if expected.user.is_some() { 2 } else { 1 };
            let (result, asked) = run_access_check(
                &metadata,
                None,
                principal.clone(),
                vec![((), AccessCheckFacts::CONTROL_PLANE)],
                vec![allow(); n_questions],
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
            Some(vec![
                AuthorizerQuestion::Action("read data"),
                AuthorizerQuestion::Action("write data"),
            ])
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
