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
//! 4. The remaining actions go to the authorizer in one call.
//! 5. The authorizer returns one decision per action it was asked.
//!
//! [`are_allowed_actions_on_objects`] adds a rule for a caller who asks about another
//! principal: the caller needs the right to inspect permissions on each object. The question
//! goes to the authorizer in the same call, in front of the actions. The bypass of rule 3 does
//! not apply to it. For the owner of a DEFINER view the right is not asked: the load uses the
//! owner's rights and does not report them.
//!
//! Questions about grants use [`ask_with_inspections`] without the rules above, because no
//! bypass applies to them.

use std::collections::HashSet;

use futures::future::BoxFuture;

use crate::{
    WarehouseId,
    api::RequestMetadata,
    service::authz::{
        AuthorizationCountMismatch, AuthorizationDecision, CannotInspectPermissions,
        IsAllowedActionError, UserOrRole,
    },
};

/// One question to an authorizer about one object, in a call that decides for a principal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorizerQuestion<A> {
    /// May the caller know what the principal of the call may do on the object? Decided for
    /// the caller. If the answer is no, Lakekeeper refuses the request and reads no answer to
    /// an [`AuthorizerQuestion::Action`] of the call. An authorizer that answers all the
    /// actions on the object without looking at the caller's or the principal's rights may
    /// answer yes to every caller: its answers disclose nothing.
    InspectPermissions,
    /// May the principal of the call take this action on the object?
    Action(A),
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

/// A kind of object, for the errors that name an object of it.
pub(super) struct ObjectKind<F> {
    pub(super) name: &'static str,
    /// The id of an object, unique within the kind.
    pub(super) id: F,
}

/// [`are_allowed_actions`] for actions on objects of one `kind`. If the caller asks about
/// another principal, the questions that `ask_authorizer` receives start with one
/// [`AuthorizerQuestion::InspectPermissions`] for each object of the actions that follow.
///
/// # Errors
/// [`CannotInspectPermissions`] for the first object on which the caller may not inspect
/// permissions, and the errors of [`are_allowed_actions`].
pub(super) async fn are_allowed_actions_on_objects<'a, O: Copy + Send + 'a, A: Send + 'a>(
    metadata: &RequestMetadata,
    request_warehouse: Option<WarehouseId>,
    principal: ActingPrincipal,
    kind: ObjectKind<impl Fn(&O) -> String>,
    actions: Vec<((O, A), AccessCheckFacts)>,
    ask_authorizer: impl FnOnce(
        Vec<(O, AuthorizerQuestion<A>)>,
        ActingPrincipal,
    ) -> AuthorizerDecisions<'a>,
) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
    let ObjectKind { name, id } = kind;
    are_allowed_actions(
        metadata,
        request_warehouse,
        principal,
        name,
        actions,
        |undecided, principal| {
            let mut inspected = Vec::new();
            if needs_right_to_inspect(&principal) {
                let mut seen = HashSet::new();
                for (object, _) in &undecided {
                    let object_id = id(object);
                    if seen.insert(object_id.clone()) {
                        inspected.push((*object, format!("{name}:{object_id}")));
                    }
                }
            }
            ask_with_inspections(name, inspected, undecided, |questions| {
                ask_authorizer(questions, principal)
            })
        },
    )
    .await
}

/// Whether the caller needs the right to inspect permissions for a decision for `principal`.
/// `principal` is as [`treat_own_user_as_caller`] returns it.
pub(super) fn needs_right_to_inspect(principal: &ActingPrincipal) -> bool {
    principal.user.is_some() && !principal.is_delegated_execution
}

/// Asks the authorizer in one call whether the caller may inspect permissions on each object
/// of `inspected`, and then each of `actions`. Returns the decisions on `actions`, in order.
/// `inspected` holds each object with its name for the refusal. `kind` names the questions in
/// a count mismatch.
///
/// # Errors
/// [`CannotInspectPermissions`] for the first object of `inspected` that is refused, the error
/// of `ask_authorizer`, or [`AuthorizationCountMismatch`] if it does not return one decision
/// per question.
pub(super) fn ask_with_inspections<'a, O, A>(
    kind: &'static str,
    inspected: Vec<(O, String)>,
    actions: Vec<(O, A)>,
    ask_authorizer: impl FnOnce(Vec<(O, AuthorizerQuestion<A>)>) -> AuthorizerDecisions<'a>,
) -> AuthorizerDecisions<'a> {
    let (objects, names): (Vec<O>, Vec<String>) = inspected.into_iter().unzip();
    let questions: Vec<_> = objects
        .into_iter()
        .map(|object| (object, AuthorizerQuestion::InspectPermissions))
        .chain(
            actions
                .into_iter()
                .map(|(object, action)| (object, AuthorizerQuestion::Action(action))),
        )
        .collect();
    let asked = questions.len();
    let answer = ask_authorizer(questions);
    Box::pin(async move {
        let mut inspections = answer.await?;
        if inspections.len() != asked {
            return Err(AuthorizationCountMismatch::new(asked, inspections.len(), kind).into());
        }
        let on_actions = inspections.split_off(names.len());
        let refused = inspections.iter().position(|decision| !decision.allowed);
        if let Some(refused) = refused {
            return Err(CannotInspectPermissions::new(&names[refused]).into());
        }
        Ok(on_actions)
    })
}

/// `principal`, with the caller's own user as the caller. An action for another principal
/// asks what that principal could do; an action for the caller's own user is an ordinary
/// action of the caller.
pub(super) fn treat_own_user_as_caller(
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

    type Questions = Vec<(&'static str, AuthorizerQuestion<&'static str>)>;

    /// Runs the access check on actions on objects for `principal`, with an authorizer that
    /// answers `answers`. Also returns the questions of each call the authorizer received.
    async fn run_check_on_objects(
        metadata: &RequestMetadata,
        request_warehouse: Option<WarehouseId>,
        principal: ActingPrincipal,
        actions: Vec<((&'static str, &'static str), AccessCheckFacts)>,
        answers: Vec<AuthorizationDecision>,
    ) -> (
        Result<Vec<AuthorizationDecision>, IsAllowedActionError>,
        Vec<Questions>,
    ) {
        let mut calls = Vec::new();
        let result = are_allowed_actions_on_objects(
            metadata,
            request_warehouse,
            principal,
            ObjectKind {
                name: "test",
                id: |object: &&'static str| (*object).to_string(),
            },
            actions,
            |questions, _| {
                calls.push(questions);
                Box::pin(async move { Ok(answers) })
            },
        )
        .await;
        (result, calls)
    }

    /// Two actions on `a`, one on `b`.
    fn actions_on_two_objects() -> Vec<((&'static str, &'static str), AccessCheckFacts)> {
        [("a", "read"), ("b", "read"), ("a", "write")]
            .map(|on_object| (on_object, AccessCheckFacts::CONTROL_PLANE))
            .to_vec()
    }

    const ACTIONS_ON_TWO_OBJECTS: [(&str, AuthorizerQuestion<&str>); 3] = [
        ("a", AuthorizerQuestion::Action("read")),
        ("b", AuthorizerQuestion::Action("read")),
        ("a", AuthorizerQuestion::Action("write")),
    ];

    const INSPECT_TWO_OBJECTS: [(&str, AuthorizerQuestion<&str>); 2] = [
        ("a", AuthorizerQuestion::InspectPermissions),
        ("b", AuthorizerQuestion::InspectPermissions),
    ];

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

    /// One call of the authorizer holds one inspect question per object, before the actions.
    /// The instance-admin bypass does not apply to it.
    #[tokio::test]
    async fn test_another_principal_needs_one_inspection_per_object() {
        let deny = AuthorizationDecision::deny;
        for metadata in [
            RequestMetadata::test_user(caller()),
            RequestMetadata::test_instance_admin(caller()),
        ] {
            let (result, calls) = run_check_on_objects(
                &metadata,
                None,
                ActingPrincipal::for_user(Some(&other_user())),
                actions_on_two_objects(),
                vec![allow(), allow(), allow(), deny(), allow()],
            )
            .await;
            assert_eq!(result.unwrap(), vec![true, false, true]);
            assert_eq!(
                calls,
                vec![[&INSPECT_TWO_OBJECTS[..], &ACTIONS_ON_TWO_OBJECTS].concat()]
            );
        }
    }

    #[tokio::test]
    async fn test_the_caller_and_a_view_owner_need_no_inspection() {
        let metadata = RequestMetadata::test_user(caller());
        for principal in [
            ActingPrincipal::caller(),
            ActingPrincipal::for_user(Some(&UserOrRole::User(caller()))),
            ActingPrincipal::definer_view_owner(other_user()),
        ] {
            let (result, calls) = run_check_on_objects(
                &metadata,
                None,
                principal.clone(),
                actions_on_two_objects(),
                vec![allow(); 3],
            )
            .await;
            assert_eq!(result.unwrap(), vec![true; 3], "principal: {principal:?}");
            assert_eq!(
                calls,
                vec![ACTIONS_ON_TWO_OBJECTS.to_vec()],
                "principal: {principal:?}"
            );
        }
    }

    /// The refusal names the first object without the right, whatever the actions answer.
    #[tokio::test]
    async fn test_a_refused_inspection_refuses_the_whole_check() {
        let metadata = RequestMetadata::test_user(caller());
        let deny = AuthorizationDecision::deny;
        for (inspections, object) in [
            ([deny(), allow()], "test:a"),
            ([allow(), deny()], "test:b"),
            ([deny(), deny()], "test:a"),
        ] {
            for on_actions in [allow(), deny()] {
                let answers = [&inspections[..], &vec![on_actions; 3]].concat();
                let (result, calls) = run_check_on_objects(
                    &metadata,
                    None,
                    ActingPrincipal::for_user(Some(&other_user())),
                    actions_on_two_objects(),
                    answers,
                )
                .await;
                let Err(IsAllowedActionError::CannotInspectPermissions(error)) = result else {
                    panic!("expected a refusal for `{object}`, got {result:?}");
                };
                assert_eq!(error, CannotInspectPermissions::new(&object));
                assert_eq!(calls.len(), 1);
            }
        }
    }

    /// An object that is refused without the authorizer is not inspected either.
    #[tokio::test]
    async fn test_an_object_of_another_warehouse_is_not_inspected() {
        let request = WarehouseId::new_random();
        let elsewhere = facts(Some(WarehouseId::new_random()), false);
        let metadata = RequestMetadata::test_user(caller());
        let other = || ActingPrincipal::for_user(Some(&other_user()));

        let (result, calls) = run_check_on_objects(
            &metadata,
            Some(request),
            other(),
            vec![
                (("elsewhere", "read"), elsewhere),
                (("a", "read"), facts(Some(request), false)),
            ],
            vec![allow(), allow()],
        )
        .await;
        assert_eq!(result.unwrap(), vec![false, true]);
        assert_eq!(
            calls,
            vec![vec![
                ("a", AuthorizerQuestion::InspectPermissions),
                ("a", AuthorizerQuestion::Action("read")),
            ]]
        );

        let (result, calls) = run_check_on_objects(
            &metadata,
            Some(request),
            other(),
            vec![(("elsewhere", "read"), elsewhere)],
            Vec::new(),
        )
        .await;
        assert_eq!(result.unwrap(), vec![false]);
        assert_eq!(calls, Vec::<Questions>::new());
    }

    /// The count covers the inspect questions: an authorizer that leaves them out fails.
    #[tokio::test]
    async fn test_a_decision_count_other_than_the_question_count_fails() {
        let metadata = RequestMetadata::test_user(caller());
        for count in [0, 1, 3, 4, 6] {
            let (result, _) = run_check_on_objects(
                &metadata,
                None,
                ActingPrincipal::for_user(Some(&other_user())),
                actions_on_two_objects(),
                vec![allow(); count],
            )
            .await;
            let Err(IsAllowedActionError::CountMismatch(error)) = result else {
                panic!("expected a count mismatch for {count} decisions, got {result:?}");
            };
            assert_eq!(error, AuthorizationCountMismatch::new(5, count, "test"));
        }
    }
}
